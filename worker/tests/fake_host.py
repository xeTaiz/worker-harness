#!/usr/bin/env python3
"""Fake host commands for test_worker_update.py, selected by the name of the link.

apptainer    An image is a JSON file: {"name", "startscript", "host_files", "starts",
             "reports", "ends", "fails_for", "launcher"}. The registry is the file
             $FAKE/registry; without it a download fails. Instances are JSON files in
             $FAKE/instances. As in Apptainer, an instance has a PID 1 (`appinit`) that
             stays when the startscript, its first child, ends. $FAKE/end-<instance>
             ends the startscript, $FAKE/hidden hides the instances, $FAKE/no-pid their
             PIDs, $FAKE/hide-processes the processes in them. $FAKE/work-<instance> is
             the answer to `--activity`, $FAKE/work-<instance>.next the one from the
             second call on, and $FAKE/activity-seconds the time that it takes.
systemctl    User units as systemd runs them: drop-ins, Restart=on-failure, and a unit
             that `stop` ended with exit code 143 is `failed`. $FAKE/unit-<unit> has the
             state, $FAKE/enabled-<unit> exists for an enabled unit.
mv ln rm sync  The real commands. While $FAKE/kill-at holds `<number> <mode>`, the call
             with this number does no work and kills instead: `launcher` the process in
             $FAKE/launcher.pid, `unit` the unit that called it, `reboot` all units.
"""

import io
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tarfile
import time
from pathlib import Path

from wh_test_helpers import read_env_file

FAKE = Path(os.environ["FAKE"])
HOME = Path(os.environ["HOME"])
RUNTIME_DIR = Path(os.environ["XDG_RUNTIME_DIR"])
WORKER_DIR = Path(__file__).resolve().parents[1]
INSTANCES = FAKE / "instances"
RESTART_SECONDS = 0.3
name, args = os.path.basename(sys.argv[0]), sys.argv[1:]


def log(*values):
    with open(FAKE / "calls", "a") as stream:
        stream.write(json.dumps([name, *values]) + "\n")


# ── Runtime ──


def host_files_tar(image):
    files = {
        "start-wh.sh": WORKER_DIR / "start-wh.sh",
        "wh-pool-watch.py": WORKER_DIR / "wh-pool-watch.py",
        "worker-update.sh": WORKER_DIR / "install" / "worker-update.sh",
        "wh_worker_daemon.py": WORKER_DIR / "daemon" / "wh_worker_daemon.py",
    }
    with tarfile.open(fileobj=sys.stdout.buffer, mode="w|") as archive:
        for file_name, source in files.items():
            info = tarfile.TarInfo(file_name)
            content = source.read_bytes()
            if file_name == "start-wh.sh":
                content = image.get("launcher", content.decode() + f"# from {image['name']}\n").encode()
            info.size = len(content)
            info.mode = 0o755
            archive.addfile(info, io.BytesIO(content))


def activity(instance):
    if not (INSTANCES / instance).exists() or (FAKE / "hidden").exists():
        sys.exit("FATAL:   no instance found")
    log("activity", instance)
    if (FAKE / "activity-seconds").exists():
        time.sleep(float((FAKE / "activity-seconds").read_text()))
    work = FAKE / f"work-{instance}"
    print(work.read_text() if work.exists() else "jobs=0 sessions=0")
    following = FAKE / f"work-{instance}.next"
    if following.exists():
        following.replace(work)


def start_instance():
    image_path, instance = args[-2:]
    image = json.loads(Path(image_path).read_text())
    log("start", instance, image["name"], image_path)
    if not image.get("starts", True) or image.get("fails_for") == instance:
        sys.exit("FATAL:   cannot start")
    INSTANCES.mkdir(exist_ok=True)
    binds = [args[i + 1] for i, a in enumerate(args) if a == "--bind"]
    for name_of in ("end", "childless"):  # of the previous instance
        (FAKE / f"{name_of}-{instance}").unlink(missing_ok=True)
    path = INSTANCES / instance
    content = {"image": image["name"], "binds": binds, "pid": 0, "ends": image.get("ends", False)}
    path.write_text(json.dumps(content))
    init = subprocess.Popen([sys.argv[0], "appinit", instance, "ends" if image.get("ends") else "stays"],
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            start_new_session=True)
    temporary = FAKE / f".instance-{instance}"
    temporary.write_text(json.dumps({**content, "pid": init.pid}))
    temporary.replace(path)
    start_id = read_env_file(args[args.index("--env-file") + 1]).get("WH_START_ID")
    if image.get("reports", True) and start_id:
        wh_dir = next(b for b in binds if b.endswith(":/var/lib/wh")).removesuffix(":/var/lib/wh")
        (Path(wh_dir) / "reported").write_text(start_id + "\n")


def appinit(instance, script):
    """PID 1 of an instance. Its second child is an orphan that was re-parented to it."""
    path = INSTANCES / instance
    ended = FAKE / f"end-{instance}"
    subprocess.Popen(["sh", "-c", "exit 1" if script == "ends" else f"until [ -e '{ended}' ]; do sleep 0.05; done",
                      "/.singularity.d/startscript"])
    time.sleep(0.05)
    orphan = subprocess.Popen(["sleep", "300"])
    (FAKE / f"childless-{instance}").write_text(str(orphan.pid))
    signal.signal(signal.SIGCHLD, signal.SIG_IGN)
    while True:
        try:
            if json.loads(path.read_text())["pid"] not in (0, os.getpid()):
                break
        except (OSError, ValueError):
            break
        time.sleep(0.05)
    os.killpg(0, signal.SIGKILL)


def runtime():
    if args[0] == "appinit":
        appinit(*args[1:])
    elif args[0] == "--version":
        print("singularity version 3.8.1" if name == "singularity" else "apptainer version 1.4.5")
    elif args[0] == "pull":
        destination, reference = args[-2:]
        log("pull", reference)
        # Apptainer uses the first, Singularity 3.8.1 the second, SingularityCE 4.6.0 the third.
        temporary = Path(destination).parent / "tmp"
        for variable in ("APPTAINER_TMPDIR", "SINGULARITY_TMPDIR", "TMPDIR"):
            assert os.environ[variable] == str(temporary), variable
        (temporary / "download").write_text("part of the image")
        if (FAKE / "pull-seconds").exists():
            time.sleep(float((FAKE / "pull-seconds").read_text()))
        if not (FAKE / "registry").exists():
            sys.exit("FATAL:   While pulling: connection refused")
        shutil.copy(FAKE / "registry", destination)
    elif args[0] == "inspect":
        if json.loads(Path(args[-1]).read_text()).get("startscript", True):
            print('exec /usr/local/bin/wh-entrypoint "$@"')
    elif args[0] == "buildcfg":
        sys.exit(1)
    elif args[0] == "exec" and args[2].startswith("instance://"):
        assert args[1] == "--cleanenv"
        if args[3] == "pgrep":  # the launcher, when it does not find the entrypoint
            instance = args[2].removeprefix("instance://")
            content = json.loads((INSTANCES / instance).read_text())
            sys.exit(1 if content["ends"] or (FAKE / f"end-{instance}").exists() else 0)
        if args[3] == "sh":  # the launcher, after the end of the entrypoint
            assert "python3 - --activity" in args[5]
        else:
            assert args[3:] == ["python3", "-", "--activity"] and "find_work" in sys.stdin.read()
        activity(args[2].removeprefix("instance://"))
    elif args[0] == "exec":
        assert "--no-mount=cwd,hostfs" in args  # not `bind-paths`, see start-wh.sh
        image = json.loads(Path(next(a for a in args[1:] if not a.startswith("--"))).read_text())
        if not image.get("host_files", True):
            sys.exit(2)
        host_files_tar(image)
    elif args[:2] == ["instance", "list"]:
        print("INSTANCE NAME    PID    IP    IMAGE")
        if (INSTANCES / args[2]).exists() and not (FAKE / "hidden").exists():
            pid = "-" if (FAKE / "no-pid").exists() else json.loads((INSTANCES / args[2]).read_text())["pid"]
            if (FAKE / "hide-processes").exists():
                while not (FAKE / f"childless-{args[2]}").exists():
                    time.sleep(0.01)
                pid = (FAKE / f"childless-{args[2]}").read_text()
            print(f"{args[2]}    {pid}    -    /x.sif")
    elif args[:2] == ["instance", "stop"]:
        log("stop", args[-1])
        (INSTANCES / args[-1]).unlink(missing_ok=True)
    elif args[:2] == ["instance", "start"]:
        start_instance()


# ── systemd ──


def alive(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[0] != "Z"
    except OSError:
        return False


def kill(send, pid, signum):
    try:
        send(pid, signum)
    except ProcessLookupError:
        pass


def read_unit(unit):
    try:
        return json.loads((FAKE / f"unit-{unit}").read_text())
    except (FileNotFoundError, ValueError):
        return {"ActiveState": "inactive", "SubState": "dead", "ExecMainStatus": 0, "Result": "success", "monitor": 0, "main": 0}


def write_unit(unit, **changes):
    temporary = FAKE / f".unit-{unit}.{os.getpid()}"
    temporary.write_text(json.dumps({**read_unit(unit), **changes}))
    temporary.replace(FAKE / f"unit-{unit}")


def unit_settings(unit):
    text = (HOME / ".config/systemd/user" / unit).read_text()
    for path in sorted((RUNTIME_DIR / "systemd/user" / f"{unit}.d").glob("*.conf")):
        text += "\n" + path.read_text()
    text = text.replace("%h", str(HOME))
    command = re.findall(r"^ExecStart=(.+)$", text, re.M)[-1].split()
    return command, dict(re.findall(r"^Environment=(\w+)=(.*)$", text, re.M)), "Restart=on-failure" in text


def monitor(unit):
    """What the systemd manager does for one start of a unit, including automatic restarts."""
    stopping = []
    signal.signal(signal.SIGUSR1, lambda *_: stopping.append(True))
    state = {}
    write_unit(unit, NRestarts=-1)
    while True:
        command, environment, restart = unit_settings(unit)
        with open(FAKE / f"log-{unit}", "a") as output:
            process = subprocess.Popen(
                command, stdin=subprocess.DEVNULL, stdout=output, stderr=output, start_new_session=True,
                env={**os.environ, "PATH": f"{FAKE / 'bin'}:/usr/bin:/bin", **environment})
        write_unit(unit, ActiveState="active", SubState="running", ExecMainStatus=0, Result="success",
                   monitor=os.getpid(), main=process.pid, NRestarts=read_unit(unit)["NRestarts"] + 1)
        if stopping:
            process.terminate()
        code = process.wait()
        kill(os.killpg, process.pid, signal.SIGKILL)  # the rest of the control group
        if code in (0, -signal.SIGTERM):
            state = {"ActiveState": "inactive", "SubState": "dead", "ExecMainStatus": 0, "Result": "success"}
            break
        state = {"ActiveState": "failed", "SubState": "failed", "ExecMainStatus": abs(code), "Result": "exit-code"}
        if stopping or not restart:
            break
        write_unit(unit, ActiveState="activating", SubState="auto-restart", main=0)
        time.sleep(RESTART_SECONDS)
        if stopping:
            break
    write_unit(unit, main=0, monitor=0, **state)


def stop_unit(unit):
    state = read_unit(unit)
    if not alive(state["monitor"]):
        return
    kill(os.kill, state["monitor"], signal.SIGUSR1)
    time.sleep(0.05)
    signalled = set()
    while alive(state["monitor"]):
        main_pid = read_unit(unit)["main"]
        if main_pid and main_pid not in signalled:
            signalled.add(main_pid)  # once: a second SIGTERM would end the shutdown itself
            mixed = "KillMode=mixed" in (HOME / ".config/systemd/user" / unit).read_text()
            kill(os.kill if mixed else os.killpg, main_pid, signal.SIGTERM)
        time.sleep(0.05)


def start_unit(unit):
    if alive(read_unit(unit)["monitor"]):
        return
    write_unit(unit, ActiveState="activating", SubState="start", monitor=0)
    subprocess.Popen([FAKE / "bin/systemctl", "monitor", unit], stdin=subprocess.DEVNULL,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    while read_unit(unit)["SubState"] == "start":
        time.sleep(0.01)


def systemctl():
    if args[0] == "monitor":
        return monitor(args[1])
    assert args.pop(0) == "--user"
    command, unit = args[0], args[-1]
    log(*args)
    if command in ("restart", "stop"):
        kill_requested()
        stop_unit(unit)
    if command in ("restart", "start"):
        start_unit(unit)
    elif command == "enable":
        (FAKE / f"enabled-{unit}").touch()
    elif command == "disable":
        (FAKE / f"enabled-{unit}").unlink(missing_ok=True)
    elif command == "show":
        for key, value in read_unit(args[1]).items():
            if key in args:
                print(f"{key}={value}")
    elif command == "is-active":
        sys.exit(0 if read_unit(unit)["ActiveState"] == "active" else 3)


# ── Interruptions ──


def kill_requested():
    kill_at = FAKE / "kill-at"
    try:
        left, mode = kill_at.read_text().split()
    except (FileNotFoundError, ValueError):
        return
    if int(left) > 1:
        kill_at.write_text(f"{int(left) - 1} {mode}")
        return
    units = {path.name.removeprefix("unit-"): read_unit(path.name.removeprefix("unit-")) for path in FAKE.glob("unit-*")}
    own = next((unit for unit, state in units.items() if state["main"] == os.getsid(0)), None)
    if mode != "launcher" and own is None:
        return  # called by the test itself
    kill_at.unlink()
    log("killed before", mode, own, name, *args)
    if mode == "launcher":
        os.kill(int((FAKE / "launcher.pid").read_text()), signal.SIGKILL)
    elif mode == "unit":
        os.kill(units[own]["main"], signal.SIGKILL)
    else:
        for state in units.values():
            if state["monitor"]:
                kill(os.kill, state["monitor"], signal.SIGKILL)
        for unit, state in units.items():
            if unit != own and state["main"]:
                kill(os.killpg, state["main"], signal.SIGKILL)
        (FAKE / "rebooting").touch()
        os.killpg(units[own]["main"], signal.SIGKILL)
    sys.exit(1)


def file_tool():
    kill_requested()
    os.execv(f"/usr/bin/{name}", [name, *args])


{"apptainer": runtime, "singularity": runtime, "systemctl": systemctl}.get(name, file_tool)()
