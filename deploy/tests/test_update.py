"""deploy/update.sh with a real git repository, real SQLite files and a fake `docker`.

Run: cd server && uv run pytest ../deploy/tests/test_update.py
"""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import stat
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "update.sh"

# Images are git commits: `compose build` stores the HEAD of the checkout. Starting
# a container migrates the database to the number in that commit's file `schema`, or
# crash-loops if the database is newer. It leaves its writes in the -wal file, as a
# killed server does. Behavior is switched by files in $FAKE: build_fails,
# backup_fails, and up_fails / unhealthy / crashes / terminated (containing a commit).
FAKE_DOCKER = r'''
import json, os, signal, sqlite3, subprocess, sys
from pathlib import Path

fake = Path(os.environ["FAKE"])
state = json.loads((fake / "state.json").read_text())
args = sys.argv[1:]
with (fake / "calls").open("a") as calls:
    calls.write(" ".join(a if len(a) < 200 else "<code>" for a in args) + "\n")
checkout = Path(os.environ["CHECKOUT"])
volume = fake / "volume"
db = volume / "wh.sqlite"


def flag(name):
    path = fake / name
    return path.read_text() if path.exists() else None


def fail(text):
    sys.exit(f"fake docker: {text}")


def git(*command):
    return subprocess.check_output(["git", "-C", str(checkout), *command], text=True).strip()


def serve(commit):
    """What the server does to the database at its start."""
    schema = int(git("show", f"{commit}:schema"))
    pid = os.fork()
    if pid == 0:
        con = sqlite3.connect(db, isolation_level=None)
        con.execute("pragma journal_mode = wal")
        if con.execute("pragma user_version").fetchone()[0] > schema:
            os._exit(1)
        con.execute(f"pragma user_version = {schema}")
        con.execute("insert into writes values (?)", (commit,))
        os._exit(0)
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0


container = state["container"]
if args[:2] == ["compose", "ps"]:
    print(container["id"])
elif args[:2] == ["compose", "build"]:
    if flag("build_fails"):
        fail("build failed")
    if container["status"] != "running":
        fail("built while the service was down")
    state["images"]["orch:prod"] = git("rev-parse", "HEAD")
elif args[:2] == ["compose", "stop"]:
    container["status"] = "exited"
elif args[:2] == ["compose", "up"]:
    assert "--no-build" in args and "--no-deps" in args
    commit = state["images"]["orch:prod"]
    if flag("up_fails") == commit:
        fail("up failed")
    ok = serve(commit) and flag("crashes") != commit
    container.update(id=f"c{int(container['id'][1:]) + 1}", image=commit,
                     status="running" if ok else "restarting", restarts=0 if ok else 2)
    if flag("terminated") == commit:
        os.kill(os.getppid(), signal.SIGTERM)
elif args[:2] == ["compose", "logs"]:
    print("server log of", container["image"])
elif args[0] == "logs":
    print("[entrypoint] Tailnet ready: wh-orchestrator at 100.64.0.1", "\n" * 200000)
elif args[0] == "exec":
    if flag("unhealthy") == container["image"]:
        fail("not healthy")
elif args[0] == "info":
    print(fake)
elif args[0] == "inspect":
    template = args[2]
    if ".Mounts" in template:
        print("wh-data")
    elif ".State.Status" in template:
        print(container["status"], container["restarts"])
    elif ".Config.Image" in template:
        print("orch:prod")
    else:
        print(container["image"])
elif args[:2] == ["image", "tag"]:
    state["images"][args[3]] = state["images"].get(args[2], args[2])
elif args[:2] == ["image", "inspect"]:
    if args[2] not in state["images"]:
        fail("no such image")
elif args[:2] == ["image", "rm"]:
    if state["images"].pop(args[2], None) is None:
        fail("no such image")
elif args[0] == "run":
    code = args.index("-c")
    mounts = dict(reversed(args[i + 1].split(":")) for i, a in enumerate(args) if a == "-v")
    assert mounts["/var/lib/wh"] == "wh-data"
    if args[code + 2] in ("backup", "restore") and container["status"] != "exited":
        fail("the database is in use")
    if args[code + 2] == "backup" and flag("backup_fails"):
        fail("no backup")
    command = [a.replace("/var/lib/wh", str(volume), 1) if a.startswith("/var/lib/wh")
               else a.replace("/backup", mounts["/backup"], 1) if a.startswith("/backup") else a
               for a in args[code:]]
    sys.exit(subprocess.run([sys.executable, *command]).returncode)
elif args[:2] == ["compose", "config"]:
    if flag("bad_config"):
        fail("line 3: KEY=secret-value")
else:
    fail(f"unexpected command {args}")
(fake / "state.json").write_text(json.dumps(state))
'''


class Box:
    def __init__(self, tmp: Path) -> None:
        self.project = tmp / "project"
        self.checkout = self.project / "worker-harness-forreal"
        self.backups = self.project / "update-backups"
        self.fake = tmp / "fake"
        self.origin = tmp / "origin"
        self.db = self.fake / "volume" / "wh.sqlite"
        self.db.parent.mkdir(parents=True)
        self.bin = tmp / "bin"
        self.bin.mkdir()
        self.executable("docker", f"#!{sys.executable}\n{FAKE_DOCKER}")
        self.executable("sleep", "#!/bin/bash\nexec /usr/bin/sleep 0.02\n")
        self.env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(tmp),
            "FAKE": str(self.fake),
            "CHECKOUT": str(self.checkout),
            "WH_UPDATE_HEALTH_TIMEOUT": "2",
            "GIT_CONFIG_NOSYSTEM": "1",
            **{f"GIT_{who}_{key}": "t@example" for who in ("AUTHOR", "COMMITTER") for key in ("NAME", "EMAIL")},
        }

        self.project.mkdir()
        self.git(tmp, "init", "-q", "-b", "main", str(self.origin))
        self.old = self.commit(schema=5)
        self.git(tmp, "clone", "-q", str(self.origin), str(self.checkout))
        self.git(self.checkout, "checkout", "-q", "--detach", self.old)
        # The first deployed version has no update.sh, the next ones have it.
        (self.origin / "deploy").mkdir()
        (self.origin / "deploy" / "update.sh").write_text(SCRIPT.read_text())
        self.new = self.commit(schema=7)

        with sqlite3.connect(self.db) as con:
            con.execute("create table writes (version text)")
            con.execute("insert into writes values ('first')")
            con.execute("pragma user_version = 5")
        self.save_state({
            "images": {"orch:prod": self.old},
            "container": {"id": "c1", "image": self.old, "status": "running", "restarts": 0},
        })

    def executable(self, name: str, content: str) -> None:
        path = self.bin / name
        path.write_text(content)
        path.chmod(0o755)

    def git(self, cwd: Path, *args: str) -> str:
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True, env=self.env).strip()

    def commit(self, schema: int) -> str:
        (self.origin / "schema").write_text(str(schema))
        self.git(self.origin, "add", "-A")
        self.git(self.origin, "commit", "-q", "--allow-empty", "-m", f"schema {schema}")
        return self.git(self.origin, "rev-parse", "HEAD")

    @property
    def state(self) -> dict:
        return json.loads((self.fake / "state.json").read_text())

    def save_state(self, state: dict) -> None:
        (self.fake / "state.json").write_text(json.dumps(state))

    def flag(self, name: str, content: str = "1") -> None:
        (self.fake / name).write_text(content)

    def run(self, *args: str, script: Path = SCRIPT) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(script), *args, "--project", str(self.project)],
            capture_output=True, text=True, env=self.env, timeout=60,
        )

    def running(self) -> tuple[str, str]:
        container = self.state["container"]
        return container["image"], container["status"]

    def head(self) -> str:
        return self.git(self.checkout, "rev-parse", "HEAD")

    def read_db(self, path: Path | None = None) -> tuple[int, list[str]]:
        con = sqlite3.connect(path or self.db)
        try:
            version = con.execute("pragma user_version").fetchone()[0]
            return version, [row[0] for row in con.execute("select version from writes")]
        finally:
            con.close()

    def saved(self) -> list[Path]:
        return sorted(self.backups.glob("*.sqlite"))

    def calls(self) -> list[str]:
        path = self.fake / "calls"
        return path.read_text().splitlines() if path.exists() else []

    def assert_old_version(self) -> None:
        assert self.running() == (self.old, "running")
        assert self.head() == self.old
        assert self.state["images"]["orch:prod"] == self.old
        assert not (self.backups / "pending").exists()


@pytest.fixture
def box(tmp_path):
    return Box(tmp_path)


def test_update_builds_first_and_saves_the_last_write(box):
    # The old server's last write is only in the -wal file.
    pid = os.fork()
    if pid == 0:
        con = sqlite3.connect(box.db, isolation_level=None)
        con.execute("pragma journal_mode = wal")
        con.execute("insert into writes values ('last')")
        os._exit(0)
    os.waitpid(pid, 0)
    assert Path(f"{box.db}-wal").stat().st_size > 0

    result = box.run(box.new)

    assert result.returncode == 0, result.stderr
    assert box.running() == (box.new, "running")
    assert box.head() == box.new
    assert box.read_db() == (7, ["first", "last", box.new])
    [backup] = box.saved()
    assert box.old[:12] in backup.name
    assert box.read_db(backup) == (5, ["first", "last"])
    assert stat.S_IMODE(backup.stat().st_mode) == 0o600
    steps = [c.split()[1] if c.startswith("compose") else "backup" for c in box.calls()
             if c.startswith(("compose build", "compose stop", "compose up")) or " backup " in c]
    assert steps == ["build", "stop", "backup", "up"]


def test_runs_from_stdin_before_the_commit_is_checked_out(box):
    command = f"git fetch -q origin && git show {box.new}:deploy/update.sh | bash -s -- {box.new} --project ../"
    result = subprocess.run(["bash", "-c", command], cwd=box.checkout, env=box.env,
                            capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert box.running() == (box.new, "running")


def test_script_in_the_checkout_survives_its_own_replacement(box):
    assert box.run(box.new).returncode == 0
    (box.origin / "deploy" / "update.sh").write_text("exit 9\n" * 2000)
    newer = box.commit(schema=7)
    result = box.run(newer, script=box.checkout / "deploy" / "update.sh")
    assert result.returncode == 0, result.stderr
    assert box.running() == (newer, "running")
    # Only the image of the version before is kept.
    assert sorted(box.state["images"]) == ["orch:prod", f"wh-orch-rollback:{box.new}"]
    assert box.run("--rollback", "--yes").returncode == 0
    assert box.running() == (box.new, "running")


def test_build_failure_leaves_the_running_service_alone(box):
    box.flag("build_fails")
    result = box.run(box.new)
    assert result.returncode == 1
    assert "build failed" in result.stderr
    box.assert_old_version()
    assert box.state["container"]["id"] == "c1"
    assert not box.saved()


@pytest.mark.parametrize("fault", ["crashes", "unhealthy", "up_fails", "terminated"])
def test_failed_start_restores_commit_image_and_database(box, fault):
    box.flag(fault, box.new)
    result = box.run(box.new)
    assert result.returncode == 1, result.stderr
    assert "Restored" in result.stderr
    box.assert_old_version()
    # The migrated database and its -wal are gone.
    assert box.read_db() == (5, ["first", box.old])
    assert len(box.saved()) == 1
    [log] = box.backups.glob("update-*.log")
    assert "server log of" in log.read_text()
    # The next attempt is not blocked.
    (box.fake / fault).unlink()
    assert box.run(box.new).returncode == 0


def test_failed_backup_starts_the_old_version_again(box):
    box.flag("backup_fails")
    result = box.run(box.new)
    assert result.returncode == 1
    assert "backup failed" in result.stderr
    box.assert_old_version()
    assert box.read_db() == (5, ["first", box.old])


def test_failed_restore_is_reported_and_finished_by_rollback(box):
    box.flag("crashes", box.new)
    box.flag("up_fails", box.old)
    result = box.run(box.new)
    assert result.returncode == 2
    assert "ATTENTION" in result.stderr and "--rollback --yes" in result.stderr

    (box.fake / "up_fails").unlink()
    refused = box.run(box.new)
    assert refused.returncode == 1 and "did not finish" in refused.stderr

    result = box.run("--rollback", "--yes")
    assert result.returncode == 0, result.stderr
    box.assert_old_version()
    assert box.read_db() == (5, ["first", box.old])


def test_manual_rollback(box):
    assert box.run(box.new).returncode == 0
    before = box.state

    result = box.run("--rollback")
    assert result.returncode == 1
    assert "is lost" in result.stderr and "--yes" in result.stderr
    assert box.state == before

    result = box.run("--rollback", "--yes")
    assert result.returncode == 0, result.stderr
    box.assert_old_version()
    assert box.read_db() == (5, ["first", box.old])
    # The newer data was saved before it was replaced.
    assert (7, ["first", box.new]) in [box.read_db(path) for path in box.saved()]

    result = box.run("--rollback", "--yes")
    assert result.returncode == 1 and "no update to roll back" in result.stderr


def test_rollback_refuses_after_a_deployment_by_hand(box):
    assert box.run(box.new).returncode == 0
    newer = box.commit(schema=8)
    box.git(box.checkout, "fetch", "-q", "origin")
    box.git(box.checkout, "checkout", "-q", "--detach", newer)
    result = box.run("--rollback", "--yes")
    assert result.returncode == 1 and "Not rolling back" in result.stderr
    assert box.running() == (box.new, "running")


def test_refusals_change_nothing(box):
    def refused(message: str, *args: str) -> None:
        result = box.run(*(args or (box.new,)))
        assert result.returncode == 1, result.stderr
        assert message in result.stderr
        box.assert_old_version()
        assert not [c for c in box.calls() if c.startswith(("compose build", "compose stop"))]

    refused("Unknown commit", "0123456789abcdef0123456789abcdef01234567")
    refused("already checked out", box.old)

    box.git(box.origin, "checkout", "-q", "--orphan", "other")
    refused("not a descendant", box.commit(schema=5))

    (box.checkout / "untracked").write_text("allowed")
    (box.checkout / "schema").write_text("6")
    refused("Tracked files")
    box.git(box.checkout, "checkout", "-q", "schema")

    box.flag("bad_config")
    refused("compose configuration")
    assert "secret-value" not in box.run(box.new).stderr
    (box.fake / "bad_config").unlink()

    with (box.backups / "lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        refused("Another update is running")

    for full in (box.fake, box.backups):
        box.executable("df", "#!/bin/bash\nfree=99999999\n"
                             f'[ "$2" != "{full}" ] || free=2000\n'
                             'echo header; echo "disk 1 1 $free 1% /"\n')
        refused(f"Not enough disk space in {full}")
    (box.bin / "df").unlink()
