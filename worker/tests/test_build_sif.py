"""build-sif.sh passes the git revision into the image."""

from __future__ import annotations

import shutil
import subprocess

from wh_test_helpers import RECORD_ARGV, WORKER_DIR, hermetic_env, read_calls, write_executable


def test_revision_is_built_into_the_image(tmp_path, fake_bin):
    write_executable(fake_bin / "docker", "#!/bin/bash\n" + RECORD_ARGV)
    write_executable(fake_bin / "apptainer", "#!/bin/bash\n[ \"$1\" != inspect ] || echo 'exec /usr/local/bin/wh-entrypoint'\n")
    repo = tmp_path / "repo"
    (repo / "worker/image").mkdir(parents=True)
    script = repo / "worker/image/build-sif.sh"
    shutil.copy(WORKER_DIR / "image/build-sif.sh", script)
    env = hermetic_env(tmp_path, fake_bin)

    def git(*args: str) -> str:
        command = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com", *args]
        return subprocess.run(command, env=env, check=True, capture_output=True, text=True).stdout.strip()

    def built_revision() -> str:
        subprocess.run(["bash", str(script)], env=env, check=True, capture_output=True)
        build = [call for call in read_calls(tmp_path / "calls.jsonl") if call[:2] == ["docker", "build"]][-1]
        return build[build.index("--build-arg") + 1]

    git("init")
    git("add", ".")
    git("commit", "-m", "x")
    git("tag", "-a", "v1", "-m", "x")  # a tag must not replace the revision
    head = git("rev-parse", "HEAD")
    (repo / "untracked").write_text("x")
    assert built_revision() == f"WH_REVISION={head}"
    script.write_text(script.read_text() + "# changed\n")
    assert built_revision() == f"WH_REVISION={head}-dirty"
