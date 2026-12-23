from __future__ import annotations

import hashlib
import io
import json
import re
import socket
import subprocess
import tarfile

import conftest
from conftest import SHA, TEMPLATE, TOKEN, render

OLD_PLUGIN = json.dumps({"npm": [{"name": "pi-worker-harness", "version": "0.3.0"}], "marketplace": []})
NO_OLD_PLUGIN = json.dumps({"npm": [{"name": "worker-harness", "version": "1.0.0"}], "marketplace": []})
SHORT_HOST = re.sub(r"[^A-Za-z0-9-]", "-", socket.gethostname().split(".")[0])


def summary(result) -> str:
    assert "[wh-setup] Summary" in result.stderr, result.stderr
    return result.stderr.split("[wh-setup] Summary", 1)[1]


def mode(path) -> int:
    return path.stat().st_mode & 0o777


def test_template_has_exactly_one_of_each_placeholder():
    text = TEMPLATE.read_text()
    assert text.count("{{PUBLIC_URL}}") == 1
    assert text.count("{{TOKEN}}") == 1
    assert text.rstrip().splitlines()[-1] == 'main "$@"'


def test_rendered_script_is_valid_bash(tmp_path):
    script = tmp_path / "setup.sh"
    script.write_text(render("https://wh.example"))
    subprocess.run(["bash", "-n", str(script)], check=True)


def test_fresh_machine_with_both_clients(host):
    host.add("omp", "claude", "bun", "git")
    result = host.run(FAKE_OMP_PLUGINS=NO_OLD_PLUGIN)
    assert result.returncode == 0, result.stderr

    ((path, body),) = host.server.requests
    assert path == f"/api/v1/setup/{TOKEN}/redeem"
    assert body == {"hostname": socket.gethostname()}

    key = host.key_file
    assert key.read_text() == "whk_secretkey1\n"
    assert mode(key) == 0o600
    assert mode(host.secrets) == 0o700
    assert mode(host.config) == 0o700
    assert not (host.secrets / "worker-harness.api-key.new").exists()
    assert "whk_secretkey1" not in result.stderr + result.stdout
    config = host.config / "config.json"
    assert json.loads(config.read_text()) == {"orchestrator_url": "https://orch.example:12888"}
    assert mode(config) == 0o600

    assert host.calls("omp") == [["plugin", "install", "github:xeTaiz/worker-harness"], ["plugin", "list", "--json"]]

    assert host.calls("git")[0] == ["clone", "--quiet", "--depth", "1", "https://github.com/xeTaiz/worker-harness",
                                    host.calls("git")[0][-1]]
    assert (host.client / "node_modules" / ".installed").exists()
    assert (host.client / "src" / "mcp" / "main.ts").exists()
    assert (host.client / ".wh-revision").read_text().strip() == SHA
    assert not host.client.with_name("client.new").exists()
    install, build, configure = host.calls("bun")
    assert install == ["install", "--production"]
    assert build[:4] == ["build", "src/cli/main.ts", "--target=bun", "--outfile"]
    # Started through the first line of the installed file, which needs no PATH.
    assert configure == ["--no-env-file", "--config=/dev/null", str(host.wh), "install-ssh-config"]
    assert host.wh.read_text().splitlines()[:2] == [
        f"#!/usr/bin/env -S '{host.fake_bin / 'bun'}' --no-env-file --config=/dev/null", 'console.log("wh")']
    assert mode(host.wh) == 0o755
    assert not host.wh.with_name(".wh.new").exists()
    assert host.calls("bun-cwd") == [[str(host.client.with_name("client.new"))]]

    bun = str(host.fake_bin / "bun")
    assert host.calls("claude") == [
        ["mcp", "remove", "-s", "user", "worker-harness"],
        ["mcp", "add", "-s", "user", "worker-harness", "--", bun, "--no-env-file", "--config=/dev/null",
         str(host.client / "src" / "mcp" / "main.ts"),
         "--client-key", f"claude-{SHORT_HOST}"],
    ]
    text = summary(result)
    assert "OMP:         extension installed" in text
    assert "Claude Code: MCP server worker-harness registered" in text
    assert "worker:      not requested" in text
    assert "wh_read / wh_dispatch" in text and "claude mcp list" in text
    assert f"wh command:  installed ({host.wh}); add {host.wh.parent} to PATH" in text


def test_script_is_not_consumed_via_stdin(host):
    """Children that read stdin would eat the rest of a `curl | bash` script."""
    reader = "#!/bin/bash\ncat >/dev/null\n"
    for name in ("omp", "claude", "bun", "git"):
        host.add(name)
        script = host.fake_bin / name
        script.write_text(reader + script.read_text().split("\n", 1)[1])
    result = host.run(FAKE_OMP_PLUGINS=NO_OLD_PLUGIN)
    assert result.returncode == 0, result.stderr
    text = summary(result)
    assert "claude mcp list" in text
    assert "registered" in text


def test_only_omp_also_gets_the_wh_command(host):
    host.add("omp", "git", "bun")
    result = host.run(FAKE_OMP_PLUGINS=NO_OLD_PLUGIN)
    assert result.returncode == 0, result.stderr
    assert host.calls("omp")[0] == ["plugin", "install", "github:xeTaiz/worker-harness"]
    assert host.wh.exists()
    assert "Claude Code: not found" in summary(result)


def backups(host) -> list:
    return sorted(host.wh.parent.glob("wh.bak-*"))


def test_another_wh_program_is_kept_as_a_backup(host):
    host.add("git", "bun")
    host.wh.parent.mkdir(parents=True)
    host.wh.write_text("other program\n")
    result = host.run()
    assert result.returncode == 0, result.stderr
    (backup,) = backups(host)
    assert backup.read_text() == "other program\n"
    assert f"the previous wh is now {backup}" in summary(result)
    # The next run finds our own bundle.
    again = host.run()
    assert again.returncode == 0, again.stderr
    assert backups(host) == [backup]
    assert "previous wh" not in summary(again)


def test_old_wh_symlink_is_moved_not_followed(host):
    host.add("git", "bun")
    old = host.home / "old-tool"
    old.write_text("old")
    host.wh.parent.mkdir(parents=True)
    host.wh.symlink_to(old)
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert not host.wh.is_symlink() and 'console.log("wh")' in host.wh.read_text()
    (backup,) = backups(host)
    assert backup.is_symlink() and backup.resolve() == old
    assert old.read_text() == "old"


def test_dangling_wh_symlink_is_moved(host):
    host.add("git", "bun")
    host.wh.parent.mkdir(parents=True)
    host.wh.symlink_to(host.home / "gone")
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert not host.wh.is_symlink() and backups(host)[0].is_symlink()


def test_failed_wh_build_keeps_the_old_command(host):
    host.add("git", "bun")
    host.wh.parent.mkdir(parents=True)
    host.wh.write_text("old")
    result = host.run(FAKE_BUN_BUILD_STATUS="1")
    assert result.returncode == 0, result.stderr
    assert host.wh.read_text() == "old"
    assert sorted(p.name for p in host.wh.parent.iterdir()) == ["wh"]
    assert "wh command:  FAILED (bun build)" in summary(result)


def tailcat_archive(host) -> str:
    """Serves an archive and returns its checksum."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for name in ("LICENSE", "tailcat"):
            info = tarfile.TarInfo(name)
            info.size = 4
            archive.addfile(info, io.BytesIO(b"fake"))
    host.server.files["/tailcat.tar.gz"] = buffer.getvalue()
    return hashlib.sha256(buffer.getvalue()).hexdigest()


def test_missing_tailcat_is_installed(host, monkeypatch):
    host.add("git", "bun")
    (host.fake_bin / "tailcat").unlink()
    checksum = tailcat_archive(host)
    template = TEMPLATE.read_text()
    monkeypatch.setattr(conftest, "render", lambda url, token: re.sub(r"(?m)^TAILCAT_SHA256=.*$", f"TAILCAT_SHA256='{checksum}'", template)
                        .replace("{{PUBLIC_URL}}", url).replace("{{TOKEN}}", token))
    result = host.run(WH_SETUP_TAILCAT=f"{host.server.url}/tailcat.tar.gz")
    assert result.returncode == 0, result.stderr
    installed = host.wh.with_name("tailcat")
    assert installed.read_text() == "fake" and mode(installed) == 0o755
    assert "tailcat MISSING" not in summary(result)


def test_tailcat_with_a_wrong_checksum_is_not_installed(host):
    host.add("git", "bun")
    (host.fake_bin / "tailcat").unlink()
    tailcat_archive(host)
    result = host.run(WH_SETUP_TAILCAT=f"{host.server.url}/tailcat.tar.gz")
    assert result.returncode == 0, result.stderr
    assert not host.wh.with_name("tailcat").exists()
    assert "wrong checksum" in result.stderr
    assert "tailcat MISSING" in summary(result)


def test_only_claude(host):
    host.add("claude", "bun", "git")
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert host.calls("claude")[-1][:2] == ["mcp", "add"]
    assert (host.client / "node_modules" / ".installed").exists()
    assert "OMP:         not found" in summary(result)


def test_neither_client_writes_key_and_config(host):
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert host.key_file.read_text() == "whk_secretkey1\n"
    assert json.loads((host.config / "config.json").read_text())["orchestrator_url"] == "https://orch.example:12888"
    assert "neither OMP (omp) nor Claude Code (claude) was found" in result.stderr
    assert "No client found" in summary(result)


def test_agent_secrets_dir_override(host):
    custom = host.tmp / "custom-secrets"
    result = host.run(AGENT_SECRETS_DIR=str(custom))
    assert result.returncode == 0, result.stderr
    key = custom / "worker-harness.api-key"
    assert key.read_text() == "whk_secretkey1\n"
    assert mode(custom) == 0o700
    assert mode(key) == 0o600
    assert not host.key_file.exists()

def test_redeem_404_fails_and_writes_nothing(host):
    host.add("omp", "claude", "bun", "git")
    host.server.respond(404)
    host.server.payload = {"detail": {"code": "setup_token_invalid", "message": "unknown or used token"}}
    result = host.run()
    assert result.returncode != 0
    assert "HTTP 404" in result.stderr and "setup_token_invalid" in result.stderr
    assert not (host.home / ".config").exists()
    assert host.calls("omp") == [] and host.calls("claude") == [] and host.calls("git") == []


def test_invalid_api_key_in_response_is_fatal(host):
    host.server.respond(api_key="sk_wrong")
    result = host.run()
    assert result.returncode != 0
    assert not host.key_file.exists()


def write_existing_key(host, key: str = "whk_oldkey\n"):
    host.secrets.mkdir(parents=True)
    host.key_file.write_text(key)


def test_existing_different_key_interactive_keep(host):
    host.add("bun", "git")
    write_existing_key(host)
    result = host.run(answers="n\n")
    assert result.returncode == 0, result.stderr
    assert "Replace the existing API key" in result.stderr
    assert host.key_file.read_text() == "whk_oldkey\n"
    new = host.secrets / "worker-harness.api-key.new"
    assert new.read_text() == "whk_secretkey1\n"
    assert mode(new) == 0o600
    assert "worker-harness.api-key.new" in summary(result)


def test_existing_different_key_interactive_replace(host):
    host.add("bun", "git")
    write_existing_key(host)
    result = host.run(answers="y\n")
    assert result.returncode == 0, result.stderr
    assert host.key_file.read_text() == "whk_secretkey1\n"
    assert mode(host.key_file) == 0o600
    assert not (host.secrets / "worker-harness.api-key.new").exists()
    assert "revoke" in result.stderr


def test_existing_different_key_without_terminal_keeps_it(host):
    write_existing_key(host)
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert host.key_file.read_text() == "whk_oldkey\n"
    assert (host.secrets / "worker-harness.api-key.new").read_text() == "whk_secretkey1\n"
    assert "no terminal" in result.stderr and "WARNING" in result.stderr


def test_identical_key_is_kept_without_new_file(host):
    write_existing_key(host, "whk_secretkey1\n")
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert host.key_file.read_text() == "whk_secretkey1\n"
    assert not (host.secrets / "worker-harness.api-key.new").exists()
    assert "Replace" not in result.stderr


def test_config_merge_keeps_other_keys(host):
    host.config.mkdir(parents=True)
    (host.config / "config.json").write_text(json.dumps({"orchestrator_url": "http://old", "default_group": "g1"}))
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert json.loads((host.config / "config.json").read_text()) == {
        "orchestrator_url": "https://orch.example:12888", "default_group": "g1"}


def test_invalid_config_is_backed_up(host):
    host.config.mkdir(parents=True)
    (host.config / "config.json").write_text("{broken")
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert (host.config / "config.json.bak").read_text() == "{broken"
    assert json.loads((host.config / "config.json").read_text()) == {"orchestrator_url": "https://orch.example:12888"}


def test_rerun_is_idempotent(host):
    host.add("omp", "claude", "bun", "git")
    first = host.run(FAKE_OMP_PLUGINS=NO_OLD_PLUGIN)
    assert first.returncode == 0, first.stderr
    files_before = sorted(p.relative_to(host.home) for p in host.home.rglob("*"))
    second = host.run(token="stp_SECOND", FAKE_OMP_PLUGINS=NO_OLD_PLUGIN)
    assert second.returncode == 0, second.stderr
    assert [path for path, _ in host.server.requests] == [
        f"/api/v1/setup/{TOKEN}/redeem", "/api/v1/setup/stp_SECOND/redeem"]
    assert sorted(p.relative_to(host.home) for p in host.home.rglob("*")) == files_before
    assert not (host.secrets / "worker-harness.api-key.new").exists()
    installs = [c for c in host.calls("omp") if c[:2] == ["plugin", "install"]]
    assert len(installs) == 2
    assert [c[:2] for c in host.calls("claude")] == [["mcp", "remove"], ["mcp", "add"]] * 2
    assert sorted(p.name for p in host.client.parent.iterdir()) == ["client"]


def test_old_plugin_removed_after_successful_install(host):
    host.add("omp")
    result = host.run(FAKE_OMP_PLUGINS=OLD_PLUGIN)
    assert result.returncode == 0, result.stderr
    assert host.calls("omp") == [
        ["plugin", "install", "github:xeTaiz/worker-harness"],
        ["plugin", "list", "--json"],
        ["plugin", "uninstall", "pi-worker-harness"],
    ]
    assert "old pi-worker-harness removed" in summary(result)


def test_old_plugin_kept_when_install_fails(host):
    host.add("omp")
    result = host.run(FAKE_OMP_PLUGINS=OLD_PLUGIN, FAKE_OMP_INSTALL_STATUS="1")
    assert result.returncode == 0, result.stderr
    assert host.calls("omp") == [["plugin", "install", "github:xeTaiz/worker-harness"]]
    assert "OMP:         FAILED" in summary(result)
    assert host.key_file.exists()


def test_no_uninstall_when_old_plugin_absent(host):
    host.add("omp")
    result = host.run(FAKE_OMP_PLUGINS=NO_OLD_PLUGIN)
    assert result.returncode == 0, result.stderr
    assert ["plugin", "uninstall", "pi-worker-harness"] not in host.calls("omp")


def test_worker_command_is_run(host):
    host.server.respond(worker=True)
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert (host.home / "worker-installed").read_text() == "wtok_1\n"
    assert "worker:      installed" in summary(result)


def test_worker_not_run_when_null(host):
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert not (host.home / "worker-installed").exists()
    assert "worker:      not requested" in summary(result)


def test_invalid_worker_command_is_skipped(host):
    host.server.respond(worker_install_command=f"curl -fsSL {host.server.url}/install/wtok_1 | bash; touch $HOME/pwned")
    result = host.run()
    assert result.returncode == 0, result.stderr
    assert not (host.home / "worker-installed").exists()
    assert not (host.home / "pwned").exists()
    assert "skipped" in summary(result)


def test_worker_failure_is_a_warning(host):
    host.server.respond(worker=True)
    result = host.run(FAKE_WORKER_STATUS="3")
    assert result.returncode == 0, result.stderr
    text = summary(result)
    assert "worker:      FAILED" in text and "Get started" in text


def test_claude_without_bun_and_terminal_is_skipped(host):
    host.add("omp", "claude", "git")
    result = host.run(FAKE_OMP_PLUGINS=NO_OLD_PLUGIN)
    assert result.returncode == 0, result.stderr
    assert host.calls("claude") == [] and host.calls("git") == []
    assert host.calls("omp")[0][:2] == ["plugin", "install"]
    assert host.key_file.exists()
    assert "Claude Code: skipped (bun not found and no terminal" in summary(result)


def test_claude_without_bun_declined(host):
    host.add("claude", "git")
    result = host.run(answers="n\n")
    assert result.returncode == 0, result.stderr
    assert "Install bun with the official installer (https://bun.sh/install)? [y/N]" in result.stderr
    assert host.calls("claude") == []
    assert "Claude Code: skipped" in summary(result)


def test_claude_without_bun_installs_it(host):
    host.add("claude", "git")
    result = host.run(answers="y\n", WH_SETUP_BUN_INSTALLER=f"{host.server.url}/bun-install")
    assert result.returncode == 0, result.stderr
    bun = host.home / ".bun" / "bin" / "bun"
    assert bun.exists()
    assert host.calls("claude")[-1][6] == str(bun)
    assert "registered" in summary(result)


def test_client_from_tarball_without_git(host):
    host.add("claude", "bun")
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for name, content in (("client/package.json", b"{}"), ("client/src/mcp/main.ts", b"// mcp\n"),
                              ("client/src/cli/main.ts", b"// wh\n")):
            info = tarfile.TarInfo(f"worker-harness-main/{name}")
            info.size = len(content)
            archive.addfile(info, io.BytesIO(content))
    host.server.files["/repo.tar.gz"] = buffer.getvalue()
    result = host.run(WH_SETUP_TARBALL=f"{host.server.url}/repo.tar.gz")
    assert result.returncode == 0, result.stderr
    assert (host.client / "src" / "mcp" / "main.ts").read_text() == "// mcp\n"
    assert (host.client / "node_modules" / ".installed").exists()
    assert not (host.client / ".wh-revision").exists()
    assert "registered" in summary(result)


def test_client_install_failure_keeps_old_copy_and_skips_registration(host):
    host.add("claude", "bun", "git")
    host.client.mkdir(parents=True)
    (host.client / "old").write_text("old")
    result = host.run(FAKE_BUN_INSTALL_STATUS="1")
    assert result.returncode == 0, result.stderr
    assert (host.client / "old").read_text() == "old"
    assert not host.client.with_name("client.new").exists()
    assert host.calls("claude") == []
    assert "Claude Code: FAILED" in summary(result)
