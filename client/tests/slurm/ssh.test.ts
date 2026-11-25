import { expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { shellQuote, sshArgs } from "../../src/slurm/ssh.ts";

test("SSH is non-interactive, strict on host keys and bounded in connect time", () => {
  const args = sshArgs({ ssh_host: "ibex-login" }, "echo hi");
  expect(args).toEqual(["-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=10", "--", "ibex-login", "bash -c 'echo hi'"]);
});

test("a managed config file is passed with -F before the options", () => {
  const args = sshArgs({ ssh_host: "user@ibex", ssh_config_file: "/home/u/.config/worker-harness/ssh/ibex/config" }, "true");
  expect(args.slice(0, 2)).toEqual(["-F", "/home/u/.config/worker-harness/ssh/ibex/config"]);
  expect(args.indexOf("--")).toBe(args.length - 3);
});

for (const ssh_host of ["-oProxyCommand=touch /tmp/x", "ibex login", "ibex;id", "$(id)", "ibex:22", ""]) {
  test(`destination cannot become an option or shell: ${JSON.stringify(ssh_host)}`, () => {
    expect(() => sshArgs({ ssh_host }, "true")).toThrow("INVALID_SSH_ALIAS");
  });
}

for (const ssh_config_file of ["relative", "/a/../b", "/", "/a\nb"]) {
  test(`config file must be a safe absolute path: ${JSON.stringify(ssh_config_file)}`, () => {
    expect(() => sshArgs({ ssh_host: "ibex", ssh_config_file }, "true")).toThrow("INVALID_SSH_CONFIG_FILE");
  });
}

test("the remote command line reproduces the script exactly when run by the login shell", () => {
  const script = `printf '%s|' "it's" '$HOME' "\\\`id\\\`"`;
  const remote = sshArgs({ ssh_host: "ibex" }, script).at(-1)!;
  // sshd hands the joined command to the user's shell as `sh -c <command>`.
  const viaSsh = spawnSync("/bin/sh", ["-c", remote], { encoding: "utf8" }).stdout;
  const direct = spawnSync("/bin/bash", ["-c", script], { encoding: "utf8" }).stdout;
  expect(viaSsh).toBe(direct);
  expect(viaSsh).toBe("it's|$HOME|`id`|");
  expect(() => shellQuote("a\0b")).toThrow("INVALID_SHELL_VALUE");
});
