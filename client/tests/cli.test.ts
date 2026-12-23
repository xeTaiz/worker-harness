/** Runs the bundled `wh` outside the repository, with a temporary home, a fake tailcat and a fake API. */
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, readlinkSync, realpathSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { userInfo } from "node:os";
import { join } from "node:path";
import { acquireKey } from "../src/tailcat.ts";
import { resolveSshWorker } from "../src/ssh.ts";
import { worker } from "./fixtures.ts";
import { startFakeApi, TEST_KEY, type FakeApi, type RouteHandler } from "./fake-api.ts";

const FAKE_TAILCAT = `#!/bin/sh
key=
for a in "$@"; do case "$a" in --key=*) key="\${a#--key=}" ;; esac; done
case "$key" in */*) file="$key" ;; *) file="$XDG_CONFIG_HOME/tailcat/keys/$key.private.json" ;; esac
case " $* " in
  *" genkey "*)
    pub="nodekey:$(od -An -N32 -tx1 /dev/urandom | tr -d ' \\n')"
    echo "$pub" >"$file"
    echo "$pub" ;;
  *" printpub "*) cat "$file" ;;
  *)
    echo "$$ $*" >>"$FAKE_LOG"
    echo "noise on stderr" >&2
    [ -z "$FAKE_FAIL" ] || { echo "no route to relay" >&2; exit 1; }
    [ -z "$FAKE_SSHD" ] || exec "$FAKE_SSHD" -i -f "$FAKE_SSHD_CONFIG"
    exec cat ;;
esac
`;

let build: string;
let wh: string;
beforeAll(async () => {
  build = mkdtempSync("/tmp/wh-bin-");
  wh = join(build, "wh");
  const result = Bun.spawnSync([process.execPath, "build", "src/cli/main.ts", "--target=bun", "--outfile", wh], { cwd: join(import.meta.dir, "..") });
  expect(result.exitCode).toBe(0);
  chmodSync(wh, 0o755);
});
afterAll(() => rmSync(build, { recursive: true, force: true }));

let root: string;
let home: string;
let bin: string;
let env: Record<string, string>;
let fake: FakeApi | undefined;
let children: Bun.Subprocess[];

beforeEach(() => {
  // Short, so that the control socket fits.
  root = mkdtempSync("/tmp/wh-");
  home = join(root, "h");
  bin = join(root, "bin");
  for (const dir of [home, bin, join(root, "run")]) mkdirSync(dir);
  children = [];
  executable("tailcat", FAKE_TAILCAT);
  env = {
    HOME: home,
    PATH: `${bin}:${join(process.execPath, "..")}:${process.env.PATH}`,
    XDG_RUNTIME_DIR: join(root, "run"),
    WH_API_KEY: TEST_KEY,
    FAKE_LOG: join(root, "log"),
  };
});
afterEach(async () => {
  for (const child of children) child.kill();
  await Promise.all(children.map((child) => child.exited));
  fake?.stop();
  fake = undefined;
  rmSync(root, { recursive: true, force: true });
});

function executable(name: string, content: string): void {
  writeFileSync(join(bin, name), content, { mode: 0o755 });
}

function serve(
  ssh: RouteHandler = () => Response.json({ address: "tc-addr", derpmap_url: "https://wh.test/derpmap.json" }),
  workers: RouteHandler = () => Response.json([worker({ name: "KW60995.kaust.edu.sa" }), worker({ id: "w-2", name: "wh-own", hostname: "wh-shared-2" })]),
): FakeApi {
  fake = startFakeApi({
    "GET /workers": workers,
    "POST /workers/w-1/ssh": ssh,
  });
  env.WH_ORCHESTRATOR_URL = fake.baseUrl;
  return fake;
}

function start(...args: string[]) {
  // Its own process group, like a command started by a shell or by `timeout`.
  const child = Bun.spawn([wh, ...args], { cwd: root, env, stdin: "pipe", stdout: "pipe", stderr: "pipe", detached: true });
  children.push(child);
  return child;
}

async function run(...args: string[]): Promise<{ code: number; stdout: string; stderr: string }> {
  const child = start(...args);
  child.stdin.end();
  const [stdout, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
  return { code, stdout, stderr };
}

/** Lines `<pid> <args>` of the tailcat processes that connected so far. */
function tailcats(): string[] {
  return existsSync(env.FAKE_LOG) ? readFileSync(env.FAKE_LOG, "utf8").trim().split("\n") : [];
}

async function until(condition: () => boolean): Promise<void> {
  const deadline = Date.now() + 4000;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("condition not reached");
    // Real time: the condition is the state of other processes, which send no signal to the test.
    await Bun.sleep(10);
  }
}

test("a .env and a bunfig.toml in the current directory change nothing", async () => {
  const api = serve(() => Response.json({ detail: { code: "WORKER_OFFLINE", message: "offline" } }, { status: 409 }));
  const other = startFakeApi({});
  try {
    // From the config file, because a .env never overrides an existing variable.
    mkdirSync(join(home, ".config/worker-harness"), { recursive: true });
    writeFileSync(join(home, ".config/worker-harness/config.json"), JSON.stringify({ orchestrator_url: api.baseUrl }));
    delete env.WH_ORCHESTRATOR_URL;
    writeFileSync(join(root, ".env"), `WH_ORCHESTRATOR_URL=${other.baseUrl}\n`);
    writeFileSync(join(root, "bunfig.toml"), 'preload = ["./preload.ts"]\n');
    writeFileSync(join(root, "preload.ts"), 'require("node:fs").writeFileSync("preloaded", ""); console.log("preloaded");\n');
    expect((await run("--help")).stdout).toStartWith("Usage:");
    expect(await run("ssh-proxy", "w-1")).toEqual({ code: 1, stdout: "", stderr: "wh: WORKER_OFFLINE: offline\n" });
    // ssh starts the proxy in the same directory.
    expect((await run("ssh", "w-1", "true")).stderr).toContain("wh: WORKER_OFFLINE: offline\n");
    expect(api.requests.filter((request) => request.method === "POST")).toHaveLength(2);
    expect(other.requests).toEqual([]);
    expect(existsSync(join(root, "preloaded"))).toBe(false);
  } finally {
    other.stop();
  }
});

describe("wh ssh-proxy", () => {
  test("carries only tunnel bytes on stdout and asks for access with the key it uses", async () => {
    const api = serve();
    const payload = crypto.getRandomValues(new Uint8Array(60_000));
    const child = start("ssh-proxy", "wh-kw60995.kaust.edu.sa");
    child.stdin.write(payload);
    child.stdin.end();
    const [out, code] = await Promise.all([new Response(child.stdout).arrayBuffer(), child.exited]);
    expect(code).toBe(0);
    expect(Buffer.compare(Buffer.from(out), payload)).toBe(0);
    expect(tailcats().map((line) => line.replace(/^\d+ /, ""))).toEqual(["--key=wh-1 --derpmap-url=https://wh.test/derpmap.json tc-addr 22"]);
    const key = readFileSync(join(home, ".config/worker-harness/tailcat/keys/wh-1.private.json"), "utf8").trim();
    expect(api.requests.find((request) => request.method === "POST")!.body).toEqual({ client_key: key });
  });

  test("a server error is one line with code and text, and the exit code is 1", async () => {
    serve(() => Response.json({ detail: { code: "LISTENER_FAILED", message: "listener failed:\nline one\nline two" } }, { status: 502 }));
    expect(await run("ssh-proxy", "gpu")).toMatchObject({ code: 1, stdout: "", stderr: expect.stringMatching(/^wh: Unknown worker "gpu"[^\n]*\n$/) });
    expect(await run("ssh-proxy", "KW60995.kaust.edu.sa")).toEqual({ code: 1, stdout: "", stderr: "wh: LISTENER_FAILED: listener failed: | line one | line two\n" });
  });

  test("a failing tailcat reports its last words and frees its key", async () => {
    serve();
    env.FAKE_FAIL = "1";
    expect(await run("ssh-proxy", "w-1")).toEqual({ code: 1, stdout: "", stderr: "wh: tailcat failed: noise on stderr | no route to relay\n" });
    delete env.FAKE_FAIL;
    await run("ssh-proxy", "w-1");
    expect(tailcats().every((line) => line.includes("--key=wh-1 "))).toBe(true);
  });

  test.each(["/workers", "/workers/w-1/ssh"])("SIGHUP ends it while %s does not answer", async (path) => {
    const silent = () => new Promise<Response>(() => {});
    const api = serve(silent, path === "/workers" ? silent : undefined);
    const child = start("ssh-proxy", "w-1");
    await until(() => api.requests.at(-1)?.path === path);
    child.kill("SIGHUP");
    expect(await child.exited).toBe(0);
  });

  test("tailcat holds the key lock itself", async () => {
    serve();
    const child = start("ssh-proxy", "w-1");
    await until(() => tailcats().length === 1);
    expect(realpathSync(`/proc/${Number.parseInt(tailcats()[0], 10)}/fd/3`)).toBe(join(home, ".config/worker-harness/tailcat/wh-1.lock"));
    child.stdin.end();
    await child.exited;
  });

  test("parallel processes get different keys, and a released key is used again", async () => {
    serve();
    // Both start without any key, so they also race for the first one.
    const pair = [start("ssh-proxy", "w-1"), start("ssh-proxy", "w-1")];
    await until(() => tailcats().length === 2);
    expect(tailcats().map((line) => /--key=(\S+)/.exec(line)![1]).sort()).toEqual(["wh-1", "wh-2"]);
    for (const child of pair) child.stdin.end();
    expect(await Promise.all(pair.map((child) => child.exited))).toEqual([0, 0]);
    await run("ssh-proxy", "w-1");
    expect(tailcats()[2]).toContain("--key=wh-1 ");
    expect(readdirSync(join(home, ".config/worker-harness/tailcat/keys")).sort()).toEqual(["wh-1.private.json", "wh-2.private.json"]);
  });

  test.each(["SIGHUP", "SIGKILL"] as const)("%s to the proxy ends its tailcat and frees the key", async (signal) => {
    serve();
    const child = start("ssh-proxy", "w-1");
    await until(() => tailcats().length === 1);
    const pid = Number.parseInt(tailcats()[0], 10);
    child.kill(signal);
    await child.exited;
    if (signal === "SIGKILL") await until(() => !existsSync(`/proc/${pid}`));
    expect(existsSync(`/proc/${pid}`)).toBe(false);
    const key = await acquireKey(env);
    expect(key.name).toBe("wh-1");
    key.release();
  });
});

const sshd = Bun.which("sshd", { PATH: "/usr/sbin:/usr/bin:/sbin" });

/** Real ssh sessions; the fake tailcat runs an unprivileged sshd as this user. */
describe.skipIf(!sshd)("a shared connection", () => {
  test.each(["SIGTERM", "SIGHUP", "SIGKILL"] as const)("%s to the group of the command that opened it leaves other sessions alone", async (signal) => {
    serve();
    for (const name of ["host", "user"]) expect(Bun.spawnSync(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", join(root, name)]).exitCode).toBe(0);
    env.FAKE_SSHD = sshd!;
    env.FAKE_SSHD_CONFIG = join(root, "sshd_config");
    writeFileSync(env.FAKE_SSHD_CONFIG, `HostKey ${root}/host\nAuthorizedKeysFile ${root}/user.pub\nStrictModes no\nPidFile none\nLogLevel QUIET\n`);
    const target = ["-l", userInfo().username, "-i", join(root, "user"), "w-1"];
    const open = async () => {
      const child = start("ssh", ...target, "cat");
      const reader = child.stdout.getReader();
      const echo = async (text: string) => {
        child.stdin.write(text);
        child.stdin.flush();
        const { value } = await reader.read();
        return new TextDecoder().decode(value);
      };
      expect(await echo("hello\n")).toBe("hello\n");
      return { child, echo };
    };

    const first = await open();
    const second = await open();
    expect(tailcats()).toHaveLength(1);
    const tailcat = Number.parseInt(tailcats()[0], 10);
    const proxy = Number(/^PPid:\s+(\d+)$/m.exec(readFileSync(`/proc/${tailcat}/status`, "utf8"))![1]);
    expect(readFileSync(`/proc/${proxy}/cmdline`, "utf8")).toContain("ssh-proxy");
    // Checked directly too: after SIGKILL the second session may answer once more before ssh notices a dead proxy.
    const processGroup = Number(readFileSync(`/proc/${proxy}/stat`, "utf8").split(") ")[1].split(" ")[2]);
    expect(processGroup).not.toBe(first.child.pid);

    process.kill(-first.child.pid, signal);
    await first.child.exited;
    expect(await second.echo("still here\n")).toBe("still here\n");
    second.child.stdin.end();
    expect(await second.child.exited).toBe(0);

    expect((await run("ssh", "-O", "exit", ...target)).code).toBe(0);
    await until(() => !existsSync(`/proc/${proxy}`) && !existsSync(`/proc/${tailcat}`));
  });
});

describe("wh ssh", () => {
  test("passes arguments, stdin and the exit code through unchanged", async () => {
    executable("ssh", '#!/bin/sh\nprintf "%s\\n" "$@"\ncat\nexit 7\n');
    const child = start("ssh", "KW60995.kaust.edu.sa", "rsync", "--server", "a b", "$HOME");
    child.stdin.write("input");
    child.stdin.end();
    expect(await new Response(child.stdout).text()).toBe(
      `-F\n${join(home, ".config/worker-harness/ssh_config")}\nKW60995.kaust.edu.sa\nrsync\n--server\na b\n$HOME\ninput`,
    );
    expect(await child.exited).toBe(7);
  });

  test("shows the proxy's error although ssh discards its stderr", async () => {
    serve(() => Response.json({ detail: { code: "WORKER_OFFLINE", message: "the worker is offline" } }, { status: 409 }));
    const result = await run("ssh", "w-1", "true");
    expect(result.code).toBe(255);
    expect(result.stderr).toContain("wh: WORKER_OFFLINE: the worker is offline\n");
    expect(readdirSync(join(root, "run/worker-harness"))).toEqual([]);
  });

  test("rewrites a changed config and keeps the control directory private", async () => {
    executable("ssh", "#!/bin/sh\nexit 0\n");
    const config = join(home, ".config/worker-harness/ssh_config");
    mkdirSync(join(home, ".config/worker-harness"), { recursive: true });
    mkdirSync(join(root, "run/worker-harness"), { mode: 0o755 });
    writeFileSync(config, "User old\n");
    expect((await run("ssh", "x")).code).toBe(0);
    expect(readFileSync(config, "utf8")).toContain(`ProxyCommand setsid ${wh} ssh-proxy %n\n`);
    expect(statSync(join(root, "run/worker-harness")).mode & 0o777).toBe(0o700);
  });

  test("the control path stays below the socket limit for a long runtime directory", async () => {
    executable("ssh", "#!/bin/sh\nexit 0\n");
    env.XDG_RUNTIME_DIR = join(root, "r".repeat(60));
    mkdirSync(env.XDG_RUNTIME_DIR);
    await run("ssh", "x");
    expect(readFileSync(join(home, ".config/worker-harness/ssh_config"), "utf8")).toContain(`ControlPath "/tmp/wh-${process.getuid!()}/ssh-%C"`);
  });
});

describe("wh install-ssh-config", () => {
  const options = (host: string) =>
    Object.fromEntries(
      // -F, because ssh takes the default file from the passwd home, not from $HOME.
      Bun.spawnSync(["ssh", "-G", "-F", join(home, ".ssh/config"), host], { env }).stdout.toString().split("\n").map((line) => {
        const space = line.indexOf(" ");
        return [line.slice(0, space), line.slice(space + 1)];
      }),
    );

  test("only wh-* hosts get the proxy, and the user's global options still apply to all", async () => {
    mkdirSync(join(home, ".ssh"));
    writeFileSync(join(home, ".ssh/config"), "Compression yes\n\nHost other\n  User alice\n");
    expect((await run("install-ssh-config")).code).toBe(0);
    const worker = options("wh-x");
    expect(worker).toMatchObject({ proxycommand: `setsid ${wh} ssh-proxy %n`, user: "wh", controlmaster: "auto", controlpersist: "no", serveraliveinterval: "10", compression: "yes" });
    expect(worker.controlpath).toStartWith(join(root, "run/worker-harness/ssh-"));
    expect(Buffer.byteLength(worker.controlpath) + 17).toBeLessThan(108);
    const other = options("other");
    expect(other).toMatchObject({ user: "alice", serveraliveinterval: "0", compression: "yes", controlmaster: "false" });
    expect(other.proxycommand).toBeUndefined();
  });

  test("plain ssh shows the proxy's error", async () => {
    serve();
    await run("install-ssh-config");
    const child = Bun.spawn(["ssh", "-F", join(home, ".ssh/config"), "wh-nope", "true"], { env, stdin: "ignore", stdout: "ignore", stderr: "pipe" });
    expect(await new Response(child.stderr).text()).toContain('wh: Unknown worker "wh-nope"');
    expect(await child.exited).toBe(255);
  });

  test("warns about the user's own wh- hosts until they are above the block", async () => {
    const own = "Host wh-hs.example.org other WH-two\n  User root\n";
    mkdirSync(join(home, ".ssh"));
    writeFileSync(join(home, ".ssh/config"), own);
    const warning = "WARNING: Host wh-hs.example.org, WH-two in ";
    expect((await run("install-ssh-config")).stdout).toContain(warning);
    expect((await run("install-ssh-config")).stdout).toContain(warning);
    const config = readFileSync(join(home, ".ssh/config"), "utf8");
    expect(config).toEndWith(own);
    writeFileSync(join(home, ".ssh/config"), own + config.slice(0, -own.length));
    expect((await run("install-ssh-config")).stdout).not.toContain("WARNING");
    expect(options("wh-hs.example.org").user).toBe("root");
  });

  test("a symlink to a missing file is an error and stays as it is", async () => {
    mkdirSync(join(home, ".ssh"));
    symlinkSync(join(home, "missing"), join(home, ".ssh/config"));
    expect(await run("install-ssh-config")).toMatchObject({ code: 1, stderr: expect.stringContaining("symlink that cannot be resolved") });
    expect(readlinkSync(join(home, ".ssh/config"))).toBe(join(home, "missing"));
  });

  test("a second run changes nothing", async () => {
    await run("install-ssh-config");
    const read = () => [join(home, ".ssh/config"), join(home, ".config/worker-harness/ssh_config")].map((path) => [readFileSync(path, "utf8"), statSync(path).ino]);
    const first = read();
    expect(statSync(join(home, ".ssh/config")).mode & 0o777).toBe(0o600);
    expect((await run("install-ssh-config")).code).toBe(0);
    expect(read()).toEqual(first);
  });

  test("a symlinked config stays a symlink and keeps its mode under the umask of the setup script", async () => {
    mkdirSync(join(home, ".ssh"));
    mkdirSync(join(home, "dotfiles"));
    writeFileSync(join(home, "dotfiles/config"), "Host other\n", { mode: 0o644 });
    symlinkSync(join(home, "dotfiles/config"), join(home, ".ssh/config"));
    expect(Bun.spawnSync(["sh", "-c", `umask 077; exec "$0" install-ssh-config`, wh], { env }).exitCode).toBe(0);
    expect(realpathSync(join(home, ".ssh/config"))).toBe(realpathSync(join(home, "dotfiles/config")));
    expect(readFileSync(join(home, "dotfiles/config"), "utf8")).toEndWith("Match all\n\nHost other\n");
    expect(statSync(join(home, "dotfiles/config")).mode & 0o777).toBe(0o644);
  });
});

test("the wh- prefix is removed only when the full name matches no worker", async () => {
  const api = { listWorkers: async () => [worker({ id: "a", name: "own" }), worker({ id: "b", name: "wh-own" }), worker({ id: "c", name: "KW1.kaust.edu.sa" })] };
  expect((await resolveSshWorker(api, "wh-own")).id).toBe("b");
  expect((await resolveSshWorker(api, "WH-kw1.kaust.edu.sa")).id).toBe("c");
  await expect(resolveSshWorker(api, "wh-nope")).rejects.toThrow(/Unknown worker "wh-nope"/);
});

test("unknown commands print the usage and exit with 2", async () => {
  expect(await run("wait")).toMatchObject({ code: 2, stdout: "", stderr: expect.stringContaining("wh ssh <worker>") });
});
