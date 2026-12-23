/** A home directory with a fake `tailcat` that forwards to nothing (test-only). */
import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { join } from "node:path";
import { TEST_KEY } from "./fake-api.ts";

/**
 * The forwarded port answers every connection with `port <remote>`; the probe port closes it at once, like
 * a worker that refuses it. The file `mode` changes this: `dead` keeps connections silent, `mute` never
 * reports a port, `steal` lets another program take the wanted port first, `fail` ends at once.
 */
const SCRIPT = `
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
const dir = process.env.FAKE_DIR;
const args = process.argv.slice(2);
const mode = () => existsSync(dir + "/mode") ? readFileSync(dir + "/mode", "utf8") : "";
const key = args.find((arg) => arg.startsWith("--key=")).slice(6);
const file = key.includes("/") ? key : process.env.XDG_CONFIG_HOME + "/tailcat/keys/" + key + ".private.json";
if (args.includes("genkey")) {
  const pub = "nodekey:" + Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString("hex");
  writeFileSync(file, pub);
  console.log(pub);
} else if (args.includes("printpub")) console.log(readFileSync(file, "utf8"));
else {
  appendFileSync(dir + "/log", process.pid + " " + args.join(" ") + "\\n");
  if (mode() === "fail") { console.error("no route to relay"); process.exit(1); }
  const [main, probe] = args.slice(-2).map((mapping) => mapping.split(":"));
  const listen = ([local, remote], onConnect) => new Promise((resolve) => {
    const server = createServer((socket) => { socket.on("error", () => {}); if (mode() !== "dead") onConnect(socket); });
    server.on("error", () => { console.error("listen on 127.0.0.1:" + local + ": bind: address already in use"); process.exit(1); });
    server.listen(Number(local), "127.0.0.1", () => {
      if (mode() !== "mute") console.error("# forwarding 127.0.0.1:" + server.address().port + " -> remote localhost:" + remote);
      resolve();
    });
  });
  if (mode() === "steal" && main[0] !== "0") { console.error("listen tcp 127.0.0.1:" + main[0] + ": bind: address already in use"); process.exit(1); }
  await listen(main, (socket) => socket.end("port " + main[1]));
  await listen(probe, (socket) => socket.end());
}
`;

export interface FakeTailcat {
  env: Record<string, string>;
  setMode(mode: "" | "dead" | "mute" | "steal" | "fail"): void;
  /** Every tailcat process that was started to forward. */
  runs(): { pid: number; args: string }[];
  cleanup(): void;
}

export function installFakeTailcat(): FakeTailcat {
  const root = mkdtempSync("/tmp/wh-fwd-");
  const bin = join(root, "bin");
  mkdirSync(bin);
  writeFileSync(join(root, "tailcat.mjs"), SCRIPT);
  writeFileSync(join(bin, "tailcat"), `#!/bin/sh\nexec ${process.execPath} ${join(root, "tailcat.mjs")} "$@"\n`, { mode: 0o755 });
  const log = join(root, "log");
  return {
    env: { HOME: root, PATH: `${bin}:/usr/bin:/bin`, FAKE_DIR: root, WH_API_KEY: TEST_KEY },
    setMode: (mode) => writeFileSync(join(root, "mode"), mode),
    runs: () =>
      existsSync(log)
        ? readFileSync(log, "utf8").trim().split("\n").map((line) => ({ pid: Number.parseInt(line, 10), args: line.slice(line.indexOf(" ") + 1) }))
        : [],
    cleanup: () => rmSync(root, { recursive: true, force: true }),
  };
}

export function alive(pid: number): boolean {
  return existsSync(`/proc/${pid}`);
}

/** For the state of other processes, which send no signal to the test. */
export async function until(condition: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("condition not reached");
    await Bun.sleep(10);
  }
}

/** A port that was free a moment ago. */
export async function freePort(): Promise<number> {
  const server = createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  server.close();
  await once(server, "close");
  if (address === null || typeof address === "string") throw new Error("no port");
  return address.port;
}
