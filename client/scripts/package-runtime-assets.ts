/**
 * Embed the worker launcher scripts staged into every Slurm lease run directory.
 * Run from client/: `bun run scripts/package-runtime-assets.ts`.
 */
import { readFile, writeFile } from "node:fs/promises";

const worker = new URL("../../worker/", import.meta.url);
const sources = {
  "start-wh.sh": new URL("start-wh.sh", worker),
  "wh-allocation.sh": new URL("slurm/wh-allocation.sh", worker),
};
const assets: Record<string, string> = {};
for (const [name, url] of Object.entries(sources)) assets[name] = await readFile(url, "utf8");
const target = new URL("../src/slurm/runtime-assets.json", import.meta.url);
await writeFile(target, JSON.stringify({ version: 1, assets }, null, 2) + "\n");
console.log(`wrote ${target.pathname}`);
