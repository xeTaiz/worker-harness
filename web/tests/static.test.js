import { describe, expect, test } from "bun:test";
import { parseHash } from "../lib/shell.js";

const webRoot = new URL("../", import.meta.url);

async function htmlAssetRefs(path) {
  const html = await Bun.file(new URL(path, webRoot)).text();
  return [...html.matchAll(/\b(?:src|href)="([^"]+)"/g)].map((match) => match[1]);
}

describe("HTML pages", () => {
  for (const page of ["index.html", "admin/index.html"]) {
    test(`${page} references only existing local assets`, async () => {
      const refs = await htmlAssetRefs(page);
      expect(refs.length).toBeGreaterThan(0);
      for (const ref of refs) {
        if (ref.startsWith("#")) continue;
        expect(ref.startsWith("/")).toBe(true);
        expect(ref.startsWith("//")).toBe(false);
        const local = ref === "/" ? "index.html" : ref.slice(1);
        expect(await Bun.file(new URL(local, webRoot)).exists()).toBe(true);
      }
    });
  }
});

describe("parseHash", () => {
  test("route with argument, default route and encoded ids", () => {
    expect(parseHash("#job/abc", "board")).toEqual({ name: "job", arg: "abc" });
    expect(parseHash("", "board")).toEqual({ name: "board", arg: null });
    expect(parseHash("#/keys", "board")).toEqual({ name: "keys", arg: null });
    expect(parseHash("#job/a%2Fb", "board")).toEqual({ name: "job", arg: "a/b" });
  });
});
