import { describe, expect, test } from "bun:test";
import { nextMode, normalizeMode, resolveTheme } from "../lib/theme.js";

describe("theme", () => {
  test("stored values are normalized", () => {
    expect(normalizeMode("light")).toBe("light");
    expect(normalizeMode("dark")).toBe("dark");
    expect(normalizeMode(null)).toBe("system");
    expect(normalizeMode("neon")).toBe("system");
  });

  test("toggle cycles system → light → dark → system", () => {
    expect(nextMode("system")).toBe("light");
    expect(nextMode("light")).toBe("dark");
    expect(nextMode("dark")).toBe("system");
    expect(nextMode(undefined)).toBe("light");
  });

  test("system mode follows prefers-color-scheme", () => {
    expect(resolveTheme("system", true)).toBe("light");
    expect(resolveTheme("system", false)).toBe("dark");
    expect(resolveTheme("dark", true)).toBe("dark");
  });
});
