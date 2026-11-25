import { describe, expect, test } from "bun:test";
import { formatDuration, formatEta, relativeTime } from "../lib/format.js";

describe("formatDuration", () => {
  test("unit boundaries", () => {
    expect(formatDuration(0)).toBe("0s");
    expect(formatDuration(59.4)).toBe("59s");
    expect(formatDuration(60)).toBe("1m");
    expect(formatDuration(185)).toBe("3m 05s");
    expect(formatDuration(3599)).toBe("59m 59s");
    expect(formatDuration(3600)).toBe("1h");
    expect(formatDuration(7620)).toBe("2h 07m");
    expect(formatDuration(86399)).toBe("23h 59m");
    expect(formatDuration(86400)).toBe("1d");
    expect(formatDuration(4 * 86400 + 3 * 3600 + 59)).toBe("4d 3h");
  });

  test("rounding into the next unit", () => {
    expect(formatDuration(59.6)).toBe("1m");
  });

  test("missing or invalid values", () => {
    expect(formatDuration(null)).toBe("—");
    expect(formatDuration(undefined)).toBe("—");
    expect(formatDuration(-1)).toBe("—");
    expect(formatDuration(Number.NaN)).toBe("—");
    expect(formatDuration(Infinity)).toBe("—");
  });
});

describe("relativeTime", () => {
  const now = 1_000_000;
  test("past and future", () => {
    expect(relativeTime(now - 30, now)).toBe("30s ago");
    expect(relativeTime(now - 3 * 3600, now)).toBe("3h ago");
    expect(relativeTime(now - 2 * 86400, now)).toBe("2d ago");
    expect(relativeTime(now + 120, now)).toBe("in 2m");
  });

  test("near zero is just now in both directions", () => {
    expect(relativeTime(now - 9, now)).toBe("just now");
    expect(relativeTime(now + 9, now)).toBe("just now");
    expect(relativeTime(now - 10, now)).toBe("10s ago");
  });

  test("missing timestamp", () => {
    expect(relativeTime(null, now)).toBe("never");
  });
});

describe("formatEta", () => {
  const now = 5000;
  test("unknown, due and future", () => {
    expect(formatEta(null, now)).toBe("unknown");
    expect(formatEta(now, now)).toBe("now");
    expect(formatEta(now - 100, now)).toBe("now");
    expect(formatEta(now + 5400, now)).toBe("in 1h 30m");
  });
});
