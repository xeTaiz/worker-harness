import { describe, expect, test } from "bun:test";
import {
  blockLabel, DAY, dayCount, delaySummary, dropPosition, filterWorkers, gpuTypes, isDraggable, jobDetails, labelMode,
  MAX_DAYS, previewImpacts, queueSummary, splitInterval, stepPosition, timeTicks, userHue, USER_HUES, vramMatches, workerLanes,
} from "../lib/board.js";

const T0 = 1_800_000_000;

function job(overrides) {
  return {
    job_id: "j", owner: { username: "ana" }, name: "train", priority: "normal", gpu_count: 1, gpu_indices: [0],
    state: "queued", queue_position: 1, start: T0, end: T0 + 3600, start_assumed: false, end_assumed: false,
    expected_seconds: 3600, mine: false, delay: { total_seconds: 0, moved_ahead: [] }, ...overrides,
  };
}

function gpu(index, name, memoryMb, vramClass) {
  return { index, uuid: `u${index}`, name, memory_total_mb: memoryMb, vram_class: vramClass, usable: true, external_busy: false };
}

function worker(overrides) {
  return {
    id: "w", name: "w", kind: "shared", group: { id: "g", name: "g", kind: "shared" }, status: "online", revision: 1,
    can_reorder: true, gpus: [gpu(0, "A100", 81920, ">=80")], jobs: [], new_job: { tail_start: T0, head_start: T0, assumed: false },
    ...overrides,
  };
}

describe("splitInterval", () => {
  test("interval inside the first day", () => {
    expect(splitInterval(T0 + 6 * 3600, T0 + 12 * 3600, T0)).toEqual([
      { day: 0, x: 0.25, width: 0.25, continuesBefore: false, continuesAfter: false },
    ]);
  });

  test("crossing day boundaries splits into rows", () => {
    const segments = splitInterval(T0 + 18 * 3600, T0 + DAY + DAY + 6 * 3600, T0);
    expect(segments.map((s) => [s.day, s.x, s.width])).toEqual([[0, 0.75, 0.25], [1, 0, 1], [2, 0, 0.25]]);
    expect(segments.map((s) => [s.continuesBefore, s.continuesAfter])).toEqual([[false, true], [true, true], [true, false]]);
  });

  test("time before origin is clipped (running job started earlier)", () => {
    const [segment] = splitInterval(T0 - 7200, T0 + 3600, T0);
    expect(segment).toMatchObject({ day: 0, x: 0, continuesBefore: true });
    expect(segment.width).toBeCloseTo(1 / 24);
  });

  test("empty, past and beyond-cap intervals", () => {
    expect(splitInterval(T0, T0, T0)).toEqual([]);
    expect(splitInterval(T0 - 100, T0 - 10, T0)).toEqual([]);
    expect(splitInterval(T0 + 3 * DAY, T0 + 4 * DAY, T0, 2)).toEqual([]);
    expect(splitInterval(T0 + DAY / 2, T0 + 3 * DAY, T0, 2).map((s) => s.day)).toEqual([0, 1]);
  });
});

describe("dayCount", () => {
  test("rows follow the latest projected end, at least 1, capped", () => {
    expect(dayCount([], T0)).toBe(1);
    expect(dayCount([worker({ jobs: [job({ end: T0 + DAY })] })], T0)).toBe(1);
    expect(dayCount([worker({ jobs: [job({ end: T0 + DAY + 1 })] })], T0)).toBe(2);
    expect(dayCount([worker({ jobs: [job({ end: T0 + 30 * DAY })] })], T0)).toBe(MAX_DAYS);
  });
});

describe("workerLanes", () => {
  test("multi-GPU jobs appear on each lane, running jobs are listed, unplaced kept aside", () => {
    const w = worker({
      gpus: [gpu(0, "A100", 81920, ">=80"), gpu(1, "A100", 81920, ">=80")],
      jobs: [
        job({ job_id: "r", state: "running", queue_position: null, gpu_indices: [0], start: T0 - 60, end: T0 + 600 }),
        job({ job_id: "q", gpu_count: 2, gpu_indices: [0, 1], start: T0 + 600, end: T0 + DAY + 600 }),
        job({ job_id: "far", gpu_indices: [1], start: T0 + 3 * DAY, end: T0 + 3 * DAY + 60 }),
        job({ job_id: "off", gpu_indices: [], start: T0, end: T0 + 3600 }),
      ],
    });
    const { lanes, unplaced } = workerLanes(w, T0, 2);
    expect(lanes[0].running.map((j) => j.job_id)).toEqual(["r"]);
    expect(lanes[0].rows[0].map((s) => s.job.job_id)).toEqual(["r", "q"]);
    expect(lanes[1].rows[0].map((s) => s.job.job_id)).toEqual(["q"]);
    expect(lanes[1].rows[1].map((s) => s.job.job_id)).toEqual(["q"]);
    expect(lanes[1].beyond).toBe(1);
    expect(unplaced.map((j) => j.job_id)).toEqual(["off"]);
  });
});

describe("timeTicks", () => {
  test("every 3 h on the hour, within one day", () => {
    const ticks = timeTicks(T0);
    expect(ticks.length).toBeGreaterThanOrEqual(7);
    expect(ticks.length).toBeLessThanOrEqual(8);
    for (const tick of ticks) {
      expect(tick.x).toBeGreaterThanOrEqual(0);
      expect(tick.x).toBeLessThan(1);
      expect(Number(tick.label.slice(0, 2)) % 3).toBe(0);
    }
  });
});

describe("user colors", () => {
  test("stable per username and from the palette", () => {
    expect(userHue("ana")).toBe(userHue("ana"));
    expect(USER_HUES).toContain(userHue("bob"));
    const hues = new Set(["ana", "bob", "cy", "dee", "eve", "fay", "gus", "hal"].map(userHue));
    expect(hues.size).toBeGreaterThan(3);
    expect(USER_HUES).toContain(userHue(undefined));
  });
});

describe("labels", () => {
  test("full, short or hover-only depending on width", () => {
    const label = blockLabel(job({ priority: "high" }));
    expect(label).toEqual({ full: "ana · high", short: "ana" });
    expect(labelMode(200, label)).toBe("full");
    expect(labelMode(40, label)).toBe("short");
    expect(labelMode(10, label)).toBe("none");
  });

  test("assumed estimates are marked", () => {
    expect(blockLabel(job({ end_assumed: true })).short).toBe("≈ana");
  });
});

describe("filters", () => {
  const workers = [
    worker({ id: "b", name: "beta", gpus: [gpu(0, "RTX 4090", 24564, ">=24"), gpu(1, "RTX 3060", 12288, "<24")] }),
    worker({ id: "a", name: "alpha", gpus: [gpu(0, "A100", 81920, ">=80")] }),
    worker({ id: "c", name: "gamma", gpus: [gpu(0, "L40S", 46068, ">=24")] }),
  ];

  test("VRAM classes: <24 exact, >=N inclusive", () => {
    expect(vramMatches("<24", "<24")).toBe(true);
    expect(vramMatches(">=24", "<24")).toBe(false);
    expect(vramMatches(">=80", ">=48")).toBe(true);
    expect(vramMatches(">=24", ">=48")).toBe(false);
    expect(vramMatches("<24", "")).toBe(true);
  });

  test("filtering keeps matching GPUs, drops empty workers, sorts by group/name", () => {
    expect(gpuTypes(workers)).toEqual(["A100", "L40S", "RTX 3060", "RTX 4090"]);
    expect(filterWorkers(workers).map((w) => w.name)).toEqual(["alpha", "beta", "gamma"]);
    const big = filterWorkers(workers, { vram: ">=24" });
    expect(big.map((w) => [w.name, w.gpus.map((g) => g.name)])).toEqual([["alpha", ["A100"]], ["beta", ["RTX 4090"]], ["gamma", ["L40S"]]]);
    expect(filterWorkers(workers, { gpuType: "A100", vram: "<24" })).toEqual([]);
  });
});

describe("queueSummary", () => {
  test("earliest tail and head start per GPU type and VRAM class", () => {
    const workers = [
      worker({ name: "a", gpus: [gpu(0, "A100", 81920, ">=80")], new_job: { tail_start: T0 + 500, head_start: T0 + 100, assumed: false } }),
      worker({ name: "b", gpus: [gpu(0, "A100", 81920, ">=80"), gpu(1, "RTX 3060", 12288, "<24")], new_job: { tail_start: T0 + 200, head_start: T0 + 150, assumed: true } }),
      worker({ name: "c", gpus: [gpu(0, "RTX 3060", 12288, "<24")], new_job: { tail_start: null, head_start: null, assumed: true } }),
    ];
    const { types, vram } = queueSummary(workers);
    const a100 = types.find((t) => t.key === "A100");
    expect(a100).toMatchObject({ workers: 2, tail: { start: T0 + 200, worker: "b", assumed: true }, head: { start: T0 + 100, worker: "a", assumed: false } });
    const rtx = types.find((t) => t.key === "RTX 3060");
    expect(rtx.tail.worker).toBe("b");
    expect(vram.map((v) => v.key)).toEqual(["<24", ">=24", ">=48", ">=80"]);
    expect(vram.find((v) => v.key === ">=24").tail.start).toBe(T0 + 200);
    expect(queueSummary([worker({ gpus: [gpu(0, "X", 8000, "<24")], new_job: { tail_start: null, head_start: null } })]).types[0].tail).toBeNull();
  });
});

describe("reorder positions", () => {
  const jobs = [
    job({ job_id: "r", state: "running", queue_position: null, gpu_indices: [0], start: T0 - 100, end: T0 + 1000 }),
    job({ job_id: "a", queue_position: 1, gpu_indices: [0], start: T0 + 1000, end: T0 + 2000 }),
    job({ job_id: "b", queue_position: 2, gpu_indices: [1], start: T0, end: T0 + 1000 }),
    job({ job_id: "c", queue_position: 3, gpu_indices: [0], start: T0 + 2000, end: T0 + 3000 }),
    job({ job_id: "d", queue_position: 4, gpu_indices: [0], start: T0 + 3000, end: T0 + 4000 }),
  ];

  test("drop before the first lane job whose midpoint is after the drop time", () => {
    expect(dropPosition(jobs, "d", 0, T0 + 1200)).toBe(1);
    expect(dropPosition(jobs, "d", 0, T0 + 2400)).toBe(3);
    expect(dropPosition(jobs, "a", 0, T0 + 9999)).toBe(4);
    expect(dropPosition(jobs, "a", 0, T0 + 2600)).toBe(3);
  });

  test("no-ops, other lanes, running job", () => {
    expect(dropPosition(jobs, "a", 0, T0 + 1100)).toBeNull();
    expect(dropPosition(jobs, "d", 0, T0 + 2600)).toBeNull();
    expect(dropPosition(jobs, "d", 1, T0 + 100)).toBe(2);
    expect(dropPosition(jobs, "r", 0, T0)).toBeNull();
    expect(dropPosition(jobs, "d", 1, T0 + 9999)).toBe(3);
  });

  test("keyboard steps", () => {
    expect(stepPosition(jobs, "b", -1)).toBe(1);
    expect(stepPosition(jobs, "b", 1)).toBe(3);
    expect(stepPosition(jobs, "a", -1)).toBeNull();
    expect(stepPosition(jobs, "d", 1)).toBeNull();
  });

  test("only queued jobs on reorderable workers are draggable", () => {
    expect(isDraggable({ can_reorder: true }, jobs[1])).toBe(true);
    expect(isDraggable({ can_reorder: true }, jobs[0])).toBe(false);
    expect(isDraggable({ can_reorder: false }, jobs[1])).toBe(false);
  });
});

describe("delay and preview", () => {
  test("delay summary sorted by delay", () => {
    const summary = delaySummary({ total_seconds: 5400, moved_ahead: [
      { username: "bob", moves: 1, delay_seconds: 1800 }, { username: "cy", moves: 2, delay_seconds: 3600 },
    ] });
    expect(summary).toEqual({ total: "1h 30m", movers: ["cy: 2 moves, +1h", "bob: 1 move, +30m"] });
    expect(delaySummary(undefined)).toEqual({ total: "none", movers: [] });
  });

  test("job details include projected times, duration and delay", () => {
    const details = Object.fromEntries(jobDetails(job({ expected_seconds: null, start_assumed: true, delay: { total_seconds: 60, moved_ahead: [{ username: "bob", moves: 1, delay_seconds: 60 }] } }), T0));
    expect(details.User).toBe("ana");
    expect(details["Projected start"].startsWith("≈")).toBe(true);
    expect(details["Expected duration"]).toBe("unknown (assumed 1h)");
    expect(details["Delayed by others"]).toBe("1m");
    expect(details[""]).toBe("bob: 1 move, +1m");
  });

  test("preview impacts split into others, mine and earlier", () => {
    const preview = { impacts: [
      { job_id: "a", owner: { username: "bob" }, delay_seconds: 600 },
      { job_id: "b", owner: { username: "me" }, delay_seconds: 300 },
      { job_id: "c", owner: { username: "cy" }, delay_seconds: 1200 },
      { job_id: "d", owner: { username: "me" }, delay_seconds: -900 },
    ] };
    const result = previewImpacts(preview, [job({ job_id: "a", name: "alpha" })], "me");
    expect(result.others).toEqual([
      { jobId: "c", name: "c", owner: "cy", delaySeconds: 1200 },
      { jobId: "a", name: "alpha", owner: "bob", delaySeconds: 600 },
    ]);
    expect(result.mine.map((row) => row.jobId)).toEqual(["b"]);
    expect(result.earlier).toBe(1);
  });
});
