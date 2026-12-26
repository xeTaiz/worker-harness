import { describe, expect, test } from "bun:test";
import {
  bestEntry, blockLabel, DAY, dayCount, delaySummary, dropPosition, filterWorkers, gpuTypes, gpuVramClass, isDraggable,
  jobDetails, labelMode, laneDays, laneNewJob, MAX_DAYS, nominalGb, parseFilter, previewImpacts, queueSummary, splitInterval,
  stepPosition, timeTicks, toggleValue, trimGpuName, unplacedLabel, userHue, USER_HUES, vramClassOf, vramMatches, waitChip, waitTone, workerLanes,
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
    can_reorder: true, gpus: [gpu(0, "A100", 81920, ">=80")], jobs: [],
    new_job: [{ gpu_name: "A100", vram_class: ">=80", tail_start: T0, head_start: T0, assumed: false }],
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

  test("the heading of unplaced jobs names what they wait for", () => {
    expect(unplacedLabel({ status: "offline", worker_update: "installing" })).toBe("Queued while offline:");
    expect(unplacedLabel({ status: "online", worker_update: "waiting" })).toBe("Waiting for the worker update:");
    expect(unplacedLabel({ status: "online", worker_update: null })).toBe("Waiting for enough GPUs:");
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

describe("laneDays", () => {
  test("day 1 always, later days only when the GPU has a job in them", () => {
    const w = worker({
      gpus: [gpu(0, "A100", 81920, ">=80"), gpu(1, "A100", 81920, ">=80"), gpu(2, "A100", 81920, ">=80")],
      jobs: [
        job({ job_id: "long", gpu_indices: [0], start: T0 + 3600, end: T0 + DAY + 3600 }),
        job({ job_id: "gap", gpu_indices: [1], start: T0 + 3 * DAY, end: T0 + 3 * DAY + 60 }),
      ],
    });
    const { lanes } = workerLanes(w, T0, 5);
    expect(lanes.map(laneDays)).toEqual([[0, 1], [0, 3], [0]]);
    expect(laneDays({ rows: [[]] })).toEqual([0]);
  });
});

describe("GPU names and VRAM", () => {
  test("vendor and brand noise is trimmed", () => {
    expect(trimGpuName("NVIDIA GeForce RTX 3090")).toBe("3090");
    expect(trimGpuName("NVIDIA RTX A6000")).toBe("A6000");
    expect(trimGpuName("NVIDIA RTX A2000 12GB")).toBe("A2000 12GB");
    expect(trimGpuName("NVIDIA RTX PRO 6000 Blackwell Max-Q Workstation Edition")).toBe("PRO 6000 Blackwell Max-Q");
    expect(trimGpuName("NVIDIA RTX 6000 Ada Generation")).toBe("6000 Ada");
    expect(trimGpuName("NVIDIA A100-SXM4-80GB")).toBe("A100-SXM4-80GB");
    expect(trimGpuName("Tesla V100-PCIE-32GB")).toBe("V100-PCIE-32GB");
    expect(trimGpuName("NVIDIA GeForce RTX 4090")).toBe("4090");
    expect(trimGpuName("NVIDIA")).toBe("NVIDIA");
    expect(trimGpuName(null)).toBe("");
  });

  test("nominal size from reported MiB, class on the nominal size", () => {
    const reported = [12282, 24564, 24576, 48935, 49140, 81920, 97887];
    expect(reported.map((mb) => nominalGb({ memory_total_mb: mb }))).toEqual([12, 24, 24, 48, 48, 80, 96]);
    expect(reported.map((mb) => vramClassOf(nominalGb({ memory_total_mb: mb })))).toEqual(["<24", ">=24", ">=24", ">=48", ">=48", ">=80", ">=80"]);
    expect([23, 24, 47, 48, 79, 80].map(vramClassOf)).toEqual(["<24", ">=24", ">=24", ">=48", ">=48", ">=80"]);
    expect(nominalGb({ memory_total_mb: 49140, memory_nominal_gb: 48 })).toBe(48);
    expect(nominalGb({ memory_total_mb: null })).toBeNull();
    // an older server classed the A6000 ">=24": the client uses the nominal size
    expect(gpuVramClass({ memory_total_mb: 49140, vram_class: ">=24" })).toBe(">=48");
    expect(gpuVramClass({ memory_total_mb: null, vram_class: "<24" })).toBe("<24");
  });
});

describe("filters", () => {
  const workers = [
    worker({ id: "b", name: "beta", gpus: [gpu(0, "NVIDIA GeForce RTX 4090", 24564, ">=24"), gpu(1, "NVIDIA GeForce RTX 3060", 12288, "<24")] }),
    worker({ id: "a", name: "alpha", gpus: [gpu(0, "NVIDIA A100-SXM4-80GB", 81920, ">=80")] }),
    worker({ id: "c", name: "gamma", gpus: [gpu(0, "NVIDIA RTX A6000", 49140, ">=48")] }),
  ];
  const names = (list) => list.map((w) => [w.name, w.gpus.map((g) => trimGpuName(g.name))]);

  test("VRAM classes: <24 exact, >=N inclusive", () => {
    expect(vramMatches("<24", "<24")).toBe(true);
    expect(vramMatches(">=24", "<24")).toBe(false);
    expect(vramMatches(">=80", ">=48")).toBe(true);
    expect(vramMatches(">=24", ">=48")).toBe(false);
    expect(vramMatches("<24", "")).toBe(true);
  });

  test("type list uses trimmed names", () => {
    expect(gpuTypes(workers)).toEqual(["3060", "4090", "A100-SXM4-80GB", "A6000"]);
  });

  test("multi-select: none = all, any selected type and any selected class", () => {
    expect(filterWorkers(workers).map((w) => w.name)).toEqual(["alpha", "beta", "gamma"]);
    expect(filterWorkers(workers, { gpuTypes: [], vram: [] }).map((w) => w.name)).toEqual(["alpha", "beta", "gamma"]);
    expect(names(filterWorkers(workers, { vram: [">=48"] }))).toEqual([["alpha", ["A100-SXM4-80GB"]], ["gamma", ["A6000"]]]);
    expect(names(filterWorkers(workers, { vram: ["<24", ">=80"] }))).toEqual([["alpha", ["A100-SXM4-80GB"]], ["beta", ["3060"]]]);
    expect(names(filterWorkers(workers, { gpuTypes: ["4090", "A6000"] }))).toEqual([["beta", ["4090"]], ["gamma", ["A6000"]]]);
    expect(names(filterWorkers(workers, { gpuTypes: ["4090", "A6000"], vram: [">=48"] }))).toEqual([["gamma", ["A6000"]]]);
    expect(filterWorkers(workers, { gpuTypes: ["A100-SXM4-80GB"], vram: ["<24"] })).toEqual([]);
  });

  test("toggling and stored filters", () => {
    expect(toggleValue([], ">=48", ["<24", ">=24", ">=48", ">=80"])).toEqual([">=48"]);
    expect(toggleValue([">=48"], "<24", ["<24", ">=24", ">=48", ">=80"])).toEqual(["<24", ">=48"]);
    expect(toggleValue(["<24", ">=48"], "<24", ["<24", ">=24", ">=48", ">=80"])).toEqual([">=48"]);
    expect(toggleValue(["A6000"], "4090")).toEqual(["4090", "A6000"]);
    expect(parseFilter(JSON.stringify({ gpuTypes: ["4090", 3, "4090"], vram: [">=48", "huge"] }))).toEqual({ gpuTypes: ["4090"], vram: [">=48"] });
    expect(parseFilter("{not json")).toEqual({ gpuTypes: [], vram: [] });
    expect(parseFilter(null)).toEqual({ gpuTypes: [], vram: [] });
  });
});

describe("queue summary", () => {
  const entry = (gpu_name, vram_class, tail_start, head_start, assumed = false) => ({ gpu_name, vram_class, tail_start, head_start, assumed });

  test("best entry: shortest queue, tie → earliest head, unprojectable last", () => {
    const a = entry("X", "<24", T0 + 100, T0 + 50);
    const b = entry("X", "<24", T0 + 100, T0 + 10);
    const c = entry("X", "<24", T0 + 200, T0);
    expect(bestEntry([a, b, c])).toBe(b);
    expect(bestEntry([c, a])).toBe(a);
    expect(bestEntry([entry("X", "<24", null, null), c])).toBe(c);
    expect(bestEntry([entry("X", "<24", null, null)])).toBeNull();
    expect(bestEntry([])).toBeNull();
  });

  test("one row per VRAM class; a free small GPU does not make a mixed worker's large class look free", () => {
    const workers = [
      worker({ name: "mixed", new_job: [entry("NVIDIA RTX PRO 5000 Blackwell", ">=48", T0 + 7200, T0 + 3600), entry("NVIDIA RTX A2000 12GB", "<24", T0, T0)] }),
      worker({ name: "a6000", new_job: [entry("NVIDIA RTX A6000", ">=48", T0 + 7200, T0 + 1800, true)] }),
      worker({ name: "a100", new_job: [entry("NVIDIA A100-SXM4-80GB", ">=80", T0 + 9000, T0 + 9000)] }),
      worker({ name: "off", new_job: [entry("NVIDIA GeForce RTX 3090", ">=24", null, null, true)] }),
    ];
    const rows = queueSummary(workers);
    expect(rows.map((row) => row.key)).toEqual(["<24", ">=24", ">=48", ">=80"]);
    const [small, mid, large, huge] = rows;
    expect(small).toEqual({ key: "<24", workers: 1, tail: { start: T0, assumed: false }, head: { start: T0, assumed: false }, worker: "mixed" });
    // ">=24" includes larger classes but not "<24": the A2000 never counts
    expect(mid.tail.start).toBe(T0 + 7200);
    expect(mid.workers).toBe(4);
    // tie on the shortest queue → the worker with the earlier priority start wins
    expect(large).toEqual({ key: ">=48", workers: 3, tail: { start: T0 + 7200, assumed: true }, head: { start: T0 + 1800, assumed: true }, worker: "a6000" });
    expect(huge).toEqual({ key: ">=80", workers: 1, tail: { start: T0 + 9000, assumed: false }, head: { start: T0 + 9000, assumed: false }, worker: "a100" });
    // type filter narrows the entries
    expect(queueSummary(workers, { gpuTypes: ["PRO 5000 Blackwell"] })[2].worker).toBe("mixed");
    expect(queueSummary(workers, { gpuTypes: ["3090"] })[1]).toEqual({ key: ">=24", workers: 1, tail: null, head: null, worker: null });
    expect(queueSummary([])[0]).toEqual({ key: "<24", workers: 0, tail: null, head: null, worker: null });
  });

  test("lane entry is the GPU's own projection, not its class minimum", () => {
    const own = (tail_start, head_start) => ({ tail_start, head_start, assumed: false });
    const w = worker({
      gpus: [{ ...gpu(0, "A6000", 49140, ">=48"), new_job: own(T0, T0) },
        { ...gpu(1, "A6000", 49140, ">=48"), new_job: own(T0 + 900, T0 + 600) }],
      new_job: [entry("A6000", ">=48", T0, T0)],
    });
    expect(w.gpus.map((g) => laneNewJob(g).tail_start)).toEqual([T0, T0 + 900]);
    expect(laneNewJob(w.gpus[1]).head_start).toBe(T0 + 600);
    expect(laneNewJob({ index: 2, name: "A6000", vram_class: ">=48" })).toBeNull();
  });
});

describe("wait chips", () => {
  const H = 3600;
  test("color buckets at the boundaries", () => {
    expect([-5, 0, 1, 3 * H - 1, 3 * H, 8 * H - 1, 8 * H, DAY - 1, DAY].map(waitTone))
      .toEqual(["now", "now", "lt3h", "lt3h", "lt8h", "lt8h", "lt1d", "lt1d", "d1"]);
    expect([2 * DAY - 1, 2 * DAY, 6 * DAY, 7 * DAY - 1, 7 * DAY, 30 * DAY].map(waitTone))
      .toEqual(["d1", "d2", "d6", "d6", "d7", "d7"]);
    expect(waitTone(null)).toBe("none");
  });

  test("chip text: Now, duration, assumed and unknown", () => {
    expect(waitChip(T0 - 10, T0)).toEqual({ text: "Now", tone: "now" });
    expect(waitChip(T0 + 2 * H + 7 * 60, T0, true)).toEqual({ text: "≈2h 07m", tone: "lt3h" });
    expect(waitChip(T0 + DAY + 3 * H, T0)).toEqual({ text: "1d 3h", tone: "d1" });
    expect(waitChip(null, T0, true)).toEqual({ text: "—", tone: "none" });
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

  test("job details show target cards and declared minimums only when set", () => {
    const shown = Object.fromEntries(jobDetails(job({ gpu_count: 2, gpus: [1, null], min_vram_gb: 40, min_ram_gb: 64, min_cpus: 8 }), T0));
    expect(shown["Target GPUs"]).toBe("1, missing");
    expect(shown["Declared minimums"]).toBe("40 GB VRAM per GPU, 64 GB RAM, 8 CPUs");
    const partial = Object.fromEntries(jobDetails(job({ gpus: null, min_vram_gb: null, min_ram_gb: 1.5, min_cpus: null }), T0));
    expect(partial["Declared minimums"]).toBe("1.5 GB RAM");
    for (const empty of [job(), job({ gpus: null, min_vram_gb: null, min_ram_gb: null, min_cpus: null })]) {
      const labels = jobDetails(empty, T0).map(([label]) => label);
      expect(labels).not.toContain("Target GPUs");
      expect(labels).not.toContain("Declared minimums");
    }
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
