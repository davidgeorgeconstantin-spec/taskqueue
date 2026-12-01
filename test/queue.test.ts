import { mkdtempSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { DuplicateJobError, TaskQueue } from "../src/queue.js";

const dirs: string[] = [];
let clock = 1_000_000;

function makeQueue(compactEvery = 1000): TaskQueue {
  const d = mkdtempSync(join(tmpdir(), "tq-"));
  dirs.push(d);
  return new TaskQueue(d, {
    now: () => clock,
    compactEvery,
    retry: { baseMs: 100, factor: 2, maxMs: 10_000, jitter: 0 },
  });
}

afterEach(() => {
  while (dirs.length) rmSync(dirs.pop()!, { recursive: true, force: true });
  clock = 1_000_000;
});

describe("TaskQueue", () => {
  it("enqueues and claims FIFO for equal priority", () => {
    const q = makeQueue();
    q.enqueue("t", { n: 1 }, { id: "a" });
    q.enqueue("t", { n: 2 }, { id: "b" });
    expect(q.claim()?.id).toBe("a");
    expect(q.claim()?.id).toBe("b");
    expect(q.claim()).toBeNull();
  });

  it("lower priority number runs first", () => {
    const q = makeQueue();
    q.enqueue("t", null, { id: "normal", priority: 0 });
    q.enqueue("t", null, { id: "urgent", priority: -1 });
    q.enqueue("t", null, { id: "bulk", priority: 5 });
    expect(q.claim()?.id).toBe("urgent");
    expect(q.claim()?.id).toBe("normal");
    expect(q.claim()?.id).toBe("bulk");
  });

  it("rejects duplicate ids", () => {
    const q = makeQueue();
    q.enqueue("t", null, { id: "dup" });
    expect(() => q.enqueue("t", null, { id: "dup" })).toThrow(DuplicateJobError);
  });

  it("increments attempts on claim and dead-letters after maxAttempts", () => {
    const q = makeQueue();
    q.enqueue("t", null, { id: "j", maxAttempts: 2 });

    const j1 = q.claim()!;
    expect(j1.attempts).toBe(1);
    const r1 = q.resolve("j", "fail 1");
    expect(r1.state).toBe("waiting");

    // Advance past backoff (100ms * 2^0).
    clock += 500;
    const j2 = q.claim()!;
    expect(j2.attempts).toBe(2);
    const r2 = q.resolve("j", "fail 2");
    expect(r2.state).toBe("dead");
    expect(r2.lastError).toBe("fail 2");
    expect(q.deadLetters().map((d) => d.id)).toEqual(["j"]);
  });

  it("respects delayMs before first run", () => {
    const q = makeQueue();
    q.enqueue("t", null, { id: "later", delayMs: 1_000 });
    expect(q.claim()).toBeNull();
    clock += 1_001;
    expect(q.claim()?.id).toBe("later");
  });

  it("success path marks succeeded", () => {
    const q = makeQueue();
    q.enqueue("t", null, { id: "ok" });
    q.claim();
    expect(q.resolve("ok").state).toBe("succeeded");
    expect(q.stats().succeeded).toBe(1);
    expect(q.claim()).toBeNull();
  });

  it("refuses to resolve a job that is not running", () => {
    const q = makeQueue();
    q.enqueue("t", null, { id: "x" });
    expect(() => q.resolve("x")).toThrow(/expected running/);
    expect(() => q.resolve("ghost")).toThrow(/unknown job/);
  });

  it("retryDead restores a dead job with fresh budget", () => {
    const q = makeQueue();
    q.enqueue("t", null, { id: "j", maxAttempts: 1 });
    q.claim();
    q.resolve("j", "fatal");
    expect(q.get("j")!.state).toBe("dead");
    q.retryDead("j");
    const job = q.get("j")!;
    expect(job.state).toBe("queued");
    expect(job.maxAttempts).toBe(2);
    expect(q.claim()?.id).toBe("j");
  });

  it("recovers from a compacted snapshot journal", () => {
    const d = mkdtempSync(join(tmpdir(), "tq-"));
    dirs.push(d);
    const q1 = new TaskQueue(d, { now: () => clock, compactEvery: 3 });
    q1.enqueue("t", { a: 1 }, { id: "one" });
    q1.enqueue("t", { a: 2 }, { id: "two" });
    q1.enqueue("t", { a: 3 }, { id: "three" }); // triggers compaction (3 ops)
    const claimed = q1.claim()!;
    q1.resolve(claimed.id);

    const q2 = new TaskQueue(d, { now: () => clock });
    expect(q2.stats().total).toBe(3);
    expect(q2.get("two")?.payload).toEqual({ a: 2 });
    expect(["queued", "succeeded"]).toContain(q2.get("one")!.state);
  });

  it("survives restart via journal replay", () => {
    const d = mkdtempSync(join(tmpdir(), "tq-"));
    dirs.push(d);
    const q1 = new TaskQueue(d, { now: () => clock, retry: { baseMs: 1, factor: 1, maxMs: 1, jitter: 0 } });
    q1.enqueue("t", { v: 42 }, { id: "persist", priority: 2 });
    q1.enqueue("t", null, { id: "done" });
    q1.claim(); // claims 'done' (priority 0 < 2)... actually order: done first
    // Resolve whatever is running, then enqueue one more.
    const running = q1.get("done")!;
    if (running.state === "running") q1.resolve("done");
    q1.enqueue("t", { v: 7 }, { id: "after" });

    const q2 = new TaskQueue(d, { now: () => clock, retry: { baseMs: 1, factor: 1, maxMs: 1, jitter: 0 } });
    expect(q2.get("persist")?.payload).toEqual({ v: 42 });
    expect(q2.get("done")?.state).toBe("succeeded");
    expect(q2.get("after")?.state).toBe("queued");
    expect(q2.stats().total).toBe(3);
  });

  it("requeues jobs stuck in running after a crash (at-least-once)", () => {
    const d = mkdtempSync(join(tmpdir(), "tq-"));
    dirs.push(d);
    const q1 = new TaskQueue(d, { now: () => clock });
    q1.enqueue("t", null, { id: "stuck" });
    q1.claim(); // left in 'running' — simulates a crash

    const q2 = new TaskQueue(d, { now: () => clock });
    expect(q2.get("stuck")!.state).toBe("queued");
    expect(q2.claim()?.id).toBe("stuck");
  });

  it("compaction keeps the journal bounded", () => {
    const d = mkdtempSync(join(tmpdir(), "tq-"));
    dirs.push(d);
    const q = new TaskQueue(d, { now: () => clock, compactEvery: 10 });
    for (let i = 0; i < 25; i++) q.enqueue("t", null, { id: `j${i}` });
    const size = statSync(join(d, "queue.journal.jsonl")).size;
    // 25 enqueues with compactEvery=10 → compaction ran ≥2×, file must be
    // far smaller than 25 full enqueue lines appended without compaction.
    const lines = readFileSync(join(d, "queue.journal.jsonl"), "utf8").trim().split("\n");
    expect(lines.length).toBeLessThan(15);
    expect(size).toBeGreaterThan(0);
  });
});
