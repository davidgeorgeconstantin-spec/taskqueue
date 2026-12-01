import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { TaskQueue } from "../src/queue.js";
import { Worker, WorkerEvent } from "../src/worker.js";

const dirs: string[] = [];
function makeQueue(): TaskQueue {
  const d = mkdtempSync(join(tmpdir(), "tqw-"));
  dirs.push(d);
  return new TaskQueue(d, {
    now: () => Date.now(),
    compactEvery: 10_000,
    retry: { baseMs: 1, factor: 1, maxMs: 1, jitter: 0 },
  });
}
afterEach(() => {
  while (dirs.length) rmSync(dirs.pop()!, { recursive: true, force: true });
});

async function drain(worker: Worker, queue: TaskQueue, maxWaves = 50): Promise<void> {
  for (let i = 0; i < maxWaves; i++) {
    await worker.tick();
    await worker.idle();
    const s = queue.stats();
    if (s.queued === 0 && s.waiting === 0 && s.running === 0) return;
    // waiting jobs with backoff=1ms resolve on the next wave
    await new Promise((r) => setTimeout(r, 5));
  }
  throw new Error(`queue did not drain: ${JSON.stringify(queue.stats())}`);
}

describe("Worker", () => {
  it("runs a registered handler and marks the job succeeded", async () => {
    const queue = makeQueue();
    const seen: unknown[] = [];
    const worker = new Worker(queue, { pollMs: 999_999 });
    worker.register("work", async (payload) => {
      seen.push(payload);
    });
    queue.enqueue("work", { hello: "world" }, { id: "j1" });
    await drain(worker, queue);
    expect(seen).toEqual([{ hello: "world" }]);
    expect(queue.get("j1")!.state).toBe("succeeded");
    await worker.stop();
  });

  it("retries failing handlers until attempts are exhausted", async () => {
    const queue = makeQueue();
    const events: WorkerEvent[] = [];
    const worker = new Worker(queue, { pollMs: 999_999, onEvent: (e) => events.push(e) });
    let calls = 0;
    worker.register("flaky", async () => {
      calls += 1;
      throw new Error(`attempt ${calls} failed`);
    });
    queue.enqueue("flaky", null, { id: "j", maxAttempts: 3 });
    await drain(worker, queue);
    expect(calls).toBe(3);
    expect(queue.get("j")!.state).toBe("dead");
    expect(queue.get("j")!.lastError).toBe("attempt 3 failed");
    const deadEvents = events.filter((e) => e.type === "dead");
    expect(deadEvents).toHaveLength(1);
    await worker.stop();
  });

  it("marks jobs dead immediately when no handler is registered", async () => {
    const queue = makeQueue();
    const worker = new Worker(queue, { pollMs: 999_999 });
    queue.enqueue("unknown-type", null, { id: "j", maxAttempts: 5 });
    await drain(worker, queue);
    expect(queue.get("j")!.state).toBe("dead");
    expect(queue.get("j")!.lastError).toContain("no handler registered");
    await worker.stop();
  });

  it("respects concurrency: never exceeds N in-flight", async () => {
    const queue = makeQueue();
    let inFlight = 0;
    let peak = 0;
    const worker = new Worker(queue, { concurrency: 3, pollMs: 999_999 });
    worker.register("slow", async () => {
      inFlight += 1;
      peak = Math.max(peak, inFlight);
      await new Promise((r) => setTimeout(r, 20));
      inFlight -= 1;
    });
    for (let i = 0; i < 10; i++) queue.enqueue("slow", null, { id: `j${i}` });
    await drain(worker, queue);
    expect(peak).toBeLessThanOrEqual(3);
    expect(queue.stats().succeeded).toBe(10);
    await worker.stop();
  });

  it("stop() drains in-flight jobs before returning", async () => {
    const queue = makeQueue();
    let finished = false;
    const worker = new Worker(queue, { pollMs: 999_999 });
    worker.register("slow", async () => {
      await new Promise((r) => setTimeout(r, 30));
      finished = true;
    });
    queue.enqueue("slow", null, { id: "j" });
    await worker.tick(); // start the job
    await worker.stop();
    expect(finished).toBe(true);
    expect(queue.get("j")!.state).toBe("succeeded");
  });
});
