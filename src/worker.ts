import { Handler, Job } from "./types.js";
import { TaskQueue } from "./queue.js";

export interface WorkerOptions {
  /** Concurrent job executions. Default 1. */
  concurrency?: number;
  /** Idle poll interval in ms. Default 100. */
  pollMs?: number;
  /** Called for observability; defaults to silent. */
  onEvent?: (ev: WorkerEvent) => void;
}

export type WorkerEvent =
  | { type: "start"; job: Job }
  | { type: "success"; job: Job; durationMs: number }
  | { type: "retry"; job: Job; error: string; nextRunAt: number }
  | { type: "dead"; job: Job; error: string };

/**
 * Polling worker pool.
 *
 * - claims jobs from the queue up to `concurrency`
 * - routes each job to its registered handler
 * - resolves success/retry/dead on the queue
 * - `stop()` drains: waits for in-flight jobs, no new claims
 *
 * A registry (rather than a switch) keeps handlers decoupled from the
 * worker: any module can `worker.register("send-email", fn)`.
 */
export class Worker {
  private readonly handlers = new Map<string, Handler>();
  private readonly inFlight = new Set<Promise<void>>();
  private readonly ac = new AbortController();
  private running = false;
  private timer: ReturnType<typeof setInterval> | null = null;
  private readonly concurrency: number;
  private readonly pollMs: number;
  private readonly onEvent: (ev: WorkerEvent) => void;

  constructor(private readonly queue: TaskQueue, opts: WorkerOptions = {}) {
    this.concurrency = Math.max(1, opts.concurrency ?? 1);
    this.pollMs = Math.max(1, opts.pollMs ?? 100);
    this.onEvent = opts.onEvent ?? (() => {});
  }

  register(type: string, handler: Handler): this {
    this.handlers.set(type, handler);
    return this;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.timer = setInterval(() => void this.tick(), this.pollMs);
    // Don't keep the process alive just for the poll timer (tests!).
    this.timer.unref?.();
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.ac.abort(); // signal in-flight handlers to wind down
    await Promise.allSettled([...this.inFlight]);
  }

  /**
   * Claim up to the concurrency cap and await the wave.
   * Used both by the interval loop (started mode) and directly in tests
   * (manual mode — works even before `start()`).
   */
  async tick(): Promise<void> {
    while (this.inFlight.size < this.concurrency) {
      const job = this.queue.claim();
      if (!job) break;
      const p = this.execute(job).finally(() => this.inFlight.delete(p));
      this.inFlight.add(p);
    }
    await Promise.allSettled([...this.inFlight]);
  }

  /** Wait until every in-flight job settles (test helper). */
  async idle(): Promise<void> {
    while (this.inFlight.size > 0) {
      await Promise.allSettled([...this.inFlight]);
    }
  }

  private async execute(job: Job): Promise<void> {
    const started = Date.now();
    this.onEvent({ type: "start", job });
    const handler = this.handlers.get(job.type);
    try {
      if (!handler) throw new Error(`no handler registered for type "${job.type}"`);
      await handler(job.payload, {
        jobId: job.id,
        attempt: job.attempts,
        signal: this.ac.signal,
      });
      this.queue.resolve(job.id);
      this.onEvent({ type: "success", job, durationMs: Date.now() - started });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      const updated = this.queue.resolve(job.id, message);
      if (updated.state === "dead") {
        this.onEvent({ type: "dead", job: updated, error: message });
      } else {
        this.onEvent({ type: "retry", job: updated, error: message, nextRunAt: updated.runAt });
      }
    }
  }
}
