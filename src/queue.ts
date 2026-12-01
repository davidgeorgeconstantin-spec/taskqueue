import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import {
  DEFAULT_RETRY,
  EnqueueOptions,
  Job,
  JobState,
  RetryPolicy,
} from "./types.js";
import { backoffDelayMs } from "./backoff.js";

export class DuplicateJobError extends Error {
  constructor(id: string) {
    super(`job ${id} already exists`);
    this.name = "DuplicateJobError";
  }
}

export interface QueueStats {
  queued: number;
  waiting: number;
  running: number;
  succeeded: number;
  dead: number;
  total: number;
}

/**
 * Durable FIFO+priority job queue.
 *
 * Concurrency model
 * -----------------
 * Single-process, single-threaded (Node) — all mutations are synchronous
 * and therefore atomic w.r.t. each other. Durability comes from an
 * append-only JSONL journal of state transitions; on boot we replay the
 * journal to rebuild memory. Periodic compaction rewrites the journal so
 * it never grows unboundedly.
 *
 * This is the same "log is the truth, memory is a cache" idea used by the
 * realtime-board project, applied to job lifecycle transitions instead of
 * board events.
 */
export class TaskQueue {
  private readonly jobs = new Map<string, Job>();
  /** ids in "queued" state, ordered by (priority, runAt, id). */
  private readonly ready: string[] = [];
  /** ids in "waiting" (backoff) state, ordered by runAt. */
  private readonly delayed: string[] = [];
  private readonly journalPath: string;
  private readonly compactEvery: number;
  private opsSinceCompact = 0;
  private readonly retry: RetryPolicy;
  private readonly now: () => number;
  private seq = 0;

  constructor(
    dataDir: string,
    opts: { retry?: RetryPolicy; compactEvery?: number; now?: () => number } = {},
  ) {
    mkdirSync(dataDir, { recursive: true });
    this.journalPath = join(dataDir, "queue.journal.jsonl");
    this.compactEvery = opts.compactEvery ?? 1_000;
    this.retry = opts.retry ?? DEFAULT_RETRY;
    this.now = opts.now ?? Date.now;
    this.replay();
  }

  /* ------------------------------ public API ----------------------------- */

  enqueue(type: string, payload: unknown, opts: EnqueueOptions = {}): Job {
    const id = opts.id ?? `job_${this.now().toString(36)}_${(++this.seq).toString(36)}`;
    if (this.jobs.has(id)) throw new DuplicateJobError(id);
    const t = this.now();
    const job: Job = {
      id,
      type,
      payload,
      state: "queued",
      attempts: 0,
      maxAttempts: opts.maxAttempts ?? 3,
      runAt: t + (opts.delayMs ?? 0),
      createdAt: t,
      updatedAt: t,
      priority: opts.priority ?? 0,
    };
    this.jobs.set(id, job);
    this.markReady(job);
    this.journal({ op: "enqueue", job });
    return job;
  }

  get(id: string): Job | undefined {
    return this.jobs.get(id);
  }

  /**
   * Claim the next runnable job: promotes due `waiting` jobs, picks the
   * best `queued` job, flips it to `running`. Returns null when idle.
   */
  claim(): Job | null {
    this.promoteDue();
    const t = this.now();
    // `ready` is sorted by priority; pick the highest-priority job that is
    // actually due (runAt ≤ now — handles enqueue delayMs).
    const idx = this.ready.findIndex((id) => this.jobs.get(id)!.runAt <= t);
    if (idx === -1) return null;
    const id = this.ready.splice(idx, 1)[0]!;
    const job = this.jobs.get(id)!;
    job.state = "running";
    job.attempts += 1;
    job.updatedAt = this.now();
    this.journal({ op: "transition", id, state: "running" });
    return job;
  }

  /**
   * Resolve a claimed job.
   *  - success → `succeeded`
   *  - failure with attempts left → `waiting` with exponential backoff
   *  - failure with no attempts left → `dead` (dead-letter queue)
   */
  resolve(id: string, error?: string): Job {
    const job = this.mustGet(id);
    if (job.state !== "running") {
      throw new Error(`job ${id} is ${job.state}, expected running`);
    }
    const t = this.now();
    job.updatedAt = t;

    if (error === undefined) {
      job.state = "succeeded";
      this.journal({ op: "transition", id, state: "succeeded" });
      return job;
    }

    job.lastError = error;
    if (job.attempts >= job.maxAttempts) {
      job.state = "dead";
      this.journal({ op: "transition", id, state: "dead", error });
      return job;
    }

    job.state = "waiting";
    job.runAt = t + backoffDelayMs(job.attempts, this.retry);
    this.markDelayed(job);
    this.journal({ op: "transition", id, state: "waiting", error, runAt: job.runAt });
    return job;
  }

  stats(): QueueStats {
    const s: QueueStats = { queued: 0, waiting: 0, running: 0, succeeded: 0, dead: 0, total: 0 };
    for (const j of this.jobs.values()) {
      s[j.state] += 1;
      s.total += 1;
    }
    return s;
  }

  /** Dead-letter queue listing (newest errors first). */
  deadLetters(limit = 100): Job[] {
    return [...this.jobs.values()]
      .filter((j) => j.state === "dead")
      .sort((a, b) => b.updatedAt - a.updatedAt)
      .slice(0, limit);
  }

  /** Re-enqueue a dead job with a fresh attempt budget. */
  retryDead(id: string, extraAttempts = 1): Job {
    const job = this.mustGet(id);
    if (job.state !== "dead") throw new Error(`job ${id} is ${job.state}, expected dead`);
    job.state = "queued";
    job.maxAttempts = job.attempts + extraAttempts;
    job.runAt = this.now();
    job.updatedAt = this.now();
    this.markReady(job);
    this.journal({ op: "retry", id });
    return job;
  }

  /* ------------------------------ internals ------------------------------ */

  private mustGet(id: string): Job {
    const job = this.jobs.get(id);
    if (!job) throw new Error(`unknown job ${id}`);
    return job;
  }

  private markReady(job: Job): void {
    this.ready.push(job.id);
    this.sortReady();
  }

  private markDelayed(job: Job): void {
    this.delayed.push(job.id);
    this.delayed.sort((a, b) => {
      const ja = this.jobs.get(a)!;
      const jb = this.jobs.get(b)!;
      return ja.runAt - jb.runAt || (ja.id < jb.id ? -1 : 1);
    });
  }

  private sortReady(): void {
    this.ready.sort((a, b) => {
      const ja = this.jobs.get(a)!;
      const jb = this.jobs.get(b)!;
      return ja.priority - jb.priority || ja.runAt - jb.runAt || (a < b ? -1 : 1);
    });
  }

  private promoteDue(): void {
    const t = this.now();
    while (this.delayed.length > 0) {
      const id = this.delayed[0]!;
      const job = this.jobs.get(id)!;
      if (job.runAt > t) break;
      this.delayed.shift();
      if (job.state !== "waiting") continue;
      job.state = "queued";
      job.updatedAt = t;
      this.markReady(job);
      this.journal({ op: "transition", id, state: "queued" });
    }
  }

  private journal(entry: unknown): void {
    appendFileSync(this.journalPath, `${JSON.stringify(entry)}\n`, "utf8");
    this.opsSinceCompact += 1;
    if (this.opsSinceCompact >= this.compactEvery) this.compact();
  }

  /** Rewrite the journal as one snapshot line — bounds file size. */
  private compact(): void {
    const tmp = `${this.journalPath}.tmp`;
    const lines = [`{"op":"snapshot","jobs":${JSON.stringify([...this.jobs.values()])}}`];
    writeFileSync(tmp, `${lines.join("\n")}\n`, "utf8");
    renameSync(tmp, this.journalPath);
    this.opsSinceCompact = 0;
  }

  private replay(): void {
    if (!existsSync(this.journalPath)) return;
    const raw = readFileSync(this.journalPath, "utf8");
    for (const line of raw.split("\n")) {
      if (!line.trim()) continue;
      let entry: { op: string; job?: Job; jobs?: Job[]; id?: string; state?: JobState; runAt?: number };
      try {
        entry = JSON.parse(line);
      } catch {
        break; // torn tail write — ignore the rest
      }
      switch (entry.op) {
        case "snapshot":
          for (const j of entry.jobs ?? []) this.restore(j);
          break;
        case "enqueue":
          if (entry.job) this.restore(entry.job);
          break;
        case "transition": {
          const job = this.jobs.get(entry.id!);
          if (!job || !entry.state) break;
          job.state = entry.state;
          job.updatedAt = this.now();
          if (entry.state === "waiting") {
            job.runAt = entry.runAt ?? job.runAt;
            this.markDelayed(job);
          } else if (entry.state === "queued") {
            this.markReady(job);
          }
          break;
        }
        case "retry": {
          const job = this.jobs.get(entry.id!);
          if (job) {
            job.state = "queued";
            job.maxAttempts = job.attempts + 1;
            job.runAt = this.now();
            this.markReady(job);
          }
          break;
        }
        default:
          break;
      }
    }
    // Jobs stuck in `running` after a crash: requeue them — at-least-once
    // delivery semantics (handlers must be idempotent, documented in README).
    for (const job of this.jobs.values()) {
      if (job.state === "running") {
        job.state = "queued";
        job.updatedAt = this.now();
        this.markReady(job);
      }
    }
  }

  private restore(job: Job): void {
    this.jobs.set(job.id, job);
    if (job.state === "queued") this.markReady(job);
    else if (job.state === "waiting") this.markDelayed(job);
  }
}
