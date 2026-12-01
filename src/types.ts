/**
 * Core types for the task queue.
 *
 * Job lifecycle:
 *
 *   queued ──► running ──► succeeded
 *     ▲           │
 *     │           ├─(retryable failure, attempts left)─► waiting (backoff)
 *     │           │                                          │
 *     │           └─(attempts exhausted / fatal)──► dead     │
 *     └──────────────────────────────────────────────────────┘
 *
 * `waiting` jobs become `queued` again once their `runAt` timestamp passes.
 */

export type JobState = "queued" | "running" | "waiting" | "succeeded" | "dead";

export type Handler = (payload: unknown, ctx: JobContext) => Promise<void>;

export interface JobContext {
  jobId: string;
  attempt: number;
  /** Abort signal fired when the worker shuts down mid-job. */
  signal: AbortSignal;
}

export interface Job {
  id: string;
  /** Logical handler name, e.g. "send-email". */
  type: string;
  payload: unknown;
  state: JobState;
  /** Number of attempts started (incremented when a run begins). */
  attempts: number;
  maxAttempts: number;
  /** Epoch ms when a `waiting` job may move back to `queued`. */
  runAt: number;
  createdAt: number;
  updatedAt: number;
  /** Set when the job lands in the dead-letter queue. */
  lastError?: string;
  /** Monotonic priority: lower runs first (ties broken by runAt, then id). */
  priority: number;
}

export interface EnqueueOptions {
  maxAttempts?: number;
  priority?: number;
  /** Delay before the first run (ms). */
  delayMs?: number;
  /** Explicit id — lets callers deduplicate (queue rejects duplicates). */
  id?: string;
}

export interface RetryPolicy {
  /** Base delay in ms for attempt 1's failure. */
  baseMs: number;
  factor: number;
  maxMs: number;
  /** Randomization fraction, e.g. 0.2 → delay ±20%. */
  jitter: number;
}

export const DEFAULT_RETRY: RetryPolicy = {
  baseMs: 1_000,
  factor: 2,
  maxMs: 300_000,
  jitter: 0.2,
};

export class FatalJobError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "FatalJobError";
  }
}
