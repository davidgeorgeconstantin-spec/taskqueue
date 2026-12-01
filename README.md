# taskqueue

A durable background job queue for Node.js — retries with exponential
backoff + jitter, a dead-letter queue, crash-safe persistence, and a
dependency-free HTTP API.

```
POST /jobs            enqueue  {type, payload, maxAttempts?, priority?, delayMs?, id?}
GET  /jobs/:id        job record (state machine below)
GET  /jobs?state=dead dead-letter listing
POST /jobs/:id/retry  re-enqueue a dead job with fresh attempt budget
GET  /stats           counters          GET /healthz  liveness
```

## Why this project exists

Most "add a queue" tutorials hand-wave the three questions that matter in
production:

1. **What happens when the process dies mid-job?**
2. **What happens when a handler keeps failing?**
3. **How fast do I burn retries on a downstream outage?**

This repo answers all three concretely, with tests.

## Architecture

```
                ┌─────────────────────────────────────────────┐
 HTTP API ────► │  TaskQueue                                  │
 (node:http)    │   ready[]   priority-ordered runnable ids   │
                │   delayed[] backoff-ordered waiting ids     │
                │   Map<id, Job>  in-memory state             │
                │   queue.journal.jsonl  append-only log      │
                └───────────────┬─────────────────────────────┘
                                │ claim() / resolve()
                ┌───────────────▼─────────────────────────────┐
                │  Worker pool (concurrency N)                │
                │   registry: type → Handler                  │
                │   AbortController for graceful stop()       │
                └─────────────────────────────────────────────┘
```

### Job state machine

```
queued ──claim──► running ──ok──────────► succeeded
  ▲                  │
  │                  ├─fail, attempts left─► waiting ──due──┐
  │                  │                     (backoff)        │
  │                  └─fail, no attempts left─► dead ◄──────┘
  └────────── POST /jobs/:id/retry ────────────┘
```

### Design decisions (the interview-grade part)

**1. Journal is the truth, memory is a cache.**
Every transition (`enqueue`, `transition`, `retry`, periodic `snapshot`)
is appended as one JSONL line. On boot we replay the log to rebuild
memory. Append + fsync-by-OS keeps writes cheap; periodic **compaction**
rewrites the file as a single snapshot line so it never grows without
bound. Torn tail lines (crash mid-write) are detected by JSON.parse
failure and ignored — at-least-once semantics.

**2. At-least-once delivery, so handlers must be idempotent.**
Jobs found in `running` after a crash are requeued on replay. We do *not*
claim exactly-once: it requires distributed transactions that aren't worth
it for a single-process queue. The README-level contract with handler
authors is explicit: *make your side effects idempotent* (upsert by
job id, or use an idempotency key in the payload).

**3. Exponential backoff with full jitter.**
`delay = clamp(base × factor^(attempt−1), maxMs) ± jitter`. Jitter
preposes the thundering-herd problem: when a database blip fails 500 jobs
simultaneously, symmetric jitter spreads the retry wave instead of
re-stamping the outage. `random` is injectable so tests are deterministic.

**4. Dead-letter queue is a first-class citizen.**
When attempts are exhausted the job parks in `dead` with its last error
attached — visible via `GET /jobs?state=dead`, recoverable via
`POST /jobs/:id/retry`. Poison messages stop consuming retries and start
consuming *attention*.

**5. Priority + FIFO fairness.**
`ready[]` is kept sorted by `(priority, runAt, id)`. `claim()` picks the
highest-priority job that is actually *due* (so `delayMs` never violates
priority order). Lower number = higher priority, matching every queue
from SQS to Kafka's concept of ordering keys.

**6. Zero runtime dependencies.**
`node:http`, `node:fs` — the API layer is ~150 lines of routing. Fewer
deps = smaller supply-chain surface and a codebase you can actually read
in one sitting. Dev-deps only: TypeScript, Vitest, tsx.

**7. Graceful shutdown.**
`worker.stop()` aborts an `AbortController` (handlers may observe
`ctx.signal`) and awaits all in-flight promises — no job is abandoned in
`running` state while the process can still run code.

## Failure modes covered by tests (29 total)

| Scenario | Behaviour |
|---|---|
| handler throws, attempts left | job → `waiting`, backoff, retried when due |
| handler throws, attempts exhausted | job → `dead` with `lastError` |
| no handler registered for type | job → `dead` (config errors don't retry forever) |
| duplicate `id` on enqueue | `409 Conflict` / `DuplicateJobError` |
| crash with job in `running` | replay requeues it (at-least-once) |
| journal tail torn mid-write | partial line ignored, rest replays |
| journal compacted to snapshot | full state recovers |
| delayed job not yet due | `claim()` skips it, runs after `runAt` |
| concurrency limit | never more than N jobs in flight |
| `stop()` during execution | in-flight job finishes before return |

## Run it

```bash
npm install
npm test            # 29 tests
npm run typecheck
npm start           # API on :8080, data in ./data

# try it
curl -s -X POST localhost:8080/jobs -d '{"type":"echo","payload":{"hi":1}}'
curl -s localhost:8080/stats
curl -s "localhost:8080/jobs?state=dead"
```

## Stack

TypeScript (strict, ESM) · Node 20 · `node:http` · JSONL journal ·
Vitest · tsc · GitHub Actions CI (`.github/workflows/ci.yml`)

## Roadmap

- [ ] Visibility timeout: reclaim jobs whose worker died without journaling
- [ ] Scheduled/cron jobs (`runAt` in the future is already supported)
- [ ] Per-type rate limiting against downstreams
- [ ] Prometheus `/metrics` exposition
- [ ] Multi-process mode: lease-based claiming over the journal
