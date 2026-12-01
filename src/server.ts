import { createServer, IncomingMessage, ServerResponse } from "node:http";
import { mkdirSync } from "node:fs";
import { TaskQueue } from "./queue.js";
import { Worker } from "./worker.js";
import { Handler } from "./types.js";

export interface ApiOptions {
  port: number;
  dataDir: string;
  handlers?: Record<string, Handler>;
  concurrency?: number;
}

/**
 * Minimal HTTP API over the queue — no framework on purpose:
 * routing + JSON parsing in ~60 lines keeps the dependency tree empty
 * (only devDeps), which is itself a talking point in code review.
 *
 *   POST /jobs            {type, payload, maxAttempts?, priority?, delayMs?, id?}
 *   GET  /jobs/:id        job record
 *   GET  /jobs            ?state=dead → dead-letter listing
 *   POST /jobs/:id/retry  re-enqueue a dead job
 *   GET  /stats           counters
 *   GET  /healthz         liveness
 */
export function createApi(opts: ApiOptions): {
  server: ReturnType<typeof createServer>;
  queue: TaskQueue;
  worker: Worker;
  listen: () => Promise<number>;
  close: () => Promise<void>;
} {
  mkdirSync(opts.dataDir, { recursive: true });
  const queue = new TaskQueue(opts.dataDir);
  const worker = new Worker(queue, { concurrency: opts.concurrency ?? 2, pollMs: 50 });
  for (const [type, fn] of Object.entries(opts.handlers ?? {})) worker.register(type, fn);
  worker.start();

  const server = createServer((req, res) => {
    void route(req, res, queue).catch((err) => {
      send(res, 500, { error: err instanceof Error ? err.message : String(err) });
    });
  });

  return {
    server,
    queue,
    worker,
    listen: () =>
      new Promise((resolve) => {
        server.listen(opts.port, "0.0.0.0", () => {
          const addr = server.address();
          resolve(typeof addr === "object" && addr ? addr.port : opts.port);
        });
      }),
    close: () =>
      new Promise((resolve, reject) => {
        void worker.stop().then(() => server.close((err) => (err ? reject(err) : resolve())));
      }),
  };
}

async function route(req: IncomingMessage, res: ServerResponse, queue: TaskQueue): Promise<void> {
  const url = new URL(req.url ?? "/", "http://localhost");
  const path = url.pathname;
  const method = req.method ?? "GET";

  if (method === "GET" && path === "/healthz") return send(res, 200, { ok: true });

  if (method === "GET" && path === "/stats") return send(res, 200, queue.stats());

  if (method === "POST" && path === "/jobs") {
    const body = await readJson(req);
    if (typeof body.type !== "string" || body.type.length === 0) {
      return send(res, 400, { error: "type is required" });
    }
    try {
      const job = queue.enqueue(body.type, body.payload ?? null, {
        maxAttempts: num(body.maxAttempts),
        priority: num(body.priority),
        delayMs: num(body.delayMs),
        id: typeof body.id === "string" ? body.id : undefined,
      });
      return send(res, 201, job);
    } catch (err) {
      if (err instanceof Error && err.message.includes("already exists")) {
        return send(res, 409, { error: err.message });
      }
      throw err;
    }
  }

  const jobMatch = path.match(/^\/jobs\/([^/]+)$/);
  if (method === "GET" && jobMatch) {
    const job = queue.get(decodeURIComponent(jobMatch[1]!));
    return job ? send(res, 200, job) : send(res, 404, { error: "not found" });
  }

  const retryMatch = path.match(/^\/jobs\/([^/]+)\/retry$/);
  if (method === "POST" && retryMatch) {
    try {
      return send(res, 200, queue.retryDead(decodeURIComponent(retryMatch[1]!)));
    } catch (err) {
      return send(res, 400, { error: err instanceof Error ? err.message : String(err) });
    }
  }

  if (method === "GET" && path === "/jobs") {
    const state = url.searchParams.get("state");
    if (state === "dead") return send(res, 200, queue.deadLetters());
    return send(res, 400, { error: "supported filter: state=dead" });
  }

  send(res, 404, { error: "not found" });
}

function send(res: ServerResponse, code: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(code, { "content-type": "application/json", "content-length": Buffer.byteLength(payload) });
  res.end(payload);
}

/** Coerce an optional numeric JSON field, rejecting NaN/strings. */
function num(v: unknown): number | undefined {
  if (v === undefined || v === null) return undefined;
  const n = typeof v === "number" ? v : Number(v);
  return Number.isFinite(n) ? n : undefined;
}

function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on("data", (c: Buffer) => {
      size += c.length;
      if (size > 1_000_000) {
        reject(new Error("payload too large"));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on("end", () => {
      if (chunks.length === 0) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")));
      } catch {
        reject(new Error("invalid JSON"));
      }
    });
    req.on("error", reject);
  });
}

// Entrypoint when run directly (`npm start`).
const isMain = process.argv[1] && import.meta.url.endsWith(process.argv[1].split("/").pop() ?? "");
if (isMain) {
  const port = Number(process.env.PORT ?? 8080);
  const dataDir = process.env.DATA_DIR ?? "./data";
  const api = createApi({
    port,
    dataDir,
    handlers: {
      "noop": async () => {},
      "echo": async (payload) => console.log("[echo]", payload),
      "always-fail": async () => {
        throw new Error("boom");
      },
    },
  });
  api.listen().then((p) => console.log(`taskqueue API listening on :${p}`));
}
