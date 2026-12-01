import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createApi } from "../src/server.js";

describe("HTTP API", () => {
  const dir = mkdtempSync(join(tmpdir(), "tqa-"));
  let base = "";
  let api: ReturnType<typeof createApi>;

  beforeAll(async () => {
    api = createApi({
      port: 0, // ephemeral
      dataDir: dir,
      concurrency: 2,
      handlers: {
        "sum": async (payload) => {
          const nums = payload as number[];
          if (nums.some((n) => typeof n !== "number")) throw new Error("bad payload");
        },
        "fail-once": async () => {
          throw new Error("transient");
        },
      },
    });
    const port = await api.listen();
    base = `http://127.0.0.1:${port}`;
  });

  afterAll(async () => {
    await api.close();
    rmSync(dir, { recursive: true, force: true });
  });

  const post = (path: string, body: unknown) =>
    fetch(`${base}${path}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
    });

  it("GET /healthz → ok", async () => {
    const res = await fetch(`${base}/healthz`);
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ ok: true });
  });

  it("POST /jobs validates type and returns 400 without it", async () => {
    const res = await post("/jobs", { payload: {} });
    expect(res.status).toBe(400);
    expect((await res.json()).error).toContain("type is required");
  });

  it("POST /jobs creates, GET /jobs/:id fetches, job executes", async () => {
    const res = await post("/jobs", { type: "sum", payload: [1, 2, 3], id: "sum-1" });
    expect(res.status).toBe(201);
    const created = (await res.json()) as { id: string; state: string };
    expect(created.id).toBe("sum-1");

    // wait for the worker to execute
    let state = "";
    for (let i = 0; i < 100 && state !== "succeeded"; i++) {
      await new Promise((r) => setTimeout(r, 20));
      const j = (await (await fetch(`${base}/jobs/sum-1`)).json()) as { state: string };
      state = j.state;
    }
    expect(state).toBe("succeeded");
  });

  it("duplicate id → 409", async () => {
    const res = await post("/jobs", { type: "sum", payload: [1], id: "sum-1" });
    expect(res.status).toBe(409);
  });

  it("unknown job → 404", async () => {
    const res = await fetch(`${base}/jobs/nope`);
    expect(res.status).toBe(404);
  });

  it("failing job dead-letters, appears in state=dead, can be retried", async () => {
    await post("/jobs", { type: "fail-once", payload: null, id: "bad-1", maxAttempts: 1 });
    let state = "";
    for (let i = 0; i < 100 && state !== "dead"; i++) {
      await new Promise((r) => setTimeout(r, 20));
      const j = (await (await fetch(`${base}/jobs/bad-1`)).json()) as { state: string };
      state = j.state;
    }
    expect(state).toBe("dead");

    const dead = (await (await fetch(`${base}/jobs?state=dead`)).json()) as Array<{ id: string }>;
    expect(dead.map((d) => d.id)).toContain("bad-1");

    const retry = await post("/jobs/bad-1/retry", {});
    expect(retry.status).toBe(200);
    const retried = (await retry.json()) as { state: string };
    expect(retried.state).toBe("queued");

    // let the retried attempt run and die again (attempts budget: 1 + 1)
    let restate = "";
    for (let i = 0; i < 100 && restate !== "dead"; i++) {
      await new Promise((r) => setTimeout(r, 20));
      const j = (await (await fetch(`${base}/jobs/bad-1`)).json()) as { state: string };
      restate = j.state;
    }
    expect(restate).toBe("dead");
  });

  it("GET /stats returns counters", async () => {
    const stats = (await (await fetch(`${base}/stats`)).json()) as { total: number; dead: number };
    expect(stats.total).toBeGreaterThanOrEqual(2); // sum-1 + bad-1 (duplicate rejected)
    expect(stats.dead).toBeGreaterThanOrEqual(1);
  });
});
