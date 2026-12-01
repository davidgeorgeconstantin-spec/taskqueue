import { describe, expect, it } from "vitest";
import { backoffDelayMs } from "../src/backoff.js";
import { DEFAULT_RETRY } from "../src/types.js";

describe("backoffDelayMs", () => {
  const noJitter = { ...DEFAULT_RETRY, jitter: 0 };

  it("grows exponentially without jitter", () => {
    expect(backoffDelayMs(1, noJitter)).toBe(1_000);
    expect(backoffDelayMs(2, noJitter)).toBe(2_000);
    expect(backoffDelayMs(3, noJitter)).toBe(4_000);
    expect(backoffDelayMs(4, noJitter)).toBe(8_000);
  });

  it("caps at maxMs", () => {
    expect(backoffDelayMs(20, noJitter)).toBe(noJitter.maxMs);
  });

  it("applies symmetric jitter around the base delay", () => {
    const policy = { ...DEFAULT_RETRY, jitter: 0.2 };
    // random()=0.5 → offset 0 → exact base
    expect(backoffDelayMs(1, policy, () => 0.5)).toBe(1_000);
    // random()=0 → offset = -20%
    expect(backoffDelayMs(1, policy, () => 0)).toBe(800);
    // random()=0.999… → ≈ +20%
    expect(backoffDelayMs(1, policy, () => 0.999)).toBeGreaterThan(1_190);
  });

  it("never returns a negative delay", () => {
    const policy = { baseMs: 10, factor: 1, maxMs: 10, jitter: 1 };
    for (let i = 0; i < 100; i++) {
      expect(backoffDelayMs(1, policy, () => 0)).toBeGreaterThanOrEqual(0);
    }
  });

  it("rejects attempt < 1", () => {
    expect(() => backoffDelayMs(0)).toThrow(RangeError);
  });
});
