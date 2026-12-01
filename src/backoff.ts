import { DEFAULT_RETRY, RetryPolicy } from "./types.js";

/**
 * Exponential backoff with full-jitter.
 *
 *   delay(attempt) = clamp(base * factor^(attempt-1), maxMs) ± jitter
 *
 * `random` is injectable so tests are deterministic (a classic
 * "make the clock and the dice injectable" move).
 */
export function backoffDelayMs(
  attempt: number,
  policy: RetryPolicy = DEFAULT_RETRY,
  random: () => number = Math.random,
): number {
  if (attempt < 1) throw new RangeError("attempt must be >= 1");
  const raw = policy.baseMs * Math.pow(policy.factor, attempt - 1);
  const capped = Math.min(raw, policy.maxMs);
  const jitterSpan = capped * policy.jitter;
  // random() ∈ [0,1) → offset ∈ [-jitterSpan, +jitterSpan)
  const offset = (random() * 2 - 1) * jitterSpan;
  return Math.max(0, Math.round(capped + offset));
}
