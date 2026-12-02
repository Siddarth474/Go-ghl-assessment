import { getRedis } from '../redis.js';

const BUCKET_CAPACITY = 8;
const REFILL_PER_SEC = 4;

// Atomic Redis Lua script: checks 429 cooldown, refills token bucket, and consumes 1 token if available.
const ACQUIRE_SLOT_LUA = `
local cooldownKey = KEYS[1]
local bucketKey = KEYS[2]
local nowMs = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local refillPerSec = tonumber(ARGV[3])

local cooldownUntil = tonumber(redis.call('GET', cooldownKey) or '0')
if cooldownUntil > nowMs then
  return {0, cooldownUntil - nowMs}
end

local data = redis.call('HMGET', bucketKey, 'tokens', 'ts')
local tokens = tonumber(data[1])
local lastTs = tonumber(data[2])

if not tokens or not lastTs then
  tokens = capacity
  lastTs = nowMs
else
  local elapsedSec = math.max(0, (nowMs - lastTs) / 1000.0)
  tokens = math.min(capacity, tokens + elapsedSec * refillPerSec)
  lastTs = nowMs
end

if tokens < 1.0 then
  local waitMs = math.ceil(((1.0 - tokens) / refillPerSec) * 1000.0)
  redis.call('HMSET', bucketKey, 'tokens', tostring(tokens), 'ts', tostring(lastTs))
  redis.call('PEXPIRE', bucketKey, 60000)
  return {0, math.max(50, waitMs)}
end

tokens = tokens - 1.0
redis.call('HMSET', bucketKey, 'tokens', tostring(tokens), 'ts', tostring(lastTs))
redis.call('PEXPIRE', bucketKey, 60000)
return {1, 0}
`;

export type SlotResult =
  | { allowed: true }
  | { allowed: false; retryAfterMs: number };

/**
 * Attempts to acquire one outbound send slot for `workspace` from the shared Redis limiter.
 */
export async function acquireWorkspaceSlot(workspace: string): Promise<SlotResult> {
  const redis = getRedis();
  const nowMs = Date.now();
  const cooldownKey = `pigeon:cooldown:${workspace}`;
  const bucketKey = `pigeon:bucket:${workspace}`;

  const res = (await redis.eval(
    ACQUIRE_SLOT_LUA,
    2,
    cooldownKey,
    bucketKey,
    String(nowMs),
    String(BUCKET_CAPACITY),
    String(REFILL_PER_SEC),
  )) as [number, number];

  if (Number(res[0]) === 1) {
    return { allowed: true };
  }
  return { allowed: false, retryAfterMs: Math.max(50, Number(res[1]) || 250) };
}

/**
 * Records a 429 Retry-After cooldown for `workspace` in Redis so all instances pause sending.
 */
export async function setWorkspaceCooldown(
  workspace: string,
  retryAfterSeconds: number,
): Promise<void> {
  const redis = getRedis();
  const delayMs = Math.max(250, Math.ceil(retryAfterSeconds * 1000) + 50);
  const untilMs = Date.now() + delayMs;
  const cooldownKey = `pigeon:cooldown:${workspace}`;
  await redis.set(cooldownKey, String(untilMs), 'PX', delayMs + 5000);
}

/**
 * Clears all Pigeon rate-limit keys in Redis (used by `/__grader/reset`).
 */
export async function resetRateLimiter(): Promise<void> {
  const redis = getRedis();
  const keys = await redis.keys('pigeon:*');
  if (keys.length > 0) {
    await redis.del(...keys);
  }
}
