import os from 'node:os';
import crypto from 'node:crypto';
import type { WithId } from 'mongodb';
import { config } from '../config.js';
import { getCollections, type MessageDoc } from '../db.js';
import { acquireWorkspaceSlot, setWorkspaceCooldown } from './rateLimiter.js';

const LEASE_MS = 15_000;
const REQUEST_TIMEOUT_MS = 6_000;
const IDLE_POLL_MS = 150;
const CONCURRENCY = 4;

const workerId = `${os.hostname()}-${process.pid}-${crypto.randomBytes(3).toString('hex')}`;

let running = false;
let loops: Promise<void>[] = [];

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function claimNextJob(): Promise<WithId<MessageDoc> | null> {
  const { messages } = await getCollections();
  const now = new Date();
  const lockedUntil = new Date(now.getTime() + LEASE_MS);

  return messages.findOneAndUpdate(
    {
      direction: 'outbound',
      status: 'queued',
      $and: [
        { $or: [{ nextAttemptAt: null }, { nextAttemptAt: { $lte: now } }] },
        { $or: [{ lockedUntil: null }, { lockedUntil: { $lte: now } }] },
      ],
    },
    {
      $set: {
        lockedUntil,
        lockedBy: workerId,
        updatedAt: now,
      },
    },
    {
      sort: { nextAttemptAt: 1, createdAt: 1 },
      returnDocument: 'after',
    },
  );
}

async function rescheduleJob(
  job: WithId<MessageDoc>,
  delayMs: number,
  incrementAttempts: boolean,
): Promise<void> {
  const { messages } = await getCollections();
  const now = new Date();
  const update: Record<string, unknown> = {
    $set: {
      nextAttemptAt: new Date(now.getTime() + delayMs),
      lockedUntil: null,
      lockedBy: null,
      updatedAt: now,
    },
  };
  if (incrementAttempts) {
    update.$inc = { attempts: 1 };
  }
  await messages.updateOne({ _id: job._id, lockedBy: workerId }, update);
}

async function processJob(job: WithId<MessageDoc>): Promise<void> {
  const { messages } = await getCollections();
  const apiKey = config.pigeon.apiKeys[job.workspace];
  if (!apiKey || !job.clientRef) {
    await messages.updateOne(
      { _id: job._id, status: 'queued' },
      { $set: { status: 'failed', lockedUntil: null, lockedBy: null, updatedAt: new Date() } },
    );
    return;
  }

  const slot = await acquireWorkspaceSlot(job.workspace);
  if (!slot.allowed) {
    await rescheduleJob(job, slot.retryAfterMs, false);
    return;
  }

  try {
    const response = await fetch(`${config.pigeon.url}/v1/messages`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${apiKey}`,
        'Idempotency-Key': job.clientRef,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        to: job.contact,
        text: job.text,
        client_ref: job.clientRef,
      }),
      signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
    });

    if (response.ok) {
      const body = (await response.json().catch(() => ({}))) as { id?: string };
      const now = new Date();
      // Monotonic: only transition queued -> sent; never overwrite delivered/failed.
      await messages.updateOne(
        { _id: job._id, status: 'queued' },
        {
          $set: {
            status: 'sent',
            pigeonMessageId: typeof body.id === 'string' ? body.id : job.pigeonMessageId,
            lockedUntil: null,
            lockedBy: null,
            updatedAt: now,
          },
        },
      );
      // Always release lock if a webhook already moved status to delivered/failed while in flight.
      await messages.updateOne(
        { _id: job._id, lockedBy: workerId },
        { $set: { lockedUntil: null, lockedBy: null } },
      );
      return;
    }

    if (response.status === 429) {
      const retryAfterRaw = Number(response.headers.get('retry-after') ?? '1');
      const retryAfterSec = Number.isFinite(retryAfterRaw) && retryAfterRaw > 0 ? retryAfterRaw : 1;
      await setWorkspaceCooldown(job.workspace, retryAfterSec);
      await rescheduleJob(job, Math.ceil(retryAfterSec * 1000) + 50, false);
      return;
    }

    if (response.status >= 500) {
      const backoffMs = Math.min(500 * 2 ** job.attempts, 5000) + Math.floor(Math.random() * 200);
      await rescheduleJob(job, backoffMs, true);
      return;
    }

    // Non-429 4xx: permanent failure.
    await messages.updateOne(
      { _id: job._id, status: 'queued' },
      { $set: { status: 'failed', lockedUntil: null, lockedBy: null, updatedAt: new Date() } },
    );
  } catch {
    // Timeout or network error (e.g. Pigeon 12s hang or outage): retry with Idempotency-Key.
    const backoffMs = Math.min(500 * 2 ** job.attempts, 5000) + Math.floor(Math.random() * 200);
    await rescheduleJob(job, backoffMs, true);
  }
}

async function workerLoop(): Promise<void> {
  while (running) {
    try {
      const job = await claimNextJob();
      if (!job) {
        await sleep(IDLE_POLL_MS);
        continue;
      }
      await processJob(job);
    } catch (err) {
      console.error('outbound worker error', err);
      await sleep(IDLE_POLL_MS);
    }
  }
}

export function startOutboundWorker(): void {
  if (running) return;
  running = true;
  loops = Array.from({ length: CONCURRENCY }, () => workerLoop());
}

export async function stopOutboundWorker(): Promise<void> {
  running = false;
  await Promise.allSettled(loops);
  loops = [];
}
