import crypto from 'node:crypto';
import type { Request, Response } from 'express';
import { config } from '../config.js';
import { getCollections } from '../db.js';
import { isKnownWorkspace } from '../services/inbox.js';

const MAX_TIMESTAMP_DRIFT_SECONDS = 300;

function isDuplicateKeyError(err: unknown): boolean {
  return (
    typeof err === 'object' &&
    err !== null &&
    'code' in err &&
    (err as { code?: unknown }).code === 11000
  );
}

/**
 * Verifies Pigeon's `x-pigeon-signature: t=<unix>,v1=<hex>` header against the raw request body
 * and enforces the 5-minute replay window.
 */
export function verifyPigeonSignature(
  rawBody: Buffer,
  signatureHeader: string | undefined,
  secret: string,
  nowSeconds = Math.floor(Date.now() / 1000),
): boolean {
  if (!signatureHeader) return false;

  let timestampStr: string | undefined;
  let v1Hex: string | undefined;

  for (const part of signatureHeader.split(',')) {
    const eqIdx = part.indexOf('=');
    if (eqIdx === -1) continue;
    const key = part.slice(0, eqIdx).trim();
    const val = part.slice(eqIdx + 1).trim();
    if (key === 't') timestampStr = val;
    if (key === 'v1') v1Hex = val;
  }

  if (!timestampStr || !v1Hex || !/^\d+$/.test(timestampStr)) {
    return false;
  }
  if (!/^[0-9a-fA-F]{64}$/.test(v1Hex)) {
    return false;
  }

  const timestamp = Number(timestampStr);
  if (Math.abs(nowSeconds - timestamp) > MAX_TIMESTAMP_DRIFT_SECONDS) {
    return false;
  }

  const expectedHex = crypto
    .createHmac('sha256', secret)
    .update(`${timestampStr}.`)
    .update(rawBody)
    .digest('hex');

  const actualBuf = Buffer.from(v1Hex, 'hex');
  const expectedBuf = Buffer.from(expectedHex, 'hex');
  if (actualBuf.length !== expectedBuf.length) {
    return false;
  }

  return crypto.timingSafeEqual(actualBuf, expectedBuf);
}

export async function handlePigeonWebhook(req: Request, res: Response): Promise<void> {
  const rawBody = Buffer.isBuffer(req.body)
    ? req.body
    : Buffer.from(typeof req.body === 'string' ? req.body : '');

  const sigHeader = req.header('x-pigeon-signature');
  if (!verifyPigeonSignature(rawBody, sigHeader, config.pigeon.webhookSecret)) {
    res.status(401).json({ error: 'invalid signature' });
    return;
  }

  let event: Record<string, unknown>;
  try {
    const parsed: unknown = JSON.parse(rawBody.toString('utf8'));
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      res.status(400).json({ error: 'invalid payload' });
      return;
    }
    event = parsed as Record<string, unknown>;
  } catch {
    res.status(400).json({ error: 'invalid json' });
    return;
  }

  const eventType = event.type;
  const workspace = event.workspace;
  if (typeof eventType !== 'string' || typeof workspace !== 'string') {
    res.status(400).json({ error: 'missing type or workspace' });
    return;
  }

  if (!isKnownWorkspace(workspace)) {
    res.status(200).json({ ok: true, ignored: 'unknown_workspace' });
    return;
  }

  const { conversations, messages } = await getCollections();
  const now = new Date();

  if (eventType === 'message.inbound') {
    const data = event.data as Record<string, unknown> | undefined;
    if (
      !data ||
      typeof data.message_id !== 'string' ||
      typeof data.from !== 'string' ||
      typeof data.text !== 'string'
    ) {
      res.status(400).json({ error: 'invalid inbound data' });
      return;
    }

    const occurredAtRaw =
      typeof event.occurred_at === 'string' ? new Date(event.occurred_at) : now;
    const occurredAt = Number.isNaN(occurredAtRaw.getTime()) ? now : occurredAtRaw;

    await conversations.updateOne(
      { workspace, contact: data.from },
      {
        $max: { lastActivityAt: occurredAt },
        $set: { updatedAt: now },
        $setOnInsert: {
          workspace,
          contact: data.from,
          assignee: null,
          status: 'open',
          createdAt: now,
        },
      },
      { upsert: true },
    );

    try {
      await messages.insertOne({
        workspace,
        contact: data.from,
        direction: 'inbound',
        text: data.text,
        pigeonMessageId: data.message_id,
        clientRef: null,
        status: 'received',
        occurredAt,
        createdAt: now,
        updatedAt: now,
        attempts: 0,
        nextAttemptAt: null,
        lockedUntil: null,
        lockedBy: null,
      });
    } catch (err) {
      if (!isDuplicateKeyError(err)) {
        throw err;
      }
    }

    res.status(200).json({ ok: true });
    return;
  }

  if (eventType === 'message.status') {
    const data = event.data as Record<string, unknown> | undefined;
    const status = data?.status;
    const clientRef = data?.client_ref;
    if (
      !data ||
      typeof clientRef !== 'string' ||
      (status !== 'sent' && status !== 'delivered' && status !== 'failed')
    ) {
      res.status(400).json({ error: 'invalid status data' });
      return;
    }

    const allowedPriorStatuses =
      status === 'sent' ? (['queued'] as const) : (['queued', 'sent'] as const);

    const setFields: Record<string, unknown> = {
      status,
      updatedAt: now,
      lockedUntil: null,
      lockedBy: null,
    };
    if (typeof data.message_id === 'string') {
      setFields.pigeonMessageId = data.message_id;
    }

    await messages.updateOne(
      {
        workspace,
        direction: 'outbound',
        clientRef,
        status: { $in: [...allowedPriorStatuses] },
      },
      { $set: setFields },
    );

    res.status(200).json({ ok: true });
    return;
  }

  // Unknown event type: acknowledge with 200 so Pigeon does not retry.
  res.status(200).json({ ok: true, ignored: 'unknown_type' });
}
