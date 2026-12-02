import { config } from '../config.js';
import { getCollections, type ConversationDoc } from '../db.js';

function isDuplicateKeyError(err: unknown): boolean {
  return (
    typeof err === 'object' &&
    err !== null &&
    'code' in err &&
    (err as { code?: unknown }).code === 11000
  );
}

export function isKnownWorkspace(workspace: string): boolean {
  return Object.hasOwn(config.pigeon.apiKeys, workspace);
}

export type ClaimResult =
  | { ok: true; conversation: ConversationDoc }
  | { ok: false; reason: 'unknown_workspace' | 'conflict' };

/**
 * Atomically claims a conversation for `agent` if it is unassigned or already held by `agent`.
 * Creates the conversation if the contact has not written yet.
 */
export async function claimConversation(
  workspace: string,
  contact: string,
  agent: string,
): Promise<ClaimResult> {
  if (!isKnownWorkspace(workspace)) {
    return { ok: false, reason: 'unknown_workspace' };
  }

  const { conversations } = await getCollections();
  const now = new Date();

  try {
    const doc = await conversations.findOneAndUpdate(
      {
        workspace,
        contact,
        $or: [{ assignee: null }, { assignee: agent }],
      },
      {
        $set: { assignee: agent, updatedAt: now },
        $setOnInsert: {
          workspace,
          contact,
          status: 'open',
          lastActivityAt: now,
          createdAt: now,
        },
      },
      { upsert: true, returnDocument: 'after' },
    );

    if (!doc) {
      return { ok: false, reason: 'conflict' };
    }
    return { ok: true, conversation: doc };
  } catch (err) {
    if (isDuplicateKeyError(err)) {
      return { ok: false, reason: 'conflict' };
    }
    throw err;
  }
}

export type EnqueueReplyResult =
  | { ok: true }
  | { ok: false; reason: 'unknown_workspace' };

/**
 * Durably stores an outbound reply in MongoDB (`status: 'queued'`) with `client_ref` idempotency.
 */
export async function enqueueReply(
  workspace: string,
  contact: string,
  text: string,
  clientRef: string,
): Promise<EnqueueReplyResult> {
  if (!isKnownWorkspace(workspace)) {
    return { ok: false, reason: 'unknown_workspace' };
  }

  const { conversations, messages } = await getCollections();
  const now = new Date();

  await conversations.updateOne(
    { workspace, contact },
    {
      $max: { lastActivityAt: now },
      $set: { updatedAt: now },
      $setOnInsert: {
        workspace,
        contact,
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
      contact,
      direction: 'outbound',
      text,
      pigeonMessageId: null,
      clientRef,
      status: 'queued',
      occurredAt: now,
      createdAt: now,
      updatedAt: now,
      attempts: 0,
      nextAttemptAt: now,
      lockedUntil: null,
      lockedBy: null,
    });
  } catch (err) {
    if (!isDuplicateKeyError(err)) {
      throw err;
    }
  }

  return { ok: true };
}

export interface GraderSnapshot {
  workspaces: Record<
    string,
    {
      contacts: Record<string, { inbound: string[]; assignee: string | null }>;
      outbound: Record<string, string>;
    }
  >;
}

/**
 * Builds the exact state snapshot expected by `GET /__grader/snapshot`.
 */
export async function getSnapshot(): Promise<GraderSnapshot> {
  const { conversations, messages } = await getCollections();
  const [convDocs, msgDocs] = await Promise.all([
    conversations.find({}).toArray(),
    messages.find({}).sort({ occurredAt: 1, _id: 1 }).toArray(),
  ]);

  const workspaces: GraderSnapshot['workspaces'] = {};

  const ensureWorkspace = (ws: string) => {
    if (!workspaces[ws]) {
      workspaces[ws] = { contacts: {}, outbound: {} };
    }
    return workspaces[ws];
  };

  for (const conv of convDocs) {
    const ws = ensureWorkspace(conv.workspace);
    ws.contacts[conv.contact] = {
      inbound: [],
      assignee: conv.assignee,
    };
  }

  for (const msg of msgDocs) {
    const ws = ensureWorkspace(msg.workspace);
    if (msg.direction === 'inbound' && msg.pigeonMessageId) {
      if (!ws.contacts[msg.contact]) {
        ws.contacts[msg.contact] = { inbound: [], assignee: null };
      }
      ws.contacts[msg.contact].inbound.push(msg.pigeonMessageId);
    } else if (msg.direction === 'outbound' && msg.clientRef) {
      ws.outbound[msg.clientRef] = msg.status;
    }
  }

  return { workspaces };
}
