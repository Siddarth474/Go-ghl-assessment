import { MongoClient, type Collection, type Db } from "mongodb";
import { config } from "./config.js";
import type { ConversationDoc, MessageDoc, WsEventDoc } from "./db/types.js";

export type {
  ConversationDoc,
  ConversationStatus,
  MessageDirection,
  MessageDoc,
  MessageStatus,
  WsEventDoc,
  WsEventType,
} from "./db/types.js";

let client: MongoClient | undefined;
let connectPromise: Promise<Db> | undefined;
let indexesPromise: Promise<void> | undefined;

export interface Collections {
  conversations: Collection<ConversationDoc>;
  messages: Collection<MessageDoc>;
  wsEvents: Collection<WsEventDoc>;
}

// Connects on first use. Call from anywhere: const db = await getDb();
export async function getDb(): Promise<Db> {
  if (!connectPromise) {
    const mongoClient = new MongoClient(config.mongoUrl);
    client = mongoClient;
    connectPromise = mongoClient.connect().then(() => mongoClient.db());
  }
  return connectPromise;
}

/**
 * Returns typed MongoDB collections for Switchboard.
 */
export async function getCollections(): Promise<Collections> {
  const db = await getDb();
  return {
    conversations: db.collection<ConversationDoc>("conversations"),
    messages: db.collection<MessageDoc>("messages"),
    wsEvents: db.collection<WsEventDoc>("ws_events"),
  };
}

/**
 * Ensures all required unique and query indexes exist idempotently.
 */
export async function ensureIndexes(): Promise<void> {
  if (!indexesPromise) {
    indexesPromise = (async () => {
      const { conversations, messages, wsEvents } = await getCollections();
      await Promise.all([
        conversations.createIndex(
          { workspace: 1, contact: 1 },
          { unique: true, name: "uniq_workspace_contact" },
        ),
        conversations.createIndex(
          { workspace: 1, lastActivityAt: -1 },
          { name: "idx_workspace_last_activity" },
        ),
        messages.createIndex(
          { workspace: 1, pigeonMessageId: 1 },
          {
            unique: true,
            name: "uniq_inbound_pigeon_message",
            partialFilterExpression: {
              direction: "inbound",
              pigeonMessageId: { $type: "string" },
            },
          },
        ),
        messages.createIndex(
          { workspace: 1, clientRef: 1 },
          {
            unique: true,
            name: "uniq_outbound_client_ref",
            partialFilterExpression: {
              direction: "outbound",
              clientRef: { $type: "string" },
            },
          },
        ),
        messages.createIndex(
          { workspace: 1, contact: 1, occurredAt: 1, _id: 1 },
          { name: "idx_conversation_messages_chrono" },
        ),
        messages.createIndex(
          { direction: 1, status: 1, nextAttemptAt: 1, lockedUntil: 1 },
          { name: "idx_outbox_due_jobs" },
        ),
        wsEvents.createIndex(
          { workspace: 1, seq: 1 },
          { unique: true, name: "uniq_ws_event_seq" },
        ),
      ]);
    })().catch((err) => {
      indexesPromise = undefined;
      throw err;
    });
  }
  return indexesPromise;
}

/**
 * Connects to MongoDB and ensures all indexes are ready before serving traffic.
 */
export async function connectMongo(): Promise<Db> {
  const db = await getDb();
  await ensureIndexes();
  return db;
}

/**
 * Gracefully closes the MongoDB connection.
 */
export async function closeMongo(): Promise<void> {
  if (client) {
    await client.close();
    client = undefined;
    connectPromise = undefined;
    indexesPromise = undefined;
  }
}

/**
 * Deletes all application documents while preserving collection indexes.
 */
export async function resetDatabaseData(): Promise<void> {
  const { conversations, messages, wsEvents } = await getCollections();
  await Promise.all([
    conversations.deleteMany({}),
    messages.deleteMany({}),
    wsEvents.deleteMany({}),
  ]);
}
