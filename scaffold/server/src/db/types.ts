export type ConversationStatus = 'open' | 'closed';

export interface ConversationDoc {
  workspace: string;
  contact: string;
  assignee: string | null;
  status: ConversationStatus;
  lastActivityAt: Date;
  createdAt: Date;
  updatedAt: Date;
}

export type MessageDirection = 'inbound' | 'outbound';

export type MessageStatus = 'received' | 'queued' | 'sent' | 'delivered' | 'failed';

export interface MessageDoc {
  workspace: string;
  contact: string;
  direction: MessageDirection;
  text: string;
  pigeonMessageId: string | null;
  clientRef: string | null;
  status: MessageStatus;
  occurredAt: Date;
  createdAt: Date;
  updatedAt: Date;
  attempts: number;
  nextAttemptAt: Date | null;
  lockedUntil: Date | null;
  lockedBy: string | null;
}

export type WsEventType =
  | 'message.inbound'
  | 'message.status'
  | 'conversation.assigned';

export interface WsEventDoc {
  workspace: string;
  seq: number;
  type: WsEventType;
  payload: Record<string, unknown>;
  createdAt: Date;
}
