import { Router } from 'express';
import { config } from '../config.js';
import { resetDatabaseData } from '../db.js';
import { claimConversation, enqueueReply, getSnapshot } from '../services/inbox.js';
import { resetRateLimiter } from '../worker/rateLimiter.js';

export const graderRouter = Router();

graderRouter.use((req, res, next) => {
  if (req.header('x-grader-token') !== config.graderToken) {
    res.status(401).json({ error: 'unauthorized' });
    return;
  }
  next();
});

graderRouter.post('/reset', async (_req, res, next) => {
  try {
    await Promise.all([resetDatabaseData(), resetRateLimiter()]);
    res.status(200).json({ ok: true });
  } catch (err) {
    next(err);
  }
});

graderRouter.get('/snapshot', async (_req, res, next) => {
  try {
    const snapshot = await getSnapshot();
    res.status(200).json(snapshot);
  } catch (err) {
    next(err);
  }
});

graderRouter.post('/reply', async (req, res, next) => {
  try {
    const body = req.body as Record<string, unknown> | undefined;
    const workspace = body?.workspace;
    const contact = body?.contact;
    const text = body?.text;
    const clientRef = body?.client_ref;

    if (
      typeof workspace !== 'string' ||
      typeof contact !== 'string' ||
      typeof text !== 'string' ||
      typeof clientRef !== 'string' ||
      !workspace ||
      !contact ||
      !clientRef
    ) {
      res.status(400).json({ error: 'invalid reply payload' });
      return;
    }

    const result = await enqueueReply(workspace, contact, text, clientRef);
    if (!result.ok) {
      res.status(404).json({ error: 'unknown workspace' });
      return;
    }

    res.status(202).json({ ok: true });
  } catch (err) {
    next(err);
  }
});

graderRouter.post('/claim', async (req, res, next) => {
  try {
    const body = req.body as Record<string, unknown> | undefined;
    const workspace = body?.workspace;
    const contact = body?.contact;
    const agent = body?.agent;

    if (
      typeof workspace !== 'string' ||
      typeof contact !== 'string' ||
      typeof agent !== 'string' ||
      !workspace ||
      !contact ||
      !agent
    ) {
      res.status(400).json({ error: 'invalid claim payload' });
      return;
    }

    const result = await claimConversation(workspace, contact, agent);
    if (!result.ok) {
      if (result.reason === 'unknown_workspace') {
        res.status(404).json({ error: 'unknown workspace' });
        return;
      }
      res.status(409).json({ error: 'conversation already claimed' });
      return;
    }

    res.status(200).json({ ok: true, assignee: result.conversation.assignee });
  } catch (err) {
    next(err);
  }
});
