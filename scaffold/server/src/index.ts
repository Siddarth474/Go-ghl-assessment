import express from 'express';
import { createServer } from 'node:http';
import { config } from './config.js';
import { closeMongo, connectMongo } from './db.js';
import { handlePigeonWebhook } from './pigeon/webhook.js';
import { graderRouter } from './routes/grader.js';
import { startOutboundWorker, stopOutboundWorker } from './worker/outboundWorker.js';

const app = express();

app.get('/healthz', (_req, res) => {
  res.json({ ok: true });
});

// Raw body is required before express.json() for HMAC-SHA256 webhook signature verification.
app.post('/webhooks/pigeon', express.raw({ type: '*/*' }), (req, res, next) => {
  void handlePigeonWebhook(req, res).catch(next);
});

app.use(express.json());
app.use('/__grader', graderRouter);

// A plain http server, so you can attach WebSockets to it.
const server = createServer(app);

async function start(): Promise<void> {
  await connectMongo();
  startOutboundWorker();
  server.listen(config.port, () => {
    console.log(`server on http://localhost:${config.port}`);
  });
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, () => {
    void stopOutboundWorker().finally(() => {
      server.close(() => {
        void closeMongo().finally(() => process.exit(0));
      });
    });
  });
}

start().catch((err) => {
  console.error('failed to start server', err);
  process.exit(1);
});
