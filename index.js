'use strict';
/**
 * index.js
 * Entrypoint: Express app implementing:
 *  - PUT /_matrix/app/v1/transactions/:txnId   (synapse -> connector)
 *  - GET /_matrix/app/v1/users/:userId         (homeserver queries)
 *  - POST /actions                             (Osprey -> connector for actions)
 *  - /metrics                                  (Prometheus)
 */

const express = require('express');
const bodyParser = require('body-parser');
const axios = require('axios');
const PQueue = require('p-queue').default;
const PromClient = require('prom-client');
const winston = require('winston');

const { transformMatrixEventToOsprey } = require('./transform');
const OspreyClient = require('./ospreyClient');
const MatrixClient = require('./matrixClient');
const IdempotencyStore = require('./idempotencyStore');

require('dotenv').config();

const PORT = process.env.PORT || 8080;
const HS_TOKEN = process.env.HS_TOKEN; // required
const OSPREY_TOKEN = process.env.OSPREY_TOKEN;
const OSPREY_INGEST_URL = process.env.OSPREY_INGEST_URL;
const MAX_CONCURRENCY = parseInt(process.env.MAX_CONCURRENCY || '8', 10);
const MAX_RETRIES = parseInt(process.env.MAX_RETRIES || '3', 10);

if (!HS_TOKEN) {
  console.error('HS_TOKEN required (from registration.yaml hs_token)');
  process.exit(1);
}
if (!OSPREY_INGEST_URL || !OSPREY_TOKEN) {
  console.error('OSPREY_INGEST_URL and OSPREY_TOKEN required');
  process.exit(1);
}

// Logger
const logger = winston.createLogger({
  level: 'info',
  transports: [ new winston.transports.Console({ format: winston.format.simple() }) ]
});

// Metrics
const register = new PromClient.Registry();
PromClient.collectDefaultMetrics({ register });
const eventsReceived = new PromClient.Counter({ name: 'connector_events_received_total', help: 'Events received from HS' });
const eventsForwarded = new PromClient.Counter({ name: 'connector_events_forwarded_total', help: 'Events forwarded to Osprey' });
const eventsDropped = new PromClient.Counter({ name: 'connector_events_dropped_total', help: 'Events dropped (idempotent/invalid)' });
const ospreyRequestDuration = new PromClient.Histogram({ name: 'connector_osprey_request_duration_seconds', help: 'Osprey request latency' });

register.registerMetric(eventsReceived);
register.registerMetric(eventsForwarded);
register.registerMetric(eventsDropped);
register.registerMetric(ospreyRequestDuration);

// Instantiate helper modules
const idempotencyStore = new IdempotencyStore();
const osprey = new OspreyClient(OSPREY_INGEST_URL, OSPREY_TOKEN, { logger, metrics: { ospreyRequestDuration }});
const matrix = new MatrixClient(process.env.MATRIX_HOMESERVER_URL, process.env.MATRIX_ACCESS_TOKEN, { logger });

// Bounded queue for forwarding events to Osprey
const forwardQueue = new PQueue({ concurrency: MAX_CONCURRENCY });

const app = express();
app.use(bodyParser.json({ limit: '1mb' }));

// Validate HS token (supports Authorization: Bearer or ?access_token=)
function verifyHsToken(req) {
  const auth = req.header('Authorization');
  if (auth && auth.toLowerCase().startsWith('bearer ')) {
    const t = auth.split(' ', 2)[1];
    return t === HS_TOKEN;
  }
  // fallback: access_token query param
  if (req.query && req.query.access_token) {
    return req.query.access_token === HS_TOKEN;
  }
  return false;
}

// Appservice transactions endpoint
app.put('/_matrix/app/v1/transactions/:txnId', async (req, res) => {
  const txnId = req.params.txnId;
  if (!verifyHsToken(req)) {
    logger.warn('Unauthorized transaction call');
    return res.status(403).json({ errcode: 'M_FORBIDDEN', error: 'Invalid hs_token' });
  }

  const payload = req.body || {};
  const events = payload.events || [];
  logger.info(`Received txn ${txnId} with ${events.length} events`);
  eventsReceived.inc(events.length);

  // If txn already processed, return 200 (idempotency)
  const seen = await idempotencyStore.hasTxn(txnId);
  if (seen) {
    logger.info(`Txn ${txnId} already processed — acknowledging`);
    eventsDropped.inc(events.length);
    return res.status(200).json({});
  }

  // enqueue forwarding of each event (or do batching)
  try {
    for (const ev of events) {
      await forwardQueue.add(() => handleEventForward(ev, txnId));
    }
    // mark txn processed once all events enqueued
    await idempotencyStore.markTxn(txnId, 60 * 60 * 24); // 24h TTL
    return res.status(200).json({});
  } catch (err) {
    logger.error('Error processing transaction', err);
    // 502 so Synapse will retry the transaction
    return res.status(502).json({ errcode: 'M_SERVER_ERROR', error: 'temporary backend error' });
  }
});

async function handleEventForward(ev, txnId) {
  // Filter / config could be applied here (room allowlist, event types)
  try {
    const ospEvt = transformMatrixEventToOsprey(ev, { txnId, receivedAt: Date.now() });
    // forward to Osprey with retries handled by OspreyClient
    const t0 = Date.now();
    await osprey.sendEvent(ospEvt);
    eventsForwarded.inc();
  } catch (err) {
    logger.error('Failed to forward event to Osprey', err);
    throw err;
  }
}

// Homeserver may query whether appservice handles a user or room; return 200/404 based on simple check
app.get('/_matrix/app/v1/users/:userId', (req, res) => {
  // The appservice should return 200 to indicate it may proxy that user.
  // We return 200 for our prefix or simple 204 otherwise.
  res.status(200).json({});
});

app.get('/_matrix/app/v1/rooms/:roomId', (req, res) => {
  res.status(200).json({});
});

// Endpoint for Osprey to POST resulting actions
app.post('/actions', async (req, res) => {
  const auth = req.header('Authorization');
  if (!auth || !auth.toLowerCase().startsWith('bearer ') || auth.split(' ', 2)[1] !== OSPREY_TOKEN) {
    logger.warn('Unauthorized action POST');
    return res.status(403).json({ error: 'forbidden' });
  }
  const body = req.body || {};
  // Accept either single action or array
  const actions = Array.isArray(body) ? body : (body.actions || [body]);
  logger.info(`Received ${actions.length} action(s) from Osprey`);
  // Enqueue actions for processing
  try {
    for (const action of actions) {
      await forwardQueue.add(() => handleAction(action));
    }
    return res.status(200).json({ result: 'ok' });
  } catch (err) {
    logger.error('Error processing actions', err);
    return res.status(500).json({ error: 'internal' });
  }
});

async function handleAction(action) {
  logger.info('Processing action', action.type || action);
  try {
    switch (action.type) {
      case 'send_notice':
      case 'send_message':
        // { type, room_id, content: { msgtype, body } }
        await matrix.sendMessage(action.room_id, action.content);
        break;
      case 'redact':
        // { type: 'redact', room_id, event_id, reason }
        await matrix.redactEvent(action.room_id, action.event_id, action.reason);
        break;
      case 'set_state':
        // { type: 'set_state', room_id, state_type, state_key, content }
        await matrix.setRoomState(action.room_id, action.state_type, action.state_key || '', action.content);
        break;
      case 'label':
        // store label -> we can either persist to Osprey (already done) or write a state event for operators
        if (action.room_id && action.label) {
          const stateEvent = {
            type: 'org.osprey.label',
            state_key: action.label_key || action.label,
            content: {
              label: action.label,
              actor: action.actor || 'osprey',
              timestamp: Date.now()
            }
          };
          await matrix.setRoomState(action.room_id, stateEvent.type, stateEvent.state_key, stateEvent.content);
        }
        break;
      default:
        logger.warn('Unknown action type', action.type);
        break;
    }
  } catch (err) {
    logger.error('Action handler error', err);
  }
}

// metrics
app.get('/metrics', async (req, res) => {
  res.set('Content-Type', register.contentType);
  res.end(await register.metrics());
});

app.listen(PORT, () => {
  logger.info(`Osprey Matrix connector listening on ${PORT}`);
});
