'use strict';

const path = require('path');
const express = require('express');
const cors = require('cors');
const config = require('./config');
const { createRedisConnection } = require('./redis/client');
const { createAlertService } = require('./services/alertService');
const { createInventoryService } = require('./services/inventoryService');
const { createReservationService } = require('./services/reservationService');
const { createForecastService } = require('./services/forecastService');
const { createInspectorService } = require('./services/inspectorService');
const { createApiRouter } = require('./routes/api');
const { createSseRouter } = require('./routes/sse');
const { seedInventory } = require('./seedData');

async function createApp(options = {}) {
  const { client: redis, subscriber, mode, endpoint } = await createRedisConnection(options.redis || {});
  const sseClients = new Set();

  function broadcastSse(eventName, payload) {
    for (const c of sseClients) {
      try {
        c.send(eventName, payload);
      } catch (_) {}
    }
  }

  const alertService = createAlertService({
    redis,
    subscriber,
    onBroadcast: (alert) => broadcastSse('alert', alert),
  });
  await alertService.init();

  const inventoryService = createInventoryService({
    redis,
    alertService,
    onChange: (ev) => broadcastSse('inventory', ev),
  });

  const reservationService = createReservationService({
    redis,
    alertService,
    onChange: (ev) => broadcastSse('reservation', ev),
  });

  const forecastService = createForecastService({
    redis,
    inventoryService,
  });

  const inspectorService = createInspectorService({
    redis,
    mode,
    endpoint,
  });

  const shouldAutoSeed = options.autoSeed !== undefined ? options.autoSeed : config.autoSeed;
  if (shouldAutoSeed) {
    await seedInventory({
      redis,
      inventoryService,
      reservationService,
      reset: false,
    });
  }

  const reconcileMs = options.reconcileIntervalMs ?? config.reconcileIntervalMs;
  const reconcileTimer = setInterval(() => {
    reservationService.reconcileExpired().catch(() => {});
  }, reconcileMs);
  if (reconcileTimer.unref) reconcileTimer.unref();

  const app = express();
  app.use(cors());
  app.use(express.json({ limit: '1mb' }));

  app.use(
    '/api',
    createApiRouter({
      redis,
      mode,
      endpoint,
      inventoryService,
      reservationService,
      forecastService,
      alertService,
      inspectorService,
    })
  );
  app.use('/api/events', createSseRouter({ sseClients, alertService }));

  const publicDir = path.resolve(__dirname, '../public');
  app.use(express.static(publicDir));
  app.get('*', (req, res, next) => {
    if (req.path.startsWith('/api')) return next();
    res.sendFile(path.join(publicDir, 'index.html'));
  });

  // Error handler
  app.use((err, _req, res, _next) => {
    const status = err.statusCode || 400;
    res.status(status).json({
      error: err.message || 'Unexpected error',
      code: err.code || 'ERROR',
      details: err.details || undefined,
    });
  });

  async function close() {
    clearInterval(reconcileTimer);
    for (const c of sseClients) sseClients.delete(c);
    await subscriber.quit();
    await redis.quit();
  }

  return {
    app,
    redis,
    mode,
    endpoint,
    services: {
      inventoryService,
      reservationService,
      forecastService,
      alertService,
      inspectorService,
    },
    close,
  };
}

module.exports = {
  createApp,
};
