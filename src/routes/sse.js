'use strict';

const express = require('express');

function createSseRouter({ sseClients, alertService }) {
  const router = express.Router();

  router.get('/stream', async (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders?.();

    const client = {
      id: Date.now() + Math.random(),
      send(eventName, data) {
        res.write(`event: ${eventName}\n`);
        res.write(`data: ${JSON.stringify(data)}\n\n`);
      },
    };

    sseClients.add(client);

    try {
      const recent = await alertService.getRecentAlerts(10);
      client.send('connected', {
        connectedAt: new Date().toISOString(),
        recentAlerts: recent,
      });
    } catch (_) {
      client.send('connected', { connectedAt: new Date().toISOString(), recentAlerts: [] });
    }

    const heartbeat = setInterval(() => {
      try {
        res.write(': keepalive\n\n');
      } catch (_) {}
    }, 20000);
    if (heartbeat.unref) heartbeat.unref();

    req.on('close', () => {
      clearInterval(heartbeat);
      sseClients.delete(client);
    });
  });

  return router;
}

module.exports = {
  createSseRouter,
};
