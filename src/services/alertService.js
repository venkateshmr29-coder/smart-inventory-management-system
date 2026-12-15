'use strict';

const crypto = require('crypto');
const keys = require('../redis/keys');

function createAlertService({ redis, subscriber, onBroadcast }) {
  const listeners = new Set();
  if (typeof onBroadcast === 'function') {
    listeners.add(onBroadcast);
  }

  let subscribed = false;

  async function init() {
    if (subscribed) return;
    subscribed = true;
    subscriber.on('message', (channel, rawMessage) => {
      if (channel !== keys.alertChannel()) return;
      let parsed;
      try {
        parsed = JSON.parse(rawMessage);
      } catch {
        parsed = { type: 'INFO', message: rawMessage, timestamp: new Date().toISOString() };
      }
      for (const fn of listeners) {
        try {
          fn(parsed);
        } catch (_) {}
      }
    });
    await subscriber.subscribe(keys.alertChannel());
  }

  function addListener(fn) {
    listeners.add(fn);
    return () => listeners.delete(fn);
  }

  async function publishAlert(alert) {
    const payload = {
      id: alert.id || `alrt_${crypto.randomUUID().slice(0, 8)}`,
      severity: alert.severity || 'INFO',
      type: alert.type || 'INVENTORY_EVENT',
      sku: alert.sku || null,
      name: alert.name || null,
      warehouse: alert.warehouse || null,
      available: alert.available ?? null,
      reorderPoint: alert.reorderPoint ?? null,
      message: alert.message,
      timestamp: alert.timestamp || new Date().toISOString(),
    };
    const serialized = JSON.stringify(payload);
    await redis.lpush(keys.recentAlertsList(), serialized);
    await redis.ltrim(keys.recentAlertsList(), 0, 99);
    await redis.publish(keys.alertChannel(), serialized);
    return payload;
  }

  async function evaluateStockAlert({
    sku,
    name,
    warehouse,
    available,
    reorderPoint,
    previousAvailable,
  }) {
    if (available <= 0) {
      return publishAlert({
        severity: 'CRITICAL',
        type: 'OUT_OF_STOCK',
        sku,
        name,
        warehouse,
        available,
        reorderPoint,
        message: `${sku} (${name}) in ${warehouse} is OUT OF STOCK (available: ${available})`,
      });
    }
    if (available <= reorderPoint) {
      return publishAlert({
        severity: 'WARNING',
        type: 'LOW_STOCK',
        sku,
        name,
        warehouse,
        available,
        reorderPoint,
        message: `${sku} (${name}) in ${warehouse} fell to ${available} units (reorder point: ${reorderPoint})`,
      });
    }
    if (
      previousAvailable !== undefined &&
      previousAvailable <= reorderPoint &&
      available > reorderPoint
    ) {
      return publishAlert({
        severity: 'INFO',
        type: 'RESTOCKED',
        sku,
        name,
        warehouse,
        available,
        reorderPoint,
        message: `${sku} (${name}) in ${warehouse} recovered to ${available} units`,
      });
    }
    return null;
  }

  async function getRecentAlerts(limit = 30) {
    const raw = await redis.lrange(keys.recentAlertsList(), 0, Math.max(0, limit - 1));
    return raw.map((item) => {
      try {
        return JSON.parse(item);
      } catch {
        return { message: item };
      }
    });
  }

  return {
    init,
    addListener,
    publishAlert,
    evaluateStockAlert,
    getRecentAlerts,
  };
}

module.exports = {
  createAlertService,
};
