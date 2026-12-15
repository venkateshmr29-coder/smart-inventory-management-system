'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createApp } = require('../src/app');

test('REST API endpoints serve seeded inventory, reservations, forecast, and Redis inspector', async () => {
  const instance = await createApp({
    redis: { forceEmbedded: true, snapshotPath: null },
    autoSeed: true,
    reconcileIntervalMs: 60000,
  });

  const server = instance.app.listen(0);
  const { port } = server.address();
  const baseUrl = `http://127.0.0.1:${port}`;

  async function reqJson(path, opts = {}) {
    const res = await fetch(`${baseUrl}${path}`, {
      headers: { 'Content-Type': 'application/json' },
      ...opts,
    });
    const body = await res.json();
    return { status: res.status, body };
  }

  try {
    const health = await reqJson('/api/health');
    assert.equal(health.status, 200);
    assert.equal(health.body.ok, true);

    const dash = await reqJson('/api/dashboard');
    assert.equal(dash.status, 200);
    assert.ok(dash.body.kpis.totalSkus >= 10);

    const createRes = await reqJson('/api/products', {
      method: 'POST',
      body: JSON.stringify({
        sku: 'API-TEST-1',
        name: 'API Test Sensor',
        category: 'IOT_SENSORS',
        warehouse: 'WH-BLR',
        quantity: 25,
        reorder_point: 5,
        unit_cost: 30,
      }),
    });
    assert.equal(createRes.status, 201);
    assert.equal(createRes.body.product.sku, 'API-TEST-1');

    const reserveRes = await reqJson('/api/reservations', {
      method: 'POST',
      body: JSON.stringify({ sku: 'API-TEST-1', qty: 5, orderId: 'ORD-API-1', ttlSeconds: 60 }),
    });
    assert.equal(reserveRes.status, 201);
    assert.equal(reserveRes.body.reservation.available, 20);

    const commitRes = await reqJson(`/api/reservations/${reserveRes.body.reservation.resId}/commit`, {
      method: 'POST',
    });
    assert.equal(commitRes.status, 200);
    assert.equal(commitRes.body.result.quantity, 20);

    const forecastRes = await reqJson('/api/forecast');
    assert.equal(forecastRes.status, 200);
    assert.ok(Array.isArray(forecastRes.body.items));

    const keysRes = await reqJson('/api/redis/keys?pattern=inv:sku:*');
    assert.equal(keysRes.status, 200);
    assert.ok(keysRes.body.count >= 11);

    const cmdRes = await reqJson('/api/redis/command', {
      method: 'POST',
      body: JSON.stringify({ command: 'HGETALL inv:sku:API-TEST-1' }),
    });
    assert.equal(cmdRes.status, 200);
    assert.equal(cmdRes.body.result.sku, 'API-TEST-1');
  } finally {
    await new Promise((resolve) => server.close(resolve));
    await instance.close();
  }
});
