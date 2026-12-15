'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createRedisConnection } = require('../src/redis/client');
const { createAlertService } = require('../src/services/alertService');
const { createInventoryService } = require('../src/services/inventoryService');
const { createReservationService } = require('../src/services/reservationService');
const { createForecastService } = require('../src/services/forecastService');

async function setupHarness() {
  const { client, subscriber } = await createRedisConnection({
    forceEmbedded: true,
    snapshotPath: null,
  });
  const alerts = [];
  const alertService = createAlertService({
    redis: client,
    subscriber,
    onBroadcast: (a) => alerts.push(a),
  });
  await alertService.init();

  const inventoryService = createInventoryService({ redis: client, alertService });
  const reservationService = createReservationService({ redis: client, alertService });
  const forecastService = createForecastService({ redis: client, inventoryService });

  return {
    client,
    subscriber,
    alerts,
    inventoryService,
    reservationService,
    forecastService,
    async teardown() {
      await subscriber.quit();
      await client.quit();
    },
  };
}

test('Inventory CRUD, atomic stock adjustments, and low-stock Pub/Sub alerts', async () => {
  const h = await setupHarness();
  try {
    const created = await h.inventoryService.createProduct({
      sku: 'SNS-100',
      name: 'Laser Distance Sensor',
      category: 'SENSORS',
      warehouse: 'WH-BLR',
      unit_cost: 50,
      quantity: 20,
      reorder_point: 8,
      max_capacity: 50,
    });
    assert.equal(created.available, 20);
    assert.equal(created.status, 'HEALTHY');

    const out = await h.inventoryService.adjustStock({
      sku: 'SNS-100',
      mode: 'OUT',
      amount: 14,
      reason: 'Customer order',
    });
    assert.equal(out.available, 6);
    assert.equal(out.isLowStock, true);
    assert.equal(h.alerts.some((a) => a.type === 'LOW_STOCK' && a.sku === 'SNS-100'), true);

    await assert.rejects(
      () => h.inventoryService.adjustStock({ sku: 'SNS-100', mode: 'OUT', amount: 10 }),
      (err) => err.code === 'INSUFFICIENT_STOCK'
    );

    const movements = await h.inventoryService.getMovements({ sku: 'SNS-100' });
    assert.equal(movements.length, 2);
    assert.equal(movements[0].type, 'STOCK_OUT');
  } finally {
    await h.teardown();
  }
});

test('Concurrent stock reservations prevent overselling and support commit/release/expiry', async () => {
  const h = await setupHarness();
  try {
    await h.inventoryService.createProduct({
      sku: 'GPU-RACE',
      name: 'Edge AI Card',
      category: 'COMPUTE',
      warehouse: 'WH-DEL',
      unit_cost: 400,
      quantity: 10,
      reorder_point: 2,
      max_capacity: 30,
    });

    const attempts = Array.from({ length: 10 }, (_, idx) =>
      h.reservationService
        .reserveStock({ sku: 'GPU-RACE', qty: 2, orderId: `ORD-${idx}`, ttlSeconds: 60 })
        .then(() => 'OK')
        .catch((err) => err.code)
    );
    const results = await Promise.all(attempts);
    assert.equal(results.filter((r) => r === 'OK').length, 5);
    assert.equal(results.filter((r) => r === 'INSUFFICIENT_STOCK').length, 5);

    const active = await h.reservationService.listActiveReservations();
    assert.equal(active.length, 5);

    // Commit one, release one
    await h.reservationService.commitReservation(active[0].id);
    await h.reservationService.releaseReservation(active[1].id);

    const after = await h.inventoryService.getProduct('GPU-RACE');
    assert.equal(after.quantity, 8);
    assert.equal(after.reserved, 6);
    assert.equal(after.available, 2);
  } finally {
    await h.teardown();
  }
});

test('Warehouse transfer and demand forecasting work end-to-end', async () => {
  const h = await setupHarness();
  try {
    await h.inventoryService.upsertSupplier({ id: 'SUP-01', name: 'Apex', lead_time_days: 5 });
    await h.inventoryService.createProduct({
      sku: 'CAM-10',
      name: 'Vision QC Camera',
      category: 'OPTICS',
      warehouse: 'WH-BLR',
      supplier_id: 'SUP-01',
      unit_cost: 100,
      quantity: 30,
      reorder_point: 10,
      max_capacity: 60,
    });

    await h.inventoryService.adjustStock({ sku: 'CAM-10', mode: 'OUT', amount: 15, reason: 'Sales' });
    const trf = await h.inventoryService.transferStock({
      fromSku: 'CAM-10',
      toWarehouse: 'WH-MUM',
      qty: 8,
    });
    assert.equal(trf.from.quantity, 7);
    assert.equal(trf.to.quantity, 8);
    assert.equal(trf.to.warehouse, 'WH-MUM');

    const forecast = await h.forecastService.getForecastReport();
    const blrForecast = forecast.items.find((i) => i.sku === 'CAM-10');
    assert.ok(blrForecast);
    assert.ok(blrForecast.daily_velocity > 0);
    assert.ok(blrForecast.recommended_reorder_qty > 0);
  } finally {
    await h.teardown();
  }
});

test('Expired TTL reservations automatically release reserved stock back to available', async () => {
  const h = await setupHarness();
  try {
    await h.inventoryService.createProduct({
      sku: 'TTL-ITEM-1',
      name: 'Short Hold Item',
      category: 'TEST',
      warehouse: 'WH-BLR',
      unit_cost: 20,
      quantity: 12,
      reorder_point: 3,
      max_capacity: 30,
    });

    const res = await h.reservationService.reserveStock({
      sku: 'TTL-ITEM-1',
      qty: 5,
      orderId: 'ORD-TTL-1',
      ttlSeconds: 5,
    });
    assert.equal(res.available, 7);
    assert.equal(res.reserved, 5);

    // Simulate TTL expiry in Redis keyspace
    await h.client.del(`inv:res:${res.resId}`);
    await h.client.zadd('inv:z:res_expiry', Date.now() - 1000, res.resId);

    const expired = await h.reservationService.reconcileExpired();
    assert.equal(expired.length, 1);
    assert.equal(expired[0].action, 'EXPIRE');

    const after = await h.inventoryService.getProduct('TTL-ITEM-1');
    assert.equal(after.reserved, 0);
    assert.equal(after.available, 12);

    const mvs = await h.inventoryService.getMovements({ sku: 'TTL-ITEM-1', type: 'RESERVATION_EXPIRED' });
    assert.equal(mvs.length, 1);
  } finally {
    await h.teardown();
  }
});
