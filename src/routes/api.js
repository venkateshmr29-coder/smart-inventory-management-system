'use strict';

const express = require('express');
const { seedInventory } = require('../seedData');

function asyncHandler(fn) {
  return (req, res, next) => Promise.resolve(fn(req, res, next)).catch(next);
}

function createApiRouter({
  redis,
  mode,
  endpoint,
  inventoryService,
  reservationService,
  forecastService,
  alertService,
  inspectorService,
}) {
  const router = express.Router();

  router.get(
    '/health',
    asyncHandler(async (_req, res) => {
      const dbsize = await redis.dbsize();
      res.json({
        ok: true,
        service: 'smart-inventory-management-system',
        redis: { mode, endpoint, dbsize },
        timestamp: new Date().toISOString(),
      });
    })
  );

  router.get(
    '/dashboard',
    asyncHandler(async (_req, res) => {
      await reservationService.reconcileExpired();
      const summary = await inventoryService.getDashboardSummary();
      res.json(summary);
    })
  );

  // Products / SKUs
  router.get(
    '/products',
    asyncHandler(async (req, res) => {
      await reservationService.reconcileExpired();
      const items = await inventoryService.listProducts(req.query);
      res.json({ count: items.length, items });
    })
  );

  router.get(
    '/products/:sku',
    asyncHandler(async (req, res) => {
      await reservationService.reconcileExpired();
      const product = await inventoryService.getProduct(req.params.sku);
      if (!product) {
        return res.status(404).json({ error: `SKU "${req.params.sku}" not found`, code: 'NOT_FOUND' });
      }
      const movements = await inventoryService.getMovements({ sku: product.sku, limit: 25 });
      res.json({ product, movements });
    })
  );

  router.post(
    '/products',
    asyncHandler(async (req, res) => {
      const product = await inventoryService.createProduct(req.body || {});
      res.status(201).json({ product });
    })
  );

  router.patch(
    '/products/:sku',
    asyncHandler(async (req, res) => {
      const product = await inventoryService.updateProduct(req.params.sku, req.body || {});
      res.json({ product });
    })
  );

  router.delete(
    '/products/:sku',
    asyncHandler(async (req, res) => {
      const result = await inventoryService.deleteProduct(req.params.sku);
      res.json(result);
    })
  );

  router.post(
    '/products/:sku/adjust',
    asyncHandler(async (req, res) => {
      await reservationService.reconcileExpired();
      const result = await inventoryService.adjustStock({
        sku: req.params.sku,
        ...(req.body || {}),
      });
      res.json(result);
    })
  );

  // Warehouse Transfers
  router.post(
    '/transfers',
    asyncHandler(async (req, res) => {
      await reservationService.reconcileExpired();
      const result = await inventoryService.transferStock(req.body || {});
      res.json(result);
    })
  );

  // Redis Stream Movements
  router.get(
    '/movements',
    asyncHandler(async (req, res) => {
      const limit = Math.min(200, Math.max(1, Number(req.query.limit) || 60));
      const items = await inventoryService.getMovements({
        sku: req.query.sku,
        type: req.query.type,
        limit,
      });
      res.json({ count: items.length, items });
    })
  );

  // TTL-backed Reservations
  router.get(
    '/reservations',
    asyncHandler(async (_req, res) => {
      const items = await reservationService.listActiveReservations();
      res.json({ count: items.length, items });
    })
  );

  router.post(
    '/reservations',
    asyncHandler(async (req, res) => {
      const reservation = await reservationService.reserveStock(req.body || {});
      res.status(201).json({ reservation });
    })
  );

  router.post(
    '/reservations/:id/commit',
    asyncHandler(async (req, res) => {
      const result = await reservationService.commitReservation(req.params.id);
      res.json({ result });
    })
  );

  router.post(
    '/reservations/:id/release',
    asyncHandler(async (req, res) => {
      const result = await reservationService.releaseReservation(req.params.id);
      res.json({ result });
    })
  );

  // Demand Forecasting & Reorder Intelligence
  router.get(
    '/forecast',
    asyncHandler(async (_req, res) => {
      const report = await forecastService.getForecastReport();
      res.json(report);
    })
  );

  // Alerts
  router.get(
    '/alerts',
    asyncHandler(async (req, res) => {
      const limit = Math.min(100, Math.max(1, Number(req.query.limit) || 30));
      const items = await alertService.getRecentAlerts(limit);
      res.json({ count: items.length, items });
    })
  );

  // Suppliers
  router.get(
    '/suppliers',
    asyncHandler(async (_req, res) => {
      const items = await inventoryService.listSuppliers();
      res.json({ count: items.length, items });
    })
  );

  router.post(
    '/suppliers',
    asyncHandler(async (req, res) => {
      const supplier = await inventoryService.upsertSupplier(req.body || {});
      res.status(201).json({ supplier });
    })
  );

  // Redis NoSQL Inspector
  router.get(
    '/redis/status',
    asyncHandler(async (_req, res) => {
      const status = await inspectorService.getEngineStatus();
      res.json(status);
    })
  );

  router.get(
    '/redis/keys',
    asyncHandler(async (req, res) => {
      const pattern = String(req.query.pattern || 'inv:*');
      const items = await inspectorService.browseKeys(pattern);
      res.json({ pattern, count: items.length, items });
    })
  );

  router.get(
    '/redis/inspect',
    asyncHandler(async (req, res) => {
      const key = String(req.query.key || '');
      if (!key) return res.status(400).json({ error: 'key query parameter is required' });
      const data = await inspectorService.inspectKey(key);
      res.json(data);
    })
  );

  router.post(
    '/redis/command',
    asyncHandler(async (req, res) => {
      const command = req.body?.command;
      const result = await inspectorService.runCommand(command);
      res.json(result);
    })
  );

  // Demo reset & reseed
  router.post(
    '/system/reset-seed',
    asyncHandler(async (_req, res) => {
      const result = await seedInventory({
        redis,
        inventoryService,
        reservationService,
        reset: true,
      });
      res.json(result);
    })
  );

  return router;
}

module.exports = {
  createApiRouter,
};
