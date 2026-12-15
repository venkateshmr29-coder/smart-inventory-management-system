'use strict';

const crypto = require('crypto');
const config = require('../config');
const keys = require('../redis/keys');
const { execReserveStock, execResolveReservation } = require('../redis/luaScripts');
const { ServiceError } = require('./inventoryService');

function createReservationService({ redis, alertService, onChange }) {
  function emitChange(event) {
    if (typeof onChange === 'function') {
      try {
        onChange(event);
      } catch (_) {}
    }
  }

  async function reconcileExpired() {
    const now = Date.now();
    const candidateIds = await redis.zrangebyscore(keys.zReservationExpiry(), '-inf', now);
    if (!candidateIds || candidateIds.length === 0) return [];

    const expired = [];
    for (const resId of candidateIds) {
      const stillAlive = await redis.exists(keys.reservation(resId));
      if (stillAlive === 1) {
        // Not yet evicted by Redis clock; check meta timestamp
        const meta = await redis.hgetall(keys.reservationMeta(resId));
        if (meta && Number(meta.expiresAtMs || 0) > Date.now()) continue;
      }

      const meta = await redis.hgetall(keys.reservationMeta(resId));
      if (!meta || !meta.sku) {
        await redis.zrem(keys.zReservationExpiry(), resId);
        await redis.srem(keys.activeReservations(), resId);
        continue;
      }

      const sku = meta.sku;
      const nowIso = new Date().toISOString();
      const result = await execResolveReservation(
        redis,
        [
          keys.sku(sku),
          keys.reservation(resId),
          keys.reservationMeta(resId),
          keys.activeReservations(),
          keys.zReservationExpiry(),
          keys.zStockQty(),
          keys.zValue(),
          keys.zTurnover(),
          keys.lowStockSet(),
          keys.movementStream(),
        ],
        [resId, 'EXPIRE', nowIso]
      );

      if (result.ok) {
        expired.push(result);
        if (alertService) {
          await alertService.publishAlert({
            severity: 'INFO',
            type: 'RESERVATION_EXPIRED',
            sku: result.sku,
            name: result.name,
            warehouse: result.warehouse,
            available: result.available,
            reorderPoint: result.reorderPoint,
            message: `Reservation ${resId} (${result.qty} units of ${result.sku}) expired; stock released`,
          });
        }
        emitChange({ type: 'RESERVATION_EXPIRED', reservation: result });
      }
    }
    return expired;
  }

  async function reserveStock({ sku: rawSku, qty, orderId, ttlSeconds }) {
    await reconcileExpired();

    const sku = keys.normalizeSegment(rawSku);
    const reqQty = Math.floor(Number(qty));
    const ttl = Math.max(5, Math.floor(Number(ttlSeconds || config.reservationTtlSeconds)));
    const resolvedOrderId = String(orderId || `ORD-${Date.now().toString(36).toUpperCase()}`).trim();
    const resId = `res_${crypto.randomUUID().slice(0, 8)}`;

    if (!sku) throw new ServiceError('SKU is required', 400, 'VALIDATION_ERROR');
    if (!(reqQty > 0)) throw new ServiceError('Quantity must be > 0', 400, 'INVALID_AMOUNT');

    const nowMs = Date.now();
    const expiresAtMs = nowMs + ttl * 1000;
    const nowIso = new Date(nowMs).toISOString();

    const result = await execReserveStock(
      redis,
      [
        keys.sku(sku),
        keys.reservation(resId),
        keys.reservationMeta(resId),
        keys.activeReservations(),
        keys.zReservationExpiry(),
        keys.zStockQty(),
        keys.lowStockSet(),
        keys.movementStream(),
      ],
      [
        resId,
        sku,
        String(reqQty),
        resolvedOrderId,
        String(ttl),
        String(nowMs),
        String(expiresAtMs),
        nowIso,
      ]
    );

    if (!result.ok) {
      const status = result.code === 'NOT_FOUND' ? 404 : result.code === 'INSUFFICIENT_STOCK' ? 409 : 400;
      throw new ServiceError(result.error, status, result.code, result);
    }

    if (alertService && (result.isLowStock || result.isOutOfStock)) {
      await alertService.evaluateStockAlert({
        sku: result.sku,
        name: result.name,
        warehouse: result.warehouse,
        available: result.available,
        reorderPoint: result.reorderPoint,
      });
    }

    emitChange({ type: 'RESERVATION_CREATED', reservation: result });
    return result;
  }

  async function resolveReservation(resId, action) {
    await reconcileExpired();

    const meta = await redis.hgetall(keys.reservationMeta(resId));
    if (!meta || !meta.sku) {
      throw new ServiceError(`Reservation "${resId}" not found or already resolved`, 404, 'NOT_FOUND');
    }

    const sku = meta.sku;
    const nowIso = new Date().toISOString();
    const result = await execResolveReservation(
      redis,
      [
        keys.sku(sku),
        keys.reservation(resId),
        keys.reservationMeta(resId),
        keys.activeReservations(),
        keys.zReservationExpiry(),
        keys.zStockQty(),
        keys.zValue(),
        keys.zTurnover(),
        keys.lowStockSet(),
        keys.movementStream(),
      ],
      [resId, action, nowIso]
    );

    if (!result.ok) {
      const status = result.code === 'NOT_FOUND' ? 404 : result.code === 'EXPIRED' ? 410 : 400;
      throw new ServiceError(result.error, status, result.code, result);
    }

    if (alertService && action === 'COMMIT') {
      await alertService.evaluateStockAlert({
        sku: result.sku,
        name: result.name,
        warehouse: result.warehouse,
        available: result.available,
        reorderPoint: result.reorderPoint,
      });
    }

    emitChange({ type: `RESERVATION_${action}`, reservation: result });
    return result;
  }

  async function listActiveReservations() {
    await reconcileExpired();
    const ids = await redis.smembers(keys.activeReservations());
    if (ids.length === 0) return [];

    const pipe = redis.pipeline();
    for (const id of ids) {
      pipe.hgetall(keys.reservationMeta(id));
      pipe.ttl(keys.reservation(id));
    }
    const results = await pipe.exec();

    const items = [];
    for (let i = 0; i < results.length; i += 2) {
      const [errMeta, meta] = results[i];
      const [errTtl, ttl] = results[i + 1];
      if (!errMeta && meta && meta.id) {
        const remainingSeconds = !errTtl && Number(ttl) >= 0 ? Number(ttl) : 0;
        items.push({
          id: meta.id,
          sku: meta.sku,
          qty: Number(meta.qty || 0),
          orderId: meta.orderId || '',
          createdAt: meta.createdAt || '',
          createdAtMs: Number(meta.createdAtMs || 0),
          expiresAtMs: Number(meta.expiresAtMs || 0),
          ttlSecondsRemaining: remainingSeconds,
          status: remainingSeconds > 0 ? 'ACTIVE' : 'EXPIRING',
        });
      }
    }

    return items.sort((a, b) => a.expiresAtMs - b.expiresAtMs);
  }

  return {
    reserveStock,
    commitReservation: (id) => resolveReservation(id, 'COMMIT'),
    releaseReservation: (id) => resolveReservation(id, 'RELEASE'),
    listActiveReservations,
    reconcileExpired,
  };
}

module.exports = {
  createReservationService,
};
