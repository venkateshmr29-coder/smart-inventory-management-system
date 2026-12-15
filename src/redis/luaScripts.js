'use strict';

/**
 * Atomic Redis Lua scripts for oversell-safe inventory mutations.
 * On real Redis, these execute server-side via EVALSHA (`defineCommand`).
 * On EmbeddedRedisClient, they run atomically in a single Node.js execution turn.
 */

const ADJUST_STOCK_LUA = `
local skuKey = KEYS[1]
local zStockQty = KEYS[2]
local zValue = KEYS[3]
local zTurnover = KEYS[4]
local lowStockSet = KEYS[5]
local streamKey = KEYS[6]

local sku = ARGV[1]
local mode = ARGV[2]
local amount = tonumber(ARGV[3])
local reason = ARGV[4]
local actor = ARGV[5]
local reference = ARGV[6]
local nowIso = ARGV[7]

if redis.call('EXISTS', skuKey) == 0 then
  return cjson.encode({ ok = false, code = 'NOT_FOUND', error = 'SKU not found: ' .. sku })
end

local qty = tonumber(redis.call('HGET', skuKey, 'quantity') or '0')
local reserved = tonumber(redis.call('HGET', skuKey, 'reserved') or '0')
local reorderPoint = tonumber(redis.call('HGET', skuKey, 'reorder_point') or '0')
local unitCost = tonumber(redis.call('HGET', skuKey, 'unit_cost') or '0')
local warehouse = redis.call('HGET', skuKey, 'warehouse') or ''
local name = redis.call('HGET', skuKey, 'name') or ''

local newQty = qty
if mode == 'IN' then
  if amount <= 0 then
    return cjson.encode({ ok = false, code = 'INVALID_AMOUNT', error = 'IN amount must be > 0' })
  end
  newQty = qty + amount
elseif mode == 'OUT' then
  if amount <= 0 then
    return cjson.encode({ ok = false, code = 'INVALID_AMOUNT', error = 'OUT amount must be > 0' })
  end
  local available = qty - reserved
  if available < amount then
    return cjson.encode({ ok = false, code = 'INSUFFICIENT_STOCK', error = 'Insufficient available stock', available = available, requested = amount })
  end
  newQty = qty - amount
elseif mode == 'SET' then
  if amount < 0 then
    return cjson.encode({ ok = false, code = 'INVALID_AMOUNT', error = 'Stock quantity cannot be negative' })
  end
  if amount < reserved then
    return cjson.encode({ ok = false, code = 'BELOW_RESERVED', error = 'Cannot set quantity below reserved count', reserved = reserved })
  end
  newQty = amount
else
  return cjson.encode({ ok = false, code = 'INVALID_MODE', error = 'Unsupported stock adjustment mode' })
end

local delta = newQty - qty
local newAvailable = newQty - reserved
local newValue = newQty * unitCost

redis.call('HSET', skuKey, 'quantity', tostring(newQty), 'updated_at', nowIso)
redis.call('ZADD', zStockQty, newAvailable, sku)
redis.call('ZADD', zValue, newValue, sku)

if delta < 0 then
  redis.call('ZINCRBY', zTurnover, math.abs(delta), sku)
end

local isLowStock = newAvailable <= reorderPoint
if isLowStock then
  redis.call('SADD', lowStockSet, sku)
else
  redis.call('SREM', lowStockSet, sku)
end

local mvType = 'ADJUST'
if mode == 'IN' then mvType = 'STOCK_IN'
elseif mode == 'OUT' then mvType = 'STOCK_OUT' end

local streamId = redis.call('XADD', streamKey, 'MAXLEN', '~', '5000', '*',
  'sku', sku,
  'name', name,
  'warehouse', warehouse,
  'type', mvType,
  'delta', tostring(delta),
  'before_qty', tostring(qty),
  'after_qty', tostring(newQty),
  'available_after', tostring(newAvailable),
  'reason', reason,
  'actor', actor,
  'reference', reference,
  'timestamp', nowIso
)

return cjson.encode({
  ok = true,
  sku = sku,
  name = name,
  warehouse = warehouse,
  oldQty = qty,
  newQty = newQty,
  reserved = reserved,
  available = newAvailable,
  reorderPoint = reorderPoint,
  delta = delta,
  isLowStock = isLowStock,
  isOutOfStock = newAvailable <= 0,
  movementId = streamId
})
`;

const RESERVE_STOCK_LUA = `
local skuKey = KEYS[1]
local resKey = KEYS[2]
local resMetaKey = KEYS[3]
local activeResSet = KEYS[4]
local zResExpiry = KEYS[5]
local zStockQty = KEYS[6]
local lowStockSet = KEYS[7]
local streamKey = KEYS[8]

local resId = ARGV[1]
local sku = ARGV[2]
local reqQty = tonumber(ARGV[3])
local orderId = ARGV[4]
local ttlSec = tonumber(ARGV[5])
local nowMs = tonumber(ARGV[6])
local expiresAtMs = tonumber(ARGV[7])
local nowIso = ARGV[8]

if redis.call('EXISTS', skuKey) == 0 then
  return cjson.encode({ ok = false, code = 'NOT_FOUND', error = 'SKU not found: ' .. sku })
end

if reqQty <= 0 then
  return cjson.encode({ ok = false, code = 'INVALID_AMOUNT', error = 'Reservation quantity must be > 0' })
end

local qty = tonumber(redis.call('HGET', skuKey, 'quantity') or '0')
local reserved = tonumber(redis.call('HGET', skuKey, 'reserved') or '0')
local reorderPoint = tonumber(redis.call('HGET', skuKey, 'reorder_point') or '0')
local warehouse = redis.call('HGET', skuKey, 'warehouse') or ''
local name = redis.call('HGET', skuKey, 'name') or ''

local available = qty - reserved
if available < reqQty then
  return cjson.encode({
    ok = false,
    code = 'INSUFFICIENT_STOCK',
    error = 'Insufficient available stock for reservation',
    available = available,
    requested = reqQty
  })
end

local newReserved = reserved + reqQty
local newAvailable = qty - newReserved

redis.call('HSET', skuKey, 'reserved', tostring(newReserved), 'updated_at', nowIso)

local payload = cjson.encode({
  id = resId,
  sku = sku,
  qty = reqQty,
  orderId = orderId,
  status = 'ACTIVE',
  ttlSeconds = ttlSec,
  createdAtMs = nowMs,
  expiresAtMs = expiresAtMs,
  createdAt = nowIso
})

redis.call('SET', resKey, payload, 'EX', ttlSec)
redis.call('HSET', resMetaKey,
  'id', resId,
  'sku', sku,
  'qty', tostring(reqQty),
  'orderId', orderId,
  'createdAtMs', tostring(nowMs),
  'expiresAtMs', tostring(expiresAtMs),
  'createdAt', nowIso
)
redis.call('SADD', activeResSet, resId)
redis.call('ZADD', zResExpiry, expiresAtMs, resId)
redis.call('ZADD', zStockQty, newAvailable, sku)

local isLowStock = newAvailable <= reorderPoint
if isLowStock then
  redis.call('SADD', lowStockSet, sku)
else
  redis.call('SREM', lowStockSet, sku)
end

local streamId = redis.call('XADD', streamKey, 'MAXLEN', '~', '5000', '*',
  'sku', sku,
  'name', name,
  'warehouse', warehouse,
  'type', 'RESERVE',
  'delta', tostring(-reqQty),
  'before_qty', tostring(available),
  'after_qty', tostring(newAvailable),
  'available_after', tostring(newAvailable),
  'reason', 'Order reservation hold (' .. ttlSec .. 's TTL)',
  'actor', 'reservation-engine',
  'reference', orderId,
  'timestamp', nowIso
)

return cjson.encode({
  ok = true,
  resId = resId,
  sku = sku,
  name = name,
  warehouse = warehouse,
  qty = reqQty,
  orderId = orderId,
  quantity = qty,
  reserved = newReserved,
  available = newAvailable,
  reorderPoint = reorderPoint,
  isLowStock = isLowStock,
  isOutOfStock = newAvailable <= 0,
  ttlSeconds = ttlSec,
  expiresAtMs = expiresAtMs,
  movementId = streamId
})
`;

const RESOLVE_RESERVATION_LUA = `
local skuKey = KEYS[1]
local resKey = KEYS[2]
local resMetaKey = KEYS[3]
local activeResSet = KEYS[4]
local zResExpiry = KEYS[5]
local zStockQty = KEYS[6]
local zValue = KEYS[7]
local zTurnover = KEYS[8]
local lowStockSet = KEYS[9]
local streamKey = KEYS[10]

local resId = ARGV[1]
local action = ARGV[2]
local nowIso = ARGV[3]

if redis.call('EXISTS', resMetaKey) == 0 then
  return cjson.encode({ ok = false, code = 'NOT_FOUND', error = 'Reservation not found: ' .. resId })
end

if action == 'COMMIT' and redis.call('EXISTS', resKey) == 0 then
  return cjson.encode({ ok = false, code = 'EXPIRED', error = 'Reservation has expired and cannot be committed' })
end

local sku = redis.call('HGET', resMetaKey, 'sku')
local resQty = tonumber(redis.call('HGET', resMetaKey, 'qty') or '0')
local orderId = redis.call('HGET', resMetaKey, 'orderId') or ''

local qty = tonumber(redis.call('HGET', skuKey, 'quantity') or '0')
local reserved = tonumber(redis.call('HGET', skuKey, 'reserved') or '0')
local reorderPoint = tonumber(redis.call('HGET', skuKey, 'reorder_point') or '0')
local unitCost = tonumber(redis.call('HGET', skuKey, 'unit_cost') or '0')
local warehouse = redis.call('HGET', skuKey, 'warehouse') or ''
local name = redis.call('HGET', skuKey, 'name') or ''

local newQty = qty
local newReserved = math.max(0, reserved - resQty)
local mvType = 'RESERVATION_RELEASED'
local reason = 'Reservation released'
local delta = 0

if action == 'COMMIT' then
  newQty = math.max(0, qty - resQty)
  mvType = 'RESERVATION_COMMITTED'
  reason = 'Order fulfilled from reservation'
  delta = -resQty
  redis.call('ZINCRBY', zTurnover, resQty, sku)
  redis.call('ZADD', zValue, newQty * unitCost, sku)
elseif action == 'EXPIRE' then
  mvType = 'RESERVATION_EXPIRED'
  reason = 'Reservation TTL expired automatically'
end

local newAvailable = newQty - newReserved
if redis.call('EXISTS', skuKey) == 1 then
  redis.call('HSET', skuKey, 'quantity', tostring(newQty), 'reserved', tostring(newReserved), 'updated_at', nowIso)
  redis.call('ZADD', zStockQty, newAvailable, sku)
  if newAvailable <= reorderPoint then
    redis.call('SADD', lowStockSet, sku)
  else
    redis.call('SREM', lowStockSet, sku)
  end
end

redis.call('DEL', resKey, resMetaKey)
redis.call('SREM', activeResSet, resId)
redis.call('ZREM', zResExpiry, resId)

local streamId = redis.call('XADD', streamKey, 'MAXLEN', '~', '5000', '*',
  'sku', sku,
  'name', name,
  'warehouse', warehouse,
  'type', mvType,
  'delta', tostring(delta),
  'before_qty', tostring(qty),
  'after_qty', tostring(newQty),
  'available_after', tostring(newAvailable),
  'reason', reason,
  'actor', 'reservation-engine',
  'reference', orderId,
  'timestamp', nowIso
)

return cjson.encode({
  ok = true,
  action = action,
  resId = resId,
  sku = sku,
  name = name,
  warehouse = warehouse,
  orderId = orderId,
  qty = resQty,
  quantity = newQty,
  reserved = newReserved,
  available = newAvailable,
  reorderPoint = reorderPoint,
  isLowStock = newAvailable <= reorderPoint,
  isOutOfStock = newAvailable <= 0,
  movementId = streamId
})
`;

function registerLuaCommands(redis) {
  if (redis.isEmbedded) return;
  redis.defineCommand('invAdjustStock', { numberOfKeys: 6, lua: ADJUST_STOCK_LUA });
  redis.defineCommand('invReserveStock', { numberOfKeys: 8, lua: RESERVE_STOCK_LUA });
  redis.defineCommand('invResolveReservation', { numberOfKeys: 10, lua: RESOLVE_RESERVATION_LUA });
}

async function execAdjustStock(redis, keys, args) {
  const [skuKey, zStockQty, zValue, zTurnover, lowStockSet, streamKey] = keys;
  const [sku, mode, amountStr, reason, actor, reference, nowIso] = args;

  if (!redis.isEmbedded) {
    const raw = await redis.invAdjustStock(
      skuKey, zStockQty, zValue, zTurnover, lowStockSet, streamKey,
      sku, mode, String(amountStr), reason, actor, reference, nowIso
    );
    return JSON.parse(raw);
  }

  return redis.runAtomic(async () => {
    if ((await redis.exists(skuKey)) === 0) {
      return { ok: false, code: 'NOT_FOUND', error: `SKU not found: ${sku}` };
    }
    const hash = await redis.hgetall(skuKey);
    const qty = Number(hash.quantity || 0);
    const reserved = Number(hash.reserved || 0);
    const reorderPoint = Number(hash.reorder_point || 0);
    const unitCost = Number(hash.unit_cost || 0);
    const warehouse = hash.warehouse || '';
    const name = hash.name || '';
    const amount = Number(amountStr);

    let newQty = qty;
    if (mode === 'IN') {
      if (!(amount > 0)) return { ok: false, code: 'INVALID_AMOUNT', error: 'IN amount must be > 0' };
      newQty = qty + amount;
    } else if (mode === 'OUT') {
      if (!(amount > 0)) return { ok: false, code: 'INVALID_AMOUNT', error: 'OUT amount must be > 0' };
      const available = qty - reserved;
      if (available < amount) {
        return {
          ok: false,
          code: 'INSUFFICIENT_STOCK',
          error: 'Insufficient available stock',
          available,
          requested: amount,
        };
      }
      newQty = qty - amount;
    } else if (mode === 'SET') {
      if (amount < 0) return { ok: false, code: 'INVALID_AMOUNT', error: 'Stock quantity cannot be negative' };
      if (amount < reserved) {
        return {
          ok: false,
          code: 'BELOW_RESERVED',
          error: 'Cannot set quantity below reserved count',
          reserved,
        };
      }
      newQty = amount;
    } else {
      return { ok: false, code: 'INVALID_MODE', error: 'Unsupported stock adjustment mode' };
    }

    const delta = newQty - qty;
    const newAvailable = newQty - reserved;
    const newValue = newQty * unitCost;
    const isLowStock = newAvailable <= reorderPoint;

    await redis.hset(skuKey, 'quantity', String(newQty), 'updated_at', nowIso);
    await redis.zadd(zStockQty, newAvailable, sku);
    await redis.zadd(zValue, newValue, sku);
    if (delta < 0) await redis.zincrby(zTurnover, Math.abs(delta), sku);
    if (isLowStock) await redis.sadd(lowStockSet, sku);
    else await redis.srem(lowStockSet, sku);

    const mvType = mode === 'IN' ? 'STOCK_IN' : mode === 'OUT' ? 'STOCK_OUT' : 'ADJUST';
    const movementId = await redis.xadd(
      streamKey,
      'MAXLEN',
      '~',
      '5000',
      '*',
      'sku', sku,
      'name', name,
      'warehouse', warehouse,
      'type', mvType,
      'delta', String(delta),
      'before_qty', String(qty),
      'after_qty', String(newQty),
      'available_after', String(newAvailable),
      'reason', reason,
      'actor', actor,
      'reference', reference,
      'timestamp', nowIso
    );

    return {
      ok: true,
      sku,
      name,
      warehouse,
      oldQty: qty,
      newQty,
      reserved,
      available: newAvailable,
      reorderPoint,
      delta,
      isLowStock,
      isOutOfStock: newAvailable <= 0,
      movementId,
    };
  });
}

async function execReserveStock(redis, keys, args) {
  const [skuKey, resKey, resMetaKey, activeResSet, zResExpiry, zStockQty, lowStockSet, streamKey] = keys;
  const [resId, sku, reqQtyRaw, orderId, ttlSecRaw, nowMsRaw, expiresAtMsRaw, nowIso] = args;

  if (!redis.isEmbedded) {
    const raw = await redis.invReserveStock(
      skuKey, resKey, resMetaKey, activeResSet, zResExpiry, zStockQty, lowStockSet, streamKey,
      resId, sku, String(reqQtyRaw), orderId, String(ttlSecRaw), String(nowMsRaw), String(expiresAtMsRaw), nowIso
    );
    return JSON.parse(raw);
  }

  return redis.runAtomic(async () => {
    if ((await redis.exists(skuKey)) === 0) {
      return { ok: false, code: 'NOT_FOUND', error: `SKU not found: ${sku}` };
    }
    const reqQty = Number(reqQtyRaw);
    const ttlSec = Number(ttlSecRaw);
    const nowMs = Number(nowMsRaw);
    const expiresAtMs = Number(expiresAtMsRaw);
    if (!(reqQty > 0)) {
      return { ok: false, code: 'INVALID_AMOUNT', error: 'Reservation quantity must be > 0' };
    }

    const hash = await redis.hgetall(skuKey);
    const qty = Number(hash.quantity || 0);
    const reserved = Number(hash.reserved || 0);
    const reorderPoint = Number(hash.reorder_point || 0);
    const warehouse = hash.warehouse || '';
    const name = hash.name || '';

    const available = qty - reserved;
    if (available < reqQty) {
      return {
        ok: false,
        code: 'INSUFFICIENT_STOCK',
        error: 'Insufficient available stock for reservation',
        available,
        requested: reqQty,
      };
    }

    const newReserved = reserved + reqQty;
    const newAvailable = qty - newReserved;
    const isLowStock = newAvailable <= reorderPoint;

    await redis.hset(skuKey, 'reserved', String(newReserved), 'updated_at', nowIso);
    const payload = JSON.stringify({
      id: resId,
      sku,
      qty: reqQty,
      orderId,
      status: 'ACTIVE',
      ttlSeconds: ttlSec,
      createdAtMs: nowMs,
      expiresAtMs,
      createdAt: nowIso,
    });
    await redis.set(resKey, payload, 'EX', ttlSec);
    await redis.hset(resMetaKey, {
      id: resId,
      sku,
      qty: String(reqQty),
      orderId,
      createdAtMs: String(nowMs),
      expiresAtMs: String(expiresAtMs),
      createdAt: nowIso,
    });
    await redis.sadd(activeResSet, resId);
    await redis.zadd(zResExpiry, expiresAtMs, resId);
    await redis.zadd(zStockQty, newAvailable, sku);
    if (isLowStock) await redis.sadd(lowStockSet, sku);
    else await redis.srem(lowStockSet, sku);

    const movementId = await redis.xadd(
      streamKey,
      'MAXLEN',
      '~',
      '5000',
      '*',
      'sku', sku,
      'name', name,
      'warehouse', warehouse,
      'type', 'RESERVE',
      'delta', String(-reqQty),
      'before_qty', String(available),
      'after_qty', String(newAvailable),
      'available_after', String(newAvailable),
      'reason', `Order reservation hold (${ttlSec}s TTL)`,
      'actor', 'reservation-engine',
      'reference', orderId,
      'timestamp', nowIso
    );

    return {
      ok: true,
      resId,
      sku,
      name,
      warehouse,
      qty: reqQty,
      orderId,
      quantity: qty,
      reserved: newReserved,
      available: newAvailable,
      reorderPoint,
      isLowStock,
      isOutOfStock: newAvailable <= 0,
      ttlSeconds: ttlSec,
      expiresAtMs,
      movementId,
    };
  });
}

async function execResolveReservation(redis, keys, args) {
  const [
    skuKey, resKey, resMetaKey, activeResSet, zResExpiry,
    zStockQty, zValue, zTurnover, lowStockSet, streamKey,
  ] = keys;
  const [resId, action, nowIso] = args;

  if (!redis.isEmbedded) {
    const raw = await redis.invResolveReservation(
      skuKey, resKey, resMetaKey, activeResSet, zResExpiry,
      zStockQty, zValue, zTurnover, lowStockSet, streamKey,
      resId, action, nowIso
    );
    return JSON.parse(raw);
  }

  return redis.runAtomic(async () => {
    if ((await redis.exists(resMetaKey)) === 0) {
      return { ok: false, code: 'NOT_FOUND', error: `Reservation not found: ${resId}` };
    }
    if (action === 'COMMIT' && (await redis.exists(resKey)) === 0) {
      return { ok: false, code: 'EXPIRED', error: 'Reservation has expired and cannot be committed' };
    }

    const meta = await redis.hgetall(resMetaKey);
    const sku = meta.sku;
    const resQty = Number(meta.qty || 0);
    const orderId = meta.orderId || '';

    const skuExists = (await redis.exists(skuKey)) === 1;
    const hash = skuExists ? await redis.hgetall(skuKey) : {};
    const qty = Number(hash.quantity || 0);
    const reserved = Number(hash.reserved || 0);
    const reorderPoint = Number(hash.reorder_point || 0);
    const unitCost = Number(hash.unit_cost || 0);
    const warehouse = hash.warehouse || '';
    const name = hash.name || '';

    let newQty = qty;
    const newReserved = Math.max(0, reserved - resQty);
    let mvType = 'RESERVATION_RELEASED';
    let reason = 'Reservation released';
    let delta = 0;

    if (action === 'COMMIT') {
      newQty = Math.max(0, qty - resQty);
      mvType = 'RESERVATION_COMMITTED';
      reason = 'Order fulfilled from reservation';
      delta = -resQty;
      await redis.zincrby(zTurnover, resQty, sku);
      await redis.zadd(zValue, newQty * unitCost, sku);
    } else if (action === 'EXPIRE') {
      mvType = 'RESERVATION_EXPIRED';
      reason = 'Reservation TTL expired automatically';
    }

    const newAvailable = newQty - newReserved;
    const isLowStock = newAvailable <= reorderPoint;

    if (skuExists) {
      await redis.hset(skuKey, 'quantity', String(newQty), 'reserved', String(newReserved), 'updated_at', nowIso);
      await redis.zadd(zStockQty, newAvailable, sku);
      if (isLowStock) await redis.sadd(lowStockSet, sku);
      else await redis.srem(lowStockSet, sku);
    }

    await redis.del(resKey, resMetaKey);
    await redis.srem(activeResSet, resId);
    await redis.zrem(zResExpiry, resId);

    const movementId = await redis.xadd(
      streamKey,
      'MAXLEN',
      '~',
      '5000',
      '*',
      'sku', sku,
      'name', name,
      'warehouse', warehouse,
      'type', mvType,
      'delta', String(delta),
      'before_qty', String(qty),
      'after_qty', String(newQty),
      'available_after', String(newAvailable),
      'reason', reason,
      'actor', 'reservation-engine',
      'reference', orderId,
      'timestamp', nowIso
    );

    return {
      ok: true,
      action,
      resId,
      sku,
      name,
      warehouse,
      orderId,
      qty: resQty,
      quantity: newQty,
      reserved: newReserved,
      available: newAvailable,
      reorderPoint,
      isLowStock,
      isOutOfStock: newAvailable <= 0,
      movementId,
    };
  });
}

module.exports = {
  ADJUST_STOCK_LUA,
  RESERVE_STOCK_LUA,
  RESOLVE_RESERVATION_LUA,
  registerLuaCommands,
  execAdjustStock,
  execReserveStock,
  execResolveReservation,
};
