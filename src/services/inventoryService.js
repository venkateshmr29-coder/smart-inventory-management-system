'use strict';

const keys = require('../redis/keys');
const { execAdjustStock } = require('../redis/luaScripts');

function parseStreamEntry([id, flatFields]) {
  const obj = { id };
  for (let i = 0; i < flatFields.length; i += 2) {
    obj[flatFields[i]] = flatFields[i + 1];
  }
  if (obj.delta !== undefined) obj.delta = Number(obj.delta);
  if (obj.before_qty !== undefined) obj.before_qty = Number(obj.before_qty);
  if (obj.after_qty !== undefined) obj.after_qty = Number(obj.after_qty);
  if (obj.available_after !== undefined) obj.available_after = Number(obj.available_after);
  return obj;
}

function parseZSetWithScores(flat) {
  const result = [];
  for (let i = 0; i < flat.length; i += 2) {
    result.push({ member: flat[i], score: Number(flat[i + 1]) });
  }
  return result;
}

function formatProduct(raw, turnover = 0) {
  if (!raw || !raw.sku) return null;
  const quantity = Number(raw.quantity || 0);
  const reserved = Number(raw.reserved || 0);
  const available = quantity - reserved;
  const reorderPoint = Number(raw.reorder_point || 0);
  const maxCapacity = Number(raw.max_capacity || 100);
  const unitCost = Number(raw.unit_cost || 0);
  const sellingPrice = Number(raw.selling_price || 0);
  const stockValue = Number((quantity * unitCost).toFixed(2));

  let status = 'HEALTHY';
  if (available <= 0) status = 'OUT_OF_STOCK';
  else if (available <= reorderPoint) status = 'LOW_STOCK';
  else if (maxCapacity > 0 && quantity > maxCapacity) status = 'OVERSTOCK';

  return {
    sku: raw.sku,
    base_sku: raw.base_sku || raw.sku,
    name: raw.name || '',
    category: raw.category || 'GENERAL',
    warehouse: raw.warehouse || 'WH-MAIN',
    supplier_id: raw.supplier_id || '',
    unit_cost: unitCost,
    selling_price: sellingPrice,
    quantity,
    reserved,
    available,
    reorder_point: reorderPoint,
    max_capacity: maxCapacity,
    stock_value: stockValue,
    turnover: Number(turnover || 0),
    status,
    location_bin: raw.location_bin || '',
    created_at: raw.created_at || '',
    updated_at: raw.updated_at || '',
  };
}

class ServiceError extends Error {
  constructor(message, statusCode = 400, code = 'BAD_REQUEST', details = {}) {
    super(message);
    this.statusCode = statusCode;
    this.code = code;
    this.details = details;
  }
}

function createInventoryService({ redis, alertService, onChange }) {
  function emitChange(event) {
    if (typeof onChange === 'function') {
      try {
        onChange(event);
      } catch (_) {}
    }
  }

  async function fetchProductsBySkus(skus) {
    if (!skus || skus.length === 0) return [];
    const pipe = redis.pipeline();
    for (const s of skus) {
      pipe.hgetall(keys.sku(s));
      pipe.zscore(keys.zTurnover(), s);
    }
    const results = await pipe.exec();
    const items = [];
    for (let i = 0; i < results.length; i += 2) {
      const [errHash, raw] = results[i];
      const [errTurn, turnScore] = results[i + 1];
      if (!errHash && raw && raw.sku) {
        items.push(formatProduct(raw, !errTurn && turnScore ? Number(turnScore) : 0));
      }
    }
    return items;
  }

  async function createProduct(input) {
    const sku = keys.normalizeSegment(input.sku);
    if (!sku) throw new ServiceError('SKU is required', 400, 'VALIDATION_ERROR');
    if (!input.name || !String(input.name).trim()) {
      throw new ServiceError('Product name is required', 400, 'VALIDATION_ERROR');
    }

    const skuKey = keys.sku(sku);
    if ((await redis.exists(skuKey)) === 1) {
      throw new ServiceError(`SKU "${sku}" already exists`, 409, 'DUPLICATE_SKU');
    }

    const quantity = Math.max(0, Math.floor(Number(input.quantity ?? 0)));
    const reserved = Math.max(0, Math.floor(Number(input.reserved ?? 0)));
    const reorderPoint = Math.max(0, Math.floor(Number(input.reorder_point ?? 10)));
    const maxCapacity = Math.max(reorderPoint + 1, Math.floor(Number(input.max_capacity ?? 200)));
    const unitCost = Math.max(0, Number(input.unit_cost ?? 0));
    const sellingPrice = Math.max(0, Number(input.selling_price ?? unitCost * 1.25));
    const category = keys.normalizeSegment(input.category || 'GENERAL');
    const warehouse = keys.normalizeSegment(input.warehouse || 'WH-BLR');
    const nowIso = new Date().toISOString();

    const record = {
      sku,
      base_sku: keys.normalizeSegment(input.base_sku || sku),
      name: String(input.name).trim(),
      category,
      warehouse,
      supplier_id: input.supplier_id ? keys.normalizeSegment(input.supplier_id) : 'SUP-01',
      unit_cost: String(unitCost),
      selling_price: String(sellingPrice),
      quantity: String(quantity),
      reserved: String(reserved),
      reorder_point: String(reorderPoint),
      max_capacity: String(maxCapacity),
      location_bin: String(input.location_bin || 'A-01').trim(),
      created_at: nowIso,
      updated_at: nowIso,
    };

    const available = quantity - reserved;
    const pipe = redis.pipeline();
    pipe.hset(skuKey, record);
    pipe.sadd(keys.skuIndex(), sku);
    pipe.sadd(keys.categoryIndex(category), sku);
    pipe.sadd(keys.warehouseIndex(warehouse), sku);
    pipe.zadd(keys.zStockQty(), available, sku);
    pipe.zadd(keys.zValue(), quantity * unitCost, sku);
    pipe.zadd(keys.zTurnover(), Number(input.initial_turnover || 0), sku);
    if (available <= reorderPoint) {
      pipe.sadd(keys.lowStockSet(), sku);
    } else {
      pipe.srem(keys.lowStockSet(), sku);
    }
    pipe.xadd(
      keys.movementStream(),
      'MAXLEN',
      '~',
      '5000',
      '*',
      'sku', sku,
      'name', record.name,
      'warehouse', warehouse,
      'type', 'SKU_CREATED',
      'delta', String(quantity),
      'before_qty', '0',
      'after_qty', String(quantity),
      'available_after', String(available),
      'reason', input.reason || 'Initial catalog onboarding',
      'actor', input.actor || 'admin',
      'reference', input.reference || 'CATALOG',
      'timestamp', nowIso
    );
    await pipe.exec();

    if (available <= reorderPoint && alertService) {
      await alertService.evaluateStockAlert({
        sku,
        name: record.name,
        warehouse,
        available,
        reorderPoint,
      });
    }

    const created = await getProduct(sku);
    emitChange({ type: 'SKU_CREATED', product: created });
    return created;
  }

  async function updateProduct(rawSku, patch) {
    const sku = keys.normalizeSegment(rawSku);
    const skuKey = keys.sku(sku);
    const existing = await redis.hgetall(skuKey);
    if (!existing || !existing.sku) {
      throw new ServiceError(`SKU "${sku}" not found`, 404, 'NOT_FOUND');
    }

    const oldCategory = existing.category;
    const oldWarehouse = existing.warehouse;
    const newCategory = patch.category ? keys.normalizeSegment(patch.category) : oldCategory;
    const newWarehouse = patch.warehouse ? keys.normalizeSegment(patch.warehouse) : oldWarehouse;
    const unitCost = patch.unit_cost !== undefined ? Math.max(0, Number(patch.unit_cost)) : Number(existing.unit_cost);
    const sellingPrice = patch.selling_price !== undefined ? Math.max(0, Number(patch.selling_price)) : Number(existing.selling_price);
    const reorderPoint = patch.reorder_point !== undefined ? Math.max(0, Math.floor(Number(patch.reorder_point))) : Number(existing.reorder_point);
    const maxCapacity = patch.max_capacity !== undefined ? Math.max(1, Math.floor(Number(patch.max_capacity))) : Number(existing.max_capacity);
    const nowIso = new Date().toISOString();

    const quantity = Number(existing.quantity || 0);
    const reserved = Number(existing.reserved || 0);
    const available = quantity - reserved;

    const updates = {
      name: patch.name !== undefined ? String(patch.name).trim() : existing.name,
      category: newCategory,
      warehouse: newWarehouse,
      supplier_id: patch.supplier_id !== undefined ? keys.normalizeSegment(patch.supplier_id) : existing.supplier_id,
      unit_cost: String(unitCost),
      selling_price: String(sellingPrice),
      reorder_point: String(reorderPoint),
      max_capacity: String(maxCapacity),
      location_bin: patch.location_bin !== undefined ? String(patch.location_bin).trim() : existing.location_bin,
      updated_at: nowIso,
    };

    const pipe = redis.pipeline();
    pipe.hset(skuKey, updates);
    if (newCategory !== oldCategory) {
      pipe.srem(keys.categoryIndex(oldCategory), sku);
      pipe.sadd(keys.categoryIndex(newCategory), sku);
    }
    if (newWarehouse !== oldWarehouse) {
      pipe.srem(keys.warehouseIndex(oldWarehouse), sku);
      pipe.sadd(keys.warehouseIndex(newWarehouse), sku);
    }
    pipe.zadd(keys.zValue(), quantity * unitCost, sku);
    if (available <= reorderPoint) {
      pipe.sadd(keys.lowStockSet(), sku);
    } else {
      pipe.srem(keys.lowStockSet(), sku);
    }
    await pipe.exec();

    const updated = await getProduct(sku);
    emitChange({ type: 'SKU_UPDATED', product: updated });
    return updated;
  }

  async function deleteProduct(rawSku) {
    const sku = keys.normalizeSegment(rawSku);
    const skuKey = keys.sku(sku);
    const existing = await redis.hgetall(skuKey);
    if (!existing || !existing.sku) {
      throw new ServiceError(`SKU "${sku}" not found`, 404, 'NOT_FOUND');
    }
    if (Number(existing.reserved || 0) > 0) {
      throw new ServiceError(
        `Cannot delete SKU "${sku}" while ${existing.reserved} units are reserved`,
        409,
        'HAS_ACTIVE_RESERVATIONS'
      );
    }

    const nowIso = new Date().toISOString();
    const pipe = redis.pipeline();
    pipe.del(skuKey);
    pipe.srem(keys.skuIndex(), sku);
    pipe.srem(keys.categoryIndex(existing.category), sku);
    pipe.srem(keys.warehouseIndex(existing.warehouse), sku);
    pipe.srem(keys.lowStockSet(), sku);
    pipe.zrem(keys.zStockQty(), sku);
    pipe.zrem(keys.zValue(), sku);
    pipe.zrem(keys.zTurnover(), sku);
    pipe.xadd(
      keys.movementStream(),
      'MAXLEN',
      '~',
      '5000',
      '*',
      'sku', sku,
      'name', existing.name,
      'warehouse', existing.warehouse,
      'type', 'SKU_DELETED',
      'delta', String(-Number(existing.quantity || 0)),
      'before_qty', String(existing.quantity || 0),
      'after_qty', '0',
      'available_after', '0',
      'reason', 'SKU removed from inventory catalog',
      'actor', 'admin',
      'reference', 'CATALOG',
      'timestamp', nowIso
    );
    await pipe.exec();

    emitChange({ type: 'SKU_DELETED', sku });
    return { deleted: true, sku };
  }

  async function getProduct(rawSku) {
    const sku = keys.normalizeSegment(rawSku);
    const [raw, turnover] = await Promise.all([
      redis.hgetall(keys.sku(sku)),
      redis.zscore(keys.zTurnover(), sku),
    ]);
    if (!raw || !raw.sku) return null;
    return formatProduct(raw, turnover ? Number(turnover) : 0);
  }

  async function listProducts(filters = {}) {
    const { search, category, warehouse, status, sortBy = 'sku', order = 'asc' } = filters;

    const indexKeys = [];
    if (category && category !== 'ALL') {
      indexKeys.push(keys.categoryIndex(category));
    }
    if (warehouse && warehouse !== 'ALL') {
      indexKeys.push(keys.warehouseIndex(warehouse));
    }

    let skus;
    if (indexKeys.length === 0) {
      skus = status === 'LOW_STOCK'
        ? await redis.smembers(keys.lowStockSet())
        : await redis.smembers(keys.skuIndex());
    } else if (indexKeys.length === 1) {
      skus = await redis.smembers(indexKeys[0]);
    } else {
      skus = await redis.sinter(...indexKeys);
    }

    let products = await fetchProductsBySkus(skus);

    if (status && status !== 'ALL') {
      products = products.filter((p) => p.status === status);
    }

    if (search && String(search).trim()) {
      const q = String(search).trim().toLowerCase();
      products = products.filter(
        (p) =>
          p.sku.toLowerCase().includes(q) ||
          p.name.toLowerCase().includes(q) ||
          p.category.toLowerCase().includes(q) ||
          p.warehouse.toLowerCase().includes(q) ||
          p.location_bin.toLowerCase().includes(q)
      );
    }

    const dir = order === 'desc' ? -1 : 1;
    products.sort((a, b) => {
      switch (sortBy) {
        case 'available':
          return (a.available - b.available) * dir;
        case 'quantity':
          return (a.quantity - b.quantity) * dir;
        case 'value':
          return (a.stock_value - b.stock_value) * dir;
        case 'turnover':
          return (a.turnover - b.turnover) * dir;
        case 'name':
          return a.name.localeCompare(b.name) * dir;
        case 'updated_at':
          return a.updated_at.localeCompare(b.updated_at) * dir;
        default:
          return a.sku.localeCompare(b.sku) * dir;
      }
    });

    return products;
  }

  async function adjustStock({ sku: rawSku, mode, amount, reason, actor, reference }) {
    const sku = keys.normalizeSegment(rawSku);
    const existing = await getProduct(sku);
    if (!existing) {
      throw new ServiceError(`SKU "${sku}" not found`, 404, 'NOT_FOUND');
    }

    const nowIso = new Date().toISOString();
    const res = await execAdjustStock(
      redis,
      [
        keys.sku(sku),
        keys.zStockQty(),
        keys.zValue(),
        keys.zTurnover(),
        keys.lowStockSet(),
        keys.movementStream(),
      ],
      [
        sku,
        String(mode || '').toUpperCase(),
        String(Number(amount)),
        String(reason || 'Manual stock adjustment').trim(),
        String(actor || 'operator').trim(),
        String(reference || 'MANUAL').trim(),
        nowIso,
      ]
    );

    if (!res.ok) {
      const status = res.code === 'NOT_FOUND' ? 404 : res.code === 'INSUFFICIENT_STOCK' || res.code === 'BELOW_RESERVED' ? 409 : 400;
      throw new ServiceError(res.error, status, res.code, res);
    }

    if (alertService) {
      await alertService.evaluateStockAlert({
        sku: res.sku,
        name: res.name,
        warehouse: res.warehouse,
        available: res.available,
        reorderPoint: res.reorderPoint,
        previousAvailable: existing.available,
      });
    }

    const product = await getProduct(sku);
    emitChange({ type: 'STOCK_ADJUSTED', product, movementId: res.movementId });
    return { ...res, product };
  }

  async function transferStock({ fromSku: rawFromSku, toWarehouse: rawToWarehouse, qty, actor = 'dispatcher', reason }) {
    const fromSku = keys.normalizeSegment(rawFromSku);
    const toWarehouse = keys.normalizeSegment(rawToWarehouse);
    const amount = Math.floor(Number(qty));

    if (!fromSku || !toWarehouse) {
      throw new ServiceError('Source SKU and destination warehouse are required', 400, 'VALIDATION_ERROR');
    }
    if (!(amount > 0)) {
      throw new ServiceError('Transfer quantity must be > 0', 400, 'INVALID_AMOUNT');
    }

    const source = await getProduct(fromSku);
    if (!source) {
      throw new ServiceError(`Source SKU "${fromSku}" not found`, 404, 'NOT_FOUND');
    }
    if (source.warehouse === toWarehouse) {
      throw new ServiceError('Destination warehouse must differ from source warehouse', 400, 'SAME_WAREHOUSE');
    }

    const ref = `TRF-${Date.now().toString(36).toUpperCase()}`;
    const outRes = await adjustStock({
      sku: fromSku,
      mode: 'OUT',
      amount,
      reason: reason || `Transfer to ${toWarehouse}`,
      actor,
      reference: ref,
    });

    // Find matching product in destination warehouse by base_sku or create one
    const destSkus = await redis.smembers(keys.warehouseIndex(toWarehouse));
    const destProducts = await fetchProductsBySkus(destSkus);
    let destProduct = destProducts.find((p) => p.base_sku === source.base_sku);

    if (!destProduct) {
      const candidateSku = `${source.base_sku}-${toWarehouse}`;
      const existingCandidate = await getProduct(candidateSku);
      if (existingCandidate) {
        destProduct = existingCandidate;
      } else {
        destProduct = await createProduct({
          sku: candidateSku,
          base_sku: source.base_sku,
          name: source.name,
          category: source.category,
          warehouse: toWarehouse,
          supplier_id: source.supplier_id,
          unit_cost: source.unit_cost,
          selling_price: source.selling_price,
          quantity: amount,
          reorder_point: source.reorder_point,
          max_capacity: source.max_capacity,
          location_bin: source.location_bin,
          reason: `Transfer received from ${source.warehouse} (${fromSku})`,
          actor,
          reference: ref,
        });
        return {
          reference: ref,
          qty: amount,
          from: outRes.product,
          to: destProduct,
          createdDestinationSku: true,
        };
      }
    }

    const inRes = await adjustStock({
      sku: destProduct.sku,
      mode: 'IN',
      amount,
      reason: reason || `Transfer received from ${source.warehouse} (${fromSku})`,
      actor,
      reference: ref,
    });

    return {
      reference: ref,
      qty: amount,
      from: outRes.product,
      to: inRes.product,
      createdDestinationSku: false,
    };
  }

  async function getMovements({ sku, type, limit = 50 } = {}) {
    const fetchCount = Math.min(500, Math.max(limit * 3, 100));
    const entries = await redis.xrevrange(keys.movementStream(), '+', '-', 'COUNT', fetchCount);
    let parsed = entries.map(parseStreamEntry);

    if (sku) {
      const target = keys.normalizeSegment(sku);
      parsed = parsed.filter((m) => m.sku === target);
    }
    if (type && type !== 'ALL') {
      parsed = parsed.filter((m) => m.type === type);
    }
    return parsed.slice(0, limit);
  }

  async function getDashboardSummary() {
    const products = await listProducts();
    const [topTurnoverRaw, topValueRaw, lowStockSkus, activeResCount, movementCount] = await Promise.all([
      redis.zrevrange(keys.zTurnover(), 0, 4, 'WITHSCORES'),
      redis.zrevrange(keys.zValue(), 0, 4, 'WITHSCORES'),
      redis.smembers(keys.lowStockSet()),
      redis.scard(keys.activeReservations()),
      redis.xlen(keys.movementStream()),
    ]);

    const productMap = new Map(products.map((p) => [p.sku, p]));
    const totalUnits = products.reduce((s, p) => s + p.quantity, 0);
    const totalReserved = products.reduce((s, p) => s + p.reserved, 0);
    const totalAvailable = products.reduce((s, p) => s + p.available, 0);
    const totalValuation = Number(products.reduce((s, p) => s + p.stock_value, 0).toFixed(2));
    const outOfStockCount = products.filter((p) => p.status === 'OUT_OF_STOCK').length;
    const lowStockCount = products.filter((p) => p.status === 'LOW_STOCK').length;

    const warehouseMap = new Map();
    const categoryMap = new Map();

    for (const p of products) {
      const wh = warehouseMap.get(p.warehouse) || { warehouse: p.warehouse, skus: 0, units: 0, available: 0, reserved: 0, value: 0, lowStock: 0 };
      wh.skus += 1;
      wh.units += p.quantity;
      wh.available += p.available;
      wh.reserved += p.reserved;
      wh.value = Number((wh.value + p.stock_value).toFixed(2));
      if (p.status === 'LOW_STOCK' || p.status === 'OUT_OF_STOCK') wh.lowStock += 1;
      warehouseMap.set(p.warehouse, wh);

      const cat = categoryMap.get(p.category) || { category: p.category, skus: 0, units: 0, value: 0 };
      cat.skus += 1;
      cat.units += p.quantity;
      cat.value = Number((cat.value + p.stock_value).toFixed(2));
      categoryMap.set(p.category, cat);
    }

    const topMovers = parseZSetWithScores(topTurnoverRaw).map(({ member, score }) => ({
      sku: member,
      name: productMap.get(member)?.name || member,
      warehouse: productMap.get(member)?.warehouse || '',
      turnover: score,
      available: productMap.get(member)?.available ?? 0,
    }));

    const topValued = parseZSetWithScores(topValueRaw).map(({ member, score }) => ({
      sku: member,
      name: productMap.get(member)?.name || member,
      warehouse: productMap.get(member)?.warehouse || '',
      stock_value: Number(score.toFixed(2)),
      quantity: productMap.get(member)?.quantity ?? 0,
    }));

    return {
      kpis: {
        totalSkus: products.length,
        totalUnits,
        totalReserved,
        totalAvailable,
        totalValuation,
        lowStockCount,
        outOfStockCount,
        lowStockAlertSetSize: lowStockSkus.length,
        activeReservations: activeResCount,
        totalMovements: movementCount,
      },
      warehouses: Array.from(warehouseMap.values()).sort((a, b) => b.value - a.value),
      categories: Array.from(categoryMap.values()).sort((a, b) => b.value - a.value),
      topMovers,
      topValued,
    };
  }

  async function upsertSupplier(input) {
    const id = keys.normalizeSegment(input.id);
    if (!id) throw new ServiceError('Supplier ID is required', 400, 'VALIDATION_ERROR');
    const record = {
      id,
      name: String(input.name || id).trim(),
      contact_email: String(input.contact_email || '').trim(),
      lead_time_days: String(Math.max(1, Number(input.lead_time_days || 5))),
      region: String(input.region || 'India').trim(),
    };
    const pipe = redis.pipeline();
    pipe.hset(keys.supplier(id), record);
    pipe.sadd(keys.suppliersSet(), id);
    await pipe.exec();
    return {
      ...record,
      lead_time_days: Number(record.lead_time_days),
    };
  }

  async function listSuppliers() {
    const ids = await redis.smembers(keys.suppliersSet());
    if (ids.length === 0) return [];
    const pipe = redis.pipeline();
    for (const id of ids) pipe.hgetall(keys.supplier(id));
    const res = await pipe.exec();
    return res
      .map(([err, data]) => (!err && data && data.id ? { ...data, lead_time_days: Number(data.lead_time_days || 5) } : null))
      .filter(Boolean)
      .sort((a, b) => a.id.localeCompare(b.id));
  }

  return {
    createProduct,
    updateProduct,
    deleteProduct,
    getProduct,
    listProducts,
    adjustStock,
    transferStock,
    getMovements,
    getDashboardSummary,
    upsertSupplier,
    listSuppliers,
    ServiceError,
  };
}

module.exports = {
  createInventoryService,
  ServiceError,
  parseStreamEntry,
};
