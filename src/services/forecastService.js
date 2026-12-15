'use strict';

const keys = require('../redis/keys');
const { parseStreamEntry } = require('./inventoryService');

function createForecastService({ redis, inventoryService }) {
  async function getForecastReport() {
    const [products, suppliers, streamEntries] = await Promise.all([
      inventoryService.listProducts(),
      inventoryService.listSuppliers(),
      redis.xrevrange(keys.movementStream(), '+', '-', 'COUNT', 1000),
    ]);

    const supplierMap = new Map(suppliers.map((s) => [s.id, s]));
    const movements = streamEntries.map(parseStreamEntry);

    // Aggregate consumption events per SKU from the Redis Stream
    const consumptionStats = new Map();
    const nowMs = Date.now();
    const windowDays = 14;
    const windowStartMs = nowMs - windowDays * 24 * 60 * 60 * 1000;

    for (const mv of movements) {
      if (mv.type !== 'STOCK_OUT' && mv.type !== 'RESERVATION_COMMITTED') continue;
      const qtyOut = Math.abs(Number(mv.delta || 0));
      if (!(qtyOut > 0)) continue;

      const ts = mv.timestamp ? Date.parse(mv.timestamp) : nowMs;
      const stat = consumptionStats.get(mv.sku) || {
        totalOut: 0,
        recentOut: 0,
        events: 0,
        earliestTs: ts,
      };
      stat.totalOut += qtyOut;
      stat.events += 1;
      if (ts >= windowStartMs) stat.recentOut += qtyOut;
      if (ts < stat.earliestTs) stat.earliestTs = ts;
      consumptionStats.set(mv.sku, stat);
    }

    const items = products.map((p) => {
      const stat = consumptionStats.get(p.sku);
      const supplier = supplierMap.get(p.supplier_id);
      const leadTimeDays = supplier ? supplier.lead_time_days : 5;

      // Blend observed recent consumption and total Redis ZSet turnover for resilient velocity
      let dailyVelocity = 0;
      if (stat && stat.recentOut > 0) {
        const spanDays = Math.max(1, Math.min(windowDays, (nowMs - stat.earliestTs) / (24 * 60 * 60 * 1000) || 7));
        dailyVelocity = Number((stat.recentOut / Math.max(1, Math.min(spanDays, 7))).toFixed(2));
      } else if (p.turnover > 0) {
        dailyVelocity = Number((p.turnover / 14).toFixed(2));
      }

      const daysOfCover =
        dailyVelocity > 0
          ? Number((Math.max(0, p.available) / dailyVelocity).toFixed(1))
          : p.available > 0
          ? 999
          : 0;

      const safetyBufferUnits = Math.ceil(dailyVelocity * leadTimeDays);
      const dynamicReorderPoint = Math.max(p.reorder_point, safetyBufferUnits);

      let riskLevel = 'LOW';
      if (p.available <= 0) {
        riskLevel = 'CRITICAL';
      } else if (daysOfCover <= leadTimeDays || p.available <= p.reorder_point) {
        riskLevel = daysOfCover <= 3 || p.available <= Math.ceil(p.reorder_point * 0.5) ? 'CRITICAL' : 'HIGH';
      } else if (daysOfCover <= leadTimeDays * 2) {
        riskLevel = 'MEDIUM';
      }

      const targetLevel = Math.max(p.max_capacity, dynamicReorderPoint * 2);
      const needsReorder = p.available <= dynamicReorderPoint || riskLevel === 'CRITICAL' || riskLevel === 'HIGH';
      const recommendedReorderQty = needsReorder
        ? Math.max(0, targetLevel - p.available)
        : 0;

      return {
        sku: p.sku,
        name: p.name,
        category: p.category,
        warehouse: p.warehouse,
        available: p.available,
        reserved: p.reserved,
        reorder_point: p.reorder_point,
        dynamic_reorder_point: dynamicReorderPoint,
        max_capacity: p.max_capacity,
        lead_time_days: leadTimeDays,
        daily_velocity: dailyVelocity,
        turnover_total: p.turnover,
        days_of_cover: daysOfCover,
        risk_level: riskLevel,
        recommended_reorder_qty: recommendedReorderQty,
        estimated_reorder_cost: Number((recommendedReorderQty * p.unit_cost).toFixed(2)),
        supplier_name: supplier ? supplier.name : p.supplier_id,
      };
    });

    const riskRank = { CRITICAL: 0, HIGH: 1, MEDIUM: 2, LOW: 3 };
    items.sort((a, b) => {
      if (riskRank[a.risk_level] !== riskRank[b.risk_level]) {
        return riskRank[a.risk_level] - riskRank[b.risk_level];
      }
      return a.days_of_cover - b.days_of_cover;
    });

    const summary = {
      criticalCount: items.filter((i) => i.risk_level === 'CRITICAL').length,
      highRiskCount: items.filter((i) => i.risk_level === 'HIGH').length,
      mediumRiskCount: items.filter((i) => i.risk_level === 'MEDIUM').length,
      totalRecommendedUnits: items.reduce((s, i) => s + i.recommended_reorder_qty, 0),
      totalRecommendedCost: Number(items.reduce((s, i) => s + i.estimated_reorder_cost, 0).toFixed(2)),
    };

    return { summary, items };
  }

  return {
    getForecastReport,
  };
}

module.exports = {
  createForecastService,
};
