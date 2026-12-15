'use strict';

/**
 * Canonical Redis keyspace schema for Smart Inventory Management System.
 *
 * Data Structure Mapping:
 *  - inv:sku:<SKU>            (Hash)   : Product record & stock counters
 *  - inv:skus                 (Set)    : Master SKU index
 *  - inv:cat:<CATEGORY>       (Set)    : Secondary index by category
 *  - inv:wh:<WAREHOUSE>       (Set)    : Secondary index by warehouse
 *  - inv:low_stock            (Set)    : Active low-stock / out-of-stock SKUs
 *  - inv:z:stock_qty          (ZSet)   : Available quantity leaderboard/range index
 *  - inv:z:turnover           (ZSet)   : Total units sold/consumed velocity ranking
 *  - inv:z:value              (ZSet)   : Total stock valuation (qty * unit_cost)
 *  - inv:res:<RES_ID>         (String) : Active reservation payload with Redis EX TTL
 *  - inv:res_meta:<RES_ID>    (Hash)   : Shadow metadata for expired reservation cleanup
 *  - inv:reservations:active  (Set)    : Active reservation IDs
 *  - inv:z:res_expiry         (ZSet)   : Reservation expiry epoch-ms index
 *  - inv:stream:movements     (Stream) : Immutable append-only stock movement log
 *  - inv:alerts               (PubSub) : Real-time stock alert channel
 *  - inv:alerts:recent        (List)   : Capped recent alerts list for replay
 *  - inv:suppliers            (Set)    : Supplier IDs
 *  - inv:supplier:<ID>        (Hash)   : Supplier directory details
 */

const PREFIX = 'inv';

function normalizeSegment(value) {
  return String(value || '')
    .trim()
    .toUpperCase()
    .replace(/\s+/g, '_');
}

module.exports = {
  PREFIX,
  sku: (sku) => `${PREFIX}:sku:${normalizeSegment(sku)}`,
  skuIndex: () => `${PREFIX}:skus`,
  categoryIndex: (category) => `${PREFIX}:cat:${normalizeSegment(category)}`,
  warehouseIndex: (warehouse) => `${PREFIX}:wh:${normalizeSegment(warehouse)}`,
  lowStockSet: () => `${PREFIX}:low_stock`,

  zStockQty: () => `${PREFIX}:z:stock_qty`,
  zTurnover: () => `${PREFIX}:z:turnover`,
  zValue: () => `${PREFIX}:z:value`,

  reservation: (resId) => `${PREFIX}:res:${resId}`,
  reservationMeta: (resId) => `${PREFIX}:res_meta:${resId}`,
  activeReservations: () => `${PREFIX}:reservations:active`,
  zReservationExpiry: () => `${PREFIX}:z:res_expiry`,

  movementStream: () => `${PREFIX}:stream:movements`,
  alertChannel: () => `${PREFIX}:alerts`,
  recentAlertsList: () => `${PREFIX}:alerts:recent`,

  suppliersSet: () => `${PREFIX}:suppliers`,
  supplier: (id) => `${PREFIX}:supplier:${normalizeSegment(id)}`,

  normalizeSegment,
};
