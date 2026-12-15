'use strict';

/**
 * Concurrency demonstration:
 * Fires 12 parallel reservation requests of 2 units each against a SKU with only 10 units in stock.
 * Guarantees exactly 5 succeed (10 units reserved) and 7 fail cleanly with INSUFFICIENT_STOCK
 * — zero overselling.
 */
const { createRedisConnection } = require('../src/redis/client');
const { createInventoryService } = require('../src/services/inventoryService');
const { createReservationService } = require('../src/services/reservationService');

async function main() {
  const { client, subscriber, mode } = await createRedisConnection({ forceEmbedded: true, snapshotPath: null });
  const inventoryService = createInventoryService({ redis: client });
  const reservationService = createReservationService({ redis: client });

  await inventoryService.createProduct({
    sku: 'FLASH-GPU-001',
    name: 'Limited Edition Edge Accelerator',
    category: 'COMPUTE',
    warehouse: 'WH-BLR',
    unit_cost: 500,
    selling_price: 750,
    quantity: 10,
    reorder_point: 2,
    max_capacity: 20,
  });

  console.log(`[Concurrency Demo] Engine=${mode}. Launching 12 concurrent reservations (2 units each) against 10 available units...`);

  const attempts = Array.from({ length: 12 }, (_, idx) =>
    reservationService
      .reserveStock({
        sku: 'FLASH-GPU-001',
        qty: 2,
        orderId: `ORD-RACE-${idx + 1}`,
        ttlSeconds: 120,
      })
      .then((res) => ({ status: 'RESERVED', orderId: res.orderId, resId: res.resId }))
      .catch((err) => ({ status: 'REJECTED', orderId: `ORD-RACE-${idx + 1}`, reason: err.code || err.message }))
  );

  const outcomes = await Promise.all(attempts);
  const succeeded = outcomes.filter((o) => o.status === 'RESERVED');
  const rejected = outcomes.filter((o) => o.status === 'REJECTED');
  const finalProduct = await inventoryService.getProduct('FLASH-GPU-001');

  console.table(outcomes);
  console.log(`Succeeded: ${succeeded.length}, Rejected: ${rejected.length}`);
  console.log(`Final SKU state -> quantity=${finalProduct.quantity}, reserved=${finalProduct.reserved}, available=${finalProduct.available}`);

  await subscriber.quit();
  await client.quit();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
