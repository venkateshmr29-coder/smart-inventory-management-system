'use strict';

const { createRedisConnection } = require('../src/redis/client');
const { createAlertService } = require('../src/services/alertService');
const { createInventoryService } = require('../src/services/inventoryService');
const { createReservationService } = require('../src/services/reservationService');
const { seedInventory } = require('../src/seedData');

async function main() {
  const reset = process.argv.includes('--reset');
  const { client, subscriber, mode, endpoint } = await createRedisConnection();
  const alertService = createAlertService({ redis: client, subscriber });
  await alertService.init();

  const inventoryService = createInventoryService({ redis: client, alertService });
  const reservationService = createReservationService({ redis: client, alertService });

  const result = await seedInventory({
    redis: client,
    inventoryService,
    reservationService,
    reset,
  });

  console.log(`[Seed] Engine=${mode} (${endpoint}) ->`, JSON.stringify(result));
  await subscriber.quit();
  await client.quit();
}

main().catch((err) => {
  console.error('[Seed] Failed:', err);
  process.exit(1);
});
