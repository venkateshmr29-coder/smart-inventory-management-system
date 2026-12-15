'use strict';

const keys = require('./redis/keys');

const SAMPLE_SUPPLIERS = [
  { id: 'SUP-01', name: 'Apex Semiconductor & Sensors', contact_email: 'orders@apexsemi.io', lead_time_days: 4, region: 'Bengaluru' },
  { id: 'SUP-02', name: 'Nova Industrial Logistics', contact_email: 'supply@novalogistics.in', lead_time_days: 6, region: 'Mumbai' },
  { id: 'SUP-03', name: 'Vanguard Compute Hardware', contact_email: 'fulfillment@vanguardhw.com', lead_time_days: 3, region: 'Delhi NCR' },
  { id: 'SUP-04', name: 'Kinetix Power & Optics', contact_email: 'dispatch@kinetixpower.co', lead_time_days: 7, region: 'Chennai' },
];

const SAMPLE_PRODUCTS = [
  {
    sku: 'IOT-SNS-101',
    name: 'Industrial RFID Gate Reader v4',
    category: 'IOT_SENSORS',
    warehouse: 'WH-BLR',
    supplier_id: 'SUP-01',
    unit_cost: 145.0,
    selling_price: 229.0,
    quantity: 42,
    reorder_point: 15,
    max_capacity: 100,
    location_bin: 'A-12',
    initial_turnover: 128,
  },
  {
    sku: 'IOT-TAG-204',
    name: 'UHF Passive Pallet Tag (100-Pack)',
    category: 'IOT_SENSORS',
    warehouse: 'WH-BLR',
    supplier_id: 'SUP-01',
    unit_cost: 24.5,
    selling_price: 49.0,
    quantity: 18,
    reorder_point: 25,
    max_capacity: 150,
    location_bin: 'A-14',
    initial_turnover: 310,
  },
  {
    sku: 'NET-GTW-301',
    name: 'LoRaWAN Edge Gateway Pro',
    category: 'NETWORKING',
    warehouse: 'WH-MUM',
    supplier_id: 'SUP-03',
    unit_cost: 310.0,
    selling_price: 475.0,
    quantity: 28,
    reorder_point: 10,
    max_capacity: 60,
    location_bin: 'B-03',
    initial_turnover: 86,
  },
  {
    sku: 'PWR-BAT-402',
    name: 'LiFePO4 Rack Backup Module 48V',
    category: 'POWER_SYSTEMS',
    warehouse: 'WH-MUM',
    supplier_id: 'SUP-04',
    unit_cost: 420.0,
    selling_price: 615.0,
    quantity: 6,
    reorder_point: 12,
    max_capacity: 45,
    location_bin: 'C-01',
    initial_turnover: 64,
  },
  {
    sku: 'CMP-NOD-505',
    name: 'Edge AI Inference Box (Jetson-Class)',
    category: 'COMPUTE',
    warehouse: 'WH-DEL',
    supplier_id: 'SUP-03',
    unit_cost: 680.0,
    selling_price: 949.0,
    quantity: 14,
    reorder_point: 8,
    max_capacity: 40,
    location_bin: 'D-08',
    initial_turnover: 52,
  },
  {
    sku: 'PKG-SCN-601',
    name: '2D Handheld Barcode Scanner Wireless',
    category: 'WAREHOUSE_GEAR',
    warehouse: 'WH-BLR',
    supplier_id: 'SUP-02',
    unit_cost: 78.0,
    selling_price: 129.0,
    quantity: 64,
    reorder_point: 20,
    max_capacity: 120,
    location_bin: 'E-04',
    initial_turnover: 175,
  },
  {
    sku: 'PKG-LBL-709',
    name: 'Thermal Shipping Label Roll (4x6)',
    category: 'WAREHOUSE_GEAR',
    warehouse: 'WH-DEL',
    supplier_id: 'SUP-02',
    unit_cost: 12.0,
    selling_price: 22.0,
    quantity: 0,
    reorder_point: 30,
    max_capacity: 200,
    location_bin: 'E-11',
    initial_turnover: 420,
  },
  {
    sku: 'NET-SWT-812',
    name: 'Managed PoE+ 24-Port Industrial Switch',
    category: 'NETWORKING',
    warehouse: 'WH-BLR',
    supplier_id: 'SUP-03',
    unit_cost: 265.0,
    selling_price: 399.0,
    quantity: 22,
    reorder_point: 10,
    max_capacity: 50,
    location_bin: 'B-09',
    initial_turnover: 91,
  },
  {
    sku: 'OPT-CAM-904',
    name: 'Warehouse Vision QC Camera 4K',
    category: 'OPTICS',
    warehouse: 'WH-MUM',
    supplier_id: 'SUP-04',
    unit_cost: 195.0,
    selling_price: 310.0,
    quantity: 11,
    reorder_point: 10,
    max_capacity: 40,
    location_bin: 'F-02',
    initial_turnover: 47,
  },
  {
    sku: 'ROB-AGV-950',
    name: 'Autonomous Shelf Picker Battery Pack',
    category: 'ROBOTICS',
    warehouse: 'WH-DEL',
    supplier_id: 'SUP-04',
    unit_cost: 540.0,
    selling_price: 790.0,
    quantity: 95,
    reorder_point: 15,
    max_capacity: 75,
    location_bin: 'G-01',
    initial_turnover: 38,
  },
];

async function seedInventory({ redis, inventoryService, reservationService, reset = false }) {
  if (reset) {
    await redis.flushdb();
  }

  const existingCount = await redis.scard(keys.skuIndex());
  if (existingCount > 0 && !reset) {
    return { seeded: false, reason: 'already_populated', skuCount: existingCount };
  }

  for (const sup of SAMPLE_SUPPLIERS) {
    await inventoryService.upsertSupplier(sup);
  }

  for (const item of SAMPLE_PRODUCTS) {
    await inventoryService.createProduct({
      ...item,
      reason: 'Seed catalog onboarding',
      actor: 'system-seeder',
      reference: 'SEED-INIT',
    });
  }

  // Record realistic recent movements so demand forecasting & movement stream are immediately rich
  const movementSeeds = [
    { sku: 'IOT-SNS-101', mode: 'OUT', amount: 8, reason: 'Enterprise dispatch #4102', reference: 'SO-4102' },
    { sku: 'IOT-TAG-204', mode: 'OUT', amount: 12, reason: 'Fulfillment batch #4108', reference: 'SO-4108' },
    { sku: 'PKG-SCN-601', mode: 'OUT', amount: 10, reason: 'Retail chain rollout', reference: 'SO-4115' },
    { sku: 'NET-SWT-812', mode: 'OUT', amount: 5, reason: 'Warehouse upgrade WH-DEL', reference: 'SO-4119' },
    { sku: 'CMP-NOD-505', mode: 'OUT', amount: 4, reason: 'Edge AI pilot deployment', reference: 'SO-4124' },
    { sku: 'IOT-SNS-101', mode: 'IN', amount: 15, reason: 'Supplier replenishment PO-901', reference: 'PO-901' },
  ];

  for (const mv of movementSeeds) {
    try {
      await inventoryService.adjustStock({
        ...mv,
        actor: 'system-seeder',
      });
    } catch (_) {}
  }

  // Create two active TTL-backed reservations to showcase Redis EX holds immediately
  if (reservationService) {
    await reservationService.reserveStock({
      sku: 'IOT-SNS-101',
      qty: 4,
      orderId: 'ORD-DEMO-8801',
      ttlSeconds: 900,
    });
    await reservationService.reserveStock({
      sku: 'NET-GTW-301',
      qty: 3,
      orderId: 'ORD-DEMO-8802',
      ttlSeconds: 600,
    });
  }

  return { seeded: true, skuCount: SAMPLE_PRODUCTS.length };
}

module.exports = {
  SAMPLE_SUPPLIERS,
  SAMPLE_PRODUCTS,
  seedInventory,
};
