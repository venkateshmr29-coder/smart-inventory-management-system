'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { EmbeddedRedisClient } = require('../src/redis/embeddedRedis');

test('EmbeddedRedisClient supports Hashes, Sets, ZSets, Streams, and Pipelines', async () => {
  const redis = new EmbeddedRedisClient();

  await redis.hset('inv:sku:TEST-1', { sku: 'TEST-1', quantity: '20', reserved: '0' });
  await redis.hincrby('inv:sku:TEST-1', 'quantity', -5);
  assert.equal(await redis.hget('inv:sku:TEST-1', 'quantity'), '15');

  await redis.sadd('inv:cat:IOT', 'TEST-1', 'TEST-2');
  await redis.sadd('inv:wh:BLR', 'TEST-1', 'TEST-3');
  assert.deepEqual(await redis.sinter('inv:cat:IOT', 'inv:wh:BLR'), ['TEST-1']);

  await redis.zadd('inv:z:qty', 15, 'TEST-1', 5, 'TEST-2', 40, 'TEST-3');
  assert.deepEqual(await redis.zrange('inv:z:qty', 0, -1), ['TEST-2', 'TEST-1', 'TEST-3']);
  assert.deepEqual(await redis.zrangebyscore('inv:z:qty', '-inf', 15), ['TEST-2', 'TEST-1']);

  const id1 = await redis.xadd('inv:stream:movements', '*', 'sku', 'TEST-1', 'delta', '-5');
  assert.ok(id1.includes('-'));
  assert.equal(await redis.xlen('inv:stream:movements'), 1);

  const pipe = redis.pipeline();
  pipe.hget('inv:sku:TEST-1', 'sku');
  pipe.zscore('inv:z:qty', 'TEST-1');
  const pipeRes = await pipe.exec();
  assert.equal(pipeRes[0][1], 'TEST-1');
  assert.equal(pipeRes[1][1], '15');

  await redis.quit();
});

test('EmbeddedRedisClient handles TTL expiration and Pub/Sub', async () => {
  const pub = new EmbeddedRedisClient();
  const sub = pub.duplicate();
  const received = [];

  sub.on('message', (channel, msg) => received.push({ channel, msg }));
  await sub.subscribe('inv:alerts');
  await pub.publish('inv:alerts', JSON.stringify({ sku: 'ABC', severity: 'WARNING' }));

  assert.equal(received.length, 1);
  assert.equal(received[0].channel, 'inv:alerts');

  await pub.set('inv:res:short', 'hold', 'PX', 40);
  assert.equal(await pub.get('inv:res:short'), 'hold');
  await new Promise((r) => setTimeout(r, 65));
  assert.equal(await pub.get('inv:res:short'), null);

  await sub.quit();
  await pub.quit();
});

test('EmbeddedRedisClient persists snapshot to disk and reloads cleanly', async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sims-redis-'));
  const snapshotPath = path.join(tmpDir, 'snapshot.json');

  const r1 = new EmbeddedRedisClient({ snapshotPath });
  await r1.hset('inv:sku:PERSIST-1', { sku: 'PERSIST-1', quantity: '99' });
  await r1.sadd('inv:skus', 'PERSIST-1');
  await r1.quit();

  const r2 = new EmbeddedRedisClient({ snapshotPath });
  assert.equal(await r2.hget('inv:sku:PERSIST-1', 'quantity'), '99');
  assert.deepEqual(await r2.smembers('inv:skus'), ['PERSIST-1']);
  await r2.quit();

  fs.rmSync(tmpDir, { recursive: true, force: true });
});
