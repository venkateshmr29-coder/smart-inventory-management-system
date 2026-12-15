'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { redactRedisUrl } = require('../src/redis/client');

test('redactRedisUrl masks passwords while preserving host and port', () => {
  assert.equal(
    redactRedisUrl('redis://default:super-secret@oregon-keyvalue.render.com:6379'),
    'redis://default:***@oregon-keyvalue.render.com:6379'
  );
  assert.equal(
    redactRedisUrl('rediss://:token123@redis.example.com:6380'),
    'rediss://:***@redis.example.com:6380'
  );
  assert.equal(
    redactRedisUrl('redis://127.0.0.1:6379'),
    'redis://127.0.0.1:6379'
  );
  assert.equal(redactRedisUrl(''), '');
});
