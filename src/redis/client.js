'use strict';

const Redis = require('ioredis');
const config = require('../config');
const { EmbeddedRedisClient } = require('./embeddedRedis');
const { registerLuaCommands } = require('./luaScripts');

/**
 * Redacts embedded credentials from a Redis connection URL before logging or exposing via status endpoints.
 */
function redactRedisUrl(rawUrl) {
  if (!rawUrl) return rawUrl;
  try {
    const parsed = new URL(rawUrl);
    if (parsed.password) {
      parsed.password = '***';
    }
    return parsed.toString();
  } catch {
    return rawUrl.replace(/\/\/([^:@/]*):([^@/]+)@/, '//$1:***@');
  }
}

/**
 * Creates the Redis client connection.
 * Priority:
 *  1. If USE_EMBEDDED_REDIS=true -> EmbeddedRedisClient (persistent JSON snapshot)
 *  2. If REDIS_URL is set -> connect via ioredis (fail fast if explicit URL is unreachable)
 *  3. Auto-detect localhost:6379 -> connect via ioredis if reachable, else fall back cleanly to EmbeddedRedisClient
 */
async function createRedisConnection(options = {}) {
  const forceEmbedded = options.forceEmbedded ?? config.useEmbeddedRedis;
  const snapshotPath = options.snapshotPath !== undefined ? options.snapshotPath : config.embeddedDataFile;
  const redisUrl = options.redisUrl !== undefined ? options.redisUrl : config.redisUrl;

  if (forceEmbedded) {
    const client = new EmbeddedRedisClient({ snapshotPath });
    registerLuaCommands(client);
    return {
      client,
      subscriber: client.duplicate(),
      mode: 'embedded',
      endpoint: snapshotPath || 'in-memory',
    };
  }

  const targetUrl = redisUrl || 'redis://127.0.0.1:6379';
  const hasExplicitUrl = Boolean(redisUrl);
  const client = new Redis(targetUrl, {
    lazyConnect: true,
    maxRetriesPerRequest: 2,
    connectTimeout: hasExplicitUrl ? 10000 : 1200,
    retryStrategy: hasExplicitUrl
      ? (times) => (times > 5 ? null : Math.min(times * 500, 3000))
      : () => null,
  });

  // Prevent unhandled error event crashes during probe or transient reconnects
  client.on('error', () => {});

  try {
    await client.connect();
    await client.ping();
    registerLuaCommands(client);
    const subscriber = client.duplicate();
    subscriber.on('error', () => {});
    await subscriber.connect();
    return {
      client,
      subscriber,
      mode: 'redis',
      endpoint: redactRedisUrl(targetUrl),
    };
  } catch (err) {
    try {
      client.disconnect();
    } catch (_) {}

    if (redisUrl) {
      throw new Error(`Unable to connect to configured REDIS_URL (${redactRedisUrl(redisUrl)}): ${err.message}`);
    }

    const embedded = new EmbeddedRedisClient({ snapshotPath });
    registerLuaCommands(embedded);
    return {
      client: embedded,
      subscriber: embedded.duplicate(),
      mode: 'embedded',
      endpoint: snapshotPath || 'in-memory',
    };
  }
}

module.exports = {
  createRedisConnection,
  redactRedisUrl,
};
