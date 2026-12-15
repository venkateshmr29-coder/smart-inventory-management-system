'use strict';

const path = require('path');

function loadEnvFile() {
  const fs = require('fs');
  const envPath = path.resolve(process.cwd(), '.env');
  if (!fs.existsSync(envPath)) return;
  const raw = fs.readFileSync(envPath, 'utf8');
  for (const line of raw.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    const eqIdx = trimmed.indexOf('=');
    if (eqIdx === -1) continue;
    const key = trimmed.slice(0, eqIdx).trim();
    const value = trimmed.slice(eqIdx + 1).trim().replace(/^['"]|['"]$/g, '');
    if (!(key in process.env)) {
      process.env[key] = value;
    }
  }
}

loadEnvFile();

module.exports = {
  port: Number(process.env.PORT) || 3000,
  redisUrl: (process.env.REDIS_URL || '').trim(),
  useEmbeddedRedis: String(process.env.USE_EMBEDDED_REDIS || '').toLowerCase() === 'true',
  embeddedDataFile: path.resolve(
    process.cwd(),
    process.env.EMBEDDED_DATA_FILE || './data/redis-snapshot.json'
  ),
  reservationTtlSeconds: Math.max(10, Number(process.env.RESERVATION_TTL_SECONDS) || 900),
  autoSeed: String(process.env.AUTO_SEED ?? 'true').toLowerCase() !== 'false',
  reconcileIntervalMs: 5000,
};
