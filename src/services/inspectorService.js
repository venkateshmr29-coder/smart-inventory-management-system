'use strict';

const { parseStreamEntry } = require('./inventoryService');

const ALLOWED_CONSOLE_COMMANDS = new Set([
  'PING',
  'DBSIZE',
  'KEYS',
  'TYPE',
  'TTL',
  'PTTL',
  'GET',
  'HGETALL',
  'HGET',
  'HLEN',
  'SMEMBERS',
  'SCARD',
  'SISMEMBER',
  'SINTER',
  'ZRANGE',
  'ZREVRANGE',
  'ZRANGEBYSCORE',
  'ZSCORE',
  'ZCARD',
  'LRANGE',
  'LLEN',
  'XLEN',
  'XREVRANGE',
  'XRANGE',
  'INFO',
]);

function tokenizeCommand(input) {
  const tokens = [];
  let current = '';
  let quote = null;
  for (let i = 0; i < input.length; i += 1) {
    const ch = input[i];
    if (quote) {
      if (ch === quote) {
        quote = null;
      } else {
        current += ch;
      }
    } else if (ch === '"' || ch === "'") {
      quote = ch;
    } else if (/\s/.test(ch)) {
      if (current.length > 0) {
        tokens.push(current);
        current = '';
      }
    } else {
      current += ch;
    }
  }
  if (current.length > 0) tokens.push(current);
  return tokens;
}

function createInspectorService({ redis, mode, endpoint }) {
  async function getEngineStatus() {
    const [dbsize, info] = await Promise.all([redis.dbsize(), redis.info()]);
    return {
      mode,
      endpoint,
      dbsize,
      infoSummary: info.split(/\r?\n/).slice(0, 12),
    };
  }

  async function browseKeys(pattern = 'inv:*') {
    const matched = await redis.keys(pattern || '*');
    if (matched.length === 0) return [];

    const pipe = redis.pipeline();
    for (const k of matched) {
      pipe.type(k);
      pipe.ttl(k);
    }
    const metaResults = await pipe.exec();

    const entries = [];
    for (let i = 0; i < matched.length; i += 1) {
      const key = matched[i];
      const type = metaResults[i * 2][1] || 'unknown';
      const ttl = Number(metaResults[i * 2 + 1][1] ?? -1);
      entries.push({ key, type, ttl });
    }

    // Fetch cardinality/size per key
    const sizePipe = redis.pipeline();
    for (const entry of entries) {
      switch (entry.type) {
        case 'hash':
          sizePipe.hlen(entry.key);
          break;
        case 'set':
          sizePipe.scard(entry.key);
          break;
        case 'zset':
          sizePipe.zcard(entry.key);
          break;
        case 'list':
          sizePipe.llen(entry.key);
          break;
        case 'stream':
          sizePipe.xlen(entry.key);
          break;
        case 'string':
          sizePipe.get(entry.key);
          break;
        default:
          sizePipe.exists(entry.key);
      }
    }
    const sizeResults = await sizePipe.exec();
    return entries.map((entry, idx) => {
      const rawSize = sizeResults[idx][1];
      const size =
        entry.type === 'string'
          ? `${String(rawSize || '').length} bytes`
          : `${Number(rawSize || 0)} items`;
      return { ...entry, size };
    });
  }

  async function inspectKey(key) {
    const type = await redis.type(key);
    const ttl = await redis.ttl(key);
    if (type === 'none') {
      return { key, type: 'none', ttl: -2, value: null };
    }

    let value = null;
    switch (type) {
      case 'string': {
        const raw = await redis.get(key);
        try {
          value = JSON.parse(raw);
        } catch {
          value = raw;
        }
        break;
      }
      case 'hash':
        value = await redis.hgetall(key);
        break;
      case 'set':
        value = (await redis.smembers(key)).sort();
        break;
      case 'zset': {
        const raw = await redis.zrevrange(key, 0, -1, 'WITHSCORES');
        const rows = [];
        for (let i = 0; i < raw.length; i += 2) {
          rows.push({ member: raw[i], score: Number(raw[i + 1]) });
        }
        value = rows;
        break;
      }
      case 'list':
        value = await redis.lrange(key, 0, 50);
        break;
      case 'stream': {
        const raw = await redis.xrevrange(key, '+', '-', 'COUNT', 25);
        value = raw.map(parseStreamEntry);
        break;
      }
      default:
        value = null;
    }

    return { key, type, ttl, value };
  }

  async function runCommand(commandLine) {
    const tokens = tokenizeCommand(String(commandLine || '').trim());
    if (tokens.length === 0) {
      throw new Error('Command cannot be empty');
    }
    const cmd = tokens[0].toUpperCase();
    if (!ALLOWED_CONSOLE_COMMANDS.has(cmd)) {
      throw new Error(
        `Command "${cmd}" is not permitted in the read-only inspector console. Allowed: ${Array.from(ALLOWED_CONSOLE_COMMANDS).join(', ')}`
      );
    }

    const method = cmd.toLowerCase();
    const args = tokens.slice(1);
    const started = Date.now();
    const result = await redis[method](...args);
    const durationMs = Date.now() - started;

    return {
      command: [cmd, ...args].join(' '),
      durationMs,
      result,
    };
  }

  return {
    getEngineStatus,
    browseKeys,
    inspectKey,
    runCommand,
    allowedCommands: Array.from(ALLOWED_CONSOLE_COMMANDS),
  };
}

module.exports = {
  createInspectorService,
};
