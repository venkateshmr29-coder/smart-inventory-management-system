'use strict';

const fs = require('fs');
const path = require('path');
const { EventEmitter } = require('events');

/**
 * In-process Redis-compatible NoSQL engine with disk snapshot persistence.
 * Implements Hashes, Sets, Sorted Sets, Lists, Streams, Strings with TTL,
 * Pub/Sub, Multi/Pipeline, and atomic inventory commands.
 */

function globToRegex(pattern) {
  const escaped = String(pattern)
    .replace(/[.+^${}()|[\]\\]/g, '\\$&')
    .replace(/\*/g, '.*')
    .replace(/\?/g, '.');
  return new RegExp(`^${escaped}$`);
}

function parseScoreBound(bound, isMax) {
  const s = String(bound).trim();
  if (s === '-inf') return { val: -Infinity, exclusive: false };
  if (s === '+inf' || s === 'inf') return { val: Infinity, exclusive: false };
  if (s.startsWith('(')) {
    return { val: Number(s.slice(1)), exclusive: true };
  }
  return { val: Number(s), exclusive: false };
}

class EmbeddedStore {
  constructor(snapshotPath = null) {
    this.snapshotPath = snapshotPath;
    this.data = new Map(); // key -> { type, value, expiresAt: number|null }
    this.pubsub = new EventEmitter();
    this.pubsub.setMaxListeners(100);
    this.lastStreamMs = 0;
    this.lastStreamSeq = 0;
    this._saveTimer = null;
    this._dirty = false;
    this._atomicChain = Promise.resolve();
    if (this.snapshotPath) {
      this._loadSnapshot();
    }
  }

  _now() {
    return Date.now();
  }

  _getEntry(key) {
    const entry = this.data.get(key);
    if (!entry) return null;
    if (entry.expiresAt !== null && entry.expiresAt <= this._now()) {
      this.data.delete(key);
      this._markDirty();
      return null;
    }
    return entry;
  }

  _markDirty() {
    if (!this.snapshotPath) return;
    this._dirty = true;
    if (this._saveTimer) return;
    this._saveTimer = setTimeout(() => {
      this._saveTimer = null;
      this.saveSnapshotSync();
    }, 150);
    if (this._saveTimer.unref) this._saveTimer.unref();
  }

  saveSnapshotSync() {
    if (!this.snapshotPath || !this._dirty) return;
    try {
      const dir = path.dirname(this.snapshotPath);
      fs.mkdirSync(dir, { recursive: true });
      const now = this._now();
      const serialized = {};
      for (const [key, entry] of this.data.entries()) {
        if (entry.expiresAt !== null && entry.expiresAt <= now) continue;
        let payload;
        if (entry.type === 'set') {
          payload = Array.from(entry.value);
        } else if (entry.type === 'zset') {
          payload = Array.from(entry.value.entries());
        } else if (entry.type === 'hash') {
          payload = Object.fromEntries(entry.value.entries());
        } else {
          payload = entry.value;
        }
        serialized[key] = {
          type: entry.type,
          expiresAt: entry.expiresAt,
          value: payload,
        };
      }
      const tmpPath = `${this.snapshotPath}.tmp`;
      fs.writeFileSync(tmpPath, JSON.stringify({ savedAt: now, keys: serialized }, null, 2), 'utf8');
      fs.renameSync(tmpPath, this.snapshotPath);
      this._dirty = false;
    } catch (err) {
      // Non-fatal persistence error; keep running in memory
      console.error('[EmbeddedRedis] Snapshot save warning:', err.message);
    }
  }

  _loadSnapshot() {
    try {
      if (!fs.existsSync(this.snapshotPath)) return;
      const raw = fs.readFileSync(this.snapshotPath, 'utf8');
      if (!raw.trim()) return;
      const parsed = JSON.parse(raw);
      const keys = parsed.keys || {};
      const now = this._now();
      for (const [key, item] of Object.entries(keys)) {
        if (item.expiresAt !== null && item.expiresAt <= now) continue;
        let value = item.value;
        if (item.type === 'set') {
          value = new Set(Array.isArray(item.value) ? item.value : []);
        } else if (item.type === 'zset') {
          value = new Map(Array.isArray(item.value) ? item.value : []);
        } else if (item.type === 'hash') {
          value = new Map(Object.entries(item.value || {}));
        }
        this.data.set(key, {
          type: item.type,
          expiresAt: item.expiresAt ?? null,
          value,
        });
      }
    } catch (err) {
      console.error('[EmbeddedRedis] Snapshot load warning:', err.message);
    }
  }

  _ensureType(key, expectedType) {
    const entry = this._getEntry(key);
    if (!entry) return null;
    if (entry.type !== expectedType) {
      throw new Error(`WRONGTYPE Operation against a key holding the wrong kind of value (${key})`);
    }
    return entry;
  }

  _nextStreamId() {
    const now = this._now();
    if (now > this.lastStreamMs) {
      this.lastStreamMs = now;
      this.lastStreamSeq = 0;
    } else {
      this.lastStreamSeq += 1;
    }
    return `${this.lastStreamMs}-${this.lastStreamSeq}`;
  }
}

class EmbeddedRedisClient extends EventEmitter {
  constructor(options = {}) {
    super();
    this.isEmbedded = true;
    this.status = 'ready';
    this.store = options._sharedStore || new EmbeddedStore(options.snapshotPath || null);
    this._subscriptions = new Map(); // channel -> listener
    this._customCommands = new Map();
  }

  duplicate() {
    return new EmbeddedRedisClient({ _sharedStore: this.store });
  }

  async ping(msg) {
    return msg !== undefined ? String(msg) : 'PONG';
  }

  async quit() {
    for (const [ch, fn] of this._subscriptions.entries()) {
      this.store.pubsub.off(ch, fn);
    }
    this._subscriptions.clear();
    this.store.saveSnapshotSync();
    this.status = 'end';
    return 'OK';
  }

  async disconnect() {
    return this.quit();
  }

  // --- Keyspace ---
  async del(...keys) {
    const flat = keys.flat();
    let removed = 0;
    for (const key of flat) {
      if (this.store._getEntry(key) !== null) {
        this.store.data.delete(key);
        removed += 1;
      }
    }
    if (removed > 0) this.store._markDirty();
    return removed;
  }

  async exists(...keys) {
    const flat = keys.flat();
    let count = 0;
    for (const key of flat) {
      if (this.store._getEntry(key) !== null) count += 1;
    }
    return count;
  }

  async type(key) {
    const entry = this.store._getEntry(key);
    return entry ? entry.type : 'none';
  }

  async keys(pattern = '*') {
    const regex = globToRegex(pattern);
    const out = [];
    for (const key of Array.from(this.store.data.keys())) {
      if (this.store._getEntry(key) && regex.test(key)) {
        out.push(key);
      }
    }
    return out.sort();
  }

  async dbsize() {
    let count = 0;
    for (const key of Array.from(this.store.data.keys())) {
      if (this.store._getEntry(key) !== null) count += 1;
    }
    return count;
  }

  async flushdb() {
    this.store.data.clear();
    this.store._markDirty();
    return 'OK';
  }

  async expire(key, seconds) {
    const entry = this.store._getEntry(key);
    if (!entry) return 0;
    const sec = Number(seconds);
    if (sec <= 0) {
      this.store.data.delete(key);
    } else {
      entry.expiresAt = Date.now() + sec * 1000;
    }
    this.store._markDirty();
    return 1;
  }

  async pexpire(key, ms) {
    const entry = this.store._getEntry(key);
    if (!entry) return 0;
    const millis = Number(ms);
    if (millis <= 0) {
      this.store.data.delete(key);
    } else {
      entry.expiresAt = Date.now() + millis;
    }
    this.store._markDirty();
    return 1;
  }

  async ttl(key) {
    const entry = this.store._getEntry(key);
    if (!entry) return -2;
    if (entry.expiresAt === null) return -1;
    return Math.max(0, Math.ceil((entry.expiresAt - Date.now()) / 1000));
  }

  async pttl(key) {
    const entry = this.store._getEntry(key);
    if (!entry) return -2;
    if (entry.expiresAt === null) return -1;
    return Math.max(0, entry.expiresAt - Date.now());
  }

  // --- Strings ---
  async get(key) {
    const entry = this.store._ensureType(key, 'string');
    return entry ? entry.value : null;
  }

  async set(key, value, ...args) {
    let expiresAt = null;
    let mode = null;
    for (let i = 0; i < args.length; i += 1) {
      const token = String(args[i]).toUpperCase();
      if (token === 'EX' && args[i + 1] !== undefined) {
        expiresAt = Date.now() + Number(args[++i]) * 1000;
      } else if (token === 'PX' && args[i + 1] !== undefined) {
        expiresAt = Date.now() + Number(args[++i]);
      } else if (token === 'NX' || token === 'XX') {
        mode = token;
      }
    }
    const existing = this.store._getEntry(key);
    if (mode === 'NX' && existing) return null;
    if (mode === 'XX' && !existing) return null;

    this.store.data.set(key, {
      type: 'string',
      value: String(value),
      expiresAt,
    });
    this.store._markDirty();
    return 'OK';
  }

  // --- Hashes ---
  async hset(key, ...args) {
    let entry = this.store._ensureType(key, 'hash');
    if (!entry) {
      entry = { type: 'hash', value: new Map(), expiresAt: null };
      this.store.data.set(key, entry);
    }
    let added = 0;
    if (args.length === 1 && typeof args[0] === 'object' && args[0] !== null) {
      for (const [f, v] of Object.entries(args[0])) {
        if (v === undefined || v === null) continue;
        if (!entry.value.has(String(f))) added += 1;
        entry.value.set(String(f), String(v));
      }
    } else {
      for (let i = 0; i < args.length; i += 2) {
        const f = String(args[i]);
        const v = String(args[i + 1]);
        if (!entry.value.has(f)) added += 1;
        entry.value.set(f, v);
      }
    }
    this.store._markDirty();
    return added;
  }

  async hget(key, field) {
    const entry = this.store._ensureType(key, 'hash');
    if (!entry) return null;
    const val = entry.value.get(String(field));
    return val === undefined ? null : val;
  }

  async hgetall(key) {
    const entry = this.store._ensureType(key, 'hash');
    if (!entry) return {};
    return Object.fromEntries(entry.value.entries());
  }

  async hincrby(key, field, increment) {
    let entry = this.store._ensureType(key, 'hash');
    if (!entry) {
      entry = { type: 'hash', value: new Map(), expiresAt: null };
      this.store.data.set(key, entry);
    }
    const f = String(field);
    const current = Number(entry.value.get(f) || 0);
    const inc = Number(increment);
    if (!Number.isInteger(current) || !Number.isInteger(inc)) {
      throw new Error('ERR hash value is not an integer');
    }
    const next = current + inc;
    entry.value.set(f, String(next));
    this.store._markDirty();
    return next;
  }

  async hincrbyfloat(key, field, increment) {
    let entry = this.store._ensureType(key, 'hash');
    if (!entry) {
      entry = { type: 'hash', value: new Map(), expiresAt: null };
      this.store.data.set(key, entry);
    }
    const f = String(field);
    const current = Number(entry.value.get(f) || 0);
    const next = current + Number(increment);
    entry.value.set(f, String(next));
    this.store._markDirty();
    return String(next);
  }

  async hdel(key, ...fields) {
    const entry = this.store._ensureType(key, 'hash');
    if (!entry) return 0;
    let deleted = 0;
    for (const f of fields.flat()) {
      if (entry.value.delete(String(f))) deleted += 1;
    }
    if (entry.value.size === 0) this.store.data.delete(key);
    if (deleted > 0) this.store._markDirty();
    return deleted;
  }

  async hexists(key, field) {
    const entry = this.store._ensureType(key, 'hash');
    return entry && entry.value.has(String(field)) ? 1 : 0;
  }

  async hlen(key) {
    const entry = this.store._ensureType(key, 'hash');
    return entry ? entry.value.size : 0;
  }

  // --- Sets ---
  async sadd(key, ...members) {
    let entry = this.store._ensureType(key, 'set');
    if (!entry) {
      entry = { type: 'set', value: new Set(), expiresAt: null };
      this.store.data.set(key, entry);
    }
    let added = 0;
    for (const m of members.flat()) {
      const s = String(m);
      if (!entry.value.has(s)) {
        entry.value.add(s);
        added += 1;
      }
    }
    if (added > 0) this.store._markDirty();
    return added;
  }

  async srem(key, ...members) {
    const entry = this.store._ensureType(key, 'set');
    if (!entry) return 0;
    let removed = 0;
    for (const m of members.flat()) {
      if (entry.value.delete(String(m))) removed += 1;
    }
    if (entry.value.size === 0) this.store.data.delete(key);
    if (removed > 0) this.store._markDirty();
    return removed;
  }

  async smembers(key) {
    const entry = this.store._ensureType(key, 'set');
    return entry ? Array.from(entry.value) : [];
  }

  async sismember(key, member) {
    const entry = this.store._ensureType(key, 'set');
    return entry && entry.value.has(String(member)) ? 1 : 0;
  }

  async scard(key) {
    const entry = this.store._ensureType(key, 'set');
    return entry ? entry.value.size : 0;
  }

  async sinter(...keys) {
    const flat = keys.flat();
    if (flat.length === 0) return [];
    const sets = flat.map((k) => this.store._ensureType(k, 'set'));
    if (sets.some((s) => !s)) return [];
    const [first, ...rest] = sets;
    const out = [];
    for (const m of first.value) {
      if (rest.every((s) => s.value.has(m))) out.push(m);
    }
    return out;
  }

  // --- Sorted Sets ---
  async zadd(key, ...args) {
    let entry = this.store._ensureType(key, 'zset');
    if (!entry) {
      entry = { type: 'zset', value: new Map(), expiresAt: null };
      this.store.data.set(key, entry);
    }
    let added = 0;
    for (let i = 0; i < args.length; i += 2) {
      const score = Number(args[i]);
      const member = String(args[i + 1]);
      if (!entry.value.has(member)) added += 1;
      entry.value.set(member, score);
    }
    this.store._markDirty();
    return added;
  }

  async zrem(key, ...members) {
    const entry = this.store._ensureType(key, 'zset');
    if (!entry) return 0;
    let removed = 0;
    for (const m of members.flat()) {
      if (entry.value.delete(String(m))) removed += 1;
    }
    if (entry.value.size === 0) this.store.data.delete(key);
    if (removed > 0) this.store._markDirty();
    return removed;
  }

  async zscore(key, member) {
    const entry = this.store._ensureType(key, 'zset');
    if (!entry) return null;
    const score = entry.value.get(String(member));
    return score === undefined ? null : String(score);
  }

  async zincrby(key, increment, member) {
    let entry = this.store._ensureType(key, 'zset');
    if (!entry) {
      entry = { type: 'zset', value: new Map(), expiresAt: null };
      this.store.data.set(key, entry);
    }
    const m = String(member);
    const current = entry.value.get(m) || 0;
    const next = current + Number(increment);
    entry.value.set(m, next);
    this.store._markDirty();
    return String(next);
  }

  async zcard(key) {
    const entry = this.store._ensureType(key, 'zset');
    return entry ? entry.value.size : 0;
  }

  _sortedZSet(entry, reverse = false) {
    return Array.from(entry.value.entries()).sort((a, b) => {
      if (a[1] !== b[1]) return reverse ? b[1] - a[1] : a[1] - b[1];
      return reverse ? b[0].localeCompare(a[0]) : a[0].localeCompare(b[0]);
    });
  }

  async zrange(key, start, stop, ...args) {
    const entry = this.store._ensureType(key, 'zset');
    if (!entry) return [];
    const withScores = args.some((a) => String(a).toUpperCase() === 'WITHSCORES');
    const items = this._sortedZSet(entry, false);
    const len = items.length;
    let s = Number(start);
    let e = Number(stop);
    if (s < 0) s = len + s;
    if (e < 0) e = len + e;
    s = Math.max(0, s);
    e = Math.min(len - 1, e);
    if (s > e || len === 0) return [];
    const slice = items.slice(s, e + 1);
    if (!withScores) return slice.map(([m]) => m);
    const out = [];
    for (const [m, score] of slice) out.push(m, String(score));
    return out;
  }

  async zrevrange(key, start, stop, ...args) {
    const entry = this.store._ensureType(key, 'zset');
    if (!entry) return [];
    const withScores = args.some((a) => String(a).toUpperCase() === 'WITHSCORES');
    const items = this._sortedZSet(entry, true);
    const len = items.length;
    let s = Number(start);
    let e = Number(stop);
    if (s < 0) s = len + s;
    if (e < 0) e = len + e;
    s = Math.max(0, s);
    e = Math.min(len - 1, e);
    if (s > e || len === 0) return [];
    const slice = items.slice(s, e + 1);
    if (!withScores) return slice.map(([m]) => m);
    const out = [];
    for (const [m, score] of slice) out.push(m, String(score));
    return out;
  }

  async zrangebyscore(key, min, max, ...args) {
    const entry = this.store._ensureType(key, 'zset');
    if (!entry) return [];
    const withScores = args.some((a) => String(a).toUpperCase() === 'WITHSCORES');
    const low = parseScoreBound(min, false);
    const high = parseScoreBound(max, true);
    const items = this._sortedZSet(entry, false).filter(([, score]) => {
      const above = low.exclusive ? score > low.val : score >= low.val;
      const below = high.exclusive ? score < high.val : score <= high.val;
      return above && below;
    });
    if (!withScores) return items.map(([m]) => m);
    const out = [];
    for (const [m, score] of items) out.push(m, String(score));
    return out;
  }

  // --- Lists ---
  async lpush(key, ...values) {
    let entry = this.store._ensureType(key, 'list');
    if (!entry) {
      entry = { type: 'list', value: [], expiresAt: null };
      this.store.data.set(key, entry);
    }
    for (const v of values.flat()) {
      entry.value.unshift(String(v));
    }
    this.store._markDirty();
    return entry.value.length;
  }

  async rpush(key, ...values) {
    let entry = this.store._ensureType(key, 'list');
    if (!entry) {
      entry = { type: 'list', value: [], expiresAt: null };
      this.store.data.set(key, entry);
    }
    for (const v of values.flat()) {
      entry.value.push(String(v));
    }
    this.store._markDirty();
    return entry.value.length;
  }

  async ltrim(key, start, stop) {
    const entry = this.store._ensureType(key, 'list');
    if (!entry) return 'OK';
    const len = entry.value.length;
    let s = Number(start);
    let e = Number(stop);
    if (s < 0) s = len + s;
    if (e < 0) e = len + e;
    s = Math.max(0, s);
    e = Math.min(len - 1, e);
    entry.value = s > e ? [] : entry.value.slice(s, e + 1);
    if (entry.value.length === 0) this.store.data.delete(key);
    this.store._markDirty();
    return 'OK';
  }

  async lrange(key, start, stop) {
    const entry = this.store._ensureType(key, 'list');
    if (!entry) return [];
    const len = entry.value.length;
    let s = Number(start);
    let e = Number(stop);
    if (s < 0) s = len + s;
    if (e < 0) e = len + e;
    s = Math.max(0, s);
    e = Math.min(len - 1, e);
    if (s > e || len === 0) return [];
    return entry.value.slice(s, e + 1);
  }

  async llen(key) {
    const entry = this.store._ensureType(key, 'list');
    return entry ? entry.value.length : 0;
  }

  // --- Streams ---
  async xadd(key, ...args) {
    let entry = this.store._ensureType(key, 'stream');
    if (!entry) {
      entry = { type: 'stream', value: [], expiresAt: null };
      this.store.data.set(key, entry);
    }
    let idx = 0;
    let maxLen = null;
    if (String(args[idx]).toUpperCase() === 'MAXLEN') {
      idx += 1;
      if (args[idx] === '~' || args[idx] === '=') idx += 1;
      maxLen = Number(args[idx++]);
    }
    const rawId = String(args[idx++]);
    const id = rawId === '*' ? this.store._nextStreamId() : rawId;
    const fields = [];
    for (let i = idx; i < args.length; i += 2) {
      fields.push(String(args[i]), String(args[i + 1]));
    }
    entry.value.push([id, fields]);
    if (maxLen !== null && entry.value.length > maxLen) {
      entry.value = entry.value.slice(entry.value.length - maxLen);
    }
    this.store._markDirty();
    return id;
  }

  async xlen(key) {
    const entry = this.store._ensureType(key, 'stream');
    return entry ? entry.value.length : 0;
  }

  async xrevrange(key, end = '+', start = '-', ...args) {
    const entry = this.store._ensureType(key, 'stream');
    if (!entry) return [];
    let count = Infinity;
    for (let i = 0; i < args.length; i += 1) {
      if (String(args[i]).toUpperCase() === 'COUNT' && args[i + 1] !== undefined) {
        count = Number(args[++i]);
      }
    }
    const items = [...entry.value].reverse().filter(([id]) => {
      if (end !== '+' && id > end) return false;
      if (start !== '-' && id < start) return false;
      return true;
    });
    return items.slice(0, count);
  }

  async xrange(key, start = '-', end = '+', ...args) {
    const entry = this.store._ensureType(key, 'stream');
    if (!entry) return [];
    let count = Infinity;
    for (let i = 0; i < args.length; i += 1) {
      if (String(args[i]).toUpperCase() === 'COUNT' && args[i + 1] !== undefined) {
        count = Number(args[++i]);
      }
    }
    const items = entry.value.filter(([id]) => {
      if (start !== '-' && id < start) return false;
      if (end !== '+' && id > end) return false;
      return true;
    });
    return items.slice(0, count);
  }

  // --- Pub/Sub ---
  async publish(channel, message) {
    const listeners = this.store.pubsub.listenerCount(channel);
    this.store.pubsub.emit(channel, String(message));
    return listeners;
  }

  async subscribe(...channels) {
    for (const ch of channels.flat()) {
      if (this._subscriptions.has(ch)) continue;
      const fn = (msg) => {
        this.emit('message', ch, msg);
      };
      this._subscriptions.set(ch, fn);
      this.store.pubsub.on(ch, fn);
    }
    return this._subscriptions.size;
  }

  async unsubscribe(...channels) {
    const targets = channels.length > 0 ? channels.flat() : Array.from(this._subscriptions.keys());
    for (const ch of targets) {
      const fn = this._subscriptions.get(ch);
      if (fn) {
        this.store.pubsub.off(ch, fn);
        this._subscriptions.delete(ch);
      }
    }
    return this._subscriptions.size;
  }

  // --- Info & Pipeline ---
  async info() {
    const count = await this.dbsize();
    return [
      '# Server',
      'redis_version:7.2.0-embedded',
      'redis_mode:embedded_persistent',
      '# Keyspace',
      `db0:keys=${count},expires=0,avg_ttl=0`,
    ].join('\r\n');
  }

  pipeline() {
    const ops = [];
    const self = this;
    const proxy = new Proxy(
      {},
      {
        get(_target, prop) {
          if (prop === 'exec') {
            return async () => {
              const results = [];
              for (const { method, args } of ops) {
                try {
                  const res = await self[method](...args);
                  results.push([null, res]);
                } catch (err) {
                  results.push([err, null]);
                }
              }
              return results;
            };
          }
          return (...args) => {
            ops.push({ method: prop, args });
            return proxy;
          };
        },
      }
    );
    return proxy;
  }

  multi() {
    return this.pipeline();
  }

  defineCommand(name, { lua }) {
    this._customCommands.set(name, lua);
    this[name] = async () => {
      throw new Error(`Custom Lua command "${name}" must be invoked through luaScripts helper`);
    };
  }

  /**
   * Serializes multi-step embedded operations to mirror Redis single-threaded Lua EVAL atomicity.
   */
  async runAtomic(fn) {
    const prev = this.store._atomicChain;
    let release;
    this.store._atomicChain = new Promise((resolve) => {
      release = resolve;
    });
    await prev;
    try {
      return await fn();
    } finally {
      release();
    }
  }
}

module.exports = {
  EmbeddedRedisClient,
  EmbeddedStore,
};
