# Redis NoSQL Data Model & System Architecture

## Why Redis for Smart Inventory Management?
Traditional relational schemas rely on multi-table joins and row-level locks (`SELECT ... FOR UPDATE`) to track stock levels, secondary lookups, audit trails, and temporary order holds. Redis models these access patterns natively in memory with sub-millisecond latency and single-threaded atomic Lua execution:

## Keyspace Schema

| Key Pattern | Redis Type | Purpose | Key Commands |
|---|---|---|---|
| `inv:sku:<SKU>` | **Hash** | Authoritative SKU document (`name`, `category`, `warehouse`, `quantity`, `reserved`, `reorder_point`, `max_capacity`, `unit_cost`, `selling_price`, `location_bin`) | `HSET`, `HGETALL`, `HINCRBY` |
| `inv:skus` | **Set** | Master catalog index of all active SKUs | `SADD`, `SREM`, `SMEMBERS`, `SCARD` |
| `inv:cat:<CATEGORY>` | **Set** | Secondary index for O(1) category filtering & set intersections | `SADD`, `SINTER` |
| `inv:wh:<WAREHOUSE>` | **Set** | Secondary index for warehouse-scoped inventory queries | `SADD`, `SINTER` |
| `inv:low_stock` | **Set** | Materialized set of SKUs where `available <= reorder_point` | `SADD`, `SREM`, `SCARD` |
| `inv:z:stock_qty` | **Sorted Set** | Real-time ranking of SKUs scored by `available` units | `ZADD`, `ZRANGEBYSCORE` |
| `inv:z:turnover` | **Sorted Set** | Cumulative consumption velocity ranking (`STOCK_OUT` + `COMMIT`) | `ZINCRBY`, `ZREVRANGE` |
| `inv:z:value` | **Sorted Set** | Live valuation leaderboard (`quantity * unit_cost`) | `ZADD`, `ZREVRANGE` |
| `inv:res:<RES_ID>` | **String (EX)** | Order/cart stock hold with native Redis TTL (`SET ... EX <ttl>`) | `SET`, `TTL`, `EXISTS`, `DEL` |
| `inv:res_meta:<RES_ID>` | **Hash** | Shadow metadata enabling safe release if `inv:res:<RES_ID>` expires | `HSET`, `HGETALL`, `DEL` |
| `inv:reservations:active` | **Set** | Index of active reservation IDs | `SADD`, `SREM`, `SMEMBERS` |
| `inv:z:res_expiry` | **Sorted Set** | Expiry deadline index scored by epoch ms for fast sweep | `ZADD`, `ZRANGEBYSCORE` |
| `inv:stream:movements` | **Stream** | Immutable append-only audit trail (`MAXLEN ~ 5000`) | `XADD`, `XREVRANGE`, `XLEN` |
| `inv:alerts` | **Pub/Sub** | Real-time broadcast channel for low-stock & expiry events | `PUBLISH`, `SUBSCRIBE` |
| `inv:alerts:recent` | **List** | Capped list (`0..99`) of recent alerts for dashboard replay | `LPUSH`, `LTRIM`, `LRANGE` |
| `inv:suppliers` / `inv:supplier:<ID>` | **Set / Hash** | Supplier directory and lead-time data for forecasting | `SADD`, `HSET`, `HGETALL` |

## Atomic Concurrency & Oversell Prevention
1. **Lua Server-Side Scripts (`src/redis/luaScripts.js`)**:
   - `ADJUST_STOCK_LUA`: Validates `available >= requested` before deducting stock, updates Hash counters, Sorted Set scores, low-stock Set membership, and appends to `inv:stream:movements` in one atomic operation.
   - `RESERVE_STOCK_LUA`: Checks `quantity - reserved >= reqQty`, increments `reserved`, sets `inv:res:<id>` with `EX`, updates `inv:z:res_expiry`, and logs `RESERVE`.
   - `RESOLVE_RESERVATION_LUA`: Handles `COMMIT` (deducts both `quantity` and `reserved`, updates `inv:z:turnover` and `inv:z:value`), `RELEASE` (returns `reserved` to available), and `EXPIRE` (reclaims expired holds).
2. **Dual-Mode Execution**:
   - Connects to an external Redis 7+ server via `ioredis` when `REDIS_URL` or `localhost:6379` is available.
   - Automatically falls back to `EmbeddedRedisClient` (with JSON snapshot persistence at `data/redis-snapshot.json` and serialized atomic turns) when no external Redis daemon is present.

## REST API Surface
- `GET /api/health` — Engine mode & Redis keyspace size
- `GET /api/dashboard` — Aggregated KPIs, warehouses, categories, top movers & top valued SKUs
- `GET/POST /api/products`, `GET/PATCH/DELETE /api/products/:sku`, `POST /api/products/:sku/adjust`
- `POST /api/transfers` — Inter-warehouse stock transfer
- `GET/POST /api/reservations`, `POST /api/reservations/:id/commit`, `POST /api/reservations/:id/release`
- `GET /api/movements` — Redis Stream movement audit log
- `GET /api/forecast` — Consumption velocity, days-of-cover, and reorder recommendations
- `GET /api/alerts` & `GET /api/events/stream` — Recent alerts + Server-Sent Events (SSE) live stream
- `GET /api/redis/keys`, `GET /api/redis/inspect`, `POST /api/redis/command` — Interactive NoSQL inspector
