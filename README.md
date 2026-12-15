# Smart Inventory Management System (Redis NoSQL)

A complete, ready-to-use **NoSQL Inventory Management System** built on **Redis** data structures (Hashes, Sets, Sorted Sets, Streams, Lists, Pub/Sub, TTL Keys, and Atomic Lua Scripts), paired with a Node.js + Express REST/SSE backend and a real-time web dashboard.

Works **zero-config out of the box** using an embedded persistent Redis engine (`data/redis-snapshot.json`) when no external `redis-server` is running, and seamlessly switches to a real Redis server (`REDIS_URL` or `localhost:6379`) when available.

## Features
- **Idiomatic Redis NoSQL Data Modeling**:
  - **Hashes** (`inv:sku:<SKU>`) for product catalogs & stock counters
  - **Sets** (`inv:skus`, `inv:cat:*`, `inv:wh:*`, `inv:low_stock`) for O(1) secondary indexing & `SINTER` multi-filter queries
  - **Sorted Sets** (`inv:z:stock_qty`, `inv:z:turnover`, `inv:z:value`) for instant range queries & leaderboards
  - **Strings with EX TTL + Expiry ZSet** (`inv:res:<id>`, `inv:z:res_expiry`) for self-expiring order stock holds
  - **Redis Streams** (`inv:stream:movements`) for an immutable audit log of every stock movement
  - **Redis Pub/Sub + SSE** (`inv:alerts`) for live low-stock and out-of-stock alerts in the browser
  - **Lua Scripts (`EVALSHA`)** for atomic stock updates and oversell-proof concurrent reservations
- **Smart Demand Forecasting**: Calculates daily consumption velocity from the Redis movement stream, days-of-cover against supplier lead times, risk levels (`CRITICAL`, `HIGH`, `MEDIUM`, `LOW`), and 1-click reorder quantities.
- **Built-in Redis NoSQL Inspector**: Browse live Redis keys, inspect Hash/Set/ZSet/Stream payloads, and run read-only Redis CLI queries directly from the UI.

## Quick Start

### Option 1: Run Immediately (Zero External Setup)
```bash
cd smart-inventory-management-system
npm install
npm start
```
Open **http://localhost:3000** in your browser. Sample inventory, suppliers, historical movements, and active TTL reservations are auto-seeded on first launch.

### Option 2: Run with External Redis / Docker Compose
```bash
cd smart-inventory-management-system
docker compose up --build
```
Or point to any local/cloud Redis instance:
```bash
REDIS_URL=redis://127.0.0.1:6379 npm start
```

### Option 3: Deploy to Render (`render.yaml`)
This project includes a [Render Blueprint](render.yaml) that provisions:
1. **`smart-inventory-redis`** — a Render Key Value (Valkey/Redis-compatible) instance (`noeviction`, private internal access only).
2. **`smart-inventory-management-system`** — a Node.js web service wired to `REDIS_URL` with `/api/health` health checks.

To deploy:
1. Push the `smart-inventory-management-system` project to a GitHub/GitLab repository (with `render.yaml` at the repository root, or set the Blueprint path if deploying from a monorepo).
2. In the [Render Dashboard](https://dashboard.render.com/), choose **New + -> Blueprint** and select your repository.
3. Review and apply the Blueprint. Render builds with `npm ci --omit=dev`, starts with `npm start`, and verifies `/api/health`.

> **Note on persistence:** Render's `free` Key Value plan stores data in memory without disk persistence across restarts (`AUTO_SEED=true` re-seeds sample data automatically on empty startup). Upgrade `smart-inventory-redis` to a paid plan (e.g., `starter`) in `render.yaml` for persistent Key Value storage, or deploy a single web service with `USE_EMBEDDED_REDIS=true` and a Render Disk mounted at `./data`.

## Useful Scripts
- `npm start` — Start the server on port `3000` (auto-detects `127.0.0.1:6379` or uses Embedded Persistent Redis)
- `npm run seed` — Seed sample inventory if empty (`node scripts/seed.js --reset` to flush & reseed)
- `npm run demo:concurrency` — Demonstrate 12 parallel reservation requests against 10 units with zero overselling
- `npm test` — Run unit, concurrency, persistence, and REST API integration tests

## Documentation
See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the complete Redis keyspace schema, Lua concurrency model, and REST API reference.
