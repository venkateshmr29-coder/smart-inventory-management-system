'use strict';

const state = {
  activeTab: 'overview',
  products: [],
  suppliers: [],
  reservations: [],
  alerts: [],
  selectedRedisKey: null,
};

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

function esc(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function fmtCurrency(val) {
  return '$' + Number(val || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

function toast(msg, isError = false) {
  const el = document.createElement('div');
  el.className = `toast ${isError ? 'error' : ''}`;
  el.textContent = msg;
  $('#toastContainer').appendChild(el);
  setTimeout(() => el.remove(), 3800);
}

async function api(path, options = {}) {
  const res = await fetch(path, {
    headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
    ...options,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `Request failed (${res.status})`);
  }
  return data;
}

// --- Tabs ---
function switchTab(tab) {
  state.activeTab = tab;
  $$('.tab-btn').forEach((b) => b.classList.toggle('active', b.dataset.tab === tab));
  $$('.tab-panel').forEach((p) => p.classList.toggle('active', p.id === `tab-${tab}`));
  refreshActiveTab();
}

$$('.tab-btn').forEach((btn) => {
  btn.addEventListener('click', () => switchTab(btn.dataset.tab));
});

// --- Health & SSE ---
async function loadHealth() {
  try {
    const data = await api('/api/health');
    const badge = $('#engineBadge');
    const isReal = data.redis.mode === 'redis';
    badge.className = `pill ${isReal ? 'pill-redis' : 'pill-embedded'}`;
    badge.textContent = isReal
      ? `Redis Server (${data.redis.dbsize} keys)`
      : `Embedded Redis (${data.redis.dbsize} keys)`;
  } catch {
    $('#engineBadge').textContent = 'Offline';
  }
}

function connectSse() {
  const es = new EventSource('/api/events/stream');
  es.addEventListener('connected', (ev) => {
    $('#sseBadge').textContent = '● Pub/Sub Live';
    try {
      const data = JSON.parse(ev.data);
      if (Array.isArray(data.recentAlerts)) {
        state.alerts = data.recentAlerts;
        renderAlerts();
      }
    } catch (_) {}
  });
  es.addEventListener('alert', (ev) => {
    try {
      const alert = JSON.parse(ev.data);
      state.alerts.unshift(alert);
      state.alerts = state.alerts.slice(0, 40);
      renderAlerts();
      toast(alert.message, alert.severity === 'CRITICAL');
    } catch (_) {}
  });
  es.addEventListener('inventory', () => refreshActiveTab());
  es.addEventListener('reservation', () => refreshActiveTab());
  es.onerror = () => {
    $('#sseBadge').textContent = '○ Reconnecting...';
  };
}

// --- Overview ---
async function loadOverview() {
  const [summary, alertsData] = await Promise.all([
    api('/api/dashboard'),
    api('/api/alerts?limit=25'),
  ]);
  state.alerts = alertsData.items || [];
  renderOverview(summary);
  renderAlerts();
}

function renderOverview(summary) {
  const k = summary.kpis;
  $('#kpiGrid').innerHTML = `
    <div class="kpi-card">
      <div class="kpi-label">Active SKUs</div>
      <div class="kpi-value">${k.totalSkus}</div>
      <div class="kpi-sub">SCARD inv:skus</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Available / On Hand</div>
      <div class="kpi-value">${k.totalAvailable} <span class="muted" style="font-size:15px">/ ${k.totalUnits}</span></div>
      <div class="kpi-sub">${k.totalReserved} units reserved</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Total Inventory Value</div>
      <div class="kpi-value">${fmtCurrency(k.totalValuation)}</div>
      <div class="kpi-sub">ZSET inv:z:value</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Low / Out of Stock</div>
      <div class="kpi-value" style="color:${k.lowStockCount + k.outOfStockCount > 0 ? '#fbbf24' : '#34d399'}">${k.lowStockCount + k.outOfStockCount}</div>
      <div class="kpi-sub">${k.outOfStockCount} out · SCARD inv:low_stock</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Active Holds / Stream</div>
      <div class="kpi-value">${k.activeReservations} <span class="muted" style="font-size:15px">holds</span></div>
      <div class="kpi-sub">${k.totalMovements} stream events</div>
    </div>
  `;

  $('#warehouseTableWrap').innerHTML = `
    <table>
      <thead><tr><th>Warehouse</th><th>SKUs</th><th>Units</th><th>Available</th><th>Reserved</th><th>Low/Out</th><th>Value</th></tr></thead>
      <tbody>
        ${summary.warehouses
          .map(
            (w) => `<tr>
              <td class="mono"><strong>${esc(w.warehouse)}</strong></td>
              <td>${w.skus}</td>
              <td>${w.units}</td>
              <td>${w.available}</td>
              <td>${w.reserved}</td>
              <td>${w.lowStock > 0 ? `<span class="badge badge-LOW_STOCK">${w.lowStock}</span>` : '0'}</td>
              <td class="mono">${fmtCurrency(w.value)}</td>
            </tr>`
          )
          .join('')}
      </tbody>
    </table>
  `;

  $('#topMoversWrap').innerHTML = `
    <table>
      <thead><tr><th>SKU</th><th>Product</th><th>Warehouse</th><th>Turnover</th><th>Avail</th></tr></thead>
      <tbody>
        ${summary.topMovers
          .map(
            (m) => `<tr>
              <td class="mono">${esc(m.sku)}</td>
              <td>${esc(m.name)}</td>
              <td class="mono">${esc(m.warehouse)}</td>
              <td><strong>${m.turnover}</strong></td>
              <td>${m.available}</td>
            </tr>`
          )
          .join('')}
      </tbody>
    </table>
  `;

  $('#topValuedWrap').innerHTML = `
    <table>
      <thead><tr><th>SKU</th><th>Product</th><th>On Hand</th><th>Stock Value</th></tr></thead>
      <tbody>
        ${summary.topValued
          .map(
            (v) => `<tr>
              <td class="mono">${esc(v.sku)}</td>
              <td>${esc(v.name)}</td>
              <td>${v.quantity}</td>
              <td class="mono"><strong>${fmtCurrency(v.stock_value)}</strong></td>
            </tr>`
          )
          .join('')}
      </tbody>
    </table>
  `;
}

function renderAlerts() {
  const feed = $('#alertFeed');
  if (!state.alerts.length) {
    feed.innerHTML = '<p class="muted">No alerts recorded yet. Low-stock and reservation events publish here live.</p>';
    return;
  }
  feed.innerHTML = state.alerts
    .map(
      (a) => `
      <div class="alert-item ${esc(a.severity || 'INFO')}">
        <div><span class="badge badge-${esc(a.severity || 'INFO')}">${esc(a.type || a.severity)}</span> ${esc(a.message)}</div>
        <div class="alert-meta">
          <span>${esc(a.sku || '')} ${esc(a.warehouse || '')}</span>
          <span>${new Date(a.timestamp).toLocaleTimeString()}</span>
        </div>
      </div>`
    )
    .join('');
}

// --- Catalog ---
async function loadCatalog() {
  const search = $('#filterSearch').value;
  const category = $('#filterCategory').value;
  const warehouse = $('#filterWarehouse').value;
  const status = $('#filterStatus').value;
  const [sortBy, order] = $('#filterSort').value.split(':');

  const params = new URLSearchParams({ search, category, warehouse, status, sortBy, order });
  const [prodRes, supRes] = await Promise.all([
    api(`/api/products?${params.toString()}`),
    api('/api/suppliers'),
  ]);
  state.products = prodRes.items || [];
  state.suppliers = supRes.items || [];

  populateCatalogFilters(category === 'ALL' && warehouse === 'ALL' && status === 'ALL' && !search);
  renderCatalogTable();
}

function populateCatalogFilters(isUnfiltered) {
  if (!isUnfiltered && $('#filterCategory').options.length > 1) return;
  const cats = Array.from(new Set(state.products.map((p) => p.category))).sort();
  const whs = Array.from(new Set(state.products.map((p) => p.warehouse))).sort();

  const catSel = $('#filterCategory');
  const prevCat = catSel.value;
  catSel.innerHTML = '<option value="ALL">All Categories</option>';
  for (const c of cats) catSel.add(new Option(c, c));
  if (cats.includes(prevCat)) catSel.value = prevCat;

  const whSel = $('#filterWarehouse');
  const prevWh = whSel.value;
  whSel.innerHTML = '<option value="ALL">All Warehouses</option>';
  for (const w of whs) whSel.add(new Option(w, w));
  if (whs.includes(prevWh)) whSel.value = prevWh;
}

function renderCatalogTable() {
  if (!state.products.length) {
    $('#catalogTableWrap').innerHTML = '<p class="muted">No SKUs match the current filters.</p>';
    return;
  }
  $('#catalogTableWrap').innerHTML = `
    <table>
      <thead>
        <tr>
          <th>SKU</th>
          <th>Name</th>
          <th>Category</th>
          <th>Warehouse / Bin</th>
          <th>On Hand</th>
          <th>Reserved</th>
          <th>Available</th>
          <th>Reorder Pt</th>
          <th>Value</th>
          <th>Status</th>
          <th>Actions</th>
        </tr>
      </thead>
      <tbody>
        ${state.products
          .map(
            (p) => `
          <tr>
            <td class="mono"><strong>${esc(p.sku)}</strong></td>
            <td>${esc(p.name)}</td>
            <td class="mono">${esc(p.category)}</td>
            <td class="mono">${esc(p.warehouse)} / ${esc(p.location_bin)}</td>
            <td>${p.quantity}</td>
            <td>${p.reserved}</td>
            <td><strong>${p.available}</strong></td>
            <td>${p.reorder_point}</td>
            <td class="mono">${fmtCurrency(p.stock_value)}</td>
            <td><span class="badge badge-${esc(p.status)}">${esc(p.status)}</span></td>
            <td>
              <div class="inline-controls">
                <button class="btn btn-success btn-sm" onclick="openAdjustModal('${esc(p.sku)}','IN')">+In</button>
                <button class="btn btn-secondary btn-sm" onclick="openAdjustModal('${esc(p.sku)}','OUT')">-Out</button>
                <button class="btn btn-ghost btn-sm" onclick="openEditModal('${esc(p.sku)}')">Edit</button>
                <button class="btn btn-danger btn-sm" onclick="deleteSku('${esc(p.sku)}')">Del</button>
              </div>
            </td>
          </tr>`
          )
          .join('')}
      </tbody>
    </table>
  `;
}

['#filterSearch', '#filterCategory', '#filterWarehouse', '#filterStatus', '#filterSort'].forEach((id) => {
  $(id).addEventListener('input', () => loadCatalog().catch((e) => toast(e.message, true)));
});

// --- Reservations ---
async function loadReservations() {
  const [prodRes, resRes] = await Promise.all([
    api('/api/products'),
    api('/api/reservations'),
  ]);
  state.products = prodRes.items || [];
  state.reservations = resRes.items || [];

  const sel = $('#resSkuSelect');
  const prev = sel.value;
  sel.innerHTML = state.products
    .map((p) => `<option value="${esc(p.sku)}">${esc(p.sku)} — ${esc(p.name)} (avail: ${p.available})</option>`)
    .join('');
  if (prev && state.products.some((p) => p.sku === prev)) sel.value = prev;

  renderReservationsTable();
}

function renderReservationsTable() {
  if (!state.reservations.length) {
    $('#reservationsTableWrap').innerHTML = '<p class="muted">No active stock holds. Create one on the left with any Redis EX TTL.</p>';
    return;
  }
  $('#reservationsTableWrap').innerHTML = `
    <table>
      <thead>
        <tr>
          <th>Reservation ID</th>
          <th>Order ID</th>
          <th>SKU</th>
          <th>Qty</th>
          <th>TTL Remaining</th>
          <th>Actions</th>
        </tr>
      </thead>
      <tbody>
        ${state.reservations
          .map(
            (r) => `
          <tr>
            <td class="mono">${esc(r.id)}</td>
            <td class="mono">${esc(r.orderId)}</td>
            <td class="mono"><strong>${esc(r.sku)}</strong></td>
            <td>${r.qty}</td>
            <td class="mono" data-expires="${r.expiresAtMs}">${r.ttlSecondsRemaining}s</td>
            <td>
              <div class="inline-controls">
                <button class="btn btn-success btn-sm" onclick="commitRes('${esc(r.id)}')">Commit</button>
                <button class="btn btn-danger btn-sm" onclick="releaseRes('${esc(r.id)}')">Release</button>
              </div>
            </td>
          </tr>`
          )
          .join('')}
      </tbody>
    </table>
  `;
}

setInterval(() => {
  const now = Date.now();
  let needsRefresh = false;
  $$('#reservationsTableWrap [data-expires]').forEach((cell) => {
    const exp = Number(cell.dataset.expires || 0);
    const rem = Math.max(0, Math.ceil((exp - now) / 1000));
    cell.textContent = `${rem}s`;
    if (rem === 0) needsRefresh = true;
  });
  if (needsRefresh && state.activeTab === 'reservations') {
    loadReservations().catch(() => {});
  }
}, 1000);

$('#reservationForm').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  try {
    const res = await api('/api/reservations', {
      method: 'POST',
      body: JSON.stringify({
        sku: $('#resSkuSelect').value,
        qty: Number($('#resQty').value),
        ttlSeconds: Number($('#resTtl').value),
        orderId: $('#resOrderId').value || undefined,
      }),
    });
    toast(`Reserved ${res.reservation.qty}x ${res.reservation.sku} (${res.reservation.ttlSeconds}s TTL)`);
    $('#resOrderId').value = '';
    await loadReservations();
    loadHealth();
  } catch (err) {
    toast(err.message, true);
  }
});

$('#btnSimulateRace').addEventListener('click', async () => {
  const sku = $('#resSkuSelect').value;
  if (!sku) return;
  const out = $('#raceOutput');
  out.classList.remove('hidden');
  out.textContent = `Launching 8 concurrent reservation requests (2 units each) for ${sku}...`;

  const calls = Array.from({ length: 8 }, (_, idx) =>
    fetch('/api/reservations', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        sku,
        qty: 2,
        ttlSeconds: 45,
        orderId: `RACE-${Date.now().toString(36)}-${idx + 1}`,
      }),
    }).then(async (r) => ({ ok: r.ok, status: r.status, body: await r.json() }))
  );

  const results = await Promise.all(calls);
  const okCount = results.filter((r) => r.ok).length;
  const failCount = results.length - okCount;
  out.textContent =
    `Race Result on ${sku}: ${okCount} succeeded, ${failCount} rejected cleanly (no overselling)\n\n` +
    results
      .map((r, i) =>
        r.ok
          ? `#${i + 1}: RESERVED (${r.body.reservation.resId}) -> avail=${r.body.reservation.available}`
          : `#${i + 1}: REJECTED (${r.body.code || r.status}) -> ${r.body.error}`
      )
      .join('\n');

  await loadReservations();
  loadHealth();
});

window.commitRes = async (id) => {
  try {
    await api(`/api/reservations/${encodeURIComponent(id)}/commit`, { method: 'POST' });
    toast(`Reservation ${id} committed and fulfilled`);
    await loadReservations();
    loadHealth();
  } catch (err) {
    toast(err.message, true);
  }
};

window.releaseRes = async (id) => {
  try {
    await api(`/api/reservations/${encodeURIComponent(id)}/release`, { method: 'POST' });
    toast(`Reservation ${id} released back to available stock`);
    await loadReservations();
    loadHealth();
  } catch (err) {
    toast(err.message, true);
  }
};

// --- Forecast & Stream Movements ---
async function loadForecastAndMovements() {
  const mvType = $('#movementTypeFilter').value;
  const [forecast, movements] = await Promise.all([
    api('/api/forecast'),
    api(`/api/movements?limit=50&type=${encodeURIComponent(mvType)}`),
  ]);

  const s = forecast.summary;
  $('#forecastSummaryBar').innerHTML = `
    <div class="mini-stat">Critical Risk: <strong style="color:#fca5a5">${s.criticalCount}</strong></div>
    <div class="mini-stat">High Risk: <strong style="color:#fbbf24">${s.highRiskCount}</strong></div>
    <div class="mini-stat">Medium Risk: <strong style="color:#93c5fd">${s.mediumRiskCount}</strong></div>
    <div class="mini-stat">Recommended Reorder Units: <strong>${s.totalRecommendedUnits}</strong></div>
    <div class="mini-stat">Est. Procurement Cost: <strong class="mono">${fmtCurrency(s.totalRecommendedCost)}</strong></div>
  `;

  $('#forecastTableWrap').innerHTML = `
    <table>
      <thead>
        <tr>
          <th>SKU</th>
          <th>Product</th>
          <th>Warehouse</th>
          <th>Avail</th>
          <th>Velocity/Day</th>
          <th>Days Cover</th>
          <th>Lead Time</th>
          <th>Risk</th>
          <th>Rec. Reorder</th>
          <th>Action</th>
        </tr>
      </thead>
      <tbody>
        ${forecast.items
          .map(
            (i) => `
          <tr>
            <td class="mono"><strong>${esc(i.sku)}</strong></td>
            <td>${esc(i.name)}</td>
            <td class="mono">${esc(i.warehouse)}</td>
            <td>${i.available}</td>
            <td class="mono">${i.daily_velocity}</td>
            <td class="mono">${i.days_of_cover >= 999 ? '∞' : i.days_of_cover + 'd'}</td>
            <td>${i.lead_time_days}d</td>
            <td><span class="badge badge-${esc(i.risk_level)}">${esc(i.risk_level)}</span></td>
            <td class="mono">${i.recommended_reorder_qty > 0 ? `${i.recommended_reorder_qty} (${fmtCurrency(i.estimated_reorder_cost)})` : '—'}</td>
            <td>
              ${
                i.recommended_reorder_qty > 0
                  ? `<button class="btn btn-success btn-sm" onclick="quickRestock('${esc(i.sku)}', ${i.recommended_reorder_qty})">Restock +${i.recommended_reorder_qty}</button>`
                  : '<span class="muted">Optimal</span>'
              }
            </td>
          </tr>`
          )
          .join('')}
      </tbody>
    </table>
  `;

  $('#movementsTableWrap').innerHTML = `
    <table>
      <thead>
        <tr>
          <th>Stream ID</th>
          <th>Event</th>
          <th>SKU</th>
          <th>Warehouse</th>
          <th>Delta</th>
          <th>Before → After</th>
          <th>Reference</th>
          <th>Reason</th>
          <th>Timestamp</th>
        </tr>
      </thead>
      <tbody>
        ${movements.items
          .map(
            (m) => `
          <tr>
            <td class="mono">${esc(m.id)}</td>
            <td><span class="badge badge-${esc(m.type)}">${esc(m.type)}</span></td>
            <td class="mono"><strong>${esc(m.sku)}</strong></td>
            <td class="mono">${esc(m.warehouse)}</td>
            <td class="mono">${m.delta > 0 ? '+' + m.delta : m.delta}</td>
            <td class="mono">${m.before_qty} → ${m.after_qty}</td>
            <td class="mono">${esc(m.reference)}</td>
            <td>${esc(m.reason)}</td>
            <td class="muted">${new Date(m.timestamp).toLocaleString()}</td>
          </tr>`
          )
          .join('')}
      </tbody>
    </table>
  `;
}

$('#movementTypeFilter').addEventListener('change', () => loadForecastAndMovements().catch((e) => toast(e.message, true)));

window.quickRestock = async (sku, qty) => {
  try {
    await api(`/api/products/${encodeURIComponent(sku)}/adjust`, {
      method: 'POST',
      body: JSON.stringify({
        mode: 'IN',
        amount: qty,
        reason: 'Smart forecast recommended replenishment',
        actor: 'procurement-bot',
        reference: `PO-${Date.now().toString(36).toUpperCase()}`,
      }),
    });
    toast(`Restocked ${sku} by +${qty} units`);
    await loadForecastAndMovements();
    loadHealth();
  } catch (err) {
    toast(err.message, true);
  }
};

// --- Redis NoSQL Inspector ---
async function loadRedisKeys() {
  const pattern = $('#redisPatternInput').value || 'inv:*';
  const data = await api(`/api/redis/keys?pattern=${encodeURIComponent(pattern)}`);
  const list = $('#redisKeysList');
  if (!data.items.length) {
    list.innerHTML = '<p class="muted">No keys match pattern.</p>';
    return;
  }
  list.innerHTML = data.items
    .map(
      (k) => `
      <div class="key-row ${state.selectedRedisKey === k.key ? 'active' : ''}" onclick="inspectRedisKey('${esc(k.key)}')">
        <div>
          <span class="key-type">${esc(k.type)}</span>
          <span class="mono" style="margin-left:6px">${esc(k.key)}</span>
        </div>
        <span class="muted mono">${k.ttl > 0 ? `${k.ttl}s` : k.size}</span>
      </div>`
    )
    .join('');

  if (!state.selectedRedisKey && data.items[0]) {
    inspectRedisKey(data.items[0].key);
  }
}

window.inspectRedisKey = async (key) => {
  state.selectedRedisKey = key;
  const data = await api(`/api/redis/inspect?key=${encodeURIComponent(key)}`);
  $('#inspectedKeyTitle').textContent = data.key;
  $('#inspectedKeyMeta').textContent = `type=${data.type} · ttl=${data.ttl === -1 ? 'persistent' : data.ttl + 's'}`;
  $('#inspectedKeyBody').textContent = JSON.stringify(data.value, null, 2);
  $$('#redisKeysList .key-row').forEach((r) => {
    r.classList.toggle('active', r.textContent.includes(key));
  });
};

$('#btnRefreshKeys').addEventListener('click', () => loadRedisKeys());
$('#btnFilterKeys').addEventListener('click', () => loadRedisKeys());

$$('.chip[data-cmd]').forEach((chip) => {
  chip.addEventListener('click', () => {
    $('#redisCliInput').value = chip.dataset.cmd;
    $('#redisCliForm').dispatchEvent(new Event('submit'));
  });
});

$('#redisCliForm').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const command = $('#redisCliInput').value.trim();
  if (!command) return;
  try {
    const res = await api('/api/redis/command', {
      method: 'POST',
      body: JSON.stringify({ command }),
    });
    $('#redisCliOutput').textContent = `> ${res.command} (${res.durationMs}ms)\n` + JSON.stringify(res.result, null, 2);
  } catch (err) {
    $('#redisCliOutput').textContent = `ERR: ${err.message}`;
  }
});

// --- Modals & CRUD ---
function openModal(title, html) {
  $('#modalTitle').textContent = title;
  $('#modalBody').innerHTML = html;
  $('#modalOverlay').classList.remove('hidden');
}

function closeModal() {
  $('#modalOverlay').classList.add('hidden');
}

$('#modalClose').addEventListener('click', closeModal);
$('#modalOverlay').addEventListener('click', (e) => {
  if (e.target === $('#modalOverlay')) closeModal();
});

$('#btnOpenCreateSku').addEventListener('click', () => {
  openModal(
    'Add New Inventory SKU',
    `
    <form id="createSkuForm" class="stack-form">
      <div class="form-row">
        <label>SKU Code <input name="sku" placeholder="IOT-NEW-100" required /></label>
        <label>Warehouse <input name="warehouse" value="WH-BLR" required /></label>
      </div>
      <label>Product Name <input name="name" placeholder="Smart Thermal Sensor" required /></label>
      <div class="form-row">
        <label>Category <input name="category" value="IOT_SENSORS" required /></label>
        <label>Bin Location <input name="location_bin" value="A-01" /></label>
      </div>
      <div class="form-row">
        <label>Initial Quantity <input name="quantity" type="number" min="0" value="30" required /></label>
        <label>Reorder Point <input name="reorder_point" type="number" min="0" value="10" required /></label>
      </div>
      <div class="form-row">
        <label>Max Capacity <input name="max_capacity" type="number" min="1" value="100" required /></label>
        <label>Unit Cost ($) <input name="unit_cost" type="number" step="0.01" min="0" value="49.99" required /></label>
      </div>
      <button type="submit" class="btn btn-primary">Create SKU in Redis</button>
    </form>
  `
  );

  $('#createSkuForm').addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const fd = new FormData(ev.target);
    const body = Object.fromEntries(fd.entries());
    try {
      await api('/api/products', { method: 'POST', body: JSON.stringify(body) });
      toast(`Created SKU ${body.sku.toUpperCase()}`);
      closeModal();
      await loadCatalog();
      loadHealth();
    } catch (err) {
      toast(err.message, true);
    }
  });
});

window.openAdjustModal = (sku, defaultMode) => {
  openModal(
    `Adjust Stock — ${sku}`,
    `
    <form id="adjustForm" class="stack-form">
      <div class="form-row">
        <label>
          Operation
          <select name="mode">
            <option value="IN" ${defaultMode === 'IN' ? 'selected' : ''}>STOCK IN (+)</option>
            <option value="OUT" ${defaultMode === 'OUT' ? 'selected' : ''}>STOCK OUT (-)</option>
            <option value="SET">EXACT COUNT (SET)</option>
          </select>
        </label>
        <label>Amount <input name="amount" type="number" min="1" value="5" required /></label>
      </div>
      <label>Reference <input name="reference" value="MANUAL-${Date.now().toString(36).toUpperCase()}" /></label>
      <label>Reason <input name="reason" value="${defaultMode === 'IN' ? 'Supplier replenishment' : 'Sales dispatch'}" /></label>
      <button type="submit" class="btn btn-primary">Apply Atomic Update</button>
    </form>
  `
  );

  $('#adjustForm').addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const body = Object.fromEntries(new FormData(ev.target).entries());
    try {
      await api(`/api/products/${encodeURIComponent(sku)}/adjust`, {
        method: 'POST',
        body: JSON.stringify(body),
      });
      toast(`Updated ${sku} (${body.mode} ${body.amount})`);
      closeModal();
      await loadCatalog();
      loadHealth();
    } catch (err) {
      toast(err.message, true);
    }
  });
};

window.openEditModal = (sku) => {
  const p = state.products.find((x) => x.sku === sku);
  if (!p) return;
  openModal(
    `Edit SKU — ${sku}`,
    `
    <form id="editSkuForm" class="stack-form">
      <label>Name <input name="name" value="${esc(p.name)}" required /></label>
      <div class="form-row">
        <label>Category <input name="category" value="${esc(p.category)}" required /></label>
        <label>Bin Location <input name="location_bin" value="${esc(p.location_bin)}" /></label>
      </div>
      <div class="form-row">
        <label>Reorder Point <input name="reorder_point" type="number" min="0" value="${p.reorder_point}" required /></label>
        <label>Max Capacity <input name="max_capacity" type="number" min="1" value="${p.max_capacity}" required /></label>
      </div>
      <div class="form-row">
        <label>Unit Cost ($) <input name="unit_cost" type="number" step="0.01" min="0" value="${p.unit_cost}" required /></label>
        <label>Selling Price ($) <input name="selling_price" type="number" step="0.01" min="0" value="${p.selling_price}" required /></label>
      </div>
      <button type="submit" class="btn btn-primary">Save Changes</button>
    </form>
  `
  );

  $('#editSkuForm').addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const body = Object.fromEntries(new FormData(ev.target).entries());
    try {
      await api(`/api/products/${encodeURIComponent(sku)}`, {
        method: 'PATCH',
        body: JSON.stringify(body),
      });
      toast(`Saved changes for ${sku}`);
      closeModal();
      await loadCatalog();
    } catch (err) {
      toast(err.message, true);
    }
  });
};

window.deleteSku = async (sku) => {
  if (!confirm(`Delete SKU ${sku}? This removes its Redis Hash and index entries.`)) return;
  try {
    await api(`/api/products/${encodeURIComponent(sku)}`, { method: 'DELETE' });
    toast(`Deleted ${sku}`);
    await loadCatalog();
    loadHealth();
  } catch (err) {
    toast(err.message, true);
  }
};

$('#btnOpenTransfer').addEventListener('click', () => {
  const options = state.products
    .map((p) => `<option value="${esc(p.sku)}">${esc(p.sku)} (${esc(p.warehouse)} · avail: ${p.available})</option>`)
    .join('');

  openModal(
    'Inter-Warehouse Stock Transfer',
    `
    <form id="transferForm" class="stack-form">
      <label>Source SKU <select name="fromSku">${options}</select></label>
      <div class="form-row">
        <label>
          Destination Warehouse
          <select name="toWarehouse">
            <option value="WH-BLR">WH-BLR (Bengaluru)</option>
            <option value="WH-MUM" selected>WH-MUM (Mumbai)</option>
            <option value="WH-DEL">WH-DEL (Delhi NCR)</option>
            <option value="WH-CHE">WH-CHE (Chennai)</option>
          </select>
        </label>
        <label>Quantity <input name="qty" type="number" min="1" value="5" required /></label>
      </div>
      <label>Reason <input name="reason" value="Regional stock balancing" /></label>
      <button type="submit" class="btn btn-primary">Execute Warehouse Transfer</button>
    </form>
  `
  );

  $('#transferForm').addEventListener('submit', async (ev) => {
    ev.preventDefault();
    const body = Object.fromEntries(new FormData(ev.target).entries());
    try {
      const res = await api('/api/transfers', {
        method: 'POST',
        body: JSON.stringify(body),
      });
      toast(`Transferred ${res.qty} units from ${res.from.sku} → ${res.to.sku}`);
      closeModal();
      await loadCatalog();
      loadHealth();
    } catch (err) {
      toast(err.message, true);
    }
  });
});

$('#btnResetDemo').addEventListener('click', async () => {
  if (!confirm('Flush Redis and re-seed the demo inventory dataset?')) return;
  try {
    await api('/api/system/reset-seed', { method: 'POST' });
    state.selectedRedisKey = null;
    toast('Database reset and re-seeded');
    await Promise.all([loadHealth(), refreshActiveTab()]);
  } catch (err) {
    toast(err.message, true);
  }
});

async function refreshActiveTab() {
  try {
    if (state.activeTab === 'overview') await loadOverview();
    else if (state.activeTab === 'catalog') await loadCatalog();
    else if (state.activeTab === 'reservations') await loadReservations();
    else if (state.activeTab === 'forecast') await loadForecastAndMovements();
    else if (state.activeTab === 'inspector') await loadRedisKeys();
  } catch (err) {
    toast(err.message, true);
  }
}

(async function bootstrap() {
  await loadHealth();
  connectSse();
  await refreshActiveTab();
})();
