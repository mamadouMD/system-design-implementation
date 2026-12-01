/* ==========================================================================
   Chapter 8: Design a URL Shortener — Interactive Visual Explorer Logic
   ========================================================================== */

const app = {
  state: null,
  activeView: "lab",
  selectedShortKey: "",
  bloomProbe: null,
  lastBurst: null,
};

async function apiGet(path) {
  const res = await fetch(path);
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || "Request failed");
  return data;
}

async function apiPost(path, body = {}) {
  const res = await fetch(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || "Request failed");
  return data;
}

let toastTimer = null;
function showToast(msg) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.classList.remove("hidden");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.add("hidden"), 2600);
}

function escapeHtml(str) {
  return String(str ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

// --------------------------------------------------------------------------
// Render Orchestrator
// --------------------------------------------------------------------------
function renderAll() {
  if (!app.state) return;
  renderHeader();
  renderShortenControls();
  renderWriteTrace();
  renderRedirectControls();
  renderReadPipeline();
  renderUrlsTable();
  renderEventLog();
  renderInfraView();
}

function renderHeader() {
  const db = app.state.database;
  const cache = app.state.cache;
  document.getElementById("header-metrics-pill").textContent =
    `${db.total_urls} URLs · Cache Hit ${cache.hit_rate_pct}% · ${db.total_recorded_clicks} Server Clicks`;
}

function renderShortenControls() {
  document.getElementById("cfg-dedup").checked = !!app.state.config.deduplicate_long_url;
}

function renderWriteTrace() {
  const card = document.getElementById("write-trace-card");
  const tr = app.state.last_write_trace;
  if (!tr) {
    card.innerHTML = `<span class="muted-note">Shorten a URL above to inspect Base62 conversion math, Snowflake ID bits, or Hash + Collision resolution steps.</span>`;
    return;
  }

  if (!tr.ok) {
    card.innerHTML = `
      <div class="trace-head">
        <strong class="mono">POST /api/v1/data/shorten</strong>
        <span class="status-pill status-error">HTTP ${tr.status_code}</span>
      </div>
      <p style="color:var(--status-err);">${escapeHtml(tr.error)}</p>
    `;
    return;
  }

  const rec = tr.record;
  const det = tr.strategy_details || {};
  let bodyHtml = "";

  if (tr.deduplicated) {
    bodyHtml = `<p class="muted-note">Long URL already existed in SQLite — returned existing short key <strong class="mono">/${escapeHtml(
      rec.short_url
    )}</strong>.</p>`;
  } else if (tr.strategy === "base62_sequential" || tr.strategy === "base62_snowflake") {
    const math = det.base62_math;
    const stepsRows = (math?.steps || [])
      .map(
        (s) =>
          `<tr><td class="mono">${s.dividend} ÷ 62</td><td class="mono">${s.quotient}</td><td class="mono">${s.remainder}</td><td class="mono"><strong>'${escapeHtml(
            s.symbol
          )}'</strong></td></tr>`
      )
      .join("");
    bodyHtml = `
      <div style="margin-bottom:6px;">
        <strong>${escapeHtml(det.id_source)}:</strong> <span class="mono">${rec.id}</span> &rarr;
        Base62 <strong class="mono">/${escapeHtml(rec.short_url)}</strong>
      </div>
      <table>
        <thead><tr><th>Division</th><th>Quotient</th><th>Remainder</th><th>Base62 Char</th></tr></thead>
        <tbody>${stepsRows}</tbody>
      </table>
    `;
  } else if (tr.strategy === "hash_collision") {
    const attempts = (det.attempts || [])
      .map((a) => {
        const cls = a.collision ? "collided" : "free";
        const verdict = a.collision
          ? `COLLISION → append "${escapeHtml(det.predefined_salt)}" & re-hash`
          : a.db_checked
            ? "FREE (verified in SQLite)"
            : "FREE (Bloom skipped DB query!)";
        return `
          <div class="attempt-row ${cls}">
            <span class="mono"><strong>#${a.attempt}</strong> → ${escapeHtml(a.candidate_short)}</span>
            <span>${verdict}</span>
          </div>
        `;
      })
      .join("");
    bodyHtml = `
      <div><strong>MD5 Prefix (${det.hash_length} chars)</strong> · Collisions resolved: <strong>${det.collision_count}</strong> · DB lookups saved by Bloom Filter: <strong>${det.db_lookups_saved_by_bloom}</strong></div>
      ${attempts}
    `;
  } else {
    bodyHtml = `<p>Stored custom alias <strong class="mono">/${escapeHtml(rec.short_url)}</strong> in SQLite &amp; warmed LRU Cache.</p>`;
  }

  card.innerHTML = `
    <div class="trace-head">
      <strong class="mono">Created /${escapeHtml(rec.short_url)}</strong>
      <span class="status-pill status-strong">HTTP ${tr.status_code} · Redirect ${rec.redirect_code}</span>
    </div>
    ${bodyHtml}
  `;
}

function renderRedirectControls() {
  const select = document.getElementById("select-short-key");
  const urls = app.state.urls || [];
  if (!urls.length) {
    select.innerHTML = `<option value="">(No short URLs yet)</option>`;
    app.selectedShortKey = "";
    document.getElementById("link-live-redirect").href = "#";
    return;
  }

  if (!urls.some((u) => u.short_url === app.selectedShortKey)) {
    app.selectedShortKey = urls[0].short_url;
  }

  select.innerHTML = urls
    .map(
      (u) =>
        `<option value="${escapeHtml(u.short_url)}" ${
          u.short_url === app.selectedShortKey ? "selected" : ""
        }>/${escapeHtml(u.short_url)} (HTTP ${u.redirect_code}) — ${escapeHtml(
          u.long_url.slice(0, 38)
        )}</option>`
    )
    .join("");

  document.getElementById("link-live-redirect").href = `/r/${encodeURIComponent(app.selectedShortKey)}`;
}

function renderReadPipeline() {
  const tr = app.state.last_read_trace;
  const setPipe = (id, cls, text) => {
    const el = document.getElementById(id);
    el.className = `pipe-node ${cls}`;
    document.getElementById(`${id}-note`).textContent = text;
  };

  const card = document.getElementById("read-trace-card");
  if (!tr) {
    setPipe("pipe-browser", "", "Idle");
    setPipe("pipe-lru", "", "Idle");
    setPipe("pipe-db", "", "Idle");
    setPipe("pipe-analytics", "", "Idle");
    card.innerHTML = `<span class="muted-note">Click "Simulate Visit" to trace the redirect path and see how 301 vs 302 affects server hits and analytics.</span>`;
    return;
  }

  if (tr.browser_cache_hit) {
    setPipe("pipe-browser", "pipe-hit", "301 HIT (0.2ms)");
    setPipe("pipe-lru", "pipe-skip", "Bypassed");
    setPipe("pipe-db", "pipe-skip", "Bypassed");
    setPipe("pipe-analytics", "pipe-miss", "Not recorded!");
  } else if (!tr.ok) {
    setPipe("pipe-browser", "pipe-skip", "Miss");
    setPipe("pipe-lru", "pipe-miss", "Cache Miss");
    setPipe("pipe-db", "pipe-miss", `HTTP ${tr.status_code}`);
    setPipe("pipe-analytics", "pipe-skip", "Skipped");
  } else if (tr.lru_cache_hit) {
    setPipe("pipe-browser", "pipe-skip", "Server hit");
    setPipe("pipe-lru", "pipe-hit", "LRU HIT (1.1ms)");
    setPipe("pipe-db", "pipe-skip", "Skipped!");
    setPipe("pipe-analytics", "pipe-hit", `Click #${tr.click_count}`);
  } else {
    setPipe("pipe-browser", "pipe-skip", "Server hit");
    setPipe("pipe-lru", "pipe-miss", "Miss → Populated");
    setPipe("pipe-db", "pipe-hit", "SQLite HIT (12ms)");
    setPipe("pipe-analytics", "pipe-hit", `Click #${tr.click_count}`);
  }

  const badgeCls = tr.ok
    ? tr.browser_cache_hit
      ? "status-warn"
      : "status-strong"
    : "status-error";

  card.innerHTML = `
    <div class="trace-head">
      <strong class="mono">GET /r/${escapeHtml(tr.short_url)}</strong>
      <span class="status-pill ${badgeCls}">HTTP ${tr.status_code} · ${
        tr.browser_cache_hit ? "Browser Cached" : tr.lru_cache_hit ? "LRU Cache Hit" : tr.ok ? "SQLite DB Hit" : "Error"
      }</span>
    </div>
    <p>${escapeHtml(tr.explanation || tr.error)}</p>
    ${
      tr.long_url
        ? `<p class="mono muted-note" style="margin-top:6px;">Location: ${escapeHtml(tr.long_url)}</p>`
        : ""
    }
  `;
}

function renderUrlsTable() {
  const urls = app.state.urls || [];
  document.getElementById("urls-count-tag").textContent = `${urls.length} URL${urls.length === 1 ? "" : "s"}`;
  const wrap = document.getElementById("urls-table-wrap");

  if (!urls.length) {
    wrap.innerHTML = `<p class="muted-note">No shortened URLs stored yet.</p>`;
    return;
  }

  const rows = urls
    .map(
      (u) => `
      <tr>
        <td class="mono"><strong>/${escapeHtml(u.short_url)}</strong></td>
        <td class="url-cell" title="${escapeHtml(u.long_url)}">${escapeHtml(u.long_url)}</td>
        <td><span class="mono-tag">${escapeHtml(u.strategy)}</span></td>
        <td><span class="code-badge code-${u.redirect_code}">${u.redirect_code}</span></td>
        <td class="mono"><strong>${u.click_count}</strong></td>
        <td>
          <button class="btn btn-secondary btn-sm" data-visit-key="${escapeHtml(u.short_url)}" type="button">
            Visit
          </button>
        </td>
      </tr>
    `
    )
    .join("");

  wrap.innerHTML = `
    <table>
      <thead>
        <tr>
          <th>Short Key</th>
          <th>Long URL</th>
          <th>Strategy</th>
          <th>HTTP</th>
          <th>Clicks</th>
          <th>Action</th>
        </tr>
      </thead>
      <tbody>${rows}</tbody>
    </table>
  `;
}

function renderEventLog() {
  const el = document.getElementById("event-log");
  el.innerHTML = (app.state.event_log || [])
    .map(
      (ev) => `
      <div class="event-item">
        <span class="event-kind kind-${escapeHtml(ev.kind)}">${escapeHtml(ev.kind)}</span>
        <span>${escapeHtml(ev.summary)}</span>
      </div>
    `
    )
    .join("");
}

// --------------------------------------------------------------------------
// View 2: LRU Cache, SQLite DB, Bloom Filter & Rate Limiter
// --------------------------------------------------------------------------
function renderInfraView() {
  const cache = app.state.cache;
  const db = app.state.database;
  const bloom = app.state.bloom_filter;
  const rl = app.state.rate_limiter;

  document.getElementById("cache-cap-val").textContent = cache.capacity;
  document.getElementById("cache-stats-strip").innerHTML = `
    <div class="stat-tile"><span>Cache Occupancy</span><strong>${cache.size} / ${cache.capacity}</strong></div>
    <div class="stat-tile"><span>Cache Hits</span><strong>${cache.hits}</strong></div>
    <div class="stat-tile"><span>Cache Misses</span><strong>${cache.misses}</strong></div>
    <div class="stat-tile"><span>Hit Rate</span><strong>${cache.hit_rate_pct}%</strong></div>
    <div class="stat-tile"><span>LRU Evictions</span><strong>${cache.evictions}</strong></div>
    <div class="stat-tile"><span>Browser 301 Hits</span><strong>${app.state.browser_301_cache.browser_cache_hits}</strong></div>
  `;

  const slotsEl = document.getElementById("lru-slots");
  if (!cache.items_mru_to_lru.length) {
    slotsEl.innerHTML = `<p class="muted-note">LRU Cache is empty. Shorten or visit a URL to populate it.</p>`;
  } else {
    slotsEl.innerHTML = cache.items_mru_to_lru
      .map((item, idx, arr) => {
        const isMru = idx === 0;
        const isLru = idx === arr.length - 1 && arr.length > 1;
        const cls = isMru ? "is-mru" : isLru ? "is-lru" : "";
        const tag = isMru ? "MRU" : isLru ? "LRU" : `#${idx + 1}`;
        return `
          <div class="lru-card ${cls}">
            <div class="lru-card-head">
              <strong>/${escapeHtml(item.short_url)}</strong>
              <span class="mono-tag">${tag}</span>
            </div>
            <div class="lru-url" title="${escapeHtml(item.long_url)}">${escapeHtml(item.long_url)}</div>
            <div class="muted-note mono">HTTP ${item.redirect_code} · ${item.cache_hits} hit(s)</div>
          </div>
        `;
      })
      .join("");
  }

  const evBar = document.getElementById("evictions-bar");
  evBar.textContent = cache.recent_evictions.length
    ? "Recent evictions: " +
      cache.recent_evictions.map((e) => `/${e.evicted_key} (replaced by /${e.replaced_by})`).join(" · ")
    : "No LRU evictions yet.";

  // SQLite & Bloom Filter
  document.getElementById("db-stats-strip").innerHTML = `
    <div class="stat-tile"><span>SQLite URLs</span><strong>${db.total_urls}</strong></div>
    <div class="stat-tile"><span>DB Read Queries</span><strong>${db.read_queries}</strong></div>
    <div class="stat-tile"><span>DB Write Queries</span><strong>${db.write_queries}</strong></div>
  `;

  document.getElementById("bloom-fill-tag").textContent = `${Math.round(bloom.fill_ratio * 100)}% full (${bloom.bits_set}/${bloom.size} bits)`;
  const probedSet = new Set(app.bloomProbe ? app.bloomProbe.positions : []);
  document.getElementById("bloom-grid").innerHTML = bloom.bits
    .map((bit, idx) => {
      let cls = bit ? "bloom-bit bit-1" : "bloom-bit";
      if (probedSet.has(idx)) {
        cls = bit ? "bloom-bit bit-probe-hit" : "bloom-bit bit-probe-miss";
      }
      return `<span class="${cls}" title="Bit ${idx}: ${bit}"></span>`;
    })
    .join("");

  // Rate Limiter
  document.getElementById("rl-stats-strip").innerHTML = `
    <div class="stat-tile"><span>Bucket Capacity</span><strong>${rl.capacity}</strong></div>
    <div class="stat-tile"><span>Refill Rate</span><strong>${rl.refill_rate_per_sec}/s</strong></div>
    <div class="stat-tile"><span>Allowed (201)</span><strong>${rl.total_allowed}</strong></div>
    <div class="stat-tile"><span>Blocked (429)</span><strong>${rl.total_blocked}</strong></div>
  `;

  const rlList = document.getElementById("rl-clients-list");
  rlList.innerHTML = rl.clients.length
    ? rl.clients
        .map((c) => {
          const pct = Math.min(100, Math.round((c.tokens / c.capacity) * 100));
          return `
            <div class="rl-client-card">
              <div class="trace-head" style="margin-bottom:2px;">
                <strong class="mono">${escapeHtml(c.client_id)}</strong>
                <span class="mono-tag">${c.tokens} / ${c.capacity} tokens</span>
              </div>
              <div class="rl-bar-track"><div class="rl-bar-fill" style="width:${pct}%"></div></div>
              <div class="muted-note">Allowed: ${c.allowed} · Blocked (429): ${c.blocked}</div>
            </div>
          `;
        })
        .join("")
    : `<p class="muted-note">No rate-limited clients yet. Click "Fire 6-Req Burst" to trigger HTTP 429.</p>`;

  const burstBox = document.getElementById("burst-output");
  if (app.lastBurst) {
    burstBox.classList.remove("hidden");
    burstBox.innerHTML = app.lastBurst.results
      .map((r) => {
        const cls = r.ok ? "status-strong" : "status-error";
        return `<span class="burst-pill ${cls}">#${r.request_num}: HTTP ${r.status_code}</span>`;
      })
      .join("");
  } else {
    burstBox.classList.add("hidden");
  }
}

// --------------------------------------------------------------------------
// View 3: Base62 Workbench & Capacity Estimator
// --------------------------------------------------------------------------
async function runBase62Explain(payload) {
  try {
    const data = await apiPost("/api/base62/explain", payload);
    const res = data.result;
    document.getElementById("input-b62-decimal").value = res.decimal;
    document.getElementById("input-b62-code").value = res.encoded;

    const rows = res.steps
      .map(
        (s) =>
          `<tr><td class="mono">${s.dividend} ÷ 62</td><td class="mono">${s.quotient}</td><td class="mono">${s.remainder}</td><td class="mono"><strong>'${escapeHtml(
            s.symbol
          )}'</strong></td></tr>`
      )
      .join("");

    let sfHtml = "";
    if (res.snowflake) {
      const sf = res.snowflake;
      sfHtml = `
        <div style="margin-top:12px;">
          <strong>64-bit Snowflake Bit Layout</strong>
          <div class="snowflake-bits">
            <div class="sf-seg"><span>41-bit Timestamp Δ</span>${sf.timestamp_delta_ms} ms</div>
            <div class="sf-seg"><span>5-bit DC</span>${sf.datacenter_id}</div>
            <div class="sf-seg"><span>5-bit Machine</span>${sf.machine_id}</div>
            <div class="sf-seg"><span>12-bit Seq</span>${sf.sequence}</div>
          </div>
        </div>
      `;
    }

    document.getElementById("b62-output").innerHTML = `
      <div class="trace-head">
        <strong class="mono">${res.decimal}<sub>10</sub> = "${escapeHtml(res.encoded)}"<sub>62</sub></strong>
        <span class="mono-tag">Length: ${res.length} char(s)</span>
      </div>
      <p class="mono muted-note" style="margin-bottom:8px;">${escapeHtml(res.expansion)}</p>
      <table>
        <thead><tr><th>Division</th><th>Quotient</th><th>Remainder</th><th>Base62 Symbol</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
      ${sfHtml}
    `;
  } catch (err) {
    showToast(err.message);
  }
}

async function runCapacityEstimate() {
  const payload = {
    daily_new_urls: Number(document.getElementById("est-daily").value || 100000000),
    read_write_ratio: Number(document.getElementById("est-ratio").value || 10),
    retention_years: Number(document.getElementById("est-years").value || 10),
    avg_record_bytes: Number(document.getElementById("est-bytes").value || 100),
  };
  try {
    const data = await apiPost("/api/estimate", payload);
    const est = data.estimate;

    document.getElementById("est-summary-strip").innerHTML = `
      <div class="stat-tile"><span>Write QPS</span><strong>${est.write_qps}/s</strong></div>
      <div class="stat-tile"><span>Peak Write QPS</span><strong>${est.peak_write_qps}/s</strong></div>
      <div class="stat-tile"><span>Read QPS</span><strong>${est.read_qps}/s</strong></div>
      <div class="stat-tile"><span>Total Records</span><strong>${est.total_urls_human}</strong></div>
      <div class="stat-tile"><span>Storage Needed</span><strong>${est.storage_tb >= 1 ? est.storage_tb + " TB" : est.storage_gb + " GB"}</strong></div>
      <div class="stat-tile"><span>Min Base62 Len</span><strong>n = ${est.min_short_length}</strong></div>
    `;

    const rows = est.length_table
      .map(
        (row) => `
        <tr class="${row.n === est.min_short_length ? "row-highlight" : ""}">
          <td class="mono">n = ${row.n}</td>
          <td class="mono">62<sup>${row.n}</sup> = ${row.capacity.toLocaleString()}</td>
          <td>${escapeHtml(row.capacity_human)}</td>
          <td>${
            row.n === est.min_short_length
              ? `<span class="status-pill status-strong">Recommended Minimum</span>`
              : row.sufficient
                ? `<span class="muted-note">Sufficient</span>`
                : `<span class="muted-note">Too small</span>`
          }</td>
        </tr>
      `
      )
      .join("");

    document.getElementById("est-length-table").innerHTML = `
      <table>
        <thead><tr><th>Length</th><th>Max Unique URLs</th><th>Scale</th><th>Fit</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    `;
  } catch (err) {
    showToast(err.message);
  }
}

// --------------------------------------------------------------------------
// Navigation & Event Wiring
// --------------------------------------------------------------------------
function switchView(viewName) {
  app.activeView = viewName;
  document.querySelectorAll(".tab-btn").forEach((btn) => {
    const active = btn.dataset.view === viewName;
    btn.classList.toggle("active", active);
    btn.setAttribute("aria-selected", String(active));
  });
  document.querySelectorAll(".workspace-view").forEach((el) => {
    el.classList.toggle("active", el.id === `view-${viewName}`);
  });
}

function showBanner(title, text) {
  document.getElementById("scenario-banner-title").textContent = title;
  document.getElementById("scenario-banner-text").textContent = text;
  document.getElementById("scenario-banner").classList.remove("hidden");
}

function wireEvents() {
  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  });

  document.getElementById("btn-close-banner").addEventListener("click", () => {
    document.getElementById("scenario-banner").classList.add("hidden");
  });

  document.getElementById("btn-reset").addEventListener("click", async () => {
    const data = await apiPost("/api/reset");
    app.state = data.state;
    app.bloomProbe = null;
    app.lastBurst = null;
    document.getElementById("scenario-banner").classList.add("hidden");
    document.querySelectorAll(".scenario-btn").forEach((b) => b.classList.remove("active"));
    renderAll();
    showToast("Lab reset to fresh state");
  });

  // Guided Scenarios
  document.querySelectorAll(".scenario-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const name = btn.dataset.scenario;
      document.querySelectorAll(".scenario-btn").forEach((b) => b.classList.toggle("active", b === btn));
      try {
        const data = await apiPost("/api/scenario", { name });
        app.state = data.state;
        app.bloomProbe = null;
        app.lastBurst = data.burst || null;
        if (data.focus_short) app.selectedShortKey = data.focus_short;
        showBanner(data.title, data.explanation);
        if (name === "lru_cache_eviction" || name === "rate_limiter_burst") {
          switchView("infra");
        } else {
          switchView("lab");
        }
        renderAll();
      } catch (err) {
        showToast(err.message);
      }
    });
  });

  // Shorten form
  document.getElementById("shorten-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const data = await apiPost("/api/v1/data/shorten", {
        longUrl: document.getElementById("input-long-url").value.trim(),
        strategy: document.getElementById("select-strategy").value,
        redirect_code: Number(document.getElementById("select-redirect-code").value),
        custom_alias: document.getElementById("input-alias").value.trim(),
        ttl_seconds: document.getElementById("input-ttl").value.trim(),
      });
      app.state = data.state;
      if (data.result.ok) {
        app.selectedShortKey = data.result.record.short_url;
        document.getElementById("input-alias").value = "";
        showToast(`Created /${data.result.record.short_url}`);
      } else {
        showToast(data.result.error);
      }
      renderAll();
    } catch (err) {
      showToast(err.message);
    }
  });

  document.getElementById("cfg-dedup").addEventListener("change", async (e) => {
    const data = await apiPost("/api/config", { deduplicate_long_url: e.target.checked });
    app.state = data.state;
    renderAll();
  });

  // Redirect Simulator
  document.getElementById("select-short-key").addEventListener("change", (e) => {
    app.selectedShortKey = e.target.value;
    document.getElementById("link-live-redirect").href = `/r/${encodeURIComponent(app.selectedShortKey)}`;
  });

  async function simulateVisit(key) {
    if (!key) return;
    const use_browser_cache = document.getElementById("toggle-browser-cache").checked;
    const data = await apiPost("/api/simulate/redirect", { short_url: key, use_browser_cache });
    app.state = data.state;
    app.selectedShortKey = key;
    renderAll();
  }

  document.getElementById("btn-simulate-visit").addEventListener("click", () => {
    simulateVisit(document.getElementById("select-short-key").value);
  });

  document.body.addEventListener("click", (e) => {
    const visitBtn = e.target.closest("[data-visit-key]");
    if (visitBtn) {
      simulateVisit(visitBtn.dataset.visitKey);
      return;
    }
    const presetBtn = e.target.closest("[data-b62-preset]");
    if (presetBtn) {
      runBase62Explain({ decimal: Number(presetBtn.dataset.b62Preset) });
    }
  });

  // Infra controls
  document.getElementById("btn-cache-dec").addEventListener("click", async () => {
    const next = Math.max(1, app.state.cache.capacity - 1);
    const data = await apiPost("/api/config", { cache_capacity: next });
    app.state = data.state;
    renderAll();
  });

  document.getElementById("btn-cache-inc").addEventListener("click", async () => {
    const next = Math.min(24, app.state.cache.capacity + 1);
    const data = await apiPost("/api/config", { cache_capacity: next });
    app.state = data.state;
    renderAll();
  });

  document.getElementById("btn-clear-cache").addEventListener("click", async () => {
    const data = await apiPost("/api/cache/clear");
    app.state = data.state;
    renderAll();
    showToast("Cleared LRU & simulated browser caches");
  });

  document.getElementById("btn-bloom-probe").addEventListener("click", async () => {
    const key = document.getElementById("input-bloom-probe").value.trim();
    if (!key) return;
    const data = await apiPost("/api/bloom/probe", { key });
    app.bloomProbe = data.probe;
    const msg = data.probe.might_contain
      ? data.probe.actually_in_db
        ? `Bloom says MAYBE PRESENT → Confirmed EXISTS in SQLite (collision!).`
        : `Bloom says MAYBE PRESENT → False positive! SQLite verified FREE.`
      : `Bloom says DEFINITELY ABSENT → Skipped SQLite query completely!`;
    document.getElementById("bloom-probe-result").textContent = msg;
    renderInfraView();
  });

  document.getElementById("btn-fire-burst").addEventListener("click", async () => {
    const data = await apiPost("/api/simulate/burst", { count: 6, client_id: "burst-client-42" });
    app.state = data.state;
    app.lastBurst = data.result;
    renderAll();
    showToast(`Burst finished: ${data.result.allowed} allowed, ${data.result.blocked} blocked (429)`);
  });

  // Base62 & Capacity Estimator
  document.getElementById("btn-b62-encode").addEventListener("click", () => {
    runBase62Explain({ decimal: Number(document.getElementById("input-b62-decimal").value || 0) });
  });
  document.getElementById("btn-b62-decode").addEventListener("click", () => {
    runBase62Explain({ short_code: document.getElementById("input-b62-code").value.trim() });
  });
  document.getElementById("btn-gen-snowflake").addEventListener("click", () => {
    runBase62Explain({ generate_snowflake: true });
  });

  ["est-daily", "est-ratio", "est-years", "est-bytes"].forEach((id) => {
    document.getElementById(id).addEventListener("input", runCapacityEstimate);
  });
}

async function init() {
  wireEvents();
  try {
    app.state = await apiGet("/api/state");
    renderAll();
    runBase62Explain({ decimal: 11157 });
    runCapacityEstimate();
  } catch (err) {
    showToast(`Failed to connect: ${err.message}`);
  }
}

init();
