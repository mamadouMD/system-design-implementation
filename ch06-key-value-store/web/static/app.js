/* ==========================================================================
   Chapter 6: Distributed Key-Value Store — Interactive Visual Explorer Logic
   ========================================================================== */

const NODE_COLORS = [
  "#2563eb", // S0 cobalt
  "#0d9488", // S1 teal
  "#d97706", // S2 amber
  "#4f46e5", // S3 indigo
  "#059669", // S4 emerald
  "#dc2626", // S5 crimson
  "#0284c7", // S6 sky
  "#65a30d", // S7 olive
];

const app = {
  state: null,
  activeView: "ring",
  selectedStorageNode: "S0",
  selectedGossipObserver: "S0",
  merklePair: ["S0", "S2"],
  lastMerkleComparison: null,
  bloomProbeResult: null,
  pendingConflict: null,
  partitionDraft: {},
};

// --------------------------------------------------------------------------
// API Helpers
// --------------------------------------------------------------------------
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

function getNodeColor(nodeId) {
  const ids = app.state ? Object.keys(app.state.nodes).sort() : [];
  const idx = ids.indexOf(nodeId);
  return NODE_COLORS[(idx >= 0 ? idx : 0) % NODE_COLORS.length];
}

function escapeHtml(str) {
  return String(str ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

// --------------------------------------------------------------------------
// Rendering Orchestrator
// --------------------------------------------------------------------------
function renderAll() {
  if (!app.state) return;
  const nodeIds = Object.keys(app.state.nodes).sort();

  if (!nodeIds.includes(app.selectedStorageNode)) {
    app.selectedStorageNode = nodeIds[0];
  }
  if (!nodeIds.includes(app.selectedGossipObserver)) {
    app.selectedGossipObserver = nodeIds[0];
  }
  if (!nodeIds.includes(app.merklePair[0])) app.merklePair[0] = nodeIds[0];
  if (!nodeIds.includes(app.merklePair[1])) app.merklePair[1] = nodeIds[Math.min(1, nodeIds.length - 1)];

  // Sync partition draft with current state
  nodeIds.forEach((nid) => {
    if (!app.partitionDraft[nid] || !app.state.partition_active) {
      app.partitionDraft[nid] = app.state.nodes[nid].partition_group || "A";
    }
  });

  renderHeader();
  renderHashRingSVG();
  renderNodesGrid();
  renderQuorumControls();
  renderCoordinatorSelect();
  renderQuickKeys();
  renderConflictBox();
  renderLastOperation();
  renderKeysTable();
  renderEventLog();
  renderStorageView();
  renderFailuresView();
}

function renderHeader() {
  const cfg = app.state.config;
  const badge = document.getElementById("header-quorum-badge");
  badge.textContent = `N=${cfg.n} · W=${cfg.w} · R=${cfg.r} · ${
    cfg.strong_consistency ? "Strong Consistency" : "Eventual Consistency"
  }`;
  badge.className = `status-pill ${cfg.strong_consistency ? "status-strong" : "status-eventual"}`;
}

// --------------------------------------------------------------------------
// View 1: Consistent Hash Ring SVG
// --------------------------------------------------------------------------
function polarToCartesian(cx, cy, r, angleDeg) {
  const rad = ((angleDeg - 90) * Math.PI) / 180.0;
  return { x: cx + r * Math.cos(rad), y: cy + r * Math.sin(rad) };
}

function describeClockwiseArc(cx, cy, r, startDeg, endDeg) {
  let sweep = (endDeg - startDeg + 360) % 360;
  if (sweep === 0) sweep = 359.5;
  const start = polarToCartesian(cx, cy, r, startDeg);
  const end = polarToCartesian(cx, cy, r, (startDeg + sweep) % 360);
  const largeArc = sweep > 180 ? 1 : 0;
  return `M ${start.x.toFixed(1)} ${start.y.toFixed(1)} A ${r} ${r} 0 ${largeArc} 1 ${end.x.toFixed(1)} ${end.y.toFixed(1)}`;
}

function renderHashRingSVG() {
  const svg = document.getElementById("hash-ring-svg");
  const ring = app.state.ring;
  const nodes = app.state.nodes;
  const op = app.state.last_operation;

  const cx = 230;
  const cy = 230;
  const radius = 158;

  const primaryReplicas = new Set(op?.preference_list || []);
  const hintHolders = new Set((op?.hints_written || []).map((h) => h.holder));
  const ackSet = new Set(op?.acks || op?.responded_nodes || []);

  let markup = "";

  // Base ring track & subtle compass ticks
  markup += `<circle cx="${cx}" cy="${cy}" r="${radius}" fill="none" stroke="#dbd5c7" stroke-width="10" />`;
  markup += `<circle cx="${cx}" cy="${cy}" r="${radius}" fill="none" stroke="#c4bba9" stroke-width="1.2" stroke-dasharray="4 5" />`;

  for (let deg = 0; deg < 360; deg += 45) {
    const inner = polarToCartesian(cx, cy, radius - 10, deg);
    const outer = polarToCartesian(cx, cy, radius + 10, deg);
    markup += `<line x1="${inner.x}" y1="${inner.y}" x2="${outer.x}" y2="${outer.y}" stroke="#e3ddd0" stroke-width="1" />`;
  }

  // If we have an active operation, draw clockwise replication arc from key to its primary vnodes
  if (op && typeof op.key_angle_deg === "number" && ring.virtual_nodes.length > 0) {
    const keyAngle = op.key_angle_deg;
    // Find first clockwise vnode for each primary replica
    const sortedVnodes = [...ring.virtual_nodes].sort((a, b) => a.angle_deg - b.angle_deg);
    const seenPrimaries = new Set();
    let farthestSweep = 0;

    // Walk clockwise from keyAngle
    const startIdx = sortedVnodes.findIndex((v) => v.angle_deg >= keyAngle);
    const ordered =
      startIdx >= 0
        ? [...sortedVnodes.slice(startIdx), ...sortedVnodes.slice(0, startIdx)]
        : sortedVnodes;

    for (const v of ordered) {
      if (primaryReplicas.has(v.node_id) && !seenPrimaries.has(v.node_id)) {
        seenPrimaries.add(v.node_id);
        const sweep = (v.angle_deg - keyAngle + 360) % 360;
        farthestSweep = Math.max(farthestSweep, sweep);
      }
      if (seenPrimaries.size === primaryReplicas.size) break;
    }

    if (farthestSweep > 0) {
      const arcPath = describeClockwiseArc(
        cx,
        cy,
        radius,
        keyAngle,
        (keyAngle + farthestSweep) % 360
      );
      markup += `<path d="${arcPath}" fill="none" stroke="#c2410c" stroke-opacity="0.32" stroke-width="11" stroke-linecap="round" />`;
    }
  }

  // Plot all virtual nodes
  ring.virtual_nodes.forEach((vnode) => {
    const nodeObj = nodes[vnode.node_id];
    const isUp = nodeObj?.is_up;
    const color = isUp ? getNodeColor(vnode.node_id) : "#9ca3af";
    const isPrimary = primaryReplicas.has(vnode.node_id);
    const isHint = hintHolders.has(vnode.node_id);
    const pt = polarToCartesian(cx, cy, radius, vnode.angle_deg);
    const labelPt = polarToCartesian(cx, cy, radius + 28, vnode.angle_deg);

    if (isPrimary) {
      const ringColor = isUp ? "#15803d" : "#b91c1c";
      markup += `<circle cx="${pt.x}" cy="${pt.y}" r="11" fill="none" stroke="${ringColor}" stroke-width="2" />`;
    } else if (isHint) {
      markup += `<circle cx="${pt.x}" cy="${pt.y}" r="11" fill="none" stroke="#b45309" stroke-width="2" stroke-dasharray="3 2" />`;
    }

    markup += `<circle cx="${pt.x}" cy="${pt.y}" r="6.5" fill="${color}" stroke="#ffffff" stroke-width="2">
      <title>${escapeHtml(vnode.label)} · pos ${vnode.position} (${isUp ? "UP" : "DOWN"})</title>
    </circle>`;

    markup += `<text x="${labelPt.x}" y="${labelPt.y}" text-anchor="middle" dominant-baseline="central"
      font-family="JetBrains Mono, monospace" font-size="10" font-weight="${isPrimary ? "700" : "500"}"
      fill="${isUp ? "#3f3d39" : "#b91c1c"}">${escapeHtml(vnode.label)}</text>`;
  });

  // Plot active key hash position on inner ring
  if (op && typeof op.key_angle_deg === "number") {
    const keyOuter = polarToCartesian(cx, cy, radius - 14, op.key_angle_deg);
    const keyInner = polarToCartesian(cx, cy, radius - 42, op.key_angle_deg);
    markup += `<line x1="${keyInner.x}" y1="${keyInner.y}" x2="${keyOuter.x}" y2="${keyOuter.y}" stroke="#c2410c" stroke-width="2" />`;
    markup += `<circle cx="${keyOuter.x}" cy="${keyOuter.y}" r="6" fill="#c2410c" stroke="#ffffff" stroke-width="2" />`;
    markup += `<text x="${keyInner.x}" y="${keyInner.y - 6}" text-anchor="middle"
      font-family="JetBrains Mono, monospace" font-size="10.5" font-weight="600" fill="#c2410c">${escapeHtml(op.key)}</text>`;
  }

  // Center readout
  const upCount = Object.values(nodes).filter((n) => n.is_up).length;
  const totalCount = Object.keys(nodes).length;
  const cfg = app.state.config;

  markup += `
    <circle cx="${cx}" cy="${cy}" r="66" fill="#ffffff" stroke="#e5dfd3" stroke-width="1.5" />
    <text x="${cx}" y="${cy - 18}" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="10.5" fill="#78716c">RING TOPOLOGY</text>
    <text x="${cx}" y="${cy + 3}" text-anchor="middle" font-family="Space Grotesk, sans-serif" font-size="20" font-weight="700" fill="#1a1918">${upCount} / ${totalCount} UP</text>
    <text x="${cx}" y="${cy + 22}" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="11" fill="#57534e">${ring.virtual_nodes.length} vnodes · N=${cfg.n}</text>
  `;

  if (app.state.partition_active) {
    markup += `<text x="${cx}" y="${cy + 39}" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="10" font-weight="600" fill="#b91c1c">PARTITIONED</text>`;
  }

  svg.innerHTML = markup;
}

function renderNodesGrid() {
  const container = document.getElementById("nodes-grid");
  const nodes = Object.values(app.state.nodes).sort((a, b) => a.node_id.localeCompare(b.node_id));

  container.innerHTML = nodes
    .map((node) => {
      const color = getNodeColor(node.node_id);
      const partTag = app.state.partition_active
        ? `<span class="mono-tag">Grp ${escapeHtml(node.partition_group)}</span>`
        : "";
      const hintTag =
        node.hints_count > 0
          ? `<div class="node-hint-flag">${node.hints_count} pending hint(s)</div>`
          : "";
      return `
        <div class="node-card ${node.is_up ? "" : "node-down"}">
          <div class="node-card-top">
            <span class="node-id-pill">
              <i class="node-swatch" style="background:${color}"></i>
              ${escapeHtml(node.node_id)}
            </span>
            <span class="node-state-dot ${node.is_up ? "state-up" : "state-down"}">
              ${node.is_up ? "UP" : "DOWN"}
            </span>
          </div>
          <div class="node-meta">
            <span>${node.storage.total_unique_keys} keys · ${node.storage.sstable_count} SST</span>
            ${partTag}
          </div>
          ${hintTag}
          <div class="node-card-actions">
            <button class="node-toggle-btn" data-toggle-node="${escapeHtml(node.node_id)}" type="button">
              ${node.is_up ? "Take DOWN" : "Bring UP"}
            </button>
          </div>
        </div>
      `;
    })
    .join("");
}

// --------------------------------------------------------------------------
// Quorum Controls, Coordinator Selector, Conflict Box & Operation Card
// --------------------------------------------------------------------------
function renderQuorumControls() {
  const cfg = app.state.config;
  document.getElementById("cfg-n").textContent = cfg.n;
  document.getElementById("cfg-w").textContent = cfg.w;
  document.getElementById("cfg-r").textContent = cfg.r;
  document.getElementById("cfg-sloppy").checked = cfg.sloppy_quorum;

  const bar = document.getElementById("quorum-formula-bar");
  const sum = cfg.w + cfg.r;
  const cmp = sum > cfg.n ? ">" : "≤";
  bar.className = `formula-bar ${cfg.strong_consistency ? "strong" : "eventual"}`;
  bar.textContent = `W (${cfg.w}) + R (${cfg.r}) = ${sum} ${cmp} N (${cfg.n})  →  ${cfg.consistency_label}${
    cfg.sloppy_quorum ? " · Sloppy Quorum ON" : " · Strict Quorum"
  }`;
}

function renderCoordinatorSelect() {
  const select = document.getElementById("select-coordinator");
  const current = select.value;
  const nodeIds = Object.keys(app.state.nodes).sort();

  select.innerHTML =
    `<option value="">Auto (Primary)</option>` +
    nodeIds
      .map((nid) => {
        const n = app.state.nodes[nid];
        const suffix = n.is_up
          ? app.state.partition_active
            ? ` (Grp ${n.partition_group})`
            : ""
          : " (DOWN)";
        return `<option value="${escapeHtml(nid)}">${escapeHtml(nid)}${suffix}</option>`;
      })
      .join("");
  if (nodeIds.includes(current)) select.value = current;
}

function renderQuickKeys() {
  const wrap = document.getElementById("quick-keys");
  const keys = app.state.keys.slice(0, 5);
  wrap.innerHTML = keys
    .map(
      (item) =>
        `<button type="button" class="quick-key-chip" data-quick-key="${escapeHtml(item.key)}">${escapeHtml(
          item.key
        )}</button>`
    )
    .join("");
}

function renderConflictBox() {
  const box = document.getElementById("conflict-box");
  const op = app.state.last_operation;

  if (op && op.op === "GET" && op.conflict && op.versions && op.versions.length > 1) {
    app.pendingConflict = {
      key: op.key,
      versions: op.versions,
      merged_clock: op.merged_clock,
    };
  } else if (op && (op.op === "PUT" || (op.op === "GET" && !op.conflict))) {
    if (app.pendingConflict && op.key === app.pendingConflict.key) {
      app.pendingConflict = null;
    }
  }

  if (!app.pendingConflict) {
    box.classList.add("hidden");
    return;
  }

  box.classList.remove("hidden");
  document.getElementById("conflict-key-badge").textContent = app.pendingConflict.key;

  const siblingsHtml = app.pendingConflict.versions
    .map(
      (v, i) => `
      <div class="sibling-row">
        <div><strong>Sibling ${i + 1}:</strong> "${escapeHtml(v.value)}"</div>
        <span class="mono-tag">${escapeHtml(v.clock_str)}</span>
      </div>
    `
    )
    .join("");
  document.getElementById("conflict-siblings").innerHTML = siblingsHtml;

  const input = document.getElementById("input-resolve-value");
  if (!input.value) {
    const mergedSuggestion = Array.from(
      new Set(
        app.pendingConflict.versions
          .flatMap((v) => String(v.value || "").split(","))
          .map((s) => s.trim())
          .filter(Boolean)
      )
    ).join(", ");
    input.value = mergedSuggestion;
  }
}

function renderLastOperation() {
  const card = document.getElementById("last-op-card");
  const op = app.state.last_operation;
  if (!op) {
    card.innerHTML = `<span class="muted-note">Execute a PUT or GET operation to trace coordinator routing, quorum acks, and vector clocks.</span>`;
    return;
  }

  const badgeClass = op.ok
    ? op.conflict
      ? "status-error"
      : "status-strong"
    : "status-error";
  const badgeText = !op.ok
    ? "QUORUM FAILED"
    : op.conflict
      ? "CONFLICT (SIBLINGS)"
      : "SUCCESS";

  let detailMetrics = "";
  if (op.op === "PUT") {
    const hintsDesc =
      op.hints_written && op.hints_written.length
        ? op.hints_written.map((h) => `${h.holder}→${h.intended_for}`).join(", ")
        : "None";
    detailMetrics = `
      <div class="op-metric"><span>Coordinator</span><strong>${escapeHtml(op.coordinator || "—")}</strong></div>
      <div class="op-metric"><span>Preference List (N)</span><strong>${escapeHtml((op.preference_list || []).join(", "))}</strong></div>
      <div class="op-metric"><span>Write Acks (W=${op.required_w ?? "—"})</span><strong>${escapeHtml((op.acks || []).join(", ") || "None")} (${op.ack_count ?? 0})</strong></div>
      <div class="op-metric"><span>Vector Clock</span><strong>${escapeHtml(op.version?.clock_str || "—")}</strong></div>
      <div class="op-metric"><span>Hinted Handoffs</span><strong>${escapeHtml(hintsDesc)}</strong></div>
    `;
  } else {
    const vals = (op.versions || [])
      .map((v) => `"${v.value}" ${v.clock_str}`)
      .join(" | ");
    const repaired = (op.repaired_nodes || []).length
      ? op.repaired_nodes.join(", ")
      : "None";
    detailMetrics = `
      <div class="op-metric"><span>Coordinator</span><strong>${escapeHtml(op.coordinator || "—")}</strong></div>
      <div class="op-metric"><span>Responded (R=${op.required_r ?? "—"})</span><strong>${escapeHtml((op.responded_nodes || []).join(", ") || "None")}</strong></div>
      <div class="op-metric"><span>Returned Value(s)</span><strong>${escapeHtml(vals || "<NOT FOUND>")}</strong></div>
      <div class="op-metric"><span>Read Repair</span><strong>${escapeHtml(repaired)}</strong></div>
    `;
  }

  card.innerHTML = `
    <div class="op-header">
      <strong class="mono">${escapeHtml(op.op)} "${escapeHtml(op.key)}"</strong>
      <span class="status-pill ${badgeClass}">${badgeText}</span>
    </div>
    ${op.error ? `<p style="color:var(--status-err); margin-bottom:8px;">${escapeHtml(op.error)}</p>` : ""}
    <div class="op-grid">${detailMetrics}</div>
  `;
}

function renderKeysTable() {
  const keys = app.state.keys;
  document.getElementById("keys-count-badge").textContent = `${keys.length} key${keys.length === 1 ? "" : "s"}`;
  const wrap = document.getElementById("keys-table-wrap");

  if (!keys.length) {
    wrap.innerHTML = `<p class="muted-note">No keys stored yet.</p>`;
    return;
  }

  const rows = keys
    .map((item) => {
      const replicaSummary = Object.entries(item.replicas)
        .map(([nid, vs]) => {
          const vText = vs.map((v) => `"${v.value}" ${v.clock_str}`).join(" / ");
          return `<div><strong class="mono">${escapeHtml(nid)}</strong>: ${escapeHtml(vText)}</div>`;
        })
        .join("");

      return `
        <tr class="clickable-row" data-inspect-key="${escapeHtml(item.key)}">
          <td class="mono"><strong>${escapeHtml(item.key)}</strong></td>
          <td class="mono">${escapeHtml(item.preference_list.join(", "))}</td>
          <td>${replicaSummary}</td>
        </tr>
      `;
    })
    .join("");

  wrap.innerHTML = `
    <table>
      <thead>
        <tr>
          <th>Key</th>
          <th>Primary Replicas (N)</th>
          <th>Stored Versions &amp; Vector Clocks</th>
        </tr>
      </thead>
      <tbody>${rows}</tbody>
    </table>
  `;
}

function renderEventLog() {
  const log = document.getElementById("event-log");
  const events = app.state.event_log || [];
  log.innerHTML = events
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
// View 2: LSM-Tree Storage Engine
// --------------------------------------------------------------------------
function renderStorageView() {
  const nodes = app.state.nodes;
  const nodeIds = Object.keys(nodes).sort();

  const tabStrip = document.getElementById("storage-node-tabs");
  tabStrip.innerHTML = nodeIds
    .map((nid) => {
      const st = nodes[nid].storage;
      const active = nid === app.selectedStorageNode ? "active" : "";
      return `
        <button class="node-tab-btn ${active}" data-storage-node="${escapeHtml(nid)}" type="button">
          <i class="node-swatch" style="background:${getNodeColor(nid)}"></i>
          <span>${escapeHtml(nid)}</span>
          <small style="opacity:0.75">Mem ${st.memtable_size}/${st.memtable_threshold} · SST ${st.sstable_count}</small>
        </button>
      `;
    })
    .join("");

  const node = nodes[app.selectedStorageNode];
  if (!node) return;
  const st = node.storage;

  // Stats strip
  document.getElementById("storage-stats-row").innerHTML = `
    <div class="stat-tile"><span>Total Writes</span><strong>${st.stats.writes}</strong></div>
    <div class="stat-tile"><span>SSTable Flushes</span><strong>${st.stats.flushes}</strong></div>
    <div class="stat-tile"><span>MemTable Hits</span><strong>${st.stats.memtable_hits}</strong></div>
    <div class="stat-tile"><span>Bloom Filter Skips</span><strong>${st.stats.bloom_skips}</strong></div>
    <div class="stat-tile"><span>SSTable Disk Reads</span><strong>${st.stats.sstable_disk_reads}</strong></div>
  `;

  // MemTable meter & entries
  const pct = Math.min(100, Math.round((st.memtable_size / st.memtable_threshold) * 100));
  document.getElementById("memtable-meter-text").textContent = `${st.memtable_size} / ${st.memtable_threshold} keys`;
  document.getElementById("memtable-meter-fill").style.width = `${pct}%`;

  const memKeys = Object.keys(st.memtable);
  document.getElementById("memtable-entries").innerHTML = memKeys.length
    ? memKeys
        .map((k) => {
          const vs = st.memtable[k].map((v) => `"${v.value}" ${v.clock_str}`).join(" | ");
          return `<div class="kv-entry-item"><strong class="mono">${escapeHtml(k)}</strong><span>${escapeHtml(vs)}</span></div>`;
        })
        .join("")
    : `<p class="muted-note">MemTable is empty (keys flushed to SSTables).</p>`;

  // WAL entries
  document.getElementById("wal-count-tag").textContent = `${st.wal_count} record${st.wal_count === 1 ? "" : "s"}`;
  document.getElementById("wal-entries").innerHTML = st.wal_records.length
    ? st.wal_records
        .slice()
        .reverse()
        .map(
          (rec) =>
            `<div class="wal-line">#${rec.seq} PUT ${escapeHtml(rec.key)} = "${escapeHtml(
              rec.version.value
            )}" ${escapeHtml(rec.version.clock_str)}</div>`
        )
        .join("")
    : `<p class="muted-note">Commit Log rotated clean after SSTable flush.</p>`;

  // Hints held on this node
  document.getElementById("node-hints-tag").textContent = `${node.hints_count} hint${node.hints_count === 1 ? "" : "s"}`;
  const hintItems = [];
  Object.entries(node.hints || {}).forEach(([target, list]) => {
    list.forEach((h) => {
      hintItems.push(
        `<div class="kv-entry-item"><span class="mono">for <strong>${escapeHtml(target)}</strong>: ${escapeHtml(
          h.key
        )}</span><span>"${escapeHtml(h.version.value)}" ${escapeHtml(h.version.clock_str)}</span></div>`
      );
    });
  });
  document.getElementById("node-hints-list").innerHTML = hintItems.length
    ? hintItems.join("")
    : `<p class="muted-note">No pending hints held on ${escapeHtml(node.node_id)}.</p>`;

  // SSTables & Bloom Filters
  document.getElementById("sstable-count-tag").textContent = `${st.sstable_count} file${st.sstable_count === 1 ? "" : "s"}`;
  const probeMap = {};
  if (app.bloomProbeResult && app.bloomProbeResult.node_id === node.node_id) {
    app.bloomProbeResult.probes.forEach((p) => {
      probeMap[p.table_id] = p;
    });
  }

  const sstContainer = document.getElementById("sstables-list");
  if (!st.sstables.length) {
    sstContainer.innerHTML = `<p class="muted-note">No SSTables flushed yet on ${escapeHtml(
      node.node_id
    )}. Write ${st.memtable_threshold} keys or click "Flush MemTable" above.</p>`;
  } else {
    sstContainer.innerHTML = st.sstables
      .map((tbl) => {
        const probe = probeMap[tbl.table_id];
        const probedSet = new Set(probe ? probe.positions : []);
        const bitsHtml = tbl.bloom_filter.bits
          .map((bit, idx) => {
            let cls = bit ? "bloom-bit bit-1" : "bloom-bit";
            if (probedSet.has(idx)) {
              cls = bit ? "bloom-bit bit-probe-hit" : "bloom-bit bit-probe-miss";
            }
            return `<span class="${cls}" title="Bit ${idx}: ${bit}"></span>`;
          })
          .join("");

        let probeBadge = `<span class="mono-tag">Bloom fill ${Math.round(
          tbl.bloom_filter.fill_ratio * 100
        )}%</span>`;
        if (probe) {
          probeBadge = probe.might_contain
            ? `<span class="status-pill status-strong">${
                probe.actually_contains ? "MAYBE PRESENT → HIT" : "FALSE POSITIVE"
              }</span>`
            : `<span class="status-pill status-error">DEFINITELY ABSENT → SKIPPED DISK</span>`;
        }

        const entriesHtml = Object.entries(tbl.entries)
          .map(([k, vs]) => {
            const vStr = vs.map((v) => `"${v.value}" ${v.clock_str}`).join(" | ");
            return `<div class="kv-entry-item"><strong class="mono">${escapeHtml(k)}</strong><span>${escapeHtml(
              vStr
            )}</span></div>`;
          })
          .join("");

        return `
          <div class="sstable-card">
            <div class="sstable-head">
              <strong class="mono">${escapeHtml(tbl.table_id)} (${tbl.key_count} keys)</strong>
              ${probeBadge}
            </div>
            <div class="muted-note">64-bit Bloom Filter (${tbl.bloom_filter.num_hashes} hash functions)</div>
            <div class="bloom-grid">${bitsHtml}</div>
            <div class="kv-entries-list">${entriesHtml}</div>
          </div>
        `;
      })
      .join("");
  }
}

// --------------------------------------------------------------------------
// View 3: Failures, Gossip & Merkle Tree Anti-Entropy
// --------------------------------------------------------------------------
function renderFailuresView() {
  const nodes = app.state.nodes;
  const nodeIds = Object.keys(nodes).sort();

  // Partition UI
  const partPill = document.getElementById("partition-status-pill");
  partPill.textContent = app.state.partition_active ? "Partition Active (A | B)" : "Fully Connected";
  partPill.className = `status-pill ${app.state.partition_active ? "status-error" : "status-strong"}`;

  document.getElementById("partition-nodes-list").innerHTML = nodeIds
    .map((nid) => {
      const grp = app.partitionDraft[nid] || "A";
      return `
        <button type="button" class="part-node-btn ${grp === "A" ? "group-a" : "group-b"}"
          data-part-node="${escapeHtml(nid)}">
          <strong>${escapeHtml(nid)}</strong>
          <span>Group ${grp}</span>
        </button>
      `;
    })
    .join("");

  // Gossip UI
  document.getElementById("gossip-tick-badge").textContent = `Tick #${app.state.gossip_tick}`;
  const obsSelect = document.getElementById("select-gossip-observer");
  obsSelect.innerHTML = nodeIds
    .map(
      (nid) =>
        `<option value="${escapeHtml(nid)}" ${
          nid === app.selectedGossipObserver ? "selected" : ""
        }>${escapeHtml(nid)}${nodes[nid].is_up ? "" : " (DOWN)"}</option>`
    )
    .join("");

  const gTable = app.state.gossip_tables[app.selectedGossipObserver] || {};
  const gRows = Object.values(gTable)
    .map(
      (entry) => `
      <tr>
        <td class="mono"><strong>${escapeHtml(entry.node_id)}</strong></td>
        <td class="mono">${entry.heartbeat}</td>
        <td class="mono">tick #${entry.last_updated_tick}</td>
        <td><span class="gossip-badge gossip-${escapeHtml(entry.status)}">${escapeHtml(
          entry.status
        )}</span></td>
      </tr>
    `
    )
    .join("");

  document.getElementById("gossip-table-wrap").innerHTML = `
    <table>
      <thead>
        <tr>
          <th>Member</th>
          <th>Heartbeat Counter</th>
          <th>Last Updated</th>
          <th>Perceived Status</th>
        </tr>
      </thead>
      <tbody>${gRows}</tbody>
    </table>
  `;

  // Merkle Node Selectors
  const selA = document.getElementById("select-merkle-a");
  const selB = document.getElementById("select-merkle-b");
  const opts = (selected) =>
    nodeIds
      .map(
        (nid) =>
          `<option value="${escapeHtml(nid)}" ${nid === selected ? "selected" : ""}>${escapeHtml(
            nid
          )}</option>`
      )
      .join("");
  selA.innerHTML = opts(app.merklePair[0]);
  selB.innerHTML = opts(app.merklePair[1]);

  if (app.lastMerkleComparison) {
    renderMerkleDiagram(app.lastMerkleComparison);
  }
}

function renderMerkleDiagram(comp) {
  const diff = comp.diff;
  const bar = document.getElementById("merkle-summary-bar");
  const syncBadge = diff.in_sync
    ? `<span class="status-pill status-strong">IN SYNC (Root Hashes Match)</span>`
    : `<span class="status-pill status-error">DIVERGED (${diff.mismatched_buckets.length} bucket(s) differ)</span>`;

  bar.innerHTML = `
    ${syncBadge}
    <span class="mono"><strong>${escapeHtml(comp.node_a)}</strong> root: ${escapeHtml(diff.root_hash_a)}</span>
    <span class="mono"><strong>${escapeHtml(comp.node_b)}</strong> root: ${escapeHtml(diff.root_hash_b)}</span>
    <span>Nodes compared: <strong>${diff.nodes_compared}</strong> · Subtrees skipped: <strong>${diff.skipped_subtrees.length}</strong></span>
    ${
      diff.mismatched_keys.length
        ? `<span class="mono">Mismatched keys: <strong>${escapeHtml(diff.mismatched_keys.join(", "))}</strong></span>`
        : ""
    }
  `;

  // Flatten binary tree (depth 3: root -> 2 -> 4 -> 8 leaves) for clean SVG layout
  const svg = document.getElementById("merkle-tree-svg");
  const comparedMap = {};
  diff.comparisons.forEach((c) => {
    comparedMap[c.node_id] = c;
  });

  const nodesA = [];
  const nodesB = [];
  function flatten(node, depth, index, out) {
    if (!node) return;
    out.push({ ...node, depth, index });
    flatten(node.left, depth + 1, index * 2, out);
    flatten(node.right, depth + 1, index * 2 + 1, out);
  }
  flatten(comp.tree_a.tree, 0, 0, nodesA);
  flatten(comp.tree_b.tree, 0, 0, nodesB);

  const bById = {};
  nodesB.forEach((n) => {
    bById[n.node_id] = n;
  });

  const width = 920;
  const levelY = [42, 114, 186, 260];

  function posFor(depth, index) {
    const count = 2 ** depth;
    const step = (width - 60) / count;
    return { x: 30 + step * (index + 0.5), y: levelY[depth] };
  }

  let markup = "";

  // Draw edges first
  nodesA.forEach((n) => {
    if (n.depth < 3) {
      const p = posFor(n.depth, n.index);
      const leftPos = posFor(n.depth + 1, n.index * 2);
      const rightPos = posFor(n.depth + 1, n.index * 2 + 1);
      const c = comparedMap[n.node_id];
      const stroke = c && !c.matched ? "#dc2626" : "#d6d0c4";
      const sw = c && !c.matched ? 2 : 1.3;
      markup += `<line x1="${p.x}" y1="${p.y + 18}" x2="${leftPos.x}" y2="${leftPos.y - 18}" stroke="${stroke}" stroke-width="${sw}" />`;
      markup += `<line x1="${p.x}" y1="${p.y + 18}" x2="${rightPos.x}" y2="${rightPos.y - 18}" stroke="${stroke}" stroke-width="${sw}" />`;
    }
  });

  // Draw tree nodes showing both Node A & Node B short hashes
  nodesA.forEach((n) => {
    const nb = bById[n.node_id];
    const p = posFor(n.depth, n.index);
    const c = comparedMap[n.node_id];

    let fill = "#f3f0e8";
    let stroke = "#d6d0c4";
    let textColor = "#78716c";
    if (c) {
      if (c.matched) {
        fill = "#ecfdf3";
        stroke = "#16a34a";
        textColor = "#15803d";
      } else {
        fill = "#fef2f2";
        stroke = "#dc2626";
        textColor = "#b91c1c";
      }
    }

    const boxW = n.depth === 3 ? 96 : 126;
    const boxH = 38;
    const labelTitle = n.is_leaf ? `Bucket ${n.bucket_range[0]}` : `${n.node_id} [B${n.bucket_range[0]}–${n.bucket_range[1]}]`;
    const hashLine =
      n.hash === nb?.hash
        ? `${n.hash.slice(0, 8)} ✓`
        : `${n.hash.slice(0, 5)} ≠ ${nb?.hash.slice(0, 5)}`;

    markup += `
      <g transform="translate(${p.x - boxW / 2}, ${p.y - boxH / 2})">
        <rect width="${boxW}" height="${boxH}" rx="7" fill="${fill}" stroke="${stroke}" stroke-width="1.6" />
        <text x="${boxW / 2}" y="14" text-anchor="middle" font-family="Space Grotesk, sans-serif" font-size="10.5" font-weight="600" fill="${textColor}">${escapeHtml(labelTitle)}</text>
        <text x="${boxW / 2}" y="29" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="9.5" fill="${textColor}">${escapeHtml(hashLine)}</text>
      </g>
    `;

    if (n.is_leaf) {
      const mergedKeyCount = new Set([...(n.keys || []), ...(nb?.keys || [])]).size;
      markup += `<text x="${p.x}" y="${p.y + 32}" text-anchor="middle" font-family="JetBrains Mono, monospace" font-size="9.5" fill="#78716c">${mergedKeyCount} key(s)</text>`;
    }
  });

  svg.innerHTML = markup;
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
  if (viewName === "failures" && !app.lastMerkleComparison) {
    runMerkleCompare();
  }
}

async function runMerkleCompare() {
  try {
    const data = await apiPost("/api/merkle/compare", {
      node_a: app.merklePair[0],
      node_b: app.merklePair[1],
    });
    app.lastMerkleComparison = data.result;
    renderMerkleDiagram(data.result);
  } catch (err) {
    showToast(err.message);
  }
}

function showScenarioBanner(title, text) {
  document.getElementById("scenario-banner-title").textContent = title;
  document.getElementById("scenario-banner-text").textContent = text;
  document.getElementById("scenario-banner").classList.remove("hidden");
}

function wireEvents() {
  // Tabs
  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  });

  // Dismiss banner
  document.getElementById("btn-close-banner").addEventListener("click", () => {
    document.getElementById("scenario-banner").classList.add("hidden");
  });

  // Reset cluster
  document.getElementById("btn-reset-cluster").addEventListener("click", async () => {
    const data = await apiPost("/api/reset");
    app.state = data.state;
    app.pendingConflict = null;
    app.lastMerkleComparison = null;
    app.bloomProbeResult = null;
    document.getElementById("scenario-banner").classList.add("hidden");
    document.querySelectorAll(".scenario-btn").forEach((b) => b.classList.remove("active"));
    renderAll();
    showToast("Cluster reset to fresh 6-node state");
  });

  // Guided Scenarios
  document.querySelectorAll(".scenario-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const name = btn.dataset.scenario;
      document.querySelectorAll(".scenario-btn").forEach((b) => b.classList.toggle("active", b === btn));
      try {
        const data = await apiPost("/api/scenario", { name });
        app.state = data.state;
        app.pendingConflict = null;
        app.bloomProbeResult = null;
        document.getElementById("input-resolve-value").value = "";
        showScenarioBanner(data.title, data.explanation);

        if (data.focus_key) {
          document.getElementById("input-key").value = data.focus_key;
        }
        if (data.focus_node) {
          app.selectedStorageNode = data.focus_node;
        }
        if (name === "merkle_anti_entropy" && data.compare_pair) {
          app.merklePair = data.compare_pair;
          app.lastMerkleComparison = data.merkle_preview;
          switchView("failures");
        } else if (name === "lsm_storage_path") {
          switchView("storage");
        } else if (name === "gossip_failure") {
          app.selectedGossipObserver = "S0";
          switchView("failures");
        } else {
          switchView("ring");
        }
        renderAll();
        if (app.lastMerkleComparison && app.activeView === "failures") {
          renderMerkleDiagram(app.lastMerkleComparison);
        }
      } catch (err) {
        showToast(err.message);
      }
    });
  });

  // Quorum N/W/R Steppers
  document.querySelectorAll(".step-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const key = btn.dataset.cfg;
      const delta = Number(btn.dataset.delta);
      const nextVal = app.state.config[key] + delta;
      try {
        const data = await apiPost("/api/config", { [key]: nextVal });
        app.state = data.state;
        renderAll();
      } catch (err) {
        showToast(err.message);
      }
    });
  });

  // Sloppy Quorum toggle
  document.getElementById("cfg-sloppy").addEventListener("change", async (e) => {
    const data = await apiPost("/api/config", { sloppy_quorum: e.target.checked });
    app.state = data.state;
    renderAll();
  });

  // PUT form
  document.getElementById("kv-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const key = document.getElementById("input-key").value.trim();
    const value = document.getElementById("input-value").value;
    const coordinator_id = document.getElementById("select-coordinator").value || null;
    try {
      const data = await apiPost("/api/put", { key, value, coordinator_id });
      app.state = data.state;
      renderAll();
      showToast(data.result.ok ? `PUT "${key}" succeeded` : data.result.error);
    } catch (err) {
      showToast(err.message);
    }
  });

  // GET button
  document.getElementById("btn-get").addEventListener("click", async () => {
    const key = document.getElementById("input-key").value.trim();
    const coordinator_id = document.getElementById("select-coordinator").value || null;
    if (!key) return;
    try {
      const data = await apiPost("/api/get", { key, coordinator_id });
      app.state = data.state;
      document.getElementById("input-resolve-value").value = "";
      renderAll();
      if (data.result.conflict) {
        showToast(`Vector Clock conflict detected on "${key}"!`);
      }
    } catch (err) {
      showToast(err.message);
    }
  });

  // Conflict Resolve
  document.getElementById("btn-resolve-conflict").addEventListener("click", async () => {
    if (!app.pendingConflict) return;
    const value = document.getElementById("input-resolve-value").value.trim();
    const coordinator_id = document.getElementById("select-coordinator").value || null;
    try {
      const data = await apiPost("/api/resolve", {
        key: app.pendingConflict.key,
        value,
        merged_clock: app.pendingConflict.merged_clock,
        coordinator_id,
      });
      app.state = data.state;
      app.pendingConflict = null;
      document.getElementById("input-resolve-value").value = "";
      renderAll();
      showToast("Conflict reconciled with merged Vector Clock!");
    } catch (err) {
      showToast(err.message);
    }
  });

  // Add node
  document.getElementById("btn-add-node").addEventListener("click", async () => {
    try {
      const data = await apiPost("/api/node/add", {});
      app.state = data.state;
      renderAll();
      showToast(`Added ${data.result.node_id} to hash ring`);
    } catch (err) {
      showToast(err.message);
    }
  });

  // Delegated clicks: Node toggle, quick keys, inspect key row, storage node tabs, partition toggle
  document.body.addEventListener("click", async (e) => {
    const toggleBtn = e.target.closest("[data-toggle-node]");
    if (toggleBtn) {
      const node_id = toggleBtn.dataset.toggleNode;
      try {
        const data = await apiPost("/api/node/toggle", { node_id });
        app.state = data.state;
        renderAll();
        const delivered = data.result.hints_delivered?.length || 0;
        showToast(
          data.result.is_up
            ? `${node_id} is UP${delivered ? ` (${delivered} hint(s) handed off!)` : ""}`
            : `${node_id} taken DOWN`
        );
      } catch (err) {
        showToast(err.message);
      }
      return;
    }

    const quickChip = e.target.closest("[data-quick-key]");
    if (quickChip) {
      const key = quickChip.dataset.quickKey;
      document.getElementById("input-key").value = key;
      document.getElementById("btn-get").click();
      return;
    }

    const keyRow = e.target.closest("[data-inspect-key]");
    if (keyRow) {
      const key = keyRow.dataset.inspectKey;
      document.getElementById("input-key").value = key;
      document.getElementById("btn-get").click();
      return;
    }

    const stTab = e.target.closest("[data-storage-node]");
    if (stTab) {
      app.selectedStorageNode = stTab.dataset.storageNode;
      app.bloomProbeResult = null;
      document.getElementById("bloom-probe-summary").textContent = "";
      renderStorageView();
      return;
    }

    const partBtn = e.target.closest("[data-part-node]");
    if (partBtn) {
      const nid = partBtn.dataset.partNode;
      app.partitionDraft[nid] = app.partitionDraft[nid] === "A" ? "B" : "A";
      renderFailuresView();
    }
  });

  // Storage Engine controls
  document.getElementById("btn-flush-node").addEventListener("click", async () => {
    const data = await apiPost("/api/node/flush", { node_id: app.selectedStorageNode });
    app.state = data.state;
    renderAll();
    showToast(
      data.result.flushed
        ? `Flushed ${app.selectedStorageNode} MemTable -> ${data.result.table.table_id}`
        : data.result.message
    );
  });

  document.getElementById("btn-compact-node").addEventListener("click", async () => {
    const data = await apiPost("/api/node/compact", { node_id: app.selectedStorageNode });
    app.state = data.state;
    renderAll();
    showToast(
      data.result.compacted
        ? `Compacted SSTables on ${app.selectedStorageNode}`
        : data.result.message
    );
  });

  document.getElementById("btn-bloom-probe").addEventListener("click", async () => {
    const key = document.getElementById("input-bloom-probe").value.trim();
    if (!key) return;
    const data = await apiPost("/api/bloom/probe", {
      node_id: app.selectedStorageNode,
      key,
    });
    app.bloomProbeResult = data;
    const skipped = data.probes.filter((p) => !p.might_contain).length;
    document.getElementById("bloom-probe-summary").textContent =
      `Probed "${key}" across ${data.probes.length} SSTable(s): ${skipped} disk read(s) skipped by Bloom Filter.`;
    renderStorageView();
  });

  // Partition apply / heal
  document.getElementById("btn-apply-partition").addEventListener("click", async () => {
    const group_a = Object.keys(app.partitionDraft).filter((k) => app.partitionDraft[k] === "A");
    const group_b = Object.keys(app.partitionDraft).filter((k) => app.partitionDraft[k] === "B");
    if (!group_a.length || !group_b.length) {
      showToast("Assign at least one node to Group A and one to Group B");
      return;
    }
    const data = await apiPost("/api/partition", { group_a, group_b });
    app.state = data.state;
    renderAll();
    showToast("Network partition applied");
  });

  document.getElementById("btn-heal-partition").addEventListener("click", async () => {
    const data = await apiPost("/api/partition", { heal: true });
    app.state = data.state;
    renderAll();
    showToast("Network partition healed");
  });

  // Gossip controls
  document.getElementById("select-gossip-observer").addEventListener("change", (e) => {
    app.selectedGossipObserver = e.target.value;
    renderFailuresView();
  });

  document.getElementById("btn-gossip-1").addEventListener("click", async () => {
    const data = await apiPost("/api/gossip/step", { rounds: 1 });
    app.state = data.state;
    renderAll();
  });

  document.getElementById("btn-gossip-3").addEventListener("click", async () => {
    const data = await apiPost("/api/gossip/step", { rounds: 3 });
    app.state = data.state;
    renderAll();
  });

  // Merkle Tree controls
  document.getElementById("select-merkle-a").addEventListener("change", (e) => {
    app.merklePair[0] = e.target.value;
    runMerkleCompare();
  });
  document.getElementById("select-merkle-b").addEventListener("change", (e) => {
    app.merklePair[1] = e.target.value;
    runMerkleCompare();
  });
  document.getElementById("btn-merkle-compare").addEventListener("click", runMerkleCompare);

  document.getElementById("btn-merkle-sync").addEventListener("click", async () => {
    try {
      const data = await apiPost("/api/merkle/sync", {
        node_a: app.merklePair[0],
        node_b: app.merklePair[1],
      });
      app.state = data.state;
      app.lastMerkleComparison = data.result.after;
      renderAll();
      renderMerkleDiagram(data.result.after);
      showToast(
        `Anti-entropy synced ${data.result.synced_keys.length} key(s) between ${app.merklePair[0]} and ${app.merklePair[1]}`
      );
    } catch (err) {
      showToast(err.message);
    }
  });
}

// --------------------------------------------------------------------------
// Bootstrap
// --------------------------------------------------------------------------
async function init() {
  wireEvents();
  try {
    app.state = await apiGet("/api/state");
    renderAll();
  } catch (err) {
    showToast(`Failed to connect to KV Explorer API: ${err.message}`);
  }
}

init();
