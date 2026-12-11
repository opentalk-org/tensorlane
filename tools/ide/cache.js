/* Fieldgraph Browser Run IDE — Dollar-Priced Cache Manager & What-If GC Simulator */
window.FG_CACHE = (() => {
  const esc = (s) => window.FG_EDITOR.esc(s);

  const fmtBytes = (b) => { const n = Number(b || 0); return n >= 1e9 ? (n / 1e9).toFixed(2) + " GB" : n >= 1e6 ? (n / 1e6).toFixed(2) + " MB" : n >= 1e3 ? (n / 1e3).toFixed(1) + " KB" : n + " B"; };
  const fmtUsd = (v, hideZero = false) => { const n = Number(v || 0); return n < 0.0001 ? (hideZero ? "—" : "$0.00") : n < 0.01 ? "$" + n.toFixed(4) : n < 10 ? "$" + n.toFixed(3) : "$" + n.toFixed(2); };
  const fmtDur = (cpuS, gpuS) => {
    const f = (s) => (s >= 3600 ? (s / 3600).toFixed(1) + "h" : s >= 60 ? (s / 60).toFixed(1) + "m" : s >= 1 ? s.toFixed(1) + "s" : Math.round(s * 1000) + "ms");
    return gpuS > 0.0005 ? f(gpuS) + " GPU" : cpuS > 0.0005 ? f(cpuS) + " CPU" : "";
  };
  const fmtDays = (d) => { const n = Number(d || 0); return n >= 36500 ? ">100 yr" : n >= 365 ? (n / 365).toFixed(1) + " yr" : n >= 30 ? (n / 30).toFixed(1) + " mo" : n >= 1 ? n.toFixed(1) + " d" : (n * 24).toFixed(1) + " hr"; };

  const ui = { filter: "all", search: "", sortBy: "bytes", sortAsc: false, mode: "overdue", storageRate: 0.015, cpuRate: 0.20, gpuRate: 1.20, maxGb: "", maxUsd: "", retDays: "", showRates: false, expanded: {}, sim: null, dropPreview: null, busy: false };

  function statusText(st) {
    if (!st || st === "keep") return '<span class="cm-muted">—</span>';
    const map = { pinned: "Pinned", tagged: "Tagged", active: "Active", overdue: "Overdue" };
    return `<span class="cm-st cm-st-${esc(st)}">${map[st] || esc(st)}</span>`;
  }

  function breakevenBar(days) {
    const pct = Math.min(100, Math.max(4, Math.log10(Math.max(days, 0.1) + 1) * 24));
    const cls = days < 2 ? "cm-bar-red" : (days < 30 ? "cm-bar-amber" : "cm-bar-green");
    return `<div class="cm-bar-wrap" title="Break-even: ${esc(fmtDays(days))}"><div class="cm-bar ${cls}" style="width:${pct.toFixed(0)}%"></div></div>`;
  }

  async function postJson(url, body) {
    const res = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
    return data;
  }

  function currentPricing() {
    return {
      storage_usd_per_gb_month: Number(ui.storageRate),
      cpu_usd_per_hr: Number(ui.cpuRate),
      gpu_usd_per_hr: Number(ui.gpuRate),
    };
  }

  function buildSimPayload() {
    const p = { mode: ui.mode, pricing: currentPricing() };
    if (ui.mode === "budget") {
      if (ui.maxGb !== "") p.max_gb = Number(ui.maxGb);
      if (ui.maxUsd !== "") p.max_usd_mo = Number(ui.maxUsd);
      if (ui.retDays !== "") p.retention_days = Number(ui.retDays);
    }
    return p;
  }

  function rollupRows(items, summary) {
    const buckets = new Map();
    for (const it of items) {
      const grpKey = it.kind === "group"
        ? String(it.label || "").split(".").pop()
        : (it.label.includes(".") ? it.label.split(".").slice(0, -1).pop() : it.label);
      if (!buckets.has(grpKey)) buckets.set(grpKey, []);
      buckets.get(grpKey).push(it);
    }
    const rows = [];
    for (const [grpKey, list] of buckets.entries()) {
      if (list.length === 1) {
        rows.push({ isGroup: false, item: list[0], id: list[0].key, label: list[0].label, bytes: list[0].bytes, storage_usd_mo: list[0].storage_usd_mo, recompute_usd: list[0].recompute_usd, breakeven_days: list[0].breakeven_days, idle_days: list[0].idle_days, keep_ratio: list[0].keep_ratio, status: list[0].status });
        continue;
      }
      const edges = list.filter((x) => x.kind === "edge");
      const groups = list.filter((x) => x.kind === "group");
      const bytes = list.reduce((a, x) => a + x.bytes, 0);
      const storage_usd_mo = list.reduce((a, x) => a + x.storage_usd_mo, 0);
      const recompute_usd = edges.reduce((a, x) => a + x.recompute_usd, 0);
      const cpu_s = edges.reduce((a, x) => a + (x.cpu_s || 0), 0);
      const gpu_s = edges.reduce((a, x) => a + (x.gpu_s || 0), 0);
      const idle_days = Math.max(...list.map((x) => x.idle_days || 0));
      const breakeven_days = edges.length ? Math.min(...edges.map((x) => x.breakeven_days || 0)) : 0;
      const keep_ratio = edges.length ? Math.min(...edges.map((x) => x.keep_ratio || 0)) : 0;
      const allPinned = list.every((x) => x.status === "pinned");
      const anyOverdue = edges.some((x) => x.status === "overdue");
      const anyPinned = list.some((x) => x.protected);
      const status = allPinned ? "pinned" : anyOverdue ? "overdue" : anyPinned ? "pinned" : "keep";
      const children = [...edges.sort((a, b) => b.bytes - a.bytes), ...groups.sort((a, b) => b.bytes - a.bytes)];
      rows.push({
        isGroup: true, id: `tbl:${grpKey}`, label: grpKey, children, edges, groups,
        bytes, storage_usd_mo, recompute_usd, cpu_s, gpu_s, breakeven_days, idle_days, keep_ratio, status,
        allPinned, overdue: anyOverdue,
      });
    }
    rows.sort((a, b) => {
      const av = a[ui.sortBy] ?? 0, bv = b[ui.sortBy] ?? 0;
      const d = typeof av === "string" ? av.localeCompare(String(bv)) : (Number(av) - Number(bv));
      return ui.sortAsc ? d : -d;
    });
    return rows;
  }

  function renderLeafCells(it, child) {
    const isPin = it.status === "pinned", isGrp = it.kind === "group", isOrphan = isGrp && it.overdue;
    const dur = fmtDur(it.cpu_s || 0, it.gpu_s || 0);
    const recompCell = isOrphan
      ? '<span class="cm-muted">Uncommitted</span>'
      : (isGrp ? `<span class="cm-muted">${esc(it.table_role || "Source")}</span>` : `<div>${fmtUsd(it.recompute_usd)}</div>${dur ? `<div class="cm-sub">${esc(dur)}</div>` : ""}`);
    const beCell = isGrp ? '<span class="cm-muted">—</span>' : `<div>${fmtDays(it.breakeven_days)}</div>${breakevenBar(it.breakeven_days)}`;
    const krCell = isGrp ? '<span class="cm-muted">—</span>' : `${Number(it.keep_ratio).toFixed(2)}×`;
    return `<tr class="${child ? "cm-child-row " : ""}${it.overdue && !it.protected ? "cm-row-overdue" : ""}">
      <td><div class="cm-lbl">${child ? '<span class="cm-tree">└</span> ' : ""}${esc(it.label)}</div>
          <div class="cm-sub">${esc(isOrphan ? "uncommitted" : it.kind)} · <code>${esc(it.hash.slice(0, 12))}</code>${it.op_name ? " · " + esc(it.op_name) : ""}${it.runs.length ? " · " + it.runs.length + " run(s)" : ""}</div></td>
      <td class="num">${fmtBytes(it.bytes)}</td>
      <td class="num">${fmtUsd(it.storage_usd_mo, true)}${it.storage_usd_mo >= 0.0001 ? "/mo" : ""}</td>
      <td class="num">${recompCell}</td>
      <td>${beCell}</td>
      <td class="num">${fmtDays(it.idle_days)}</td>
      <td class="num">${krCell}</td>
      <td>${statusText(it.status)}</td>
      <td><div class="cm-acts">
        <button class="ghost cm-act" data-act="${isPin ? "unpin" : "pin"}" data-kind="${esc(it.kind)}" data-key="${esc(it.key)}" data-label="${esc(it.label)}">${isPin ? "Unpin" : "Pin"}</button>
        ${it.kind === "edge" || isOrphan ? `<button class="ghost cm-act" data-act="drop" data-key="${esc(it.key)}">Drop</button>` : ""}
      </div></td>
    </tr>`;
  }

  function renderCacheView(container, summary, onRefresh) {
    if (!summary) {
      container.innerHTML = '<div class="empty">Loading cache economics...</div>';
      return;
    }
    const filtered = (summary.items || []).filter((it) => {
      if (ui.filter === "blobs") return false;
      if (ui.filter === "overdue" && !it.overdue) return false;
      if (ui.filter === "protected" && !it.protected) return false;
      if (ui.filter === "reclaimable" && (it.protected || (it.kind !== "edge" && !it.overdue))) return false;
      if (ui.filter === "edges" && it.kind !== "edge") return false;
      if (ui.filter === "groups" && it.kind !== "group") return false;
      if (ui.search) {
        const q = ui.search.toLowerCase();
        if (!`${it.label || ""} ${it.op_name || ""} ${it.key || ""}`.toLowerCase().includes(q)) return false;
      }
      return true;
    });
    const rows = rollupRows(filtered, summary);

    const tot = Math.max(1, summary.total_bytes || 0);
    const pctG = ((summary.groups_bytes || 0) / tot) * 100;
    const pctB = ((summary.blobs_bytes || 0) / tot) * 100;
    const pctE = ((summary.edges_bytes || 0) / tot) * 100;

    const tierBtn = (lbl, val) =>
      `<button class="btn cm-tier${Math.abs(ui.storageRate - val) < 1e-4 ? " active" : ""}" data-rate="${val}">${lbl}</button>`;
    const filtBtn = (k, lbl) =>
      `<button class="btn cm-filt${ui.filter === k ? " active" : ""}" data-filt="${k}">${lbl}</button>`;

    const simHtml = ui.sim
      ? `<div class="cm-sim-banner">
          <span><strong>What-If GC:</strong> Evicting <b>${ui.sim.evicted_count}</b> edge(s) frees <b>${fmtBytes(ui.sim.freed_bytes)}</b> (${fmtUsd(ui.sim.freed_usd_mo)}/mo) · <b>${ui.sim.cold_runs.length}</b> run(s) go cold · <b>${ui.sim.warm_runs.length}</b> stay warm</span>
          <button class="btn cm-danger" id="cmRunGc"${ui.sim.evicted_count === 0 || ui.busy ? " disabled" : ""}>Execute GC</button>
        </div>`
      : "";

    const dropHtml = ui.dropPreview
      ? `<div class="cm-sim-banner cm-drop-banner">
          <span><strong>Drop Dry-Run (${esc(ui.dropPreview.target)}):</strong> Frees <b>${fmtBytes(ui.dropPreview.bytes_freed)}</b> · ${ui.dropPreview.edges_dropped.length} edge(s) · ${ui.dropPreview.protected_skipped.length} protected skipped</span>
          <span style="display:flex;gap:6px">
            <button class="btn cm-danger" id="cmConfirmDrop"${ui.dropPreview.edges_dropped.length === 0 ? " disabled" : ""}>Confirm Drop</button>
            <button class="btn" id="cmCancelDrop">Cancel</button>
          </span>
        </div>`
      : "";

    const rowsHtml = rows.map((r) => {
      if (!r.isGroup) return renderLeafCells(r.item, false);
      const open = !!ui.expanded[r.id];
      const parts = [];
      if (r.groups.length) parts.push(`${r.groups.length} shard${r.groups.length > 1 ? "s" : ""}`);
      if (r.edges.length) parts.push(`${r.edges.length} derived`);
      const dur = fmtDur(r.cpu_s, r.gpu_s);
      const hasEdges = r.edges.length > 0;
      const grpRole = r.groups.find((g) => g.table_role)?.table_role || "Source";
      const recompCell = !hasEdges
        ? `<span class="cm-muted">${esc(grpRole)}</span>`
        : `<div>${fmtUsd(r.recompute_usd)}</div>${dur ? `<div class="cm-sub">${esc(dur)}</div>` : ""}`;
      const beCell = !hasEdges ? '<span class="cm-muted">—</span>' : `<div>${fmtDays(r.breakeven_days)}</div>${breakevenBar(r.breakeven_days)}`;
      const krCell = !hasEdges ? '<span class="cm-muted">—</span>' : `${Number(r.keep_ratio).toFixed(2)}×`;
      let html = `<tr class="cm-grp-row${r.overdue ? " cm-row-overdue" : ""}" data-toggle="${esc(r.id)}">
        <td><div class="cm-lbl"><span class="cm-chev">${open ? "▾" : "▸"}</span>${esc(r.label)}</div>
            <div class="cm-sub">${esc(parts.join(" · "))}</div></td>
        <td class="num">${fmtBytes(r.bytes)}</td>
        <td class="num">${fmtUsd(r.storage_usd_mo, true)}${r.storage_usd_mo >= 0.0001 ? "/mo" : ""}</td>
        <td class="num">${recompCell}</td>
        <td>${beCell}</td>
        <td class="num">${fmtDays(r.idle_days)}</td>
        <td class="num">${krCell}</td>
        <td>${statusText(r.status)}</td>
        <td><div class="cm-acts">
          <button class="ghost cm-grp-act" data-gact="${r.allPinned ? "unpin" : "pin"}" data-gid="${esc(r.id)}">${r.allPinned ? "Unpin" : "Pin"}</button>
          ${hasEdges ? `<button class="ghost cm-grp-act" data-gact="drop" data-gid="${esc(r.id)}">Drop</button>` : ""}
        </div></td>
      </tr>`;
      if (open) html += r.children.map((ch) => renderLeafCells(ch, true)).join("");
      return html;
    }).join("") || '<tr><td colspan="9" class="empty">No matching cache items</td></tr>';

    const sortArrow = (k) => (ui.sortBy === k ? (ui.sortAsc ? " ↑" : " ↓") : "");
    container.innerHTML = `<div class="cm-wrap">
      <div class="cm-strip">
        <div class="cm-stat"><div class="cm-stat-l">Total Storage</div><div class="cm-stat-v">${fmtBytes(summary.total_bytes)}</div><div class="cm-stat-s">${fmtUsd(summary.total_storage_usd_mo)}/mo</div></div>
        <div class="cm-stat"><div class="cm-stat-l">Compute Saved</div><div class="cm-stat-v">${fmtUsd(summary.compute_saved_usd)}</div><div class="cm-stat-s">Protected ${fmtUsd(summary.protected_recompute_usd)}</div></div>
        <div class="cm-stat"><div class="cm-stat-l">Protected</div><div class="cm-stat-v">${fmtBytes(summary.protected_bytes)}</div><div class="cm-stat-s">${summary.pinned_count} pin(s) · ${fmtBytes(summary.reclaimable_bytes)} reclaimable</div></div>
        <div class="cm-stat${summary.overdue_bytes > 0 ? " cm-stat-warn" : ""}"><div class="cm-stat-l">Overdue</div><div class="cm-stat-v">${fmtBytes(summary.overdue_bytes)}</div><div class="cm-stat-s">${fmtUsd(summary.overdue_usd_mo)}/mo</div></div>
      </div>

      <div class="cm-mix">
        <div class="cm-mix-bar">
          <div class="cm-mix-g" style="width:${pctG.toFixed(1)}%"></div>
          ${summary.blobs_bytes > 0 ? `<div class="cm-mix-b" style="width:${pctB.toFixed(1)}%"></div>` : ""}
          <div class="cm-mix-e" style="width:${pctE.toFixed(1)}%"></div>
        </div>
        <div class="cm-mix-leg">
          <span><i class="cm-dot cm-mix-g"></i>Table rows &amp; views ${fmtBytes(summary.groups_bytes)} (${pctG.toFixed(0)}%)</span>
          <span><i class="cm-dot cm-mix-e"></i>Derived ${fmtBytes(summary.edges_bytes)} (${pctE.toFixed(0)}%)</span>
          ${summary.blobs_bytes > 0 ? `<span><i class="cm-dot cm-mix-b"></i>Shared blobs ${fmtBytes(summary.blobs_bytes)} (${pctB.toFixed(0)}%)</span>` : ""}
        </div>
      </div>

      <div class="cm-sim-bar">
        <div class="cm-sim-row">
          <div class="seg">${tierBtn("R2", 0.015)}${tierBtn("S3", 0.023)}${tierBtn("NVMe", 0.10)}</div>
          <div class="seg">
            <button class="cm-mode${ui.mode === "overdue" ? " active" : ""}" data-mode="overdue">Overdue</button>
            <button class="cm-mode${ui.mode === "budget" && !ui.retDays ? " active" : ""}" data-mode="budget">Budget</button>
            <button class="cm-preset${ui.mode === "budget" && ui.retDays === "7" ? " active" : ""}" data-days="7">&gt;7d</button>
            <button class="cm-preset${ui.mode === "budget" && ui.retDays === "30" ? " active" : ""}" data-days="30">&gt;30d</button>
          </div>
          <button class="ghost${ui.showRates ? " active" : ""}" id="cmRatesBtn">Rates</button>
        </div>
        ${ui.showRates || (ui.mode === "budget" && !["7", "30"].includes(ui.retDays)) ? `<div class="cm-sim-row">
          <label class="cm-in">CPU $/hr <input id="cmCpu" type="number" step="0.05" value="${ui.cpuRate}"></label>
          <label class="cm-in">GPU $/hr <input id="cmGpu" type="number" step="0.10" value="${ui.gpuRate}"></label>
          ${ui.mode === "budget" ? `<label class="cm-in">Max GB <input id="cmMaxGb" type="number" step="0.1" placeholder="50" value="${esc(ui.maxGb)}"></label>
            <label class="cm-in">Max $/mo <input id="cmMaxUsd" type="number" step="0.1" placeholder="5" value="${esc(ui.maxUsd)}"></label>
            <label class="cm-in">Days <input id="cmRetD" type="number" step="1" placeholder="30" value="${esc(ui.retDays)}"></label>` : ""}
          <button class="primary" id="cmApplyRates">Apply</button>
        </div>` : ""}
      </div>
      ${simHtml}${dropHtml}

      <div class="cm-toolbar">
        <div class="cm-filts">${filtBtn("all", "All")}${filtBtn("edges", "Derived")}${filtBtn("groups", "Sources")}${filtBtn("overdue", "Overdue")}${filtBtn("protected", "Protected")}${filtBtn("reclaimable", "Reclaimable")}</div>
        <input class="search" id="cmSearch" placeholder="Filter…" value="${esc(ui.search)}" style="max-width:220px;margin-bottom:4px">
      </div>

      <div class="cm-tbl-wrap"><table class="data-tbl cm-tbl"><thead><tr>
        <th data-sort="label">Table / Op${sortArrow("label")}</th>
        <th class="num" data-sort="bytes">Size${sortArrow("bytes")}</th>
        <th class="num" data-sort="storage_usd_mo">Storage${sortArrow("storage_usd_mo")}</th>
        <th class="num" data-sort="recompute_usd">Compute / $${sortArrow("recompute_usd")}</th>
        <th data-sort="breakeven_days">Break-Even${sortArrow("breakeven_days")}</th>
        <th class="num" data-sort="idle_days">Idle${sortArrow("idle_days")}</th>
        <th class="num" data-sort="keep_ratio">Keep${sortArrow("keep_ratio")}</th>
        <th data-sort="status">Status${sortArrow("status")}</th>
        <th>Actions</th>
      </tr></thead><tbody>${rowsHtml}</tbody></table></div>
    </div>`;

    const runSim = async () => {
      ui.sim = await postJson("/api/cache/simulate", buildSimPayload());
      renderCacheView(container, summary, onRefresh);
    };

    container.querySelectorAll(".cm-tier").forEach((b) => b.addEventListener("click", async () => {
      ui.storageRate = Number(b.dataset.rate);
      await onRefresh(currentPricing());
      await runSim();
    }));
    container.querySelectorAll(".cm-mode").forEach((b) => b.addEventListener("click", () => {
      ui.mode = b.dataset.mode; ui.retDays = ""; runSim();
    }));
    container.querySelectorAll(".cm-preset").forEach((b) => b.addEventListener("click", () => {
      ui.mode = "budget"; ui.retDays = b.dataset.days; ui.maxGb = ""; ui.maxUsd = ""; runSim();
    }));
    const rBtn = container.querySelector("#cmRatesBtn");
    if (rBtn) rBtn.addEventListener("click", () => { ui.showRates = !ui.showRates; renderCacheView(container, summary, onRefresh); });
    const aBtn = container.querySelector("#cmApplyRates");
    if (aBtn) aBtn.addEventListener("click", async () => {
      const c = container.querySelector("#cmCpu"), g = container.querySelector("#cmGpu");
      if (c) ui.cpuRate = Number(c.value || 0.2);
      if (g) ui.gpuRate = Number(g.value || 1.2);
      const mg = container.querySelector("#cmMaxGb"), mu = container.querySelector("#cmMaxUsd"), rd = container.querySelector("#cmRetD");
      if (mg) ui.maxGb = mg.value;
      if (mu) ui.maxUsd = mu.value;
      if (rd) ui.retDays = rd.value;
      await onRefresh(currentPricing());
      await runSim();
    });
    container.querySelectorAll(".cm-filt").forEach((b) => b.addEventListener("click", () => {
      ui.filter = b.dataset.filt; renderCacheView(container, summary, onRefresh);
    }));
    container.querySelectorAll("th[data-sort]").forEach((th) => th.addEventListener("click", () => {
      const k = th.dataset.sort;
      if (ui.sortBy === k) ui.sortAsc = !ui.sortAsc; else { ui.sortBy = k; ui.sortAsc = k === "label"; }
      renderCacheView(container, summary, onRefresh);
    }));
    const sIn = container.querySelector("#cmSearch");
    if (sIn) sIn.addEventListener("input", () => { ui.search = sIn.value; renderCacheView(container, summary, onRefresh); });

    container.querySelectorAll(".cm-grp-row").forEach((tr) => tr.addEventListener("click", (e) => {
      if (e.target.closest("button")) return;
      ui.expanded[tr.dataset.toggle] = !ui.expanded[tr.dataset.toggle];
      renderCacheView(container, summary, onRefresh);
    }));
    const byGid = new Map(rows.filter((r) => r.isGroup).map((r) => [r.id, r]));
    container.querySelectorAll(".cm-grp-act").forEach((btn) => btn.addEventListener("click", async (e) => {
      e.stopPropagation();
      const grp = byGid.get(btn.dataset.gid);
      if (!grp) return;
      const act = btn.dataset.gact;
      if (act === "pin" || act === "unpin") {
        await Promise.all(grp.children.map((ch) => postJson(`/api/cache/${act}`, { kind: ch.kind, key: ch.key, label: ch.label })));
        await onRefresh(currentPricing());
      } else if (act === "drop" && grp.edges.length) {
        ui.dropPreview = await postJson("/api/cache/drop", { target: grp.edges[0].key, dry_run: true, force: false });
        renderCacheView(container, summary, onRefresh);
      }
    }));

    const gcBtn = container.querySelector("#cmRunGc");
    if (gcBtn) gcBtn.addEventListener("click", async () => {
      if (!confirm(`Execute GC and evict ${ui.sim.evicted_count} unprotected edge(s) (${fmtBytes(ui.sim.freed_bytes)})? Run history (fg.jobs) will be preserved.`)) return;
      ui.busy = true;
      try {
        await postJson("/api/cache/gc", buildSimPayload());
        ui.sim = null;
        await onRefresh(currentPricing());
      } finally { ui.busy = false; }
    });
    const cDrop = container.querySelector("#cmConfirmDrop");
    if (cDrop) cDrop.addEventListener("click", async () => {
      await postJson("/api/cache/drop", { target: ui.dropPreview.target, dry_run: false, force: false });
      ui.dropPreview = null;
      await onRefresh(currentPricing());
    });
    const xDrop = container.querySelector("#cmCancelDrop");
    if (xDrop) xDrop.addEventListener("click", () => { ui.dropPreview = null; renderCacheView(container, summary, onRefresh); });
    container.querySelectorAll(".cm-act").forEach((btn) => btn.addEventListener("click", async () => {
      const { act, key, kind, label } = btn.dataset;
      if (act === "pin" || act === "unpin") {
        await postJson(`/api/cache/${act}`, { kind, key, label });
        await onRefresh(currentPricing());
      } else if (act === "drop") {
        ui.dropPreview = await postJson("/api/cache/drop", { target: key, dry_run: true, force: false });
        renderCacheView(container, summary, onRefresh);
      }
    }));
  }

  return { renderCacheView, fmtBytes, fmtUsd, fmtDays, fmtDur, postJson };
})();
