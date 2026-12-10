/* Fleet & Workers View (compact, grouped workers, formatted bytes, zero clipping) */
window.FG_FLEET = (() => {
  const { esc } = window.FG_EDITOR;
  const ui = { expandedNodes: {}, expandedGroups: {}, workerFilter: "active", showEdges: false };

  function fmtMem(raw) {
    if (raw === null || raw === undefined || raw === "" || raw === "0") return "—";
    const n = Number(raw);
    if (!isFinite(n) || n <= 0) return String(raw);
    return window.FG_CACHE?.fmtBytes ? window.FG_CACHE.fmtBytes(n) : `${(n / 1073741824).toFixed(1)} GB`;
  }

  function fmtAgo(iso) {
    if (!iso) return "—";
    const ms = Date.now() - new Date(iso).getTime();
    if (!isFinite(ms) || ms < 0) return "now";
    const s = Math.floor(ms / 1000);
    if (s < 60) return `${s}s ago`;
    if (s < 3600) return `${Math.floor(s / 60)}m ago`;
    if (s < 86400) return `${Math.floor(s / 3600)}h ago`;
    return `${Math.floor(s / 86400)}d ago`;
  }

  function fmtElapsed(startIso, endIso) {
    if (!startIso) return "—";
    const t0 = new Date(startIso).getTime(), t1 = endIso ? new Date(endIso).getTime() : Date.now();
    if (!isFinite(t0) || !isFinite(t1)) return "—";
    const s = Math.max(0, (t1 - t0) / 1000);
    return s < 60 ? `${s.toFixed(1)}s` : `${Math.floor(s / 60)}m ${Math.round(s % 60)}s`;
  }

  function fmtOps(raw) {
    if (!raw) return "—";
    try { const v = JSON.parse(raw); return Array.isArray(v) ? v.join(", ") : String(raw); }
    catch { return String(raw); }
  }

  function shortRef(s) {
    const parts = String(s || "").split(".");
    if (parts.length <= 2) return s;
    return parts.slice(-2).join(".");
  }

  function isAliveWorker(w) {
    return w.alive !== false && String(w.status || "").toLowerCase() !== "exited";
  }

  function statusDot(st, alive) {
    const s = String(st || "").toLowerCase();
    const cls = (alive === false || s === "exited" || s === "dead") ? "fl-dot-muted"
      : (s === "failed" || s === "error") ? "fl-dot-err"
      : (s === "running" || s === "busy" || alive === true) ? "fl-dot-ok"
      : (s === "queued" || s === "pending" || s === "starting") ? "fl-dot-warn" : "fl-dot-muted";
    return `<span class="fl-dot ${cls}"></span>`;
  }

  function renderActiveJobs(data) {
    const activeIds = new Set(data.active_job_ids || []);
    const activeJobs = (data.jobs || []).filter((j) => activeIds.has(j.id));
    if (!activeJobs.length) return "";
    const cards = activeJobs.map((j) => {
      const stats = (data.op_stats && data.op_stats[j.id]) || [];
      const errs = (data.error_counts && data.error_counts[j.id]) || {};
      const edges = (data.edges || []).filter((e) => e.job === j.id);
      const opRows = stats.length ? stats.map((st) => {
        const op = st.op || "op";
        const edgeIn = edges.filter((e) => e.op === op).reduce((s, e) => s + Number(e.rows_in || 0), 0);
        const rowsIn = Math.max(Number(st.rows_in || 0), edgeIn, Number(st.rows_out || 0) + Number(st.rows_cached || 0), 1);
        const done = Number(st.rows_out || 0), hit = Number(st.rows_cached || 0), err = Number(errs[op] || 0);
        const pct = Math.min(100, Math.round(((done + hit + err) / rowsIn) * 100));
        const rate = Number(st.worker_s || 0) > 0.01 ? (done / Number(st.worker_s)).toFixed(1) : "0";
        return `<div class="fl-op-row">
          <span class="fl-op-name">${esc(op)}</span>
          <div class="fl-prog"><div class="fl-prog-fill${err > 0 ? " is-err" : ""}" style="width:${pct}%"></div></div>
          <span class="fl-op-meta">${done} run · ${hit} hit${err ? ` · <span style="color:var(--err)">${err} err</span>` : ""} · ${rate}/s</span>
        </div>`;
      }).join("") : '<div class="cm-muted" style="font-size:12px">Starting…</div>';

      return `<div class="fl-job-card">
        <div class="fl-job-top">
          <div>${statusDot(j.status)}<strong>${esc(j.name || j.id)}</strong> <span class="cm-muted">${esc(j.id)} · ${fmtElapsed(j.started || j.submitted)}</span></div>
          <div style="display:flex;gap:6px">
            <button class="ghost" data-fl-graph="${esc(j.id)}">Graph</button>
            <button class="ghost" data-fl-code="${esc(j.id)}">Code</button>
            <button class="ghost fl-cancel-btn" data-fl-cancel="${esc(j.id)}">Cancel</button>
          </div>
        </div>
        <div class="fl-op-list">${opRows}</div>
      </div>`;
    }).join("");
    return `<section class="fl-sec"><div class="fl-sec-hdr"><span>Active Jobs</span><span class="cm-muted">${activeJobs.length} running</span></div>${cards}</section>`;
  }

  function renderNodes(data) {
    const nodes = data.nodes || [], leases = data.leases || [], workers = data.workers || [];
    if (!nodes.length) return "";
    const rows = nodes.map((n) => {
      const nLeases = leases.filter((l) => l.node === n.id);
      const leaseGroups = Object.values(nLeases.reduce((acc, l) => {
        const k = `${l.project}\0${l.job}`;
        (acc[k] ||= { project: l.project, job: l.job, count: 0, gen: l.generation }).count++;
        return acc;
      }, {}));
      const aliveW = workers.filter((w) => w.host === n.host && isAliveWorker(w));
      const open = ui.expandedNodes[n.id] ?? leaseGroups.length > 0;
      const mem = fmtMem(n.memory);
      const detail = open ? `<div class="fl-node-det">
        <div class="fl-kv"><span>Memory</span><span>${esc(mem)}</span><span>Budget</span><span>${esc(fmtMem(n.budget))}</span><span>Version</span><span>${esc(n.version || "—")}</span><span>Started</span><span>${fmtAgo(n.started)}</span></div>
        ${leaseGroups.length ? `<div class="fl-sub-list">${leaseGroups.map((l) => `<div class="fl-lease-row"><span>${esc(l.project)} (${l.count} leases)</span><span class="cm-muted">${esc(l.job)} · gen ${esc(l.gen)}</span></div>`).join("")}</div>` : ""}
      </div>` : "";
      return `<div class="fl-node-row">
        <div class="fl-node-hdr" data-fl-node="${esc(n.id)}" data-fl-open="${open ? "1" : "0"}">
          <span class="fl-node-left"><span class="cm-chev">${open ? "▾" : "▸"}</span>${statusDot(n.alive ? "running" : "exited", n.alive)}<span class="cm-lbl">${esc(n.id)}</span> <span class="cm-muted">${esc(n.host || "")}</span></span>
          <span class="fl-node-right">${Number(n.cpu || 0)} CPU${Number(n.gpu || 0) > 0 ? ` · ${Number(n.gpu)} GPU` : ""}${mem !== "—" ? ` · ${esc(mem)}` : ""} · ${aliveW.length} active · ${leaseGroups.length} leases</span>
        </div>
        ${detail}
      </div>`;
    }).join("");
    return `<section class="fl-sec"><div class="fl-sec-hdr"><span>Nodes</span><span class="cm-muted">${nodes.filter((n) => n.alive).length}/${nodes.length} online</span></div><div class="fl-card">${rows}</div></section>`;
  }

  function renderWorkers(data) {
    const all = data.workers || [];
    const active = all.filter(isAliveWorker);
    const list = ui.workerFilter === "active" ? active : all;

    // Group by (name, host, status, ops) so 6 identical workers collapse into 1 crisp row
    const groups = Object.values(list.reduce((acc, w) => {
      const alive = isAliveWorker(w);
      const st = w.status || (alive ? "running" : "exited");
      const ops = fmtOps(w.ops);
      const k = `${w.name}\0${w.host || "local"}\0${st}\0${ops}`;
      if (!acc[k]) acc[k] = { key: k, name: w.name, host: w.host || "local", status: st, alive, ops, cpu: 0, gpu: 0, transport: w.transport || "—", started: w.started, items: [] };
      acc[k].cpu += Number(w.cpu || 0);
      acc[k].gpu += Number(w.gpu || 0);
      acc[k].items.push(w);
      return acc;
    }, {})).sort((a, b) => Number(b.alive) - Number(a.alive) || a.name.localeCompare(b.name));

    const trs = groups.length ? groups.map((g) => {
      const multi = g.items.length > 1;
      const open = multi && Boolean(ui.expandedGroups[g.key]);
      const mainRow = `<tr class="${multi ? "cm-grp-row" : ""}" ${multi ? `data-fl-grp="${esc(g.key)}"` : ""}>
        <td>${multi ? `<span class="cm-chev">${open ? "▾" : "▸"}</span>` : ""}${statusDot(g.status, g.alive)}<span class="cm-lbl">${esc(g.name)}</span>${multi ? ` <span class="cm-muted">×${g.items.length}</span>` : ` <span class="cm-muted">${esc(g.items[0].process || "")}</span>`}</td>
        <td class="fl-mono">${esc(g.ops)}</td>
        <td>${esc(g.host)}</td>
        <td class="num">${g.cpu}${g.gpu > 0 ? ` / ${g.gpu}g` : ""}</td>
        <td>${esc(g.status)}</td>
        <td class="num">${fmtAgo(g.started)}</td>
      </tr>`;
      const children = open ? g.items.map((w) => `<tr class="cm-child-row">
        <td style="padding-left:28px"><span class="cm-tree">└</span><span class="fl-mono">${esc(w.process || "—")}</span></td>
        <td class="cm-muted">${esc(w.transport || "—")}${w.reason ? ` · <span style="color:var(--err)">${esc(w.reason)}</span>` : ""}</td>
        <td class="cm-muted">${esc(w.host || "local")}</td>
        <td class="num cm-muted">${Number(w.cpu || 0)}</td>
        <td class="cm-muted">${esc(w.status || "")}</td>
        <td class="num cm-muted">${fmtAgo(w.started)}</td>
      </tr>`).join("") : "";
      return mainRow + children;
    }).join("") : `<tr><td colspan="6" class="cm-muted" style="padding:14px">No ${ui.workerFilter === "active" ? "active" : ""} workers.</td></tr>`;

    return `<section class="fl-sec">
      <div class="fl-sec-hdr">
        <span>Workers</span>
        <div class="cm-filts">
          <button class="cm-filt${ui.workerFilter === "active" ? " active" : ""}" data-fl-wf="active">Active (${active.length})</button>
          <button class="cm-filt${ui.workerFilter === "all" ? " active" : ""}" data-fl-wf="all">All (${all.length})</button>
        </div>
      </div>
      <div class="cm-tbl-wrap"><table class="cm-tbl"><thead><tr>
        <th>Worker</th><th>Ops</th><th>Host</th><th class="num">CPU</th><th>Status</th><th class="num">Started</th>
      </tr></thead><tbody>${trs}</tbody></table></div>
    </section>`;
  }

  function renderEdges(data) {
    const edges = data.edges || [];
    if (!edges.length) return "";
    const open = ui.showEdges || (data.active_job_ids || []).length > 0;
    const body = open ? `<div class="cm-tbl-wrap"><table class="cm-tbl fl-edge-tbl"><thead><tr>
      <th>Edge</th><th>Op</th><th class="num">In</th><th class="num">Queue</th><th class="num">Read</th><th class="num">Starve</th><th class="num">Sat</th><th class="num">Block</th>
    </tr></thead><tbody>${edges.slice(0, 50).map((e) => `<tr>
      <td class="fl-mono fl-edge-cell" title="${esc(e.upstream + " → " + e.downstream)}">${esc(shortRef(e.upstream))} → ${esc(shortRef(e.downstream))}</td>
      <td class="fl-mono">${esc(e.op || "—")}</td>
      <td class="num">${Number(e.rows_in || 0).toLocaleString()}</td>
      <td class="num">${Number(e.queued || 0).toLocaleString()}</td>
      <td class="num">${Number(e.read || 0).toLocaleString()}</td>
      <td class="num">${Number(e.starved_s || 0).toFixed(2)}s</td>
      <td class="num">${Number(e.saturated_s || 0).toFixed(2)}s</td>
      <td class="num">${Number(e.blocked_s || 0).toFixed(2)}s</td>
    </tr>`).join("")}</tbody></table></div>` : "";
    return `<section class="fl-sec">
      <div class="fl-sec-hdr fl-toggle-hdr" id="flEdgeToggle"><span><span class="cm-chev">${open ? "▾" : "▸"}</span>Edge Backpressure</span><span class="cm-muted">${edges.length} edges</span></div>
      ${body}
    </section>`;
  }

  function render(container, liveData, liveState, callbacks) {
    const prevScroll = container.querySelector(".fl-body")?.scrollTop || 0;
    const d = liveData || { nodes: [], workers: [], leases: [], jobs: [], edges: [], active_job_ids: [] };
    const nodes = d.nodes || [], workers = d.workers || [];
    const aliveNodes = nodes.filter((n) => n.alive).length;
    const totalCpu = nodes.filter((n) => n.alive).reduce((s, n) => s + Number(n.cpu || 0), 0);
    const totalGpu = nodes.filter((n) => n.alive).reduce((s, n) => s + Number(n.gpu || 0), 0);
    const aliveWorkers = workers.filter(isAliveWorker).length;
    const activeJobs = (d.active_job_ids || []).length;
    const updatedStr = liveState?.updatedAt ? new Date(liveState.updatedAt).toLocaleTimeString() : "—";

    container.innerHTML = `<div class="fl-wrap">
      <div class="fl-toolbar">
        <div class="fl-tb-left">
          <span class="fl-title">Fleet</span>
          <span class="cm-muted">${aliveNodes}/${nodes.length} nodes${totalCpu ? ` · ${totalCpu} CPU` : ""}${totalGpu ? ` · ${totalGpu} GPU` : ""} · ${activeJobs} active jobs · ${aliveWorkers} active workers</span>
        </div>
        <div class="fl-tb-right">
          <span class="cm-muted">${esc(updatedStr)}</span>
          <button class="ghost" id="flRefreshBtn" title="Refresh">↻</button>
        </div>
      </div>
      <div class="fl-body">
        ${renderActiveJobs(d)}
        ${renderNodes(d)}
        ${renderWorkers(d)}
        ${renderEdges(d)}
      </div>
    </div>`;

    container.querySelector("#flRefreshBtn").onclick = () => callbacks.onRefresh();
    const flBody = container.querySelector(".fl-body");
    if (flBody && prevScroll > 0) flBody.scrollTop = prevScroll;
    container.querySelectorAll("[data-fl-node]").forEach((el) => {
      el.onclick = () => { ui.expandedNodes[el.dataset.flNode] = el.dataset.flOpen !== "1"; render(container, liveData, liveState, callbacks); };
    });
    container.querySelectorAll("[data-fl-wf]").forEach((b) => {
      b.onclick = () => { ui.workerFilter = b.dataset.flWf; render(container, liveData, liveState, callbacks); };
    });
    container.querySelectorAll("[data-fl-grp]").forEach((tr) => {
      tr.onclick = () => { ui.expandedGroups[tr.dataset.flGrp] = !ui.expandedGroups[tr.dataset.flGrp]; render(container, liveData, liveState, callbacks); };
    });
    const et = container.querySelector("#flEdgeToggle");
    if (et) et.onclick = () => { ui.showEdges = !ui.showEdges; render(container, liveData, liveState, callbacks); };
    container.querySelectorAll("[data-fl-graph]").forEach((b) => { b.onclick = () => callbacks.onOpenJob(b.dataset.flGraph, "dag"); });
    container.querySelectorAll("[data-fl-code]").forEach((b) => { b.onclick = () => callbacks.onOpenJob(b.dataset.flCode, "code"); });
    container.querySelectorAll("[data-fl-cancel]").forEach((b) => {
      b.onclick = async () => { b.disabled = true; b.textContent = "Cancelling…"; await callbacks.onCancelJob(b.dataset.flCancel); };
    });
  }

  return { render };
})();
