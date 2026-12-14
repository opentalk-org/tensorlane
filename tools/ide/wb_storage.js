/* Top-bar Storage/GC Policy Popover & Live Workers Popover (zero separate pages) */
window.FG_WB_STORAGE = (() => {
  const { esc } = window.FG_EDITOR;
  const fmtBytes = (b) => (window.FG_CACHE?.fmtBytes ? window.FG_CACHE.fmtBytes(b) : `${b || 0} B`);
  const fmtUsd = (v) => {
    const n = Number(v || 0);
    if (!n) return "$0";
    if (n < 0.01) return `$${n.toFixed(4)}`;
    return `$${n.toFixed(2)}`;
  };
  const fmtDays = (d) => {
    const n = Number(d || 0);
    if (!isFinite(n) || n <= 0) return "—";
    if (n >= 365) return `${(n / 365).toFixed(1)}y`;
    if (n >= 1) return `${n.toFixed(0)}d`;
    return `${(n * 24).toFixed(1)}h`;
  };

  const gcState = { mode: "budget", maxGb: "", retDays: "30", storageRate: "0.015", gpuRate: "1.80", sim: null, busy: false, filter: "" };

  async function postJson(url, body) {
    const r = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const d = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(d.error || `HTTP ${r.status}`);
    return d;
  }

  function renderStorage(el, summary, hooks) {
    if (!el) return;
    if (!summary) {
      el.innerHTML = '<div class="empty" style="padding:18px">Loading store economics…</div>';
      return;
    }
    const items = (summary.items || []).slice();
    const q = gcState.filter.trim().toLowerCase();
    const filtered = items
      .filter((it) => !q || `${it.label || ""} ${it.op_name || ""} ${it.key || ""}`.toLowerCase().includes(q))
      .sort((a, b) => (b.bytes || 0) - (a.bytes || 0));
    const sim = gcState.sim;
    const evictKeys = new Set((sim?.evicted || sim?.items || []).filter((x) => x.action === "evict" || sim?.evicted).map((x) => x.key || x));

    el.innerHTML = `
      <div class="wb-pop-hdr">
        <div>
          <div class="wb-pop-title">Storage &amp; Break-Even GC Policy</div>
          <div class="wb-mono">${items.length} content-addressed items · ${summary.blobs_files || 0} blobs</div>
        </div>
        <button class="ghost wb-sm-btn" data-st-act="refresh">↻ Refresh</button>
      </div>
      <div class="wb-kpi-grid">
        <div class="wb-kpi"><div class="wb-kpi-l">Total</div><div class="wb-kpi-v">${esc(fmtBytes(summary.total_bytes))}</div></div>
        <div class="wb-kpi"><div class="wb-kpi-l">R2 Cost</div><div class="wb-kpi-v">${esc(fmtUsd(summary.total_storage_usd_mo))}/mo</div></div>
        <div class="wb-kpi"><div class="wb-kpi-l">Reclaimable</div><div class="wb-kpi-v" style="color:var(--warn)">${esc(fmtBytes(summary.reclaimable_bytes))}</div></div>
        <div class="wb-kpi"><div class="wb-kpi-l">Pins</div><div class="wb-kpi-v" style="color:var(--accent)">${summary.pinned_count || 0}</div></div>
      </div>

      <div class="wb-card" style="margin-bottom:8px">
        <div class="wb-card-hdr">
          <span>[gc] Policy Dry-Run (fg.toml preview)</span>
          <div style="display:flex;gap:5px">
            <button class="ghost wb-sm-btn" data-st-act="sim" ${gcState.busy ? "disabled" : ""}>Simulate GC</button>
            <button class="wb-sm-btn" style="border-color:var(--err);color:var(--err)" data-st-act="gc" ${gcState.busy ? "disabled" : ""}>Run GC</button>
          </div>
        </div>
        <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:6px;font-size:11px">
          <label>Mode<select class="wb-select wb-select-sm" style="width:100%;margin-top:2px" data-gc="mode">
            <option value="budget" ${gcState.mode === "budget" ? "selected" : ""}>budget</option>
            <option value="overdue" ${gcState.mode === "overdue" ? "selected" : ""}>break_even</option>
          </select></label>
          <label>max_gb<input class="wb-input" style="height:24px;margin-top:2px" placeholder="e.g. 0.05" value="${esc(gcState.maxGb)}" data-gc="maxGb" /></label>
          <label>$/GB-mo<input class="wb-input" style="height:24px;margin-top:2px" value="${esc(gcState.storageRate)}" data-gc="storageRate" /></label>
          <label>GPU $/hr<input class="wb-input" style="height:24px;margin-top:2px" value="${esc(gcState.gpuRate)}" data-gc="gpuRate" /></label>
        </div>
        ${sim ? `<div class="wb-mono" style="margin-top:7px;color:var(--ok)">Dry-run: reclaim ${esc(fmtBytes(sim.reclaimed_bytes || sim.freed_bytes || 0))} · save ${esc(fmtUsd(sim.saved_usd_mo || 0))}/mo · recompute risk ${esc(fmtUsd(sim.recompute_risk_usd || 0))}</div>` : ""}
      </div>

      <div style="margin-bottom:6px">
        <input class="wb-input" style="height:24px" placeholder="Filter edges, groups, ops…" value="${esc(gcState.filter)}" data-gc="filter" />
      </div>
      <div class="wb-gc-row hdr"><span>State</span><span>Item</span><span>Size</span><span>Recompute</span><span>Break-even</span><span>Pin</span></div>
      <div style="max-height:240px;overflow:auto">
        ${filtered.slice(0, 60).map((it) => {
          const pinned = it.status === "pinned";
          const st = pinned ? '<span class="wb-act-pin">PIN</span>' : (evictKeys.has(it.key) ? '<span class="wb-act-evict">EVICT</span>' : (it.protected ? '<span class="wb-act-keep">PROT</span>' : '<span class="wb-act-keep">KEEP</span>'));
          const name = it.op_name ? `${it.op_name} · ${it.label || ""}` : (it.label || it.key);
          return `<div class="wb-gc-row">
            ${st}
            <span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${esc(name + " (" + it.key + ")")}">${esc(name)}</span>
            <span>${esc(fmtBytes(it.bytes))}</span>
            <span>${esc(fmtUsd(it.recompute_usd))}</span>
            <span>${esc(fmtDays(it.breakeven_days))}</span>
            <button class="wb-chip ${pinned ? "active" : ""}" data-pin-key="${esc(it.key)}" data-pin-kind="${esc(it.kind)}" data-pin-lbl="${esc(it.label || "")}" data-pinned="${pinned ? "1" : "0"}">${pinned ? "Unpin" : "Pin"}</button>
          </div>`;
        }).join("") || '<div class="empty" style="padding:12px">No items</div>'}
      </div>
      ${filtered.length > 60 ? `<div class="wb-mono" style="padding-top:6px">Showing top 60 of ${filtered.length} items by size.</div>` : ""}
    `;

    el.querySelectorAll("[data-gc]").forEach((inp) => {
      const k = inp.dataset.gc;
      const fn = () => { gcState[k] = inp.value; if (k === "filter") renderStorage(el, summary, hooks); };
      inp.onchange = fn;
      if (k === "filter") inp.oninput = fn;
    });
    const pricing = () => ({
      storage_usd_per_gb_month: Number(gcState.storageRate) || 0.015,
      cpu_usd_per_hr: 0.05,
      gpu_usd_per_hr: Number(gcState.gpuRate) || 1.8,
    });
    el.querySelector('[data-st-act="refresh"]')?.addEventListener("click", () => hooks.onReload?.(pricing()));
    el.querySelector('[data-st-act="sim"]')?.addEventListener("click", async () => {
      gcState.busy = true; renderStorage(el, summary, hooks);
      try {
        gcState.sim = await postJson("/api/cache/simulate", {
          mode: gcState.mode, max_gb: gcState.maxGb || null, retention_days: Number(gcState.retDays) || 30, pricing: pricing(),
        });
      } catch (err) { hooks.onStatus?.(`Simulate failed: ${err.message}`); }
      finally { gcState.busy = false; renderStorage(el, summary, hooks); }
    });
    el.querySelector('[data-st-act="gc"]')?.addEventListener("click", async () => {
      if (!window.confirm("Run break-even GC now? Protected refs & pinned edges are kept.")) return;
      gcState.busy = true; renderStorage(el, summary, hooks);
      try {
        const res = await postJson("/api/cache/gc", {
          mode: gcState.mode, max_gb: gcState.maxGb || null, retention_days: Number(gcState.retDays) || 30, pricing: pricing(),
        });
        gcState.sim = res;
        hooks.onStatus?.(`GC reclaimed ${fmtBytes(res.reclaimed_bytes || res.freed_bytes || 0)}`);
        await hooks.onReload?.(pricing());
      } catch (err) { hooks.onStatus?.(`GC failed: ${err.message}`); }
      finally { gcState.busy = false; renderStorage(el, summary, hooks); }
    });
    el.querySelectorAll("[data-pin-key]").forEach((btn) => {
      btn.onclick = async () => {
        const url = btn.dataset.pinned === "1" ? "/api/cache/unpin" : "/api/cache/pin";
        try {
          await postJson(url, { kind: btn.dataset.pinKind, key: btn.dataset.pinKey, label: btn.dataset.pinLbl });
          await hooks.onReload?.(pricing());
        } catch (err) { hooks.onStatus?.(`Pin failed: ${err.message}`); }
      };
    });
  }

  function renderWorkers(el, liveData, liveState, hooks) {
    if (!el) return;
    const workers = liveData?.workers || [];
    const activeIds = liveData?.active_job_ids || [];
    const nodes = liveData?.nodes || [];
    el.innerHTML = `
      <div class="wb-pop-hdr">
        <div>
          <div class="wb-pop-title">Workers &amp; Live Execution</div>
          <div class="wb-mono">${activeIds.length} active job${activeIds.length === 1 ? "" : "s"} · ${workers.length} worker${workers.length === 1 ? "" : "s"} · ${nodes.length} node${nodes.length === 1 ? "" : "s"}</div>
        </div>
        <button class="ghost wb-sm-btn" data-lv-act="toggle">${liveState?.enabled ? "Pause" : "Resume"}</button>
      </div>
      ${activeIds.length ? `<div class="wb-card"><div class="wb-card-hdr"><span>Running Jobs</span></div>${activeIds.map((id) => `<div style="display:flex;justify-content:space-between;align-items:center;padding:3px 0"><button class="ghost wb-sm-btn" data-lv-open="${esc(id)}">${esc(id)}</button><button class="wb-chip" style="color:var(--err);border-color:var(--err)" data-lv-cancel="${esc(id)}">Cancel</button></div>`).join("")}</div>` : '<div class="wb-mono" style="padding:6px 0">No active runs right now.</div>'}
      ${workers.length ? `<div class="wb-card" style="margin-top:8px"><div class="wb-card-hdr"><span>Workers</span></div>${workers.slice(0, 12).map((w) => `<div class="wb-mono" style="padding:2px 0;display:flex;justify-content:space-between"><span>${esc(w.id || w.op || "worker")}</span><span>${esc(w.status || w.state || "idle")}</span></div>`).join("")}</div>` : ""}
    `;
    el.querySelector('[data-lv-act="toggle"]')?.addEventListener("click", () => hooks.onToggleLive?.());
    el.querySelectorAll("[data-lv-open]").forEach((b) => { b.onclick = () => hooks.onOpenJob?.(b.dataset.lvOpen); });
    el.querySelectorAll("[data-lv-cancel]").forEach((b) => { b.onclick = () => hooks.onCancelJob?.(b.dataset.lvCancel); });
  }

  function initResizers() {
    const dragX = (el, onMove) => {
      el.onmousedown = (e) => {
        e.preventDefault(); document.body.classList.add("resizing-x");
        const mm = (ev) => onMove(ev);
        const mu = () => { document.body.classList.remove("resizing-x"); window.removeEventListener("mousemove", mm); window.removeEventListener("mouseup", mu); };
        window.addEventListener("mousemove", mm); window.addEventListener("mouseup", mu);
      };
    };
    const sh = document.getElementById("wbShell");
    dragX(document.getElementById("resHistory"), (ev) => sh.style.setProperty("--hist-w", `${Math.max(180, Math.min(440, ev.clientX))}px`));
    dragX(document.getElementById("resCenter"), (ev) => sh.style.setProperty("--insp-w", `${Math.max(24, Math.min(68, ((window.innerWidth - ev.clientX) / window.innerWidth) * 100)).toFixed(1)}%`));
    document.getElementById("resSql").onmousedown = (e) => {
      e.preventDefault(); document.body.classList.add("resizing-y");
      const mm = (ev) => sh.style.setProperty("--sql-h", `${Math.max(140, Math.min(window.innerHeight - 180, window.innerHeight - ev.clientY - 24))}px`);
      const mu = () => { document.body.classList.remove("resizing-y"); window.removeEventListener("mousemove", mm); window.removeEventListener("mouseup", mu); };
      window.addEventListener("mousemove", mm); window.addEventListener("mouseup", mu);
    };
  }

  async function runSql(job) {
    const q = document.getElementById("sqlInput").value.trim(), scope = document.getElementById("sqlScope").value;
    const stEl = document.getElementById("sqlStatus"), resEl = document.getElementById("sqlResults");
    if (!q) return;
    stEl.textContent = "Running…";
    try {
      const url = scope === "lane" && job ? `/api/jobs/${encodeURIComponent(job.id)}/sql` : "/api/sql";
      const r = await fetch(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ query: q, scope }) });
      const d = await r.json();
      if (d.error) { stEl.textContent = "Error"; resEl.innerHTML = `<div class="empty" style="color:var(--err)">${esc(d.error)}</div>`; return; }
      stEl.textContent = `${d.row_count ?? (d.rows || []).length} rows · ${d.elapsed_ms || 0} ms`;
      const cols = d.columns || [], rows = d.rows || [];
      resEl.innerHTML = rows.length
        ? `<table class="wb-tbl"><thead><tr>${cols.map((c) => `<th>${esc(c)}</th>`).join("")}</tr></thead><tbody>${rows.map((rw) => `<tr>${rw.map((v) => `<td>${esc(String(v ?? "null"))}</td>`).join("")}</tr>`).join("")}</tbody></table>`
        : '<div class="empty">0 rows returned.</div>';
    } catch (err) { stEl.textContent = "Error"; resEl.innerHTML = `<div class="empty" style="color:var(--err)">${esc(err)}</div>`; }
  }

  function renderSqlPresets(tbl, ar, cmp, onRun) {
    const presets = [];
    if (tbl) presets.push({ l: tbl, scope: "lane", q: `SELECT * FROM "${tbl}" LIMIT 50` });
    if (tbl && ar && cmp && ar !== cmp) presets.push({ l: `Compare ${cmp}..${ar}`, scope: "system", q: `SELECT m._id, m.* FROM "${cmp}".${tbl} m JOIN "${ar}".${tbl} e ON m._id = e._id LIMIT 50` });
    presets.push({ l: "fg.jobs", scope: "system", q: "SELECT id, status, submitted, description FROM fg.jobs ORDER BY submitted DESC LIMIT 25" });
    presets.push({ l: "fg.errors", scope: "system", q: "SELECT job, op, _id, error_type, message FROM fg.errors ORDER BY time DESC LIMIT 30" });
    presets.push({ l: "fg.refs", scope: "system", q: "SELECT * FROM fg.refs" });
    const el = document.getElementById("sqlPresets");
    el.innerHTML = presets.map((p, i) => `<button class="wb-chip" data-sp="${i}">${esc(p.l)}</button>`).join("");
    el.querySelectorAll("[data-sp]").forEach((b) => {
      b.onclick = () => { const p = presets[Number(b.dataset.sp)]; document.getElementById("sqlScope").value = p.scope; document.getElementById("sqlInput").value = p.q; onRun(); };
    });
  }

  function renderHistory(state, refs, cmpJobId, isSysJob, onSelect) {
    const q = state.filter.trim().toLowerCase();
    const base = state.showSys ? state.jobs : state.jobs.filter((j) => !isSysJob(j));
    const visible = window.FG_SANDBOX.filterJobsByRef(base, refs, state.activeRef);
    const list = visible.filter((j) => (!state.onlyLive || state.liveJobs.has(j.id)) && (!q || `${j.id} ${j.name || ""} ${j.description || ""} ${j.status} ${j.targets || ""}`.toLowerCase().includes(q)));
    const ar = (refs || []).find((r) => r.name === state.activeRef);
    const statusColor = (st) => ({ succeeded: "var(--ok)", partial: "var(--warn)", failed: "var(--err)", running: "var(--accent)" }[st] || "var(--fg-muted)");
    const fmtRel = (iso) => {
      const d = iso ? new Date(iso) : null; if (!d || isNaN(d.getTime())) return "";
      const s = Math.max(0, (Date.now() - d.getTime()) / 1000);
      return s < 60 ? "now" : s < 3600 ? `${Math.floor(s / 60)}m` : s < 86400 ? `${Math.floor(s / 3600)}h` : `${Math.floor(s / 86400)}d`;
    };
    document.getElementById("historyTitle").textContent = ar ? `History · ${ar.short}` : "Git History";
    document.getElementById("historyCount").textContent = `${list.length}/${visible.length}`;
    const el = document.getElementById("commitList");
    el.innerHTML = list.length ? list.map((j) => {
      const sel = j.id === state.selectedId, isCmp = cmpJobId === j.id;
      const hits = (refs || []).filter((r) => r.run_id === j.id);
      const tags = [
        ...hits.map((r) => `<span class="wb-ref-tag ${r.kind === "tag" ? "tag" : r.kind === "failed" ? "failed" : ""}">${esc(r.short)}</span>`),
        ...(j.pinned ? ['<span class="wb-ref-tag tag">pinned</span>'] : []),
        ...(isCmp ? ['<span class="wb-ref-tag cmp">compare</span>'] : []),
      ].join("");
      return `<div class="wb-commit ${sel ? "selected" : ""} ${isCmp ? "compared" : ""}" data-cid="${esc(j.id)}">
        <span class="wb-commit-node" style="background:${statusColor(j.status)}"></span>
        <div class="wb-c-top"><span class="wb-c-id">${esc(j.name || j.id)}</span><span class="wb-c-time">${esc(fmtRel(j.submitted))}</span></div>
        ${j.description ? `<div class="wb-c-desc">${esc(j.description)}</div>` : `<div class="wb-c-desc" style="color:var(--fg-muted)">${esc(j.status)} · ${esc(j.id)}</div>`}
        ${tags ? `<div class="wb-c-tags">${tags}</div>` : ""}
      </div>`;
    }).join("") : '<div class="empty">No matching commits</div>';
    el.querySelectorAll(".wb-commit").forEach((c) => { c.onclick = () => onSelect(c.dataset.cid); });
  }

  function renderCompareSelect(state, isSysJob, resolveCompareTarget) {
    const sel = document.getElementById("compareSelect"), prev = state.compareVal;
    const refs = (state.refs || []).filter((r) => r.name !== state.activeRef);
    const jobs = state.jobs.filter((j) => !isSysJob(j) && j.id !== state.selectedId).slice(0, 15);
    sel.innerHTML = '<option value="">None</option>'
      + (refs.length ? `<optgroup label="Branches &amp; Refs">${refs.map((r) => `<option value="ref:${esc(r.name)}">${esc(r.short)} (${esc(r.run_id)})</option>`).join("")}</optgroup>` : "")
      + (jobs.length ? `<optgroup label="Commits">${jobs.map((j) => `<option value="job:${esc(j.id)}">${esc(j.name || j.id)} · ${esc(j.status)}</option>`).join("")}</optgroup>` : "");
    if ([...sel.options].some((o) => o.value === prev)) sel.value = prev;
    else { sel.value = ""; state.compareVal = ""; }
    const ct = resolveCompareTarget(), b = document.getElementById("diffTabBadge");
    b.style.display = ct ? "" : "none";
    if (ct) b.textContent = ct.label;
  }

  return { renderStorage, renderWorkers, renderHistory, renderCompareSelect, initResizers, runSql, renderSqlPresets, fmtBytes, fmtUsd, fmtDays };
})();
