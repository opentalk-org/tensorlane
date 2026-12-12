/* Main Run IDE controller: state, run list, outline, tabs, Go-to-Definition, and hover orchestration */
(() => {
  const { esc, renderCode, renderDiff, renderSampleHtml, buildHoverHtml, quickExtractSyms } = window.FG_EDITOR;
  const $ = (id) => document.getElementById(id);

  const _sp = new URLSearchParams(location.search), _rawView = _sp.get("view"), _rawTab = _sp.get("tab") || "tlane";
  const _initView = (_rawView === "dag" || _rawView === "data") ? "code" : (["assets", "code", "sql", "cache", "fleet"].includes(_rawView) ? _rawView : "code");
  const _initTab = (_rawView === "dag" || _rawView === "data") ? _rawView : _rawTab;
  const state = {
    jobs: [], selectedId: _sp.get("job") || null, compareId: null, compareMode: false, activeRef: _sp.has("ref") ? _sp.get("ref") : null,
    view: _initView, focusAsset: _sp.get("asset") || null,
    tab: _initTab.startsWith("py:") ? "tlane" : _initTab, initPyPath: _initTab.startsWith("py:") ? _initTab.slice(3) : null,
    pyTabs: [], drafts: {}, busyRun: false, planResult: null,
    filter: "", onlyLiveRuns: _sp.get("live") === "1", liveJobs: new Set(), find: "", inlayHints: true, codeLens: true, flashLine: Number(_sp.get("line")) || null, showSysJobs: _sp.get("sys") === "1",
    focusDagNode: null, focusDataTable: _sp.get("table") || null, focusSqlTable: null, hoverReqId: 0,
    syms: {}, inflightInspect: {}, samples: {}, cacheSummary: null, liveData: null, liveState: null,
  };
  function syncUrl() {
    const p = new URLSearchParams();
    if (state.selectedId) p.set("job", state.selectedId);
    if (state.activeRef !== null) p.set("ref", state.activeRef);
    if (state.view && state.view !== "code") p.set("view", state.view);
    if (state.view === "code" && state.tab && state.tab !== "tlane") p.set("tab", state.tab);
    if (state.view === "assets" && state.focusAsset) p.set("asset", state.focusAsset);
    if (state.showSysJobs) p.set("sys", "1");
    if (state.onlyLiveRuns) p.set("live", "1");
    const q = p.toString() ? `?${p}` : location.pathname;
    if (q !== (location.search || location.pathname)) history.replaceState(null, "", q);
  }
  async function loadCacheSummary(pricing) {
    try {
      const qs = pricing ? `?storage_usd_per_gb_month=${encodeURIComponent(pricing.storage_usd_per_gb_month)}&cpu_usd_per_hr=${encodeURIComponent(pricing.cpu_usd_per_hr)}&gpu_usd_per_hr=${encodeURIComponent(pricing.gpu_usd_per_hr)}` : "";
      const r = await fetch(`/api/cache/summary${qs}`);
      if (r.ok) { state.cacheSummary = await r.json(); if (["cache", "dag", "code"].includes(state.view)) renderStage(); }
    } catch (err) { $("sbRight").textContent = `Cache error: ${err}`; }
  }

  const currentJob = () => state.jobs.find((j) => j.id === state.selectedId) || null;
  const compareJob = () => state.jobs.find((j) => j.id === state.compareId) || null;
  const getDraft = (job) => (!job ? { tlane: "", trun: "", tvar: "" } : (state.drafts[job.id] ||= { tlane: job.tlane || "", trun: job.trun || "", tvar: job.tvar || "" }));
  const isDirty = (job) => { const d = job && state.drafts[job.id]; return Boolean(d && (d.tlane !== (job.tlane || "") || d.trun !== (job.trun || "") || d.tvar !== (job.tvar || ""))); };
  const currentSyms = () => {
    if (state.syms[state.selectedId]) return state.syms[state.selectedId];
    const j = currentJob();
    return j && j.tlane ? quickExtractSyms(j.tlane) : { tables: {}, ops: {}, types: {}, values: {}, consts: {}, actors: [], views: [], dag: { edges: [] } };
  };
  const parseTargets = (r) => { try { const a = JSON.parse(r || "[]"); return Array.isArray(a) ? a.map((x) => String(x).replace(/^(?:Table|Value)\("(.+)"\)$/, "$1").replace(/^Column\s*\{\s*table:\s*"([^"]+)",\s*column:\s*"([^"]+)"\s*\}$/, "$1.$2").split(".").slice(-2).join(".")).join(", ") : String(r); } catch { return String(r || ""); } };
  const fmtTime = (iso) => { if (!iso) return ""; const d = new Date(iso); return isNaN(d.getTime()) ? iso : d.toLocaleString(); };
  const fmtRel = (iso) => {
    const d = iso ? new Date(iso) : null; if (!d || isNaN(d.getTime())) return "";
    const s = Math.max(0, (Date.now() - d.getTime()) / 1000);
    return s < 60 ? "now" : (s < 3600 ? `${Math.floor(s / 60)}m` : (s < 86400 ? `${Math.floor(s / 3600)}h` : `${Math.floor(s / 86400)}d`));
  };
  function jumpToLine(tabKey, line) {
    state.view = "code"; state.tab = tabKey; state.flashLine = line; render();
    requestAnimationFrame(() => { const el = document.getElementById("L" + line); if (el) el.scrollIntoView({ block: "center", behavior: "smooth" }); });
  }
  async function openPySource(path, line) {
    const job = currentJob(); if (!job) return;
    let tab = state.pyTabs.find((t) => t.path === path);
    if (!tab) {
      const r = await fetch(`/api/jobs/${encodeURIComponent(job.id)}/py_source?path=${encodeURIComponent(path)}`);
      if (!r.ok) { $("sbRight").textContent = "Cannot open Python file"; return; }
      const d = await r.json();
      tab = { id: "py:" + d.path, name: d.name, path: d.path, content: d.content };
      state.pyTabs.push(tab);
    }
    jumpToLine(tab.id, line || 1);
  }
  async function ensureInspect(jobId) {
    if (!jobId || state.syms[jobId] || state.inflightInspect[jobId]) return;
    state.inflightInspect[jobId] = true;
    try {
      const r = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/inspect`);
      if (!r.ok) { $("sbRight").textContent = `Inspect HTTP ${r.status}`; return; }
      state.syms[jobId] = await r.json();
      if (state.selectedId === jobId) { renderOutline(); renderStage(); }
    } catch (err) { $("sbRight").textContent = `Inspect error: ${err}`; }
    finally { delete state.inflightInspect[jobId]; }
  }

  const isSysJob = (j) => /^compact\s+/i.test(j.name || "") || (!j.tlane && String(j.targets || "").includes("fg."));
  const definedTables = (j) => (j._defTbls ||= Object.keys(j.tlane ? quickExtractSyms(j.tlane).tables || {} : {}));
  function renderRuns() {
    const q = state.filter.trim().toLowerCase();
    const visible = window.FG_SANDBOX.filterJobsByRef(state.showSysJobs ? state.jobs : state.jobs.filter((j) => !isSysJob(j)), state.refs, state.activeRef);
    const list = visible.filter((j) => (!state.onlyLiveRuns || state.liveJobs.has(j.id)) && (!q || [j.id, j.name, j.description, j.status, j.targets, definedTables(j).join(" ")].some((v) => String(v || "").toLowerCase().includes(q))));
    const ar = (state.refs || []).find((x) => x.name === state.activeRef); if ($("runsHdr")) $("runsHdr").textContent = ar ? `Runs · ${ar.short}` : "Runs";
    $("runCount").textContent = `${list.length}/${visible.length}`; $("compareHint").textContent = state.compareMode ? "Click a 2nd run to diff" : "";
    $("runList").innerHTML = list.length ? list.map((j) => {
      const cls = j.id === state.selectedId ? "selected" : (state.compareMode && j.id === state.compareId ? "compare" : "");
      const tgts = parseTargets(j.targets), title = j.name || j.id, sub = j.description || tgts || (j.name ? j.id : "");
      const pills = window.FG_SANDBOX.refBadgesHtml(j, state.refs, state.activeRef);
      return `<div class="run-item ${cls}" data-id="${esc(j.id)}" title="${esc(j.id + (j.description ? " — " + j.description : "") + " · " + j.status + " · " + fmtTime(j.submitted))}">
        <div class="run-row"><span class="run-left"><span class="sdot sdot-${esc(j.status)}"></span><span class="run-id">${esc(title)}</span>${pills}</span><span class="run-time">${j.pinned ? '<span class="pin-mark">● </span>' : ""}${esc(fmtRel(j.submitted))}</span></div>
        ${sub ? `<div class="run-sub"><span class="run-targets">${esc(sub)}</span></div>` : ""}</div>`;
    }).join("") : '<div class="empty">No matching runs</div>';
    document.querySelectorAll(".run-item").forEach((el) => {
      el.onclick = () => {
        const id = el.dataset.id;
        if (state.compareMode && state.selectedId && id !== state.selectedId) state.compareId = id;
        else { state.selectedId = id; state.flashLine = null; state.planResult = null; window.FG_LIVE?.pollNow(); scheduleAutoPlan(0); }
        render(); ensureInspect(state.selectedId);
        if (window.FG_PANEL.isOpen()) window.FG_PANEL.load($("bottomPanel"), state.selectedId);
      };
    });
  }

  function renderOutline() {
    const s = currentSyms(), items = [];
    Object.entries(s.tables).forEach(([k, v]) => items.push({ kind: v.kind, name: k, line: v.line, cls: "tok-tbl" }));
    Object.entries(s.ops).forEach(([k, v]) => items.push({ kind: "op", name: k, line: v.line, cls: "tok-fn", pyPath: v.source, pyLine: v.py_line }));
    Object.entries(s.types).forEach(([k, v]) => items.push({ kind: "type", name: k, line: v.line, cls: "tok-ty" }));
    (s.actors || []).forEach((a) => items.push({ kind: "actor", name: a.name, line: a.line, cls: "tok-tbl" }));
    const ico = { table: "T", view: "V", op: "f", type: "τ", actor: "A" };
    $("outlineCount").textContent = String(items.length);
    $("outlineList").innerHTML = items.length ? items.map((it) => `<div class="out-item" data-line="${it.line}" data-py="${esc(it.pyPath || "")}" data-pyline="${it.pyLine || 1}"><span class="out-left"><span class="out-ico ${it.cls}">${ico[it.kind] || "•"}</span><span class="${it.cls}">${esc(it.name)}</span></span><span class="out-ln">:${it.line}</span></div>`).join("") : '<div class="empty" style="padding:14px">No symbols</div>';
    document.querySelectorAll(".out-item").forEach((el) => { el.onclick = () => el.dataset.py ? openPySource(el.dataset.py, Number(el.dataset.pyline)) : jumpToLine("tlane", Number(el.dataset.line)); });
  }

  function renderTabs() {
    const job = currentJob(), svg = (c, d) => `<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="${c}" stroke-width="2">${d}</svg>`;
    const ic = {
      tlane: svg("var(--tbl)", '<path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/>'),
      trun: svg("var(--sigil)", '<polygon points="6 4 20 12 6 20 6 4"/>'),
      tvar: svg("var(--str)", '<line x1="4" y1="9" x2="20" y2="9"/><line x1="4" y1="15" x2="20" y2="15"/><line x1="10" y1="3" x2="8" y2="21"/><line x1="16" y1="3" x2="14" y2="21"/>'),
      py: svg("var(--fn)", '<polyline points="16 18 22 12 16 6"/><polyline points="8 6 2 12 8 18"/>'),
      all: svg("currentColor", '<polygon points="12 2 2 7 12 12 22 7 12 2"/><polyline points="2 17 12 22 22 17"/><polyline points="2 12 12 17 22 12"/>'),
      dag: svg("currentColor", '<circle cx="6" cy="6" r="3"/><circle cx="18" cy="12" r="3"/><circle cx="6" cy="18" r="3"/><path d="M9 6h3a3 3 0 0 1 3 3v3M9 18h3a3 3 0 0 0 3-3v-3"/>'),
      data: svg("currentColor", '<rect x="3" y="3" width="18" height="18" rx="2"/><line x1="3" y1="9" x2="21" y2="9"/><line x1="9" y1="9" x2="9" y2="21"/>'),
      meta: svg("currentColor", '<circle cx="12" cy="12" r="10"/><line x1="12" y1="16" x2="12" y2="12"/><line x1="12" y1="8" x2="12.01" y2="8"/>'),
    };
    const files = job ? [{ id: "tlane", label: "pipeline.tlane", icon: ic.tlane }, { id: "trun", label: "pipeline.trun", icon: ic.trun }, ...(job.tvar ? [{ id: "tvar", label: "pipeline.tvar", icon: ic.tvar }] : []), ...state.pyTabs.map((t) => ({ id: t.id, label: t.name, icon: ic.py, closable: true }))] : [];
    const views = job ? [{ id: "all", label: "All Code", icon: ic.all, view: true }, { id: "dag", label: "Lineage", icon: ic.dag, view: true }, { id: "data", label: "Data", icon: ic.data, view: true }, { id: "meta", label: "Info", icon: ic.meta, view: true }] : [];
    const mk = (t) => `<div class="tab${t.view ? " tab-view" : ""}${state.view === "code" && state.tab === t.id ? " active" : ""}" data-tab="${esc(t.id)}">${t.icon}${esc(t.label)}${t.closable ? `<span class="tab-close" data-close="${esc(t.id)}">×</span>` : ""}</div>`;
    $("tabStrip").innerHTML = files.map(mk).join("") + (views.length ? '<span class="tab-sep"></span>' + views.map(mk).join("") : "");
    document.querySelectorAll(".tab").forEach((el) => {
      el.onclick = (e) => {
        if (e.target.dataset.close) {
          state.pyTabs = state.pyTabs.filter((p) => p.id !== e.target.dataset.close);
          if (state.tab === e.target.dataset.close) state.tab = "tlane";
          render(); return;
        }
        state.view = "code"; state.tab = el.dataset.tab; state.flashLine = null; render();
      };
    });
  }

  function renderMeta(job) {
    const fs = [["Job ID", job.id], ["Name", job.name], ["Description", job.description], ["Status", job.status], ["Submitted", fmtTime(job.submitted)], ["Started", fmtTime(job.started)], ["Finished", fmtTime(job.finished)], ["Pinned", job.pinned ? "yes" : ""], ["Targets", job.targets], ["Inputs", job.inputs], ["Options", job.options], ["Git Commit", job.git_commit], ["Git Dirty", job.git_dirty_hash], ["Host", job.client_host]].filter(([, v]) => v && v !== "{}" && v !== "[]");
    let html = '<div class="meta-grid">' + (job.error ? `<div class="err-box">${esc(job.error)}</div>` : "");
    for (const [k, v] of fs) html += `<div class="mk">${esc(k)}</div><div class="mv">${esc(v)}</div>`;
    return html + "</div>";
  }

  function renderStage() {
    const job = currentJob(), s = currentSyms(), tb = document.querySelector(".tabs-bar");
    if (tb) tb.style.display = state.view === "code" ? "" : "none";
    $("sbLeft").textContent = job ? `${job.id} · ${job.status}` : "";
    const metaR = [job ? `${Object.keys(s.tables || {}).length} tables · ${Object.keys(s.ops || {}).length} ops` : "", state.cacheSummary && window.FG_CACHE ? `${window.FG_CACHE.fmtBytes(state.cacheSummary.total_bytes)} cached` : ""].filter(Boolean).join(" · ");
    if (metaR) $("sbRight").textContent = metaR;
    if (state.view === "fleet") {
      window.FG_MONACO?.dispose();
      return window.FG_FLEET.render($("mainStage"), state.liveData, state.liveState || window.FG_LIVE.getState(), { onToggleLive: () => window.FG_LIVE.toggle(), onRefresh: () => window.FG_LIVE.pollNow(), onOpenJob: (jid, v) => { state.selectedId = jid; state.view = "code"; state.tab = v === "dag" ? "dag" : "tlane"; render(); ensureInspect(jid); }, onCancelJob: (jid) => window.FG_LIVE.cancelJob(jid) });
    }
    if (state.view === "cache") {
      window.FG_MONACO?.dispose();
      if (!state.cacheSummary) loadCacheSummary();
      return window.FG_CACHE.renderCacheView($("mainStage"), state.cacheSummary, (p) => loadCacheSummary(p));
    }
    const isAssets = state.view === "assets";
    if (!isAssets) window.FG_ASSETS?.deactivate?.();
    $("sideAssets").style.display = isAssets ? "flex" : "none";
    [".runs-pane", "#resRuns", ".outline-pane"].forEach((s) => { document.querySelector(s).style.display = isAssets ? "none" : ""; });
    if (isAssets) {
      window.FG_MONACO?.dispose();
      const go = (j, t, tbl) => { if (j) state.selectedId = j; state.view = "code"; state.tab = t || "tlane"; state.focusDataTable = tbl || null; state.focusSqlTable = null; state.flashLine = null; state.planResult = null; render(); if (state.selectedId) ensureInspect(state.selectedId); };
      return window.FG_ASSETS.render($("mainStage"), state.focusAsset, { onOpenJob: (j) => go(j, "tlane"), onBrowseData: (j, t) => go(j, "data", t), onTraceRow: (j, t, id) => window.FG_SQL.openTraceModal($("traceModal"), j, t, id), onSelectAsset: (n) => { state.focusAsset = n; syncUrl(); }, cacheSummary: () => state.cacheSummary, onHoverToken: (j, tok, ev) => { if (j && state.selectedId !== j) state.selectedId = j; handleHoverMove(tok ? { dataset: { kind: tok.kind, name: tok.name, table: tok.tbl }, _k: `${tok.kind}:${tok.tbl}:${tok.name}` } : null, ev); }, onHoverLeave: (now) => scheduleHideHover(now), onLens: (act, t, x) => handleLensClick({ dataset: { cl: act, target: t, kind: x?.kind, key: x?.key, pinned: x?.pinned ? "1" : "0" } }) });
    }
    if (state.view === "sql") {
      window.FG_MONACO?.dispose();
      window.FG_EXPLORER.renderSql($("mainStage"), job?.id || "", s, state.focusSqlTable, { onTraceRow: (tbl, rowId) => job && window.FG_SQL.openTraceModal($("traceModal"), job.id, tbl, rowId) });
      state.focusSqlTable = null; return;
    }
    if (!job) { window.FG_MONACO?.dispose(); $("mainStage").innerHTML = '<div class="empty">Select a run to inspect.</div>'; return; }
    if (state.tab === "tvar" && !job.tvar) state.tab = "tlane";
    $("btnResetBuf").style.display = isDirty(job) ? "" : "none";
    $("btnRunBuf").disabled = !job || state.busyRun;
    if (state.tab === "dag") {
      window.FG_MONACO?.dispose(); if (!state.cacheSummary) loadCacheSummary();
      if (state.inflightInspect[job.id] && !state.syms[job.id]) return;
      window.FG_DAG.render($("mainStage"), currentSyms(), state.focusDagNode, {
        onGotoLine: (ln) => jumpToLine("tlane", ln), onOpenPy: (p, l) => openPySource(p, l),
        onOpenData: (tbl) => { state.focusDataTable = tbl; state.focusSqlTable = null; state.view = "code"; state.tab = "data"; render(); },
        onOpenSql: (tbl) => { state.focusSqlTable = tbl; state.focusDataTable = null; state.view = "sql"; render(); },
        onPinCache: async (cp, tbl) => { await window.FG_CACHE.postJson(cp.pinned ? "/api/cache/unpin" : "/api/cache/pin", { kind: cp.kind, key: cp.key, label: tbl }); await loadCacheSummary(); },
      }, state.cacheSummary, state.liveData, job.id);
      state.focusDagNode = null; return;
    }
    if (state.tab === "data") { window.FG_MONACO?.dispose(); window.FG_EXPLORER.render($("mainStage"), job.id, currentSyms(), state.focusDataTable, state.focusSqlTable, { onTraceRow: (tbl, rowId) => window.FG_SQL.openTraceModal($("traceModal"), job.id, tbl, rowId) }); state.focusDataTable = null; state.focusSqlTable = null; return; }
    if (state.tab === "all") { window.FG_MONACO?.dispose(); return window.FG_SANDBOX.renderAllCode($("mainStage"), job, currentSyms(), { onOpenPy: (p, l) => openPySource(p, l) }); }
    if (state.tab === "meta") { window.FG_MONACO?.dispose(); $("mainStage").innerHTML = renderMeta(job); return; }
    const pyTab = state.pyTabs.find((p) => p.id === state.tab);
    if (pyTab) return window.FG_MONACO.mount($("mainStage"), pyTab.content, { jobId: job.id, tabKey: pyTab.name, lang: "python", syms: currentSyms(), inlayHints: false, flashLine: state.flashLine, editable: false });
    if (state.compareMode && compareJob()) { window.FG_MONACO?.dispose(); $("mainStage").innerHTML = renderDiff(compareJob()[state.tab], job[state.tab], currentSyms(), state.find); return; }
    const pi = $("planInline");
    if (pi) {
      const pr = state.planResult, items = state.cacheSummary?.items || [];
      pi.style.display = pr ? "inline-flex" : "none";
      let cRows = 0, rRows = 0;
      for (const e of pr?.entries || []) {
        const cm = (e.edge_hash && items.find((i) => i.hash === e.edge_hash)) || (e.op_name && items.find((i) => i.op_name === e.op_name)), st = String(e.status || "").toLowerCase();
        if (st === "cached") cRows += cm?.cells || 0; else if (st.startsWith("stale")) rRows += cm?.cells || 0;
      }
      pi.innerHTML = pr ? `<span style="color:var(--ok)">${pr.cached || 0} cached${cRows ? ` (${cRows.toLocaleString()}r)` : ""}</span>${pr.stale ? `<span style="color:var(--warn)">${pr.stale} recompute${rRows ? ` (${rRows.toLocaleString()}r)` : ""}</span>` : ""}${pr.new_nodes ? `<span style="color:var(--accent)">${pr.new_nodes} new</span>` : ""}` : "";
    }
    const draft = getDraft(job);
    const isHistorical = !isDirty(job);
    window.FG_MONACO.mount($("mainStage"), draft[state.tab] ?? "", {
      jobId: job.id, tabKey: state.tab, lang: "lane", syms: currentSyms(), inlayHints: state.inlayHints,
      flashLine: state.flashLine, cacheSummary: state.cacheSummary, editable: true, savedText: job[state.tab] ?? "",
      isHistorical, planEntries: isHistorical ? null : (state.planResult?.entries || null),
      onOpenPy: (p, l) => openPySource(p, l),
      onLens: (act, t, extra) => handleLensClick({ dataset: { cl: act, target: t, kind: extra?.kind, key: extra?.key, pinned: extra?.pinned ? "1" : "0" } }),
      onHoverToken: (tok, ev) => handleHoverMove(tok ? { dataset: { kind: tok.kind, name: tok.name, table: tok.tbl }, _k: `${tok.kind}:${tok.tbl}:${tok.name}` } : null, ev),
      onHoverLeave: (now) => scheduleHideHover(now),
      onChange: (v) => { scheduleHideHover(true); draft[state.tab] = v; $("btnResetBuf").style.display = isDirty(job) ? "" : "none"; scheduleAutoPlan(400); },
    });
  }

  function render() {
    document.querySelectorAll(".act-btn").forEach((b) => b.classList.toggle("active", b.dataset.view === state.view));
    renderRuns(); renderOutline(); renderTabs(); renderStage(); syncUrl();
    const j = currentJob();
    $("btnPin").textContent = j && j.pinned ? "Unpin" : "Pin";
    $("btnPin").classList.toggle("active", Boolean(j && j.pinned));
    $("btnSysJobs")?.classList.toggle("active", state.showSysJobs);
  }
  function positionHoverCard(card, ev) {
    const pad = 12, w = card.offsetWidth, h = card.offsetHeight;
    let x = ev.clientX + 14, y = ev.clientY + 14;
    if (x + w + pad > window.innerWidth) x = Math.max(pad, window.innerWidth - w - pad);
    if (y + h + pad > window.innerHeight) { const above = ev.clientY - h - 12; y = above >= pad ? above : Math.max(pad, window.innerHeight - h - pad); }
    card.style.left = x + "px"; card.style.top = y + "px";
  }

  async function showHover(el, ev) {
    const reqId = ++state.hoverReqId, card = $("hoverCard"), kind = el.dataset.kind, name = el.dataset.name, tbl = el.dataset.table;
    const sampleKey = (kind === "table" || kind === "value") ? `${state.selectedId}:${name}` : (kind === "column" ? `${state.selectedId}:${tbl}.${name}` : null);
    const opObj = kind === "op" ? currentSyms().ops[name] : null;
    const html = buildHoverHtml(kind, name, tbl, currentSyms(), sampleKey ? state.samples[sampleKey] : null);
    if (!html) return;
    card.innerHTML = html; card.style.display = "block"; positionHoverCard(card, ev);
    if (opObj?.source) {
      const snip = await window.FG_SANDBOX.fetchPySnippet(state.selectedId, opObj.source, opObj.py_line);
      if (snip && reqId === state.hoverReqId && $("hcOpCode")) { $("hcOpCode").innerHTML = window.FG_EDITOR.highlightPySnippet(snip); positionHoverCard(card, ev); }
      return;
    }
    if (sampleKey && !state.samples[sampleKey]) {
      const url = (kind === "table" || kind === "value") ? `/api/jobs/${encodeURIComponent(state.selectedId)}/sample?table=${encodeURIComponent(name)}&limit=5` : `/api/jobs/${encodeURIComponent(state.selectedId)}/sample?table=${encodeURIComponent(tbl)}&column=${encodeURIComponent(name)}&limit=5`;
      try {
        const res = await fetch(url), data = res.ok ? await res.json() : { note: `HTTP ${res.status}`, rows: [], columns: [], total_rows: 0 };
        if (res.ok && !data.note) state.samples[sampleKey] = data;
        if (reqId === state.hoverReqId && $("hcSample")) { $("hcSample").innerHTML = renderSampleHtml(data); positionHoverCard(card, ev); }
      } catch (err) { if (reqId === state.hoverReqId && $("hcSample")) $("hcSample").innerHTML = `<div class="hc-src">${esc(err)}</div>`; }
    }
  }
  let hideTimer = null, dwellTimer = null, lastHovEl = null;
  function scheduleHideHover(now) { clearTimeout(dwellTimer); clearTimeout(hideTimer); if (now) { $("hoverCard").style.display = "none"; lastHovEl = null; } else hideTimer = setTimeout(() => { $("hoverCard").style.display = "none"; lastHovEl = null; }, 220); }
  function handleHoverMove(el, ev) {
    if (!el) { clearTimeout(dwellTimer); if (lastHovEl) { lastHovEl = null; scheduleHideHover(); } return; }
    clearTimeout(hideTimer); const k = el._k || `${el.dataset.kind}:${el.dataset.table}:${el.dataset.name}`;
    if (k !== lastHovEl) { clearTimeout(dwellTimer); dwellTimer = setTimeout(() => { lastHovEl = k; showHover(el, ev); }, ev?.altKey ? 0 : 400); }
  }
  function handleLensClick(cl) {
    const act = cl.dataset.cl, tgt = cl.dataset.target;
    if (act === "preview") { state.focusDataTable = tgt; state.focusSqlTable = null; state.view = "code"; state.tab = "data"; render(); }
    else if (act === "dag") { state.focusDagNode = tgt; state.view = "code"; state.tab = "dag"; render(); }
    else if (act === "sql") { state.focusSqlTable = tgt; state.focusDataTable = null; state.view = "sql"; render(); }
    else if (act === "pin" && cl.dataset.key) window.FG_CACHE.postJson(cl.dataset.pinned === "1" ? "/api/cache/unpin" : "/api/cache/pin", { kind: cl.dataset.kind, key: cl.dataset.key, label: tgt }).then(() => loadCacheSummary());
  }
  $("hoverCard").addEventListener("mouseenter", () => clearTimeout(hideTimer));
  $("hoverCard").addEventListener("mouseleave", () => { $("hoverCard").style.display = "none"; lastHovEl = null; });
  $("hoverCard").addEventListener("click", async (e) => {
    const lnk = e.target.closest(".hc-link"); if (!lnk) return;
    $("hoverCard").style.display = "none";
    if (lnk.dataset.pinOp || lnk.dataset.pinTbl) {
      if (!state.cacheSummary) await loadCacheSummary();
      const items = state.cacheSummary?.items || [], hit = lnk.dataset.pinOp ? items.find((i) => i.op_name === lnk.dataset.pinOp) : items.find((i) => i.label === lnk.dataset.pinTbl || (i.kind === "edge" && i.runs.includes(state.selectedId)));
      if (hit) { await window.FG_CACHE.postJson("/api/cache/pin", { kind: hit.kind, key: hit.key, label: lnk.dataset.pinLbl || lnk.dataset.pinTbl || hit.label }); $("sbRight").textContent = `Pinned ${lnk.dataset.pinLbl || lnk.dataset.pinTbl || hit.key}`; loadCacheSummary(); }
      else $("sbRight").textContent = "No cached edge found to pin";
      return;
    }
    if (lnk.dataset.openData) { state.focusDataTable = lnk.dataset.openData; state.focusSqlTable = null; state.view = "code"; state.tab = "data"; render(); return; }
    if (lnk.dataset.openSql) { state.focusSqlTable = lnk.dataset.openSql; state.focusDataTable = null; state.view = "sql"; render(); return; }
    if (lnk.dataset.openDag) { state.focusDagNode = lnk.dataset.openDag; state.view = "code"; state.tab = "dag"; render(); return; }
    if (lnk.dataset.goto === "py") openPySource(lnk.dataset.path, Number(lnk.dataset.line));
    else jumpToLine(lnk.dataset.goto === "tvar" ? "tvar" : "tlane", Number(lnk.dataset.line));
  });
  function openCommandPalette() {
    const s = currentSyms(), items = [
      ...[["Data Assets", "assets", "1"], ["Runs", "code", "2"], ["SQL Console", "sql", "3"], ["Cache", "cache", "4"], ["Fleet & Workers", "fleet", "5"]].map(([l, v, k]) => ({ label: `View: ${l}`, sub: k, run: () => { state.view = v; render(); } })),
      { label: "Run Tab: Lineage", sub: "dag", run: () => { state.view = "code"; state.tab = "dag"; render(); } }, { label: "Run Tab: Data", sub: "data", run: () => { state.view = "code"; state.tab = "data"; render(); } },
      { label: "Check (--strict)", sub: "check", run: () => runBuf("check") }, { label: "Run Pipeline", sub: "run", run: () => runBuf("run") },
      { label: "Export Bundle (.zip)", sub: "zip", run: () => { const j = currentJob(); if (j) window.location.href = `/api/jobs/${encodeURIComponent(j.id)}/bundle`; } },
      { label: "Toggle Logs Drawer", sub: "logs", run: () => $("btnLogs").click() }, { label: "Toggle Errors Drawer", sub: "errors", run: () => $("btnErrors").click() }, { label: "Toggle Live Polling", sub: "live", run: () => $("btnLive").click() },
      ...Object.entries(s.tables || {}).map(([k, v]) => ({ label: `Table: ${k}`, sub: `${v.kind} :${v.line}`, run: () => jumpToLine("tlane", v.line) })),
      ...Object.entries(s.ops || {}).map(([k, v]) => ({ label: `Op: ${k}`, sub: `${v.py_name}:${v.py_line}`, run: () => openPySource(v.source, v.py_line) })),
      ...state.jobs.slice(0, 20).map((j) => ({ label: `Run: ${j.name || j.id}`, sub: j.status, run: () => { state.selectedId = j.id; render(); ensureInspect(j.id); } })),
    ];
    window.FG_SANDBOX.openPalette($("cmdModal"), items);
  }
  window.addEventListener("keydown", (e) => {
    if ((e.ctrlKey || e.metaKey) && { k: 1, b: 1, j: 1 }[e.key.toLowerCase()]) { e.preventDefault(); ({ k: openCommandPalette, b: () => $("btnSideToggle").click(), j: () => $("btnDrawerToggle").click() }[e.key.toLowerCase()])(); return; }
    if (e.key === "Escape") { ["hoverCard", "traceModal", "cmdModal"].forEach((id) => { $(id).style.display = "none"; }); return; }
    if (["INPUT", "TEXTAREA", "SELECT"].includes(document.activeElement?.tagName)) return;
    const v = { "1": "assets", "2": "code", "3": "sql", "4": "cache", "5": "fleet" }[e.key];
    if (v) { state.view = v; render(); return; }
    if ((e.key === "j" || e.key === "k") && state.jobs.length) {
      const vis = window.FG_SANDBOX.filterJobsByRef(state.showSysJobs ? state.jobs : state.jobs.filter((j) => !isSysJob(j)), state.refs, state.activeRef); if (!vis.length) return;
      const idx = Math.max(0, vis.findIndex((x) => x.id === state.selectedId));
      state.selectedId = vis[e.key === "j" ? Math.min(vis.length - 1, idx + 1) : Math.max(0, idx - 1)].id;
      state.planResult = null; window.FG_LIVE?.pollNow(); render(); ensureInspect(state.selectedId); scheduleAutoPlan(0);
    }
  });

  async function loadData() {
    try {
      const [mRes, jRes, rRes] = await Promise.all([fetch("/api/meta"), fetch("/api/jobs"), fetch("/api/refs")]);
      if (!mRes.ok || !jRes.ok) throw new Error(`HTTP ${mRes.status}/${jRes.status}`);
      const meta = await mRes.json(), data = await jRes.json(), refData = rRes.ok ? await rRes.json() : { refs: [] };
      const ps = $("projectSelect");
      if (ps) {
        const list = meta.projects || [meta.project], active = meta.project_filter || meta.project;
        ps.innerHTML = list.map((p) => `<option value="${esc(p)}">${esc(p)}</option>`).join("") + '<option value="__all__">All projects</option>';
        ps.value = active; ps.title = `${meta.project} · ${meta.store}`;
        if (!ps.dataset.bound) { ps.dataset.bound = "1"; ps.onchange = async () => { await fetch("/api/project", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ project: ps.value }) }); state.selectedId = null; state.activeRef = null; state.syms = {}; state.samples = {}; state.cacheSummary = null; state.planResult = null; window.FG_ASSETS?.invalidate?.(); loadData(); }; }
      }
      state.liveJobs = new Set(meta.live_jobs || []); state.jobs = data.jobs || []; state.refs = refData.refs || [];
      window.FG_SANDBOX.syncRefs($("branchSelect"), $("btnCompareMain"), state, {
        onSelect: () => { state.planResult = null; render(); ensureInspect(state.selectedId); scheduleAutoPlan(0); },
        onCompare: (q) => { window.FG_EXPLORER.setQuery(q, "system"); state.view = "sql"; render(); },
      });
      if (state.selectedId && !state.jobs.some((j) => j.id === state.selectedId)) state.selectedId = null;
      if (!state.selectedId) state.selectedId = window.FG_SANDBOX.defaultJobForRef(state.jobs, state.refs, state.activeRef, isSysJob);
      else if (state.activeRef && !window.FG_SANDBOX.filterJobsByRef(state.jobs, state.refs, state.activeRef).some((j) => j.id === state.selectedId)) { state.activeRef = ""; if ($("branchSelect")) $("branchSelect").value = ""; }
      if (state.selectedId && isSysJob(currentJob() || {})) state.showSysJobs = true;
      render(); if (state.selectedId) { ensureInspect(state.selectedId); scheduleAutoPlan(0); } loadCacheSummary();
      if (state.initPyPath && state.selectedId) { const pp = state.initPyPath; state.initPyPath = null; openPySource(pp, state.flashLine || 1); }
    } catch (err) { $("sbRight").textContent = `Load error: ${err}`; }
  }
  const activeBranch = () => { const r = (state.refs || []).find((x) => x.name === state.activeRef && x.kind === "branch"); return r ? r.short : null; };
  async function runBuf(mode) {
    const job = currentJob(); if (!job || state.busyRun) return;
    state.busyRun = true; renderStage();
    try {
      const res = await window.FG_SANDBOX.runAction(getDraft(job), mode, activeBranch());
      if (mode === "plan" && res.ok) { state.planResult = res.data; state.view = "code"; state.tab = "tlane"; }
      else if (mode === "run" && res.ok && res.data.job_id) { state.planResult = null; $("sbRight").textContent = `Submitted ${res.data.job_id}`; setTimeout(() => { state.selectedId = res.data.job_id; state.syms = {}; state.samples = {}; loadData(); }, 900); }
      else window.FG_PANEL.showResult($("bottomPanel"), mode === "run" ? "check" : mode, res.data, { onToggle: syncDrawerBtns });
    } finally { state.busyRun = false; renderStage(); }
  }
  let autoPlanTimer = null, planReqId = 0;
  function scheduleAutoPlan(delayMs) {
    clearTimeout(autoPlanTimer);
    autoPlanTimer = setTimeout(async () => {
      const job = currentJob(); if (!job || !job.tlane) { state.planResult = null; return; }
      const reqId = ++planReqId;
      try { const res = await window.FG_SANDBOX.runAction(getDraft(job), "plan", activeBranch()); if (reqId === planReqId && state.selectedId === job.id && res.ok && res.data && !res.data.error) { state.planResult = res.data; if (state.view === "code") renderStage(); } } catch {}
    }, delayMs);
  }
  document.querySelectorAll(".act-btn").forEach((b) => { b.onclick = () => { state.view = b.dataset.view; render(); }; });
  $("runFilter").oninput = (e) => { state.filter = e.target.value; renderRuns(); }; $("btnRunBuf").onclick = () => runBuf("run"); $("btnCmd").onclick = () => openCommandPalette();
  $("btnResetBuf").onclick = () => { const j = currentJob(); if (j) { delete state.drafts[j.id]; renderStage(); scheduleAutoPlan(0); } };
  $("btnRefresh").onclick = () => { state.syms = {}; state.samples = {}; window.FG_ASSETS?.invalidate?.(); loadData(); if (window.FG_PANEL.isOpen() && state.selectedId) window.FG_PANEL.load($("bottomPanel"), state.selectedId); };
  $("btnInlay").onclick = () => { state.inlayHints = !state.inlayHints; $("btnInlay").classList.toggle("active", state.inlayHints); $("moreMenu").style.display = "none"; renderStage(); };
  $("btnMore").onclick = (e) => { e.stopPropagation(); const m = $("moreMenu"); m.style.display = m.style.display === "none" ? "flex" : "none"; };
  document.addEventListener("click", (e) => { if (!e.target.closest(".more-wrap")) $("moreMenu").style.display = "none"; });
  const syncDrawerBtns = (open, tab) => { [["btnLogs", "logs"], ["btnErrors", "errors"], ["btnCalls", "calls"]].forEach(([id, t]) => $(id).classList.toggle("active", open && tab === t)); $("btnDrawerToggle").classList.toggle("active", open); };
  [["btnLogs", "logs"], ["btnErrors", "errors"], ["btnCalls", "calls"]].forEach(([id, t]) => { $(id).onclick = () => window.FG_PANEL.toggle($("bottomPanel"), state.selectedId, { onToggle: syncDrawerBtns }, undefined, t); });
  $("btnDrawerToggle").onclick = () => window.FG_PANEL.toggle($("bottomPanel"), state.selectedId, { onToggle: syncDrawerBtns });
  const wb = document.querySelector(".workbench"), applySide = (c) => { wb.classList.toggle("side-collapsed", c); $("btnSideToggle").classList.toggle("active", !c); localStorage.setItem("fg_side_col", c ? "1" : "0"); };
  applySide(localStorage.getItem("fg_side_col") === "1"); $("btnSideToggle").onclick = () => applySide(!wb.classList.contains("side-collapsed"));
  $("btnPin").onclick = async () => { const j = currentJob(); if (!j) return; try { const d = await window.FG_CACHE.postJson(j.pinned ? "/api/cache/unpin" : "/api/cache/pin", { kind: "job", key: j.id }); $("sbRight").textContent = d.pinned ? `Pinned ${j.id}` : `Unpinned ${j.id}`; state.cacheSummary = null; loadData(); } catch (err) { $("sbRight").textContent = `Pin error: ${err}`; } };
  $("btnTag").onclick = async () => { const j = currentJob(); const tag = j && window.prompt(`Tag for ${j.id}:`, "v1"); if (!tag) return; try { const r = await fetch(`/api/jobs/${encodeURIComponent(j.id)}/tag`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ tag }) }); const d = await r.json(); $("sbRight").textContent = r.ok ? `Tagged ${j.id} as ${tag}` : `Tag failed: ${d.error}`; } catch (err) { $("sbRight").textContent = `Tag error: ${err}`; } };
  $("btnSysJobs").onclick = () => { state.showSysJobs = !state.showSysJobs; $("btnSysJobs").classList.toggle("active", state.showSysJobs); renderRuns(); syncUrl(); };
  $("btnLiveTblRuns").classList.toggle("active", state.onlyLiveRuns); $("btnLiveTblRuns").onclick = () => { state.onlyLiveRuns = !state.onlyLiveRuns; $("btnLiveTblRuns").classList.toggle("active", state.onlyLiveRuns); renderRuns(); syncUrl(); };
  $("btnLive").onclick = () => window.FG_LIVE.toggle(); $("btnCompare").onclick = () => { state.compareMode = !state.compareMode; if (!state.compareMode) state.compareId = null; $("btnCompare").classList.toggle("active", state.compareMode); render(); };
  function onLiveTick(data, ls) {
    state.liveData = data; state.liveState = ls;
    const b = $("btnLive"), eb = $("btnErrors"), ec = Object.values((data?.error_counts && data.error_counts[state.selectedId]) || {}).reduce((s, n) => s + Number(n || 0), 0);
    if (b) { b.textContent = ls.enabled ? (ls.activeCount ? `● Live (${ls.activeCount})` : "● Live") : "○ Paused"; b.classList.toggle("is-active", ls.enabled); }
    if (eb) { eb.textContent = `⊗ ${ec} ${ec === 1 ? "error" : "errors"}`; eb.classList.toggle("has-err", ec > 0); }
    if (data && Array.isArray(data.jobs) && state.jobs.slice(0, 10).map((j) => `${j.id}:${j.status}`).join(",") !== data.jobs.slice(0, 10).map((j) => `${j.id}:${j.status}`).join(",")) loadData();
    if (state.view === "fleet") renderStage(); else if (state.view === "code" && state.tab === "dag") window.FG_DAG.updateLive(data);
    if (ls.activeCount && window.FG_PANEL.isOpen() && state.selectedId) window.FG_PANEL.load($("bottomPanel"), state.selectedId);
  }
  if (window.FG_RESIZE) window.FG_RESIZE.initShell();
  loadData(); window.FG_LIVE.start({ getJobId: () => state.selectedId, onData: onLiveTick }); setTimeout(() => window.FG_GRAPH_LAYOUT?.preload?.(), 400);
})();
