/* Unified Fieldgraph Workbench Controller (Git History + Code/Graph + Scalable Inspector + SQL) */
(() => {
  const { esc, quickExtractSyms } = window.FG_EDITOR;
  const $ = (id) => document.getElementById(id);
  const fmtBytes = window.FG_WB_STORAGE.fmtBytes;
  const fmtUsd = window.FG_WB_STORAGE.fmtUsd;

  const state = {
    jobs: [], refs: [], liveJobs: new Set(), store: "", project: "",
    selectedId: null, activeRef: null, compareVal: "",
    centerMode: "code", fileTab: "tlane", pyTabs: [], drafts: {},
    inspTab: "rows", inspTarget: { kind: "table", table: null, column: null, opName: null },
    filter: "", onlyLive: false, showSys: false, busyRun: false, sqlOpen: false,
    syms: {}, telemetry: {}, inflight: {}, planResult: null, cacheSummary: null,
    liveData: null, liveState: null, lastRowCount: null, flashLine: null,
  };

  const currentJob = () => state.jobs.find((j) => j.id === state.selectedId) || null;
  const isSysJob = (j) => /^compact\s+/i.test(j.name || "") || (!j.tlane && String(j.targets || "").includes("fg."));
  const currentSyms = () => {
    if (state.syms[state.selectedId]) return state.syms[state.selectedId];
    const j = currentJob();
    return j?.tlane ? quickExtractSyms(j.tlane) : { tables: {}, ops: {}, types: {}, values: {}, dag: { edges: [] } };
  };
  const getDraft = (j) => (!j ? { tlane: "", trun: "", tvar: "" } : (state.drafts[j.id] ||= { tlane: j.tlane || "", trun: j.trun || "", tvar: j.tvar || "" }));
  const isDirty = (j) => { const d = j && state.drafts[j.id]; return Boolean(d && (d.tlane !== (j.tlane || "") || d.trun !== (j.trun || "") || d.tvar !== (j.tvar || ""))); };
  const activeRefObj = () => (state.refs || []).find((r) => r.name === state.activeRef) || null;

  function resolveCompareTarget() {
    if (!state.compareVal) return null;
    if (state.compareVal.startsWith("ref:")) {
      const name = state.compareVal.slice(4), r = (state.refs || []).find((x) => x.name === name);
      if (!r) return null;
      return { label: r.short, refShort: r.short, job: state.jobs.find((j) => j.id === r.run_id) || null };
    }
    if (state.compareVal.startsWith("job:")) {
      const jid = state.compareVal.slice(4), j = state.jobs.find((x) => x.id === jid);
      return j ? { label: j.name || j.id, refShort: null, job: j } : null;
    }
    return null;
  }

  function pickDefaultTarget() {
    const s = currentSyms(), tbls = Object.keys(s.tables || {}), ops = Object.keys(s.ops || {});
    if (state.inspTarget.table && s.tables?.[state.inspTarget.table]) return;
    if (state.inspTarget.opName && s.ops?.[state.inspTarget.opName]) return;
    if (tbls.length) state.inspTarget = { kind: "table", table: tbls[0], column: null, opName: null };
    else if (ops.length) state.inspTarget = { kind: "op", table: null, column: null, opName: ops[0] };
    else state.inspTarget = { kind: "table", table: null, column: null, opName: null };
  }

  function selectTarget(tgt, switchTab) {
    state.inspTarget = { kind: tgt.kind || "table", table: tgt.table ?? state.inspTarget.table, column: tgt.column ?? null, opName: tgt.opName ?? null };
    if (switchTab) state.inspTab = switchTab;
    else if (tgt.kind === "op" && state.inspTab === "rows") state.inspTab = "op";
    else if ((tgt.kind === "table" || tgt.kind === "column") && state.inspTab === "op") state.inspTab = "rows";
    state.lastRowCount = null;
    renderSymbolStrip();
    renderInspector();
  }

  async function ensureJobDetails(jobId) {
    if (!jobId || state.inflight[jobId]) return;
    state.inflight[jobId] = true;
    try {
      const [iRes, tRes] = await Promise.all([
        state.syms[jobId] ? Promise.resolve(null) : fetch(`/api/jobs/${encodeURIComponent(jobId)}/inspect`),
        state.telemetry[jobId] ? Promise.resolve(null) : fetch(`/api/jobs/${encodeURIComponent(jobId)}/telemetry`),
      ]);
      if (iRes?.ok) state.syms[jobId] = await iRes.json();
      if (tRes?.ok) state.telemetry[jobId] = await tRes.json();
      if (state.selectedId === jobId) { pickDefaultTarget(); renderCenter(); renderInspector(); }
    } catch (err) { $("sbRight").textContent = `Inspect error: ${err}`; }
    finally { delete state.inflight[jobId]; }
  }

  async function loadCacheSummary(pricing) {
    try {
      const qs = pricing ? `?storage_usd_per_gb_month=${encodeURIComponent(pricing.storage_usd_per_gb_month)}&cpu_usd_per_hr=${encodeURIComponent(pricing.cpu_usd_per_hr)}&gpu_usd_per_hr=${encodeURIComponent(pricing.gpu_usd_per_hr)}` : "";
      const r = await fetch(`/api/cache/summary${qs}`);
      if (!r.ok) return;
      state.cacheSummary = await r.json();
      $("storageBadge").textContent = `${fmtBytes(state.cacheSummary.total_bytes)} · ${fmtUsd(state.cacheSummary.total_storage_usd_mo)}/mo`;
      if ($("storagePopover").style.display !== "none") renderStoragePop();
      renderInspectorHeader();
    } catch {}
  }

  function renderStoragePop() { window.FG_WB_STORAGE.renderStorage($("storagePopover"), state.cacheSummary, { onReload: (p) => loadCacheSummary(p), onStatus: (m) => { $("sbRight").textContent = m; } }); }
  function renderWorkersPop() { window.FG_WB_STORAGE.renderWorkers($("workersPopover"), state.liveData, state.liveState || window.FG_LIVE.getState(), { onToggleLive: () => window.FG_LIVE.toggle(), onOpenJob: (id) => { closePopovers(); selectCommit(id); }, onCancelJob: (id) => window.FG_LIVE.cancelJob(id) }); }

  function renderCompareSelect() { window.FG_WB_STORAGE.renderCompareSelect(state, isSysJob, resolveCompareTarget); }

  function renderHistory() { window.FG_WB_STORAGE.renderHistory(state, state.refs, resolveCompareTarget()?.job?.id || null, isSysJob, selectCommit); }

  function renderSymbolStrip() {
    const s = currentSyms(), el = $("symbolStrip");
    const tbls = Object.entries(s.tables || {}), ops = Object.entries(s.ops || {});
    if (!tbls.length && !ops.length) { el.innerHTML = '<span class="wb-mono">No symbols in this commit</span>'; return; }
    el.innerHTML = tbls.map(([k, v]) => {
      const act = state.inspTarget.kind !== "op" && state.inspTarget.table === k;
      return `<button class="wb-sym-chip ${act ? "active" : ""}" data-sym-t="${esc(k)}" title="Inspect table ${esc(k)} (line ${v.line || 1})"><span class="k k-tbl">${v.kind === "view" ? "V" : "T"}</span>${esc(k)}</button>`;
    }).join("") + (ops.length ? '<span class="wb-sep">│</span>' + ops.map(([k, v]) => {
      const act = state.inspTarget.kind === "op" && state.inspTarget.opName === k;
      return `<button class="wb-sym-chip ${act ? "active" : ""}" data-sym-o="${esc(k)}" title="Inspect op ${esc(k)}"><span class="k k-op">f</span>${esc(k)}${v.version ? `<span style="opacity:.6">v${v.version}</span>` : ""}</button>`;
    }).join("") : "");
    el.querySelectorAll("[data-sym-t]").forEach((b) => { b.onclick = () => selectTarget({ kind: "table", table: b.dataset.symT, column: null, opName: null }, "rows"); });
    el.querySelectorAll("[data-sym-o]").forEach((b) => { b.onclick = () => selectTarget({ kind: "op", opName: b.dataset.symO }, "op"); });
  }

  function renderCenter() {
    const job = currentJob(), s = currentSyms();
    $("modeCode").classList.toggle("active", state.centerMode === "code");
    $("modeGraph").classList.toggle("active", state.centerMode === "graph");
    $("btnPinCommit").textContent = job?.pinned ? "Unpin" : "Pin";
    $("btnPinCommit").classList.toggle("active", Boolean(job?.pinned));
    $("btnResetDraft").style.display = isDirty(job) ? "" : "none";
    $("btnRun").disabled = !job || state.busyRun;

    const files = job ? [
      { id: "tlane", label: "pipeline.tlane" },
      ...(job.trun ? [{ id: "trun", label: "fg.toml / .trun" }] : []),
      ...(job.tvar ? [{ id: "tvar", label: "vars" }] : []),
      ...state.pyTabs.map((p) => ({ id: p.id, label: p.name, closable: true })),
    ] : [];
    $("fileTabs").style.display = state.centerMode === "code" ? "flex" : "none";
    $("fileTabs").innerHTML = files.map((f) => `<button class="wb-ftab ${state.fileTab === f.id ? "active" : ""}" data-ftab="${esc(f.id)}">${esc(f.label)}${f.closable ? `<span data-fclose="${esc(f.id)}"> ×</span>` : ""}</button>`).join("");
    $("fileTabs").querySelectorAll("[data-ftab]").forEach((b) => {
      b.onclick = (e) => {
        if (e.target.dataset.fclose) {
          state.pyTabs = state.pyTabs.filter((x) => x.id !== e.target.dataset.fclose);
          if (state.fileTab === e.target.dataset.fclose) state.fileTab = "tlane";
          return renderCenter();
        }
        state.fileTab = b.dataset.ftab; renderCenter();
      };
    });

    const pr = state.planResult, pill = $("planPill"), ban = $("actionBanner");
    if (pr && job) {
      pill.style.display = "inline-flex";
      pill.innerHTML = `<span style="color:var(--ok)">✓ ${pr.cached || 0}</span>${pr.stale ? `<span style="color:var(--warn)">◐ ${pr.stale} stale</span>` : ""}${pr.new_nodes ? `<span style="color:var(--accent)">+${pr.new_nodes} new</span>` : ""}`;
    } else pill.style.display = "none";
    if (isDirty(job) && pr && (pr.stale || pr.new_nodes)) {
      ban.style.display = "flex";
      ban.innerHTML = `<span><b>Edited draft:</b> ${pr.stale || 0} stale, ${pr.new_nodes || 0} new node(s) will execute on commit.</span>
        <div style="display:flex;gap:5px"><button class="ghost wb-sm-btn" id="btnBanCheck">Check</button><button class="primary wb-sm-btn" id="btnBanRun">▶ Run &amp; Commit</button></div>`;
      ban.querySelector("#btnBanCheck").onclick = () => runAction("check");
      ban.querySelector("#btnBanRun").onclick = () => runAction("run");
    } else ban.style.display = "none";

    renderSymbolStrip();
    const stage = $("centerStage");
    if (!job) { window.FG_MONACO?.dispose(); stage.innerHTML = '<div class="empty">Select a commit from Git History.</div>'; return; }

    if (state.centerMode === "graph") {
      window.FG_MONACO?.dispose();
      window.FG_DAG.render(stage, s, state.inspTarget.table, {
        onGotoLine: (ln) => { state.centerMode = "code"; state.fileTab = "tlane"; state.flashLine = ln; renderCenter(); },
        onOpenPy: (p, l) => openPyTab(p, l),
        onOpenData: (tbl) => selectTarget({ kind: "table", table: tbl, column: null, opName: null }, "rows"),
        onOpenSql: (tbl) => openSqlForTable(tbl),
        onPinCache: async (cp, tbl) => { await window.FG_CACHE.postJson(cp.pinned ? "/api/cache/unpin" : "/api/cache/pin", { kind: cp.kind, key: cp.key, label: tbl }); loadCacheSummary(); },
      }, state.cacheSummary, state.liveData, job.id);
      return;
    }

    const py = state.pyTabs.find((x) => x.id === state.fileTab);
    if (py) {
      window.FG_MONACO.mount(stage, py.content, { jobId: job.id, tabKey: py.name, lang: "python", syms: s, inlayHints: false, flashLine: state.flashLine, editable: false });
      return;
    }
    const draft = getDraft(job), hist = !isDirty(job);
    window.FG_MONACO.mount(stage, draft[state.fileTab] ?? "", {
      jobId: job.id, tabKey: state.fileTab, lang: "lane", syms: s, inlayHints: true,
      flashLine: state.flashLine, cacheSummary: state.cacheSummary, editable: true, savedText: job[state.fileTab] ?? "",
      isHistorical: hist, planEntries: hist ? null : (state.planResult?.entries || null),
      onOpenPy: (p, l) => openPyTab(p, l),
      onLens: (act, tgt) => {
        if (act === "preview") selectTarget({ kind: "table", table: tgt, column: null, opName: null }, "rows");
        else if (act === "dag") { state.centerMode = "graph"; selectTarget({ kind: "table", table: tgt }); renderCenter(); }
        else if (act === "sql") openSqlForTable(tgt);
      },
      onHoverToken: () => {},
      onChange: (v) => { draft[state.fileTab] = v; $("btnResetDraft").style.display = isDirty(job) ? "" : "none"; schedulePlan(380); },
    });
  }

  function renderInspectorHeader() {
    const t = state.inspTarget, job = currentJob(), tel = state.telemetry[job?.id], errs = (tel?.errors || []).length;
    const isOp = t.kind === "op";
    $("inspKindBadge").textContent = isOp ? "OP" : (t.column ? "COL" : "TABLE");
    $("inspKindBadge").classList.toggle("op", isOp);
    $("inspTitle").textContent = isOp ? (t.opName || "Op") : (t.table ? (t.column ? `${t.table}.${t.column}` : t.table) : "Select a table or op");
    $("errTabBadge").style.display = errs ? "" : "none";
    $("errTabBadge").textContent = String(errs);
    const items = (state.cacheSummary?.items || []).filter((i) => (isOp && i.op_name === t.opName) || (!isOp && t.table && String(i.label || "").endsWith(t.table)));
    const bytes = items.reduce((sum, x) => sum + (x.bytes || 0), 0);
    const pills = [];
    if (state.lastRowCount != null && !isOp) pills.push(`<span class="wb-mpill ok">${Number(state.lastRowCount).toLocaleString()} rows</span>`);
    if (bytes > 0) pills.push(`<span class="wb-mpill">${esc(fmtBytes(bytes))}</span>`);
    if (errs > 0) pills.push(`<span class="wb-mpill err">${errs} err</span>`);
    if (job) pills.push(`<span class="wb-mpill">${esc(job.id)} · ${esc(job.status)}</span>`);
    $("inspMetaPills").innerHTML = pills.join("");
    document.querySelectorAll(".wb-it-btn").forEach((b) => b.classList.toggle("active", b.dataset.itab === state.inspTab));
  }

  function renderInspector() {
    renderInspectorHeader();
    const job = currentJob();
    window.FG_WB_INSPECTOR.render($("inspectorBody"), state.inspTab, {
      job, syms: currentSyms(), telemetry: state.telemetry[job?.id],
      table: state.inspTarget.table, column: state.inspTarget.column, opName: state.inspTarget.opName,
      activeRefShort: activeRefObj()?.short || null, compareTarget: resolveCompareTarget(),
      cellModal: $("cellModal"),
      onSelectTarget: (nt) => selectTarget(nt),
      onRowsLoaded: (d) => { state.lastRowCount = d?.total_rows ?? null; renderInspectorHeader(); },
      onTraceRow: (tbl, id) => job && window.FG_SQL.openTraceModal($("traceModal"), job.id, tbl, id),
      onOpenPy: (p, l) => openPyTab(p, l),
    });
  }

  async function openPyTab(path, line) {
    const job = currentJob(); if (!job) return;
    let tab = state.pyTabs.find((t) => t.path === path);
    if (!tab) {
      const r = await fetch(`/api/jobs/${encodeURIComponent(job.id)}/py_source?path=${encodeURIComponent(path)}`);
      if (!r.ok) { $("sbRight").textContent = "Python source unavailable"; return; }
      const d = await r.json();
      tab = { id: "py:" + d.path, name: d.name, path: d.path, content: d.content };
      state.pyTabs.push(tab);
    }
    state.centerMode = "code"; state.fileTab = tab.id; state.flashLine = line || 1;
    renderCenter();
  }

  function selectCommit(id) {
    state.selectedId = id; state.planResult = null; state.lastRowCount = null; state.flashLine = null;
    state.inspTarget = { kind: "table", table: null, column: null, opName: null };
    pickDefaultTarget();
    renderAll();
    ensureJobDetails(id);
    schedulePlan(0);
  }

  function renderAll() {
    const job = currentJob();
    $("sbCommit").textContent = job ? `${job.id} · ${job.status}${job.description ? " — " + job.description.slice(0, 60) : ""}` : "No commit selected";
    $("sbStore").textContent = state.store;
    renderCompareSelect();
    renderHistory();
    renderCenter();
    renderInspector();
    renderSqlPresets();
  }

  function renderSqlPresets() { window.FG_WB_STORAGE.renderSqlPresets(state.inspTarget.table, activeRefObj()?.short, resolveCompareTarget()?.refShort, () => window.FG_WB_STORAGE.runSql(currentJob())); }
  function setSqlOpen(open) {
    state.sqlOpen = open;
    $("sqlDrawer").style.display = open ? "flex" : "none";
    $("resSql").style.display = open ? "block" : "none";
    $("btnToggleSql").classList.toggle("active", open);
    if (open) { renderSqlPresets(); $("sqlInput").focus(); }
  }
  function openSqlForTable(tbl) {
    setSqlOpen(true);
    $("sqlScope").value = "lane";
    $("sqlInput").value = `SELECT * FROM "${tbl}" LIMIT 50`;
    window.FG_WB_STORAGE.runSql(currentJob());
  }

  let planTimer = null, planSeq = 0;
  function schedulePlan(delay) {
    clearTimeout(planTimer);
    planTimer = setTimeout(async () => {
      const j = currentJob(); if (!j?.tlane) { state.planResult = null; return; }
      const seq = ++planSeq, br = activeRefObj()?.kind === "branch" ? activeRefObj().short : null;
      try {
        const res = await window.FG_SANDBOX.runAction(getDraft(j), "plan", br);
        if (seq === planSeq && state.selectedId === j.id && res.ok && res.data && !res.data.error) { state.planResult = res.data; renderCenter(); }
      } catch {}
    }, delay);
  }

  async function runAction(mode) {
    const j = currentJob(); if (!j || state.busyRun) return;
    state.busyRun = true; renderCenter();
    try {
      const br = activeRefObj()?.kind === "branch" ? activeRefObj().short : null;
      const res = await window.FG_SANDBOX.runAction(getDraft(j), mode, br);
      if (mode === "run" && res.ok && res.data.job_id) {
        $("sbRight").textContent = `Submitted ${res.data.job_id}`;
        setTimeout(() => { state.selectedId = res.data.job_id; state.syms = {}; state.telemetry = {}; loadData(); }, 900);
      } else $("sbRight").textContent = res.ok ? `${mode}: ok` : `${mode} error: ${res.data?.error || "failed"}`;
    } finally { state.busyRun = false; renderCenter(); }
  }

  async function loadData() {
    try {
      const [mR, jR, rR] = await Promise.all([fetch("/api/meta"), fetch("/api/jobs"), fetch("/api/refs")]);
      const meta = await mR.json(), jData = await jR.json(), rData = rR.ok ? await rR.json() : { refs: [] };
      state.store = meta.store || ""; state.project = meta.project || "";
      state.liveJobs = new Set(meta.live_jobs || []); state.jobs = jData.jobs || []; state.refs = rData.refs || [];
      const ps = $("projectSelect"), list = meta.projects || [meta.project];
      ps.innerHTML = list.map((p) => `<option value="${esc(p)}">${esc(p)}</option>`).join("") + '<option value="__all__">All projects</option>';
      ps.value = meta.project_filter || meta.project;
      const bs = $("branchSelect");
      bs.innerHTML = '<option value="">all refs</option>' + state.refs.map((r) => `<option value="${esc(r.name)}">${esc(r.short)} (${esc(r.kind)})</option>`).join("");
      if (state.activeRef === null) { const mainRef = state.refs.find((r) => r.kind === "branch" && r.short === "main"); state.activeRef = mainRef ? mainRef.name : ""; }
      bs.value = state.activeRef || "";
      if (!state.selectedId || !state.jobs.some((j) => j.id === state.selectedId)) {
        state.selectedId = window.FG_SANDBOX.defaultJobForRef(state.jobs, state.refs, state.activeRef, isSysJob);
      }
      pickDefaultTarget();
      renderAll();
      if (state.selectedId) { ensureJobDetails(state.selectedId); schedulePlan(0); }
      loadCacheSummary();
    } catch (err) { $("sbRight").textContent = `Load error: ${err}`; }
  }

  function closePopovers() {
    $("storagePopover").style.display = "none"; $("workersPopover").style.display = "none";
    $("btnStoragePop").classList.remove("active"); $("btnWorkersPop").classList.remove("active");
  }

  $("projectSelect").onchange = async (e) => {
    await fetch("/api/project", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ project: e.target.value }) });
    state.selectedId = null; state.activeRef = null; state.syms = {}; state.telemetry = {}; state.cacheSummary = null; loadData();
  };
  $("branchSelect").onchange = (e) => { state.activeRef = e.target.value; state.selectedId = window.FG_SANDBOX.defaultJobForRef(state.jobs, state.refs, state.activeRef, isSysJob); pickDefaultTarget(); renderAll(); if (state.selectedId) ensureJobDetails(state.selectedId); };
  $("compareSelect").onchange = (e) => { state.compareVal = e.target.value; if (state.compareVal) state.inspTab = "diff"; renderAll(); };
  $("historySearch").oninput = (e) => { state.filter = e.target.value; renderHistory(); };
  $("btnFilterLive").onclick = () => { state.onlyLive = !state.onlyLive; $("btnFilterLive").classList.toggle("active", state.onlyLive); renderHistory(); };
  $("btnFilterSys").onclick = () => { state.showSys = !state.showSys; $("btnFilterSys").classList.toggle("active", state.showSys); renderHistory(); };
  $("modeCode").onclick = () => { state.centerMode = "code"; renderCenter(); };
  $("modeGraph").onclick = () => { state.centerMode = "graph"; renderCenter(); };
  document.querySelectorAll(".wb-it-btn").forEach((b) => { b.onclick = () => { state.inspTab = b.dataset.itab; renderInspector(); }; });
  $("btnOpenInSql").onclick = () => openSqlForTable(state.inspTarget.table || Object.keys(currentSyms().tables || {})[0] || "fg.jobs");
  $("btnRun").onclick = () => runAction("run");
  $("btnResetDraft").onclick = () => { const j = currentJob(); if (j) { delete state.drafts[j.id]; renderCenter(); schedulePlan(0); } };
  $("btnRefresh").onclick = () => { state.syms = {}; state.telemetry = {}; loadData(); };
  $("btnPinCommit").onclick = async () => { const j = currentJob(); if (!j) return; await window.FG_CACHE.postJson(j.pinned ? "/api/cache/unpin" : "/api/cache/pin", { kind: "job", key: j.id }); loadData(); };
  $("btnTagCommit").onclick = async () => { const j = currentJob(), tag = j && window.prompt(`Tag for ${j.id}:`, "v1"); if (!tag) return; await fetch(`/api/jobs/${encodeURIComponent(j.id)}/tag`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ tag }) }); loadData(); };
  $("btnExportZip").onclick = () => { const j = currentJob(); if (j) window.location.href = `/api/jobs/${encodeURIComponent(j.id)}/bundle`; };
  $("btnToggleHistory").onclick = () => { $("wbShell").classList.toggle("hist-collapsed"); $("btnToggleHistory").classList.toggle("active", !$("wbShell").classList.contains("hist-collapsed")); };
  $("btnToggleInspector").onclick = () => { $("wbShell").classList.toggle("insp-collapsed"); $("btnToggleInspector").classList.toggle("active", !$("wbShell").classList.contains("insp-collapsed")); };
  $("btnToggleSql").onclick = () => setSqlOpen(!state.sqlOpen);
  $("btnCloseSql").onclick = () => setSqlOpen(false);
  $("btnRunSql").onclick = () => window.FG_WB_STORAGE.runSql(currentJob());
  $("sqlInput").onkeydown = (e) => { if ((e.metaKey || e.ctrlKey) && e.key === "Enter") { e.preventDefault(); window.FG_WB_STORAGE.runSql(currentJob()); } };
  $("btnStoragePop").onclick = (e) => { e.stopPropagation(); const open = $("storagePopover").style.display === "none"; closePopovers(); if (open) { $("storagePopover").style.display = "block"; $("btnStoragePop").classList.add("active"); renderStoragePop(); } };
  $("btnWorkersPop").onclick = (e) => { e.stopPropagation(); const open = $("workersPopover").style.display === "none"; closePopovers(); if (open) { $("workersPopover").style.display = "block"; $("btnWorkersPop").classList.add("active"); renderWorkersPop(); } };
  document.addEventListener("click", (e) => { if (!e.target.closest(".wb-pop-wrap")) closePopovers(); });
  $("btnCmd").onclick = () => {
    const s = currentSyms();
    window.FG_SANDBOX.openPalette($("cmdModal"), [
      { label: "Mode: Code (.tlane)", sub: "center", run: () => { state.centerMode = "code"; renderCenter(); } },
      { label: "Mode: Graph (Lineage)", sub: "center", run: () => { state.centerMode = "graph"; renderCenter(); } },
      { label: "Toggle SQL Console", sub: "Ctrl+`", run: () => setSqlOpen(!state.sqlOpen) },
      { label: "Run Pipeline", sub: "commit", run: () => runAction("run") },
      ...Object.keys(s.tables || {}).map((t) => ({ label: `Inspect Table: ${t}`, sub: "rows", run: () => selectTarget({ kind: "table", table: t }, "rows") })),
      ...Object.keys(s.ops || {}).map((o) => ({ label: `Inspect Op: ${o}`, sub: "op", run: () => selectTarget({ kind: "op", opName: o }, "op") })),
      ...state.jobs.slice(0, 20).map((j) => ({ label: `Commit: ${j.name || j.id}`, sub: j.status, run: () => selectCommit(j.id) })),
    ]);
  };
  window.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") { e.preventDefault(); $("btnCmd").click(); }
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "b") { e.preventDefault(); $("btnToggleHistory").click(); }
    if ((e.metaKey || e.ctrlKey) && e.key === "`") { e.preventDefault(); setSqlOpen(!state.sqlOpen); }
    if (e.key === "Escape") { closePopovers(); ["hoverCard", "traceModal", "cmdModal", "cellModal"].forEach((id) => { $(id).style.display = "none"; }); }
  });

  window.FG_WB_STORAGE.initResizers();
  loadData();
  window.FG_LIVE.start({
    getJobId: () => state.selectedId,
    onData: (data, ls) => {
      state.liveData = data; state.liveState = ls;
      $("liveDot").className = `wb-dot ${!ls.enabled ? "wb-dot-muted" : ls.activeCount ? "wb-dot-accent" : "wb-dot-ok"}`;
      $("liveBadge").textContent = !ls.enabled ? "Paused" : ls.activeCount ? `Live (${ls.activeCount})` : "Live";
      if ($("workersPopover").style.display !== "none") renderWorkersPop();
      if (state.centerMode === "graph") window.FG_DAG.updateLive(data);
    },
  });
  setTimeout(() => window.FG_GRAPH_LAYOUT?.preload?.(), 400);
})();
