/* Store-wide Data Asset Workbench: Live SQL Coverage, Real Monaco Code, Real ELKjs Lineage, and Live Data Explorer */
window.FG_ASSETS = (() => {
  const { esc } = window.FG_EDITOR;
  const st = {
    list: null, selected: null, detail: null, tab: "overview", codeFile: "tlane",
    filter: "", expandedCol: null, loading: false, reqId: 0, active: false,
  };

  const fmtB = (n) => (!n ? "—" : n >= 1073741824 ? `${(n / 1073741824).toFixed(2)} GB` : n >= 1048576 ? `${(n / 1048576).toFixed(1)} MB` : n >= 1024 ? `${(n / 1024).toFixed(1)} KB` : `${n} B`);
  const fmtN = (n) => Number(n || 0).toLocaleString();
  const shortTs = (v) => (v ? String(v).replace("T", " ").slice(0, 16) : "—");

  function covBar(cur, stale, fail, miss, total) {
    const t = Math.max(1, total || (cur + stale + fail + miss));
    const p = (x) => `${Math.max(0, Math.min(100, (x / t) * 100)).toFixed(2)}%`;
    return `<div class="as-bar" title="Populated: ${cur} · Stale: ${stale} · Failed: ${fail} · Null: ${miss}">
      ${cur ? `<span class="as-b-ok" style="width:${p(cur)}"></span>` : ""}
      ${stale ? `<span class="as-b-st" style="width:${p(stale)}"></span>` : ""}
      ${fail ? `<span class="as-b-err" style="width:${p(fail)}"></span>` : ""}
      ${miss ? `<span class="as-b-miss" style="width:${p(miss)}"></span>` : ""}
    </div>`;
  }

  function renderOverview(d) {
    const cols = d.columns || [];
    const colRows = cols.map((c) => {
      const exp = st.expandedCol === c.name, vers = c.versions || [], multi = vers.length > 1;
      const counts = [
        c.current_rows ? `<span class="as-c-ok">${fmtN(c.current_rows)} ok</span>` : "",
        c.stale_rows ? `<span class="as-c-st">${fmtN(c.stale_rows)} old</span>` : "",
        c.failed_rows ? `<span class="as-c-err">${fmtN(c.failed_rows)} err</span>` : "",
        c.missing_rows ? `<span class="as-c-miss">${fmtN(c.missing_rows)} null</span>` : "",
      ].filter(Boolean).join(" · ") || `<span class="as-c-miss">0</span>`;
      const verRows = exp && vers.length ? `<tr class="as-vrow"><td colspan="5"><div class="as-vlist">${vers.map((v) => `
        <div class="as-vitem">
          <span class="as-vkey">${esc(v.op_name)}@${esc(v.op_key.slice(0, 8))}${v.current ? " · current" : " · older"}</span>
          <span class="as-vmeta">${fmtN(v.rows_out)} out · ${fmtN(v.rows_cached)} cached</span>
          <span class="as-vjobs">${(v.jobs || []).slice(0, 5).map((j) => `<button class="as-jlink" data-jid="${esc(j)}">${esc(j)}</button>`).join(" ")}</span>
        </div>`).join("")}</div></td></tr>` : "";
      const opBtn = c.op ? `<button class="as-oplink" data-op="${esc(c.op)}">${esc(c.op)}</button>${multi ? ` <span class="as-c-st">(${vers.length}v)</span>` : ""}` : '<span class="as-c-miss">input</span>';
      return `<tr class="as-crow${exp ? " open" : ""}" data-col="${esc(c.name)}">
        <td class="as-cname">${vers.length ? (exp ? "▾ " : "▸ ") : "  "}${esc(c.name)}${c.type ? ` <span class="as-ctype">${esc(c.type)}</span>` : ""}</td>
        <td class="as-cop">${opBtn}</td>
        <td class="as-cbar">${covBar(c.current_rows, c.stale_rows, c.failed_rows, c.missing_rows, d.rows)}</td>
        <td class="as-ccnt">${counts}</td>
        <td class="as-csz">${fmtB(c.bytes)}</td>
      </tr>${verRows}`;
    }).join("");

    const errs = d.errors || [];
    const errHtml = errs.length ? `<div class="as-sec">
      <div class="as-shdr">Active Errors (${esc(d.latest_job_id || "latest")}) <span class="as-cnt">${errs.length}</span></div>
      <div class="as-card"><table class="as-tbl"><thead><tr><th>Column</th><th>Error</th><th style="text-align:right">Count</th><th>Sample Rows</th></tr></thead><tbody>
        ${errs.slice(0, 20).map((e) => `<tr>
          <td class="as-mono">${esc(e.column || e.op)}</td>
          <td class="as-emsg"><b class="as-c-err">${esc(e.error_type)}</b>: ${esc(e.message)}</td>
          <td class="as-num">${fmtN(e.count)}</td>
          <td class="as-sids">${(e.sample_ids || []).slice(0, 3).map((id) => `<button class="as-idlink" data-trace-id="${esc(id)}">${esc(id)}</button>`).join(" ")}</td>
        </tr>`).join("")}
      </tbody></table></div>
    </div>` : "";

    const prods = d.producers || [], cons = d.consumers || [], hist = d.history || [];
    const relHtml = `<div class="as-grid2">
      <div class="as-sec">
        <div class="as-shdr">Upstream Producers <span class="as-cnt">${prods.length}</span></div>
        <div class="as-card">${prods.length ? `<table class="as-tbl"><thead><tr><th>Source</th><th>Via</th><th style="text-align:right">Runs</th></tr></thead><tbody>
          ${prods.map((p) => `<tr><td class="as-mono"><button class="as-alink" data-asset="${esc(p.name)}">${esc(p.name)}</button></td><td class="as-mono as-muted">${esc((p.ops || []).join(", ") || "sql")}</td><td class="as-num">${p.jobs_count}</td></tr>`).join("")}
        </tbody></table>` : '<div class="as-empty">Root / directly seeded asset</div>'}</div>
      </div>
      <div class="as-sec">
        <div class="as-shdr">Downstream Consumers <span class="as-cnt">${cons.length}</span></div>
        <div class="as-card">${cons.length ? `<table class="as-tbl"><thead><tr><th>Consumer</th><th>Kind</th><th>Columns</th></tr></thead><tbody>
          ${cons.map((c) => `<tr><td class="as-mono">${c.kind !== "value" ? `<button class="as-alink" data-asset="${esc(c.name)}">${esc(c.name)}</button>` : esc(c.name)}</td><td class="as-muted">${esc(c.kind)}</td><td class="as-mono as-muted">${esc((c.columns || []).join(", ") || "*")}</td></tr>`).join("")}
        </tbody></table>` : '<div class="as-empty">No downstream consumers</div>'}</div>
      </div>
    </div>`;

    const histHtml = `<div class="as-sec">
      <div class="as-shdr">Run History <span class="as-cnt">${hist.length} runs</span></div>
      <div class="as-card"><table class="as-tbl"><thead><tr><th>Job</th><th>Target</th><th>Status</th><th>Ops</th><th style="text-align:right">Cells Out</th><th style="text-align:right">Cached</th><th style="text-align:right">Errors</th><th>Finished</th></tr></thead><tbody>
        ${hist.map((h) => {
          const warm = h.status === "succeeded" && !h.rows_out && !h.rows_cached && !h.rows_failed;
          return `<tr>
          <td><button class="as-jlink" data-jid="${esc(h.job_id)}">${esc(h.job_id)}</button></td>
          <td class="as-mono as-muted">${esc(h.name || "—")}</td>
          <td class="${h.status === "failed" ? "as-c-err" : h.status === "partial" ? "as-c-st" : "as-c-ok"}">${esc(h.status)}</td>
          <td class="as-mono as-muted">${esc((h.ops || []).slice(0, 4).join(", "))}${h.ops?.length > 4 ? ` +${h.ops.length - 4}` : ""}</td>
          <td class="as-num">${warm ? '<span class="as-c-miss">—</span>' : fmtN(h.rows_out)}</td>
          <td class="as-num">${warm ? '<span class="as-c-ok">100% hit</span>' : fmtN(h.rows_cached)}</td>
          <td class="as-num${h.rows_failed ? " as-c-err" : ""}">${fmtN(h.rows_failed)}</td>
          <td class="as-muted as-mono">${shortTs(h.finished || h.submitted)}</td>
        </tr>`;
        }).join("")}
      </tbody></table></div>
    </div>`;

    return `<div class="as-sec">
      <div class="as-shdr">Live Column Coverage <span class="as-cnt">${cols.length} cols · ${fmtN(d.rows)} rows</span></div>
      <div class="as-card">${cols.length ? `<table class="as-tbl"><thead><tr><th>Column</th><th>Producer Op</th><th style="width:200px">Coverage</th><th>Status</th><th style="text-align:right">Cache Size</th></tr></thead><tbody>${colRows}</tbody></table>`
        : '<div class="as-empty">No columns found.</div>'}</div>
    </div>${errHtml}${relHtml}${histHtml}`;
  }

  function paintSide(container, callbacks) {
    const listEl = document.getElementById("assetList"), cntEl = document.getElementById("assetCount"), fltEl = document.getElementById("assetFilter");
    if (!listEl) return;
    const flt = st.filter.trim().toLowerCase();
    const items = (st.list || []).filter((a) => !flt || a.name.toLowerCase().includes(flt) || (a.namespace || "").toLowerCase().includes(flt));
    if (cntEl) cntEl.textContent = `${items.length}`;
    listEl.innerHTML = items.length ? items.map((a) => `
      <div class="as-item${a.name === st.selected ? " active" : ""}" data-asset="${esc(a.name)}">
        <div class="as-itop"><span class="as-iname">${esc(a.name)}</span><span class="as-irows">${a.bytes ? fmtB(a.bytes) : `${a.jobs_count}r`}</span></div>
        <div class="as-ibot"><span class="as-ins">${esc(a.namespace || a.kind)}</span><span class="as-imeta">${a.active_errors ? `<span class="as-c-err">⊗ ${a.active_errors}</span>` : `${a.columns_count}c`}</span></div>
      </div>`).join("") : '<div class="empty">No assets</div>';
    listEl.querySelectorAll("[data-asset]").forEach((el) => { el.onclick = () => selectAsset(container, el.dataset.asset, callbacks); });
    if (fltEl && !fltEl.dataset.bound) {
      fltEl.dataset.bound = "1";
      fltEl.oninput = (e) => { st.filter = e.target.value; paintSide(container, callbacks); };
    }
  }

  function mountCode(host, d, callbacks) {
    const ops = (d.recipe_py_ops && d.recipe_py_ops.length) ? d.recipe_py_ops : (d.py_ops || []);
    const hasRecipe = Boolean(d.recipe_tlane);
    const files = [
      {
        id: "tlane", label: hasRecipe ? "recipe.tlane" : "pipeline.tlane", lang: "lane",
        src: d.recipe_tlane || d.latest_tlane || d.tlane_block || "",
        line: d.recipe_line || d.tlane_line || 1,
        provenance: d.recipe_provenance || [],
        shortPath: d.recipe_tables ? `${d.recipe_tables.length} tables · ${ops.length} ops` : "",
        fullPath: d.recipe_tables ? `Transitive recipe: ${d.recipe_tables.join(" → ")}` : "",
      },
    ];
    if (hasRecipe && d.latest_tlane && d.latest_tlane.trim() !== d.recipe_tlane.trim()) {
      files.push({
        id: "full_tlane", label: "full pipeline.tlane", lang: "lane",
        src: d.latest_tlane, line: d.tlane_line || 1, provenance: [],
        shortPath: d.latest_job_id || "", fullPath: `Full snapshot from ${d.latest_job_id || "latest"}`,
      });
    }
    ops.forEach((o) => {
      const nv = (o.versions || []).length;
      const vBadge = nv > 1 ? ` (${nv}v)` : "";
      files.push({
        id: `op:${o.name}`, label: `${o.name}()${vBadge}`, lang: "python",
        src: o.code || "", line: 1, provenance: [],
        shortPath: `${o.table ? o.table + " · " : ""}${o.path.split("/").slice(-2).join("/")}:${o.line}`,
        fullPath: `${o.path}:${o.line}`,
      });
    });
    const cur = files.find((f) => f.id === st.codeFile) || files[0];
    host.innerHTML = `<div class="as-code-wrap">
      <div class="as-code-bar">
        <div class="as-code-tabs">${files.map((f) => `<button class="as-ctab${f.id === cur.id ? " active" : ""}" data-cf="${esc(f.id)}">${esc(f.label)}</button>`).join("")}</div>
        ${cur.shortPath ? `<span class="as-cpath" title="${esc(cur.fullPath)}">${esc(cur.shortPath)}</span>` : ""}
      </div>
      <div id="asMonaco" class="as-monaco"></div>
    </div>`;
    host.querySelectorAll("[data-cf]").forEach((b) => { b.onclick = () => { st.codeFile = b.dataset.cf; mountCode(host, d, callbacks); }; });
    window.FG_MONACO?.mount(host.querySelector("#asMonaco"), cur.src, {
      jobId: d.latest_job_id || "asset", tabKey: `asset:${d.name}:${cur.id}`, lang: cur.lang,
      syms: d.syms || { tables: {}, ops: {}, types: {}, values: {}, consts: {}, actors: [], views: [] },
      cacheSummary: callbacks.cacheSummary?.(), inlayHints: cur.lang === "lane",
      provenance: cur.provenance || [], flashLine: cur.line > 1 ? cur.line : null, editable: false,
      onOpenPy: (p, l) => { const m = ops.find((o) => o.path === p && Math.abs(o.line - l) < 5) || ops.find((o) => o.path === p); if (m) { st.codeFile = `op:${m.name}`; mountCode(host, d, callbacks); } },
      onLens: (act, t, extra) => {
        if (act === "data") { st.tab = "data"; paint(host.closest("#mainStage") || host, callbacks); }
        else if (act === "dag") { st.tab = "lineage"; paint(host.closest("#mainStage") || host, callbacks); }
        else callbacks.onLens?.(act, t, extra);
      },
      onHoverToken: (tok, ev) => callbacks.onHoverToken?.(d.latest_job_id, tok, ev),
      onHoverLeave: (now) => callbacks.onHoverLeave?.(now),
    });
  }

  function paint(container, callbacks) {
    paintSide(container, callbacks);
    window.FG_MONACO?.dispose();
    const d = st.detail;
    if (st.loading) { container.innerHTML = '<div class="empty">Loading asset…</div>'; return; }
    if (!d) { container.innerHTML = '<div class="empty">Select an asset from the sidebar.</div>'; return; }

    container.innerHTML = `<div class="as-main">
      <div class="as-hdr">
        <div>
          <div class="as-title">${esc(d.name)} <span class="as-ns">${esc(d.full_name)}</span></div>
          <div class="as-sub">${fmtN(d.rows)} rows · ${fmtB(d.bytes)} · ${d.history?.length || 0} runs${d.active_errors ? ` · <span class="as-c-err">${d.active_errors} active errors</span>` : ""}</div>
        </div>
        <div class="as-hacts">
          ${d.latest_job_id ? `<button class="ghost" id="asOpenJob">Open Run (${esc(d.latest_job_id)})</button>` : ""}
        </div>
      </div>
      <div class="as-tabs">
        <button class="as-tab${st.tab === "overview" ? " active" : ""}" data-atab="overview">Overview</button>
        <button class="as-tab${st.tab === "code" ? " active" : ""}" data-atab="code">Recipe (${((d.recipe_py_ops && d.recipe_py_ops.length) ? d.recipe_py_ops : (d.py_ops || [])).length + 1})</button>
        <button class="as-tab${st.tab === "lineage" ? " active" : ""}" data-atab="lineage">Lineage</button>
        <button class="as-tab${st.tab === "data" ? " active" : ""}" data-atab="data">Data</button>
      </div>
      <div id="asBody" class="${st.tab === "overview" ? "as-scroll" : "as-stage"}"></div>
    </div>`;

    container.querySelectorAll("[data-atab]").forEach((b) => { b.onclick = () => { st.tab = b.dataset.atab; paint(container, callbacks); }; });
    const openJ = container.querySelector("#asOpenJob");
    if (openJ && d.latest_job_id) openJ.onclick = () => callbacks.onOpenJob?.(d.latest_job_id);

    const body = container.querySelector("#asBody");
    if (st.tab === "overview") {
      body.innerHTML = renderOverview(d);
      body.querySelectorAll("[data-asset]").forEach((el) => { el.onclick = () => selectAsset(container, el.dataset.asset, callbacks); });
      body.querySelectorAll(".as-crow").forEach((tr) => { tr.onclick = () => { st.expandedCol = st.expandedCol === tr.dataset.col ? null : tr.dataset.col; paint(container, callbacks); }; });
      body.querySelectorAll("[data-op]").forEach((b) => { b.onclick = (e) => { e.stopPropagation(); st.tab = "code"; st.codeFile = `op:${b.dataset.op}`; paint(container, callbacks); }; });
      body.querySelectorAll("[data-jid]").forEach((b) => { b.onclick = (e) => { e.stopPropagation(); callbacks.onOpenJob?.(b.dataset.jid); }; });
      body.querySelectorAll("[data-trace-id]").forEach((b) => { b.onclick = (e) => { e.stopPropagation(); if (d.latest_job_id) callbacks.onTraceRow?.(d.latest_job_id, d.name, b.dataset.traceId); }; });
    } else if (st.tab === "code") {
      mountCode(body, d, callbacks);
    } else if (st.tab === "lineage") {
      if (d.syms && window.FG_DAG) {
        const keep = new Set(d.recipe_tables && d.recipe_tables.length ? d.recipe_tables : [d.name]);
        const prunedTables = Object.fromEntries(Object.entries(d.syms.tables || {}).filter(([k]) => keep.has(k)));
        const prunedSyms = { ...d.syms, tables: prunedTables, values: {} };
        window.FG_DAG.render(body, prunedSyms, d.name, {
          onGotoLine: () => { st.tab = "code"; st.codeFile = "tlane"; paint(container, callbacks); },
          onOpenPy: () => { st.tab = "code"; paint(container, callbacks); },
          onOpenData: (tbl) => { if (tbl !== d.name) selectAsset(container, tbl, callbacks); else { st.tab = "data"; paint(container, callbacks); } },
          onOpenSql: () => { st.tab = "data"; paint(container, callbacks); },
        }, null, null, `${d.latest_job_id || "asset"}:${d.name}`);
      } else {
        body.innerHTML = '<div class="empty">No lineage graph available for this asset.</div>';
      }
    } else if (st.tab === "data") {
      if (d.latest_job_id && window.FG_EXPLORER) {
        window.FG_EXPLORER.render(body, d.latest_job_id, d.syms || { tables: { [d.name]: { columns: d.columns } } }, d.name, null, {
          onTraceRow: (tbl, id) => callbacks.onTraceRow?.(d.latest_job_id, tbl, id),
        });
      } else {
        body.innerHTML = '<div class="empty">No live data snapshot for this asset.</div>';
      }
    }
  }

  async function selectAsset(container, name, callbacks) {
    st.selected = name; st.expandedCol = null; st.codeFile = "tlane"; st.loading = true;
    callbacks.onSelectAsset?.(name);
    const req = ++st.reqId;
    paint(container, callbacks);
    try {
      const r = await fetch(`/api/assets/${encodeURIComponent(name)}`);
      if (req !== st.reqId || !st.active || !container.isConnected) return;
      st.detail = r.ok ? await r.json() : null;
    } catch { st.detail = null; }
    st.loading = false;
    if (st.active && container.isConnected) paint(container, callbacks);
  }

  async function render(container, focusAsset, callbacks) {
    st.active = true;
    const req = ++st.reqId;
    if (!st.list) {
      container.innerHTML = '<div class="empty">Loading live assets…</div>';
      try { const r = await fetch("/api/assets"); if (!st.active || req !== st.reqId) return; st.list = r.ok ? ((await r.json()).assets || []) : []; } catch { st.list = []; }
    }
    if (!st.active || req !== st.reqId) return;
    const target = focusAsset || st.selected || st.list[0]?.name;
    if (target && (!st.detail || st.detail.name !== target)) await selectAsset(container, target, callbacks);
    else paint(container, callbacks);
  }

  return { render, deactivate: () => { st.active = false; st.reqId++; }, invalidate: () => { st.list = null; st.detail = null; } };
})();
