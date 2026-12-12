/* Unified Data Explorer + Inline SQL Console delegating formatting/inspection to FG_INSPECTOR + FG_MEDIA_UI */
window.FG_EXPLORER = (() => {
  const { esc } = window.FG_EDITOR;
  const SYS_TEMPLATES = [
    ["fg.jobs", "SELECT id, name, status, submitted, targets FROM fg.jobs ORDER BY submitted DESC LIMIT 25"],
    ["fg.ops", "SELECT name, op_key, current, defined_in_job FROM fg.ops WHERE current ORDER BY name LIMIT 50"],
    ["fg.tables", "SELECT name, kind, rows, version FROM fg.tables ORDER BY name LIMIT 50"],
    ["fg.refs", "SELECT name, run_id, kind, updated_ms FROM fg.refs ORDER BY kind, name"],
    ["fg.calls", "SELECT job, op, status, rows_in, rows_out, rows_cached, worker_s FROM fg.calls ORDER BY finished DESC LIMIT 30"],
    ["fg.errors", "SELECT job, op, error_type, message, _id FROM fg.errors ORDER BY time DESC LIMIT 30"],
    ["fg.logs", "SELECT job, op, stream, line FROM fg.logs ORDER BY time DESC LIMIT 40"],
  ];

  const st = {
    jobId: null, table: null, offset: 0, limit: 50, sortBy: null, sortDir: "asc",
    data: null, cell: null, reqId: 0, filter: "", colW: {},
    insTab: "cell", insFmt: "auto", fullRowCache: {}, fullLoading: false,
    sqlOpen: false, sqlOnly: false, mode: "table", query: "", scope: "lane",
    lastQuery: "", lastScope: "lane", history: [], running: false,
  };

  function orderCols(cols, syms) {
    const def = st.mode === "table" && st.table && syms?.tables?.[st.table];
    if (!def?.columns?.length) return cols;
    const rank = new Map([["_id", 0]]);
    def.columns.forEach((c, i) => rank.set(c.name, i + 1));
    return [...cols].sort((a, b) => (rank.get(a) ?? 999) - (rank.get(b) ?? 999));
  }

  const toCsv = (cols, rows) => [cols, ...rows].map((r) => r.map((v) => `"${String(v ?? "").replace(/"/g, '""')}"`).join(",")).join("\n");
  const downloadBlob = (name, mime, text) => {
    const a = Object.assign(document.createElement("a"), { href: URL.createObjectURL(new Blob([text], { type: mime })), download: name });
    a.click(); setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  };
  const extractLaneTable = (sql, syms) => { const m = (sql || "").match(/FROM\s+"?(\w+)"?/i); return (m && syms.tables?.[m[1]]) ? m[1] : null; };

  async function ensureFullRow(container, jobId, syms, callbacks, traceTbl, rowId) {
    if (!rowId || !traceTbl) return;
    const key = `${traceTbl}:${rowId}`;
    if (st.fullRowCache[key]) return;
    st.fullLoading = true;
    paint(container, jobId, syms, callbacks);
    try {
      const r = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/trace?table=${encodeURIComponent(traceTbl)}&id=${encodeURIComponent(rowId)}`);
      if (r.ok) { const d = await r.json(); if (d.row) st.fullRowCache[key] = d.row; }
    } catch {}
    st.fullLoading = false;
    if (container.isConnected) paint(container, jobId, syms, callbacks);
  }

  async function runSql(container, jobId, syms, callbacks) {
    const reqId = ++st.reqId, runQuery = st.query, runScope = st.scope;
    st.mode = "sql"; st.running = true; st.cell = null;
    paint(container, jobId, syms, callbacks);
    const url = runScope === "system" ? "/api/sql" : `/api/jobs/${encodeURIComponent(jobId)}/sql`;
    try {
      const r = await fetch(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ query: runQuery, scope: runScope }) });
      const data = await r.json();
      if (reqId !== st.reqId || !container.isConnected) return;
      st.lastQuery = runQuery; st.lastScope = runScope;
      st.data = r.ok ? data : { error: data.error || `HTTP ${r.status}`, columns: [], rows: [] };
      if (r.ok && runQuery.trim() && st.history[0] !== runQuery.trim()) {
        st.history.unshift(runQuery.trim());
        if (st.history.length > 20) st.history.pop();
      }
    } catch (err) {
      if (reqId !== st.reqId || !container.isConnected) return;
      st.data = { error: String(err), columns: [], rows: [] };
    }
    st.running = false;
    paint(container, jobId, syms, callbacks);
  }

  function paint(container, jobId, syms, callbacks) {
    const INS = window.FG_INSPECTOR;
    const names = Object.keys(syms.tables || {}), data = st.data || {};
    const tblTabs = names.map((n) => `<button class="exp-pill${st.mode === "table" && n === st.table ? " active" : ""}" data-t="${esc(n)}">${esc(n)}</button>`).join("");
    const rawCols = data.columns || [], rawRows = data.rows || [];
    const cols = orderCols(rawCols, syms);
    const colIdx = cols.map((c) => rawCols.indexOf(c));
    let rows = rawRows.map((r) => colIdx.map((i) => r[i]));
    const flt = st.filter.trim().toLowerCase();
    if (flt) rows = rows.filter((r) => r.some((v) => v != null && String(v).toLowerCase().includes(flt)));

    const total = st.mode === "sql" ? (data.row_count ?? rows.length) : (data.total_rows || 0);
    const traceTbl = st.mode === "table" ? st.table : (st.lastScope === "lane" ? extractLaneTable(st.lastQuery, syms) : null);
    const idColIdx = traceTbl ? cols.indexOf("_id") : -1;
    const end = Math.min(total, st.offset + rawRows.length);

    const ths = cols.map((c) => {
      const arrow = st.mode === "table" && st.sortBy === c ? (st.sortDir === "asc" ? " ▲" : " ▼") : "";
      const w = st.colW[c] ? ` style="width:${st.colW[c]}px;min-width:${st.colW[c]}px;max-width:${st.colW[c]}px"` : "";
      return `<th class="exp-th" data-col="${esc(c)}"${w}><span class="exp-th-lbl">${esc(c)}${arrow}</span><span class="exp-col-res" data-rcol="${esc(c)}"></span></th>`;
    }).join("");
    const trs = rows.map((r, ri) => {
      const selR = st.cell && st.cell.row === ri ? " exp-row-sel" : "";
      return `<tr class="${selR}">${r.map((v, ci) => {
        const selC = selR && st.cell.col === cols[ci] ? " exp-cell-sel" : "";
        const numCls = INS.isNum(v) ? " exp-num" : "";
        const w = st.colW[cols[ci]] ? ` style="max-width:${st.colW[cols[ci]]}px"` : "";
        return `<td class="exp-td${ci === idColIdx ? " exp-id" : ""}${numCls}${selC}" data-r="${ri}" data-c="${ci}"${w}>${INS.cellPreview(v)}</td>`;
      }).join("")}</tr>`;
    }).join("");

    const gridHtml = st.running ? '<div class="empty">Running…</div>'
      : data.error ? `<div style="padding:14px"><div class="err-box">${esc(data.error)}</div></div>`
      : rows.length ? `<div class="exp-grid-wrap"><table class="exp-grid"><thead><tr>${ths}</tr></thead><tbody>${trs}</tbody></table></div>`
      : `<div class="empty">${esc(data.note || (flt ? "No matching rows" : "0 rows"))}</div>`;

    const sysOpts = SYS_TEMPLATES.map(([lbl], i) => `<option value="${i}">${esc(lbl)}</option>`).join("");
    const histOpts = st.history.map((h, i) => `<option value="${i}">${esc(h.slice(0, 60))}</option>`).join("");
    const sqlHtml = st.sqlOpen ? `<div class="sql-slim">
      <textarea id="sqlInput" class="sql-slim-in" rows="2" spellcheck="false" placeholder="SELECT * FROM ...">${esc(st.query)}</textarea>
      <div class="sql-slim-acts">
        <select id="sqlSys" class="exp-sel" title="System tables"><option value="">System…</option>${sysOpts}</select>
        ${st.history.length ? `<select id="sqlHist" class="exp-sel" title="Query history"><option value="">History</option>${histOpts}</select>` : ""}
        <button id="sqlRun" class="primary" style="height:26px;padding:0 10px">Run ⌘↵</button>
      </div>
    </div>` : "";

    const statusMeta = st.mode === "sql"
      ? (data.elapsed_ms !== undefined ? `<span class="exp-cnt">${total} rows · ${data.elapsed_ms} ms</span>` : "")
      : `<span class="exp-pager">
          <span class="exp-cnt">${rawRows.length ? st.offset + 1 : 0}–${end} / ${total}</span>
          <button class="ghost" id="expPrev" ${st.offset <= 0 ? "disabled" : ""}>‹</button>
          <button class="ghost" id="expNext" ${end >= total ? "disabled" : ""}>›</button></span>`;

    const prevScroll = container.querySelector(".exp-grid-wrap");
    const sx = prevScroll?.scrollLeft || 0, sy = prevScroll?.scrollTop || 0;
    container.innerHTML = `<div class="exp-wrap">
      <div class="exp-bar">
        <div class="exp-pills">${st.sqlOnly ? '<span class="exp-cnt" style="font-weight:600;color:var(--fg)">SQL Console</span>' : tblTabs}</div>
        <div class="exp-actions">
          <input id="expFilter" class="exp-filter" type="search" placeholder="Filter…" value="${esc(st.filter)}" />
          ${statusMeta}
          ${st.sqlOnly ? "" : `<button class="ghost${st.sqlOpen ? " active" : ""}" id="expSqlToggle">SQL</button>`}
          <select id="expExport" class="exp-sel" title="Export rows"><option value="">Export</option><option value="csv">CSV</option><option value="json">JSON</option></select>
        </div>
      </div>
      ${sqlHtml}
      <div class="exp-split">${gridHtml}${INS.renderPane(st, cols, rows, traceTbl, jobId)}</div>
    </div>`;
    const newScroll = container.querySelector(".exp-grid-wrap");
    if (newScroll) { newScroll.scrollLeft = sx; newScroll.scrollTop = sy; }
    if (window.FG_MEDIA_UI) window.FG_MEDIA_UI.mount(container);
    bindEvents(container, jobId, syms, callbacks, cols, rows, traceTbl, idColIdx);
  }

  function bindEvents(container, jobId, syms, callbacks, cols, rows, traceTbl, idColIdx) {
    container.querySelectorAll(".exp-pill").forEach((b) => {
      b.onclick = () => {
        st.mode = "table"; st.table = b.dataset.t; st.offset = 0; st.sortBy = null; st.cell = null; st.filter = "";
        st.scope = "lane"; st.query = `SELECT * FROM "${st.table}" LIMIT 50`;
        fetchAndPaint(container, jobId, syms, callbacks);
      };
    });
    const fltEl = container.querySelector("#expFilter");
    if (fltEl) fltEl.oninput = (e) => {
      st.filter = e.target.value;
      const pos = e.target.selectionStart;
      paint(container, jobId, syms, callbacks);
      const nf = container.querySelector("#expFilter");
      if (nf) { nf.focus(); nf.setSelectionRange(pos, pos); }
    };
    const limEl = container.querySelector("#expLim");
    if (limEl) limEl.onchange = () => { st.limit = Number(limEl.value); st.offset = 0; st.cell = null; fetchAndPaint(container, jobId, syms, callbacks); };
    const sqlTog = container.querySelector("#expSqlToggle");
    if (sqlTog) sqlTog.onclick = () => {
      st.sqlOpen = !st.sqlOpen;
      if (st.sqlOpen && !st.query) st.query = st.table ? `SELECT * FROM "${st.table}" LIMIT 50` : SYS_TEMPLATES[0][1];
      paint(container, jobId, syms, callbacks);
      if (st.sqlOpen) container.querySelector("#sqlInput")?.focus();
    };
    if (st.sqlOpen) {
      const ta = container.querySelector("#sqlInput");
      ta.oninput = (e) => { st.query = e.target.value; };
      ta.onkeydown = (e) => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") { e.preventDefault(); runSql(container, jobId, syms, callbacks); } };
      container.querySelector("#sqlRun").onclick = () => runSql(container, jobId, syms, callbacks);
      const sys = container.querySelector("#sqlSys");
      if (sys) sys.onchange = () => { if (sys.value !== "") { st.scope = "system"; st.query = SYS_TEMPLATES[Number(sys.value)][1]; runSql(container, jobId, syms, callbacks); } };
      const hist = container.querySelector("#sqlHist");
      if (hist) hist.onchange = () => { if (hist.value !== "") { st.query = st.history[Number(hist.value)]; paint(container, jobId, syms, callbacks); } };
    }
    if (st.mode === "table") {
      container.querySelectorAll(".exp-th-lbl").forEach((el) => {
        el.onclick = () => {
          const c = el.parentElement.dataset.col;
          st.sortDir = st.sortBy === c && st.sortDir === "asc" ? "desc" : "asc";
          st.sortBy = c; st.offset = 0; st.cell = null; fetchAndPaint(container, jobId, syms, callbacks);
        };
      });
    }
    container.querySelectorAll(".exp-col-res").forEach((h) => {
      h.onmousedown = (e) => {
        e.preventDefault(); e.stopPropagation();
        const col = h.dataset.rcol, th = h.parentElement, x0 = e.clientX, w0 = th.getBoundingClientRect().width;
        const onMove = (ev) => {
          const nw = Math.max(60, Math.min(640, Math.round(w0 + (ev.clientX - x0))));
          st.colW[col] = nw; th.style.width = th.style.minWidth = th.style.maxWidth = `${nw}px`;
        };
        const onUp = () => { window.removeEventListener("mousemove", onMove); window.removeEventListener("mouseup", onUp); paint(container, jobId, syms, callbacks); };
        window.addEventListener("mousemove", onMove); window.addEventListener("mouseup", onUp);
      };
    });
    container.querySelectorAll(".exp-td").forEach((td) => {
      td.onclick = () => {
        const ri = Number(td.dataset.r), ci = Number(td.dataset.c);
        const rowId = idColIdx >= 0 ? rows[ri][idColIdx] : null;
        if (ci === idColIdx && rowId && traceTbl && callbacks.onTraceRow) { callbacks.onTraceRow(traceTbl, rowId); return; }
        st.cell = { row: ri, col: cols[ci], val: rows[ri][ci], rowId }; st.insFmt = "auto";
        paint(container, jobId, syms, callbacks);
        ensureFullRow(container, jobId, syms, callbacks, traceTbl, rowId);
      };
    });
    const prev = container.querySelector("#expPrev"), next = container.querySelector("#expNext");
    if (prev) prev.onclick = () => { st.offset = Math.max(0, st.offset - st.limit); st.cell = null; fetchAndPaint(container, jobId, syms, callbacks); };
    if (next) next.onclick = () => { st.offset += st.limit; st.cell = null; fetchAndPaint(container, jobId, syms, callbacks); };
    const expSel = container.querySelector("#expExport");
    if (expSel) expSel.onchange = () => {
      if (expSel.value === "csv") downloadBlob(`${st.table || "query"}.csv`, "text/csv", toCsv(cols, rows));
      if (expSel.value === "json") downloadBlob(`${st.table || "query"}.json`, "application/json", JSON.stringify(rows.map((r) => Object.fromEntries(cols.map((c, i) => [c, r[i]]))), null, 2));
      expSel.value = "";
    };
    container.querySelectorAll("[data-itab]").forEach((b) => { b.onclick = () => { st.insTab = b.dataset.itab; paint(container, jobId, syms, callbacks); }; });
    container.querySelectorAll("[data-fmt]").forEach((b) => { b.onclick = () => { st.insFmt = b.dataset.fmt; paint(container, jobId, syms, callbacks); }; });
    container.querySelectorAll(".ins-field").forEach((el) => {
      el.onclick = () => {
        const ci = Number(el.dataset.fci);
        st.cell.col = el.dataset.fcol; st.cell.val = rows[st.cell.row]?.[ci] ?? ""; st.insTab = "cell"; st.insFmt = "auto";
        paint(container, jobId, syms, callbacks);
      };
    });
    const cdClose = container.querySelector("#cdClose"), cdCopy = container.querySelector("#cdCopy"), cdTrace = container.querySelector("#cdTrace");
    if (cdClose) cdClose.onclick = () => { st.cell = null; paint(container, jobId, syms, callbacks); };
    if (cdCopy) cdCopy.onclick = () => {
      const k = st.cell.rowId && traceTbl ? `${traceTbl}:${st.cell.rowId}` : null;
      navigator.clipboard.writeText((k && st.fullRowCache[k]?.[st.cell.col]) ?? st.cell.val ?? "");
    };
    if (cdTrace && st.cell?.rowId && traceTbl && callbacks.onTraceRow) cdTrace.onclick = () => callbacks.onTraceRow(traceTbl, st.cell.rowId);
    const insEl = container.querySelector("#insPane");
    if (insEl && window.FG_RESIZE) {
      window.FG_RESIZE.attach(container.querySelector("#resIns"), {
        axis: "x", invert: true, storeKey: "insW", min: 260, max: () => Math.max(360, container.getBoundingClientRect().width - 240),
        getVal: () => insEl.getBoundingClientRect().width, setVal: (v) => { insEl.style.width = `${v}px`; },
      });
    }
  }

  async function fetchAndPaint(container, jobId, syms, callbacks) {
    const reqId = ++st.reqId;
    st.running = true;
    paint(container, jobId, syms, callbacks);
    const qs = new URLSearchParams({ table: st.table, limit: String(st.limit), offset: String(st.offset), max_len: "400" });
    if (st.sortBy) { qs.set("sort_by", st.sortBy); qs.set("sort_dir", st.sortDir); }
    try {
      const r = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/sample?${qs.toString()}`);
      const data = await r.json();
      if (reqId !== st.reqId || !container.isConnected) return;
      st.data = r.ok ? data : { error: data.error || `HTTP ${r.status}`, columns: [], rows: [], total_rows: 0 };
    } catch (err) {
      if (reqId !== st.reqId || !container.isConnected) return;
      st.data = { error: String(err), columns: [], rows: [], total_rows: 0 };
    }
    st.running = false;
    paint(container, jobId, syms, callbacks);
  }

  function render(container, jobId, syms, focusTable, focusSqlTable, callbacks) {
    st.sqlOnly = false;
    const names = Object.keys(syms.tables || {});
    if (st.jobId !== jobId) {
      st.jobId = jobId; st.offset = 0; st.sortBy = null; st.cell = null; st.table = null; st.mode = "table"; st.fullRowCache = {}; st.filter = "";
    }
    if (focusSqlTable) {
      st.sqlOpen = true; st.scope = "lane"; st.table = focusSqlTable;
      st.query = `SELECT * FROM "${focusSqlTable}" LIMIT 50`;
      runSql(container, jobId, syms, callbacks);
      return;
    }
    if (!names.length) {
      st.sqlOpen = true; st.scope = "system"; st.mode = "sql";
      if (!st.query) st.query = SYS_TEMPLATES[0][1];
      paint(container, jobId, syms, callbacks);
      return;
    }
    if (focusTable && syms.tables[focusTable]) { st.mode = "table"; st.table = focusTable; st.offset = 0; st.sortBy = null; st.cell = null; }
    if (!st.table || !syms.tables[st.table]) { st.table = names[0]; st.offset = 0; st.sortBy = null; st.cell = null; }
    if (!st.query) st.query = `SELECT * FROM "${st.table}" LIMIT 50`;
    fetchAndPaint(container, jobId, syms, callbacks);
  }

  function setQuery(q, scope) {
    st.query = String(q || "");
    st.scope = scope || "system";
    st.data = null;
    st.mode = "sql";
    st.pendingAutoRun = true;
  }

  function renderSql(container, jobId, syms, focusSqlTable, callbacks) {
    st.sqlOnly = true; st.sqlOpen = true; st.mode = "sql";
    if (jobId) st.jobId = jobId;
    if (focusSqlTable) {
      st.scope = jobId ? "lane" : "system";
      st.table = focusSqlTable;
      st.query = `SELECT * FROM "${focusSqlTable}" LIMIT 50`;
      runSql(container, jobId || "", syms || { tables: {} }, callbacks);
      return;
    }
    if (st.pendingAutoRun) {
      st.pendingAutoRun = false;
      runSql(container, jobId || "", syms || { tables: {} }, callbacks);
      return;
    }
    if (!st.query) { st.scope = "system"; st.query = SYS_TEMPLATES[0][1]; }
    else if (!jobId) st.scope = "system";
    paint(container, jobId || "", syms || { tables: {} }, callbacks);
  }

  return { render, renderSql, setQuery };
})();
