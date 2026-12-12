/* Live DataFusion SQL Console + Row Provenance Tracer (with job-switch & race guards) */
window.FG_SQL = (() => {
  const { esc } = window.FG_EDITOR;
  const st = {
    jobId: null, query: "", lastQuery: "",
    history: [], lastResult: null, running: false, reqId: 0, traceReqId: 0,
  };

  const SYS_TEMPLATES = [
    ["fg.jobs", "SELECT id, name, status, submitted, targets FROM fg.jobs ORDER BY submitted DESC LIMIT 25"],
    ["fg.ops", "SELECT name, op_key, current, defined_in_job FROM fg.ops WHERE current ORDER BY name LIMIT 50"],
    ["fg.tables", "SELECT name, kind, rows, version FROM fg.tables ORDER BY name LIMIT 50"],
    ["fg.refs", "SELECT name, run_id, kind, updated_ms FROM fg.refs ORDER BY kind, name"],
    ["fg.calls", "SELECT job, op, status, rows_in, rows_out, rows_cached, worker_s FROM fg.calls ORDER BY finished DESC LIMIT 30"],
    ["fg.errors", "SELECT job, op, error_type, message, _id FROM fg.errors ORDER BY time DESC LIMIT 30"],
    ["fg.logs", "SELECT job, op, stream, line FROM fg.logs ORDER BY time DESC LIMIT 40"],
  ];

  function extractLaneTable(sql, syms) {
    const m = (sql || "").match(/FROM\s+"?(\w+)"?/i);
    return (m && syms.tables && syms.tables[m[1]]) ? m[1] : null;
  }

  async function execute(container, jobId, syms, callbacks) {
    const reqId = ++st.reqId;
    const runQuery = st.query;
    st.running = true;
    paint(container, jobId, syms, callbacks);
    const url = jobId ? `/api/jobs/${encodeURIComponent(jobId)}/sql` : "/api/sql";
    try {
      const r = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query: runQuery, scope: jobId ? "auto" : "system" }),
      });
      const data = await r.json();
      if (reqId !== st.reqId || !container.isConnected) return;
      st.lastQuery = runQuery;
      st.lastResult = r.ok ? data : { error: data.error || `HTTP ${r.status}`, elapsed_ms: data.elapsed_ms };
      if (r.ok && runQuery.trim() && st.history[0] !== runQuery.trim()) {
        st.history.unshift(runQuery.trim());
        if (st.history.length > 20) st.history.pop();
      }
    } catch (err) {
      if (reqId !== st.reqId || !container.isConnected) return;
      st.lastResult = { error: String(err) };
    }
    st.running = false;
    paint(container, jobId, syms, callbacks);
  }

  function paint(container, jobId, syms, callbacks) {
    const tbls = Object.keys(syms.tables || {});
    const tblChips = tbls.map((t) => `<button class="sql-chip" data-q="${esc(`SELECT * FROM "${t}" LIMIT 50`)}">${esc(t)}</button>`).join("");
    const sysChips = SYS_TEMPLATES.map(([lbl, q]) => `<button class="sql-chip sys" data-q="${esc(q)}">${esc(lbl)}</button>`).join("");
    const histOpts = st.history.map((h, i) => `<option value="${i}">${esc(h.slice(0, 70))}</option>`).join("");

    let resHtml = '<div class="empty">⌘↵ to run query</div>';
    if (st.running) {
      resHtml = '<div class="empty">Running…</div>';
    } else if (st.lastResult) {
      const r = st.lastResult;
      if (r.error) {
        resHtml = `<div style="padding:14px"><div class="err-box">${esc(r.error)}</div></div>`;
      } else {
        const cols = r.columns || [], rows = r.rows || [];
        const traceTbl = extractLaneTable(st.lastQuery, syms);
        const idIdx = traceTbl ? cols.indexOf("_id") : -1;
        const meta = `${r.row_count} rows${r.truncated ? " (first " + rows.length + ")" : ""} · ${r.elapsed_ms} ms`;
        if (!rows.length) {
          resHtml = `<div class="exp-subbar"><span>${esc(meta)}</span></div><div class="empty">0 rows</div>`;
        } else {
          const ths = cols.map((c) => `<th class="exp-th">${esc(c)}</th>`).join("");
          const trs = rows.map((row) =>
            `<tr>${row.map((v, ci) => `<td class="exp-td${ci === idIdx ? " exp-id" : ""}" data-id="${ci === idIdx ? esc(v) : ""}" data-tbl="${ci === idIdx ? esc(traceTbl) : ""}" title="${esc(v)}">${esc(v)}</td>`).join("")}</tr>`
          ).join("");
          resHtml = `<div class="exp-subbar"><span>${esc(meta)}</span></div><div class="exp-grid-wrap"><table class="exp-grid"><thead><tr>${ths}</tr></thead><tbody>${trs}</tbody></table></div>`;
        }
      }
    }

    container.innerHTML = `<div class="sql-wrap">
      <div class="sql-top">
        <div class="sql-chips">${tblChips}${sysChips}</div>
        <textarea id="sqlInput" class="sql-input" spellcheck="false" placeholder="SELECT * FROM ...">${esc(st.query)}</textarea>
        <div class="sql-bar">
          <div style="display:flex;align-items:center;gap:8px">
            <button id="sqlRun" class="primary">Run ⌘↵</button>
          </div>
          <div>${st.history.length ? `<select id="sqlHist" class="sql-hist"><option value="">History (${st.history.length})</option>${histOpts}</select>` : ""}</div>
        </div>
      </div>
      <div class="sql-res">${resHtml}</div>
    </div>`;

    const ta = container.querySelector("#sqlInput");
    ta.oninput = (e) => { st.query = e.target.value; };
    ta.onkeydown = (e) => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") { e.preventDefault(); execute(container, jobId, syms, callbacks); } };
    container.querySelector("#sqlRun").onclick = () => execute(container, jobId, syms, callbacks);
    container.querySelectorAll(".sql-chip").forEach((b) => {
      b.onclick = () => { st.query = b.dataset.q; execute(container, jobId, syms, callbacks); };
    });
    const hist = container.querySelector("#sqlHist");
    if (hist) hist.onchange = () => { if (hist.value !== "") { st.query = st.history[Number(hist.value)]; paint(container, jobId, syms, callbacks); } };
    container.querySelectorAll(".exp-id").forEach((td) => {
      td.onclick = () => {
        if (td.dataset.id && td.dataset.tbl && callbacks.onTraceRow) callbacks.onTraceRow(td.dataset.tbl, td.dataset.id);
      };
    });
  }

  function render(container, jobId, syms, prefillTable, callbacks) {
    if (st.jobId !== jobId) {
      st.jobId = jobId; st.reqId++; st.lastResult = null; st.running = false;
      if (!prefillTable) {
        const first = Object.keys(syms.tables || {})[0];
        st.query = first ? `SELECT * FROM "${first}" LIMIT 50` : SYS_TEMPLATES[0][1];
      }
    }
    if (prefillTable) {
      st.query = `SELECT * FROM "${prefillTable}" LIMIT 50`;
      execute(container, jobId, syms, callbacks);
      return;
    }
    paint(container, jobId, syms, callbacks);
  }

  async function openTraceModal(modalEl, jobId, table, rowId) {
    const reqId = ++st.traceReqId;
    modalEl.innerHTML = `<div class="modal-box"><div class="cd-hdr"><span>Row Provenance Trace: <strong>${esc(table)}</strong> / <code>${esc(rowId)}</code></span><button id="trClose">×</button></div><div class="empty">Tracing lineage...</div></div>`;
    modalEl.style.display = "flex";
    modalEl.querySelector("#trClose").onclick = () => { modalEl.style.display = "none"; };
    try {
      const r = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/trace?table=${encodeURIComponent(table)}&id=${encodeURIComponent(rowId)}`);
      const data = await r.json();
      if (reqId !== st.traceReqId) return;
      const errMsg = !r.ok ? (data.error || `HTTP ${r.status}`) : data.error;
      modalEl.innerHTML = `<div class="modal-box">
        <div class="cd-hdr"><span>Row Provenance Trace: <strong>${esc(table)}</strong> / <code>${esc(rowId)}</code></span><button id="trClose">×</button></div>
        <div class="modal-body">
          ${errMsg ? `<div class="err-box">${esc(errMsg)}</div>` : ""}
          <div class="hc-sec"><span>Row & Lineage Stamp (_id, _pos, _job, _parent, _call)</span></div>
          <pre class="hc-code">${esc(JSON.stringify(data.row ?? null, null, 2))}</pre>
          <div class="hc-sec"><span>Errors (${(data.errors || []).length})</span></div>
          <pre class="hc-code">${esc(JSON.stringify(data.errors ?? [], null, 2))}</pre>
          <div class="hc-sec"><span>Logs (${(data.logs || []).length})</span></div>
          <pre class="hc-code">${esc(JSON.stringify(data.logs ?? [], null, 2))}</pre>
        </div>
      </div>`;
      modalEl.querySelector("#trClose").onclick = () => { modalEl.style.display = "none"; };
    } catch (err) {
      if (reqId !== st.traceReqId) return;
      modalEl.innerHTML = `<div class="modal-box"><div class="cd-hdr"><span>Trace Error</span><button id="trClose">×</button></div><div class="empty">${esc(err)}</div></div>`;
      modalEl.querySelector("#trClose").onclick = () => { modalEl.style.display = "none"; };
    }
  }

  function setQuery(q) { st.query = String(q || ""); st.lastResult = null; }

  return { render, openTraceModal, setQuery };
})();
