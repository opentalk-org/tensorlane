/* Execution Drawer: Monospace Log Stream, Expandable Error Tracebacks & Grouped Call Telemetry */
window.FG_PANEL = (() => {
  const { esc } = window.FG_EDITOR;
  const st = {
    open: false, tab: "logs", jobId: null, reqId: 0, loading: false, err: null,
    diag: null, tel: null, opFilter: "", streamFilter: "all", search: "",
    expandedErrs: {}, expandedOps: {}, onToggle: null,
  };

  const fmtTime = (iso) => {
    if (!iso) return "";
    const d = new Date(iso);
    return isNaN(d.getTime()) ? String(iso).slice(11, 19) : d.toTimeString().slice(0, 8);
  };
  const fmtDur = (s) => {
    const n = Number(s || 0);
    return n >= 1 ? `${n.toFixed(2)}s` : `${(n * 1000).toFixed(1)}ms`;
  };

  function distinctOps() {
    const set = new Set();
    const t = st.tel || {};
    (t.logs || []).forEach((r) => r.op && set.add(r.op));
    (t.errors || []).forEach((r) => r.op && set.add(r.op));
    (t.calls || []).forEach((r) => r.op && set.add(r.op));
    return [...set].sort();
  }

  function renderLogs() {
    const q = st.search.trim().toLowerCase();
    const rows = ((st.tel && st.tel.logs) || []).filter((r) => {
      if (st.opFilter && r.op !== st.opFilter) return false;
      if (st.streamFilter !== "all" && String(r.stream || "stdout").toLowerCase() !== st.streamFilter) return false;
      if (q && !`${r.op || ""} ${r.line || ""}`.toLowerCase().includes(q)) return false;
      return true;
    }).slice().reverse();
    if (!rows.length) return '<div class="empty" style="padding:18px">No matching logs for this run.</div>';
    return `<div class="log-stream">${rows.map((r) => {
      const isErr = String(r.stream || "").toLowerCase() === "stderr";
      return `<div class="log-line${isErr ? " is-stderr" : ""}">
        <span class="log-ts">${esc(fmtTime(r.time))}</span>
        <span class="log-op">${esc(r.op || "worker")}</span>
        <span class="log-st">${esc(r.stream || "stdout")}</span>
        <span class="log-msg">${esc(r.line ?? "")}</span>
      </div>`;
    }).join("")}</div>`;
  }

  function renderErrors() {
    const q = st.search.trim().toLowerCase();
    const rows = ((st.tel && st.tel.errors) || []).filter((r) => {
      if (st.opFilter && r.op !== st.opFilter) return false;
      if (q && !`${r.op || ""} ${r.error_type || ""} ${r.message || ""} ${r._id || ""}`.toLowerCase().includes(q)) return false;
      return true;
    });
    if (!rows.length) return '<div class="empty" style="padding:18px">No errors recorded for this run.</div>';
    return `<div class="err-list">${rows.map((r, i) => {
      const key = `${r.call || i}:${r._id || i}`;
      const open = st.expandedErrs[key] ?? (i === 0);
      const tb = r.traceback || r.message || "";
      return `<div class="err-item">
        <div class="err-hdr" data-ek="${esc(key)}" data-eo="${open ? "1" : "0"}">
          <span class="err-left">
            <span class="cm-chev">${open ? "▾" : "▸"}</span>
            <span class="err-type">${esc(r.error_type || "Error")}</span>
            <span class="err-op">${esc(r.op || "")}</span>
            <span class="err-msg">${esc(r.message || "")}</span>
          </span>
          <span class="err-meta">${r._id ? `row <code>${esc(r._id)}</code>` : ""}${r.attempts ? ` · ${r.attempts} tries` : ""} · ${esc(fmtTime(r.time))}</span>
        </div>
        ${open && tb ? `<pre class="err-tb">${esc(tb)}</pre>` : ""}
      </div>`;
    }).join("")}</div>`;
  }

  function renderCalls() {
    const q = st.search.trim().toLowerCase();
    const raw = ((st.tel && st.tel.calls) || []).filter((r) => {
      if (st.opFilter && r.op !== st.opFilter) return false;
      if (q && !`${r.op || ""} ${r.status || ""}`.toLowerCase().includes(q)) return false;
      return true;
    });
    if (!raw.length) return '<div class="empty" style="padding:18px">No call telemetry for this run.</div>';
    const groups = Object.values(raw.reduce((acc, r) => {
      const k = r.op || "op";
      if (!acc[k]) acc[k] = { op: k, n: 0, rows_in: 0, rows_out: 0, cached: 0, worker_s: 0, items: [] };
      acc[k].n++; acc[k].rows_in += Number(r.rows_in || 0); acc[k].rows_out += Number(r.rows_out || 0);
      acc[k].cached += Number(r.rows_cached || 0); acc[k].worker_s += Number(r.worker_s || 0);
      acc[k].items.push(r);
      return acc;
    }, {})).sort((a, b) => b.worker_s - a.worker_s);

    const trs = groups.map((g) => {
      const open = Boolean(st.expandedOps[g.op]);
      const main = `<tr class="cm-grp-row" data-cop="${esc(g.op)}">
        <td class="exp-td"><span class="cm-chev">${open ? "▾" : "▸"}</span><span class="fl-mono">${esc(g.op)}</span></td>
        <td class="exp-td num">${g.n}</td>
        <td class="exp-td num">${g.rows_in.toLocaleString()}</td>
        <td class="exp-td num">${g.rows_out.toLocaleString()}</td>
        <td class="exp-td num">${g.cached.toLocaleString()}</td>
        <td class="exp-td num">${fmtDur(g.worker_s)}</td>
        <td class="exp-td num">${fmtDur(g.worker_s / Math.max(1, g.n))}</td>
      </tr>`;
      const kids = open ? g.items.slice(0, 40).map((c) => `<tr class="cm-child-row">
        <td class="exp-td" style="padding-left:26px"><span class="cm-tree">└</span> ${esc(c.status || "ok")}</td>
        <td class="exp-td num cm-muted">1</td>
        <td class="exp-td num cm-muted">${Number(c.rows_in || 0)}</td>
        <td class="exp-td num cm-muted">${Number(c.rows_out || 0)}</td>
        <td class="exp-td num cm-muted">${Number(c.rows_cached || 0)}</td>
        <td class="exp-td num cm-muted">${fmtDur(c.worker_s)}</td>
        <td class="exp-td num cm-muted">${esc(fmtTime(c.finished))}</td>
      </tr>`).join("") : "";
      return main + kids;
    }).join("");
    return `<table class="exp-grid"><thead><tr><th class="exp-th">Op</th><th class="exp-th num">Batches</th><th class="exp-th num">In</th><th class="exp-th num">Out</th><th class="exp-th num">Cached</th><th class="exp-th num">Total CPU</th><th class="exp-th num">Avg / Batch</th></tr></thead><tbody>${trs}</tbody></table>`;
  }

  function paint(panelEl) {
    const res = document.getElementById("resBottom");
    if (!st.open) { panelEl.style.display = "none"; if (res) res.style.display = "none"; return; }
    panelEl.style.display = "flex";
    if (res) res.style.display = "block";
    const eCount = (st.tel && st.tel.errors) ? st.tel.errors.length : 0;
    const cCount = (st.tel && st.tel.calls) ? st.tel.calls.length : 0;
    const lCount = (st.tel && st.tel.logs) ? st.tel.logs.length : 0;
    const dCount = (st.diag && st.diag.diagnostics) ? st.diag.diagnostics.length : 0;

    const tabs = [
      ["logs", "Logs", lCount ? String(lCount) : ""],
      ["errors", "Errors", eCount ? String(eCount) : ""],
      ["calls", "Calls", cCount ? String(cCount) : ""],
      ...(dCount ? [["problems", "Problems", String(dCount)]] : []),
    ];
    const tabHtml = tabs.map(([k, lbl, cnt]) => `<div class="ptab${st.tab === k ? " active" : ""}" data-pt="${k}">${esc(lbl)}${cnt ? `<span class="ptab-cnt${k === "errors" ? " is-err" : ""}">${esc(cnt)}</span>` : ""}</div>`).join("");

    const ops = distinctOps();
    const opSel = `<select id="pOpFilt" class="p-sel"><option value="">All ops</option>${ops.map((o) => `<option value="${esc(o)}"${st.opFilter === o ? " selected" : ""}>${esc(o)}</option>`).join("")}</select>`;
    const stSel = st.tab === "logs"
      ? `<select id="pStreamFilt" class="p-sel"><option value="all"${st.streamFilter === "all" ? " selected" : ""}>stdout+stderr</option><option value="stdout"${st.streamFilter === "stdout" ? " selected" : ""}>stdout</option><option value="stderr"${st.streamFilter === "stderr" ? " selected" : ""}>stderr</option></select>` : "";

    let body = "";
    if (st.loading) body = '<div class="empty" style="padding:18px">Loading…</div>';
    else if (st.err) body = `<div style="padding:10px"><div class="err-box">${esc(st.err)}</div></div>`;
    else if (st.tab === "problems") body = ((st.diag && st.diag.diagnostics) || []).map((d) => `<div class="prob-row"><span style="color:var(--err);font-weight:600">ERR</span><span>${esc(d.message)}</span></div>`).join("") || '<div class="empty" style="padding:18px;color:var(--ok)">0 diagnostics</div>';
    else if (st.tab === "errors") body = renderErrors();
    else if (st.tab === "calls") body = renderCalls();
    else body = renderLogs();

    panelEl.innerHTML = `<div class="panel-hdr">
      <div class="panel-tabs">${tabHtml}</div>
      <div class="panel-tools">${opSel}${stSel}<input id="pSearch" class="p-search" placeholder="Filter…" value="${esc(st.search)}" /><button class="ghost" id="panelClose">×</button></div>
    </div><div class="panel-body">${body}</div>`;

    panelEl.querySelectorAll(".ptab").forEach((el) => { el.onclick = () => { st.tab = el.dataset.pt; paint(panelEl); }; });
    panelEl.querySelector("#panelClose").onclick = () => { st.open = false; paint(panelEl); if (st.onToggle) st.onToggle(false); };
    const opEl = panelEl.querySelector("#pOpFilt");
    if (opEl) opEl.onchange = () => { st.opFilter = opEl.value; paint(panelEl); };
    const stEl = panelEl.querySelector("#pStreamFilt");
    if (stEl) stEl.onchange = () => { st.streamFilter = stEl.value; paint(panelEl); };
    const srEl = panelEl.querySelector("#pSearch");
    if (srEl) srEl.oninput = () => { st.search = srEl.value; paint(panelEl); srEl.focus(); };
    panelEl.querySelectorAll("[data-ek]").forEach((el) => { el.onclick = () => { st.expandedErrs[el.dataset.ek] = el.dataset.eo !== "1"; paint(panelEl); }; });
    panelEl.querySelectorAll("[data-cop]").forEach((tr) => { tr.onclick = () => { st.expandedOps[tr.dataset.cop] = !st.expandedOps[tr.dataset.cop]; paint(panelEl); }; });
  }

  async function load(panelEl, jobId, callbacks) {
    if (callbacks && callbacks.onToggle) st.onToggle = callbacks.onToggle;
    if (!jobId) return;
    const reqId = ++st.reqId;
    const isNewJob = st.jobId !== jobId;
    st.jobId = jobId; st.loading = isNewJob; st.err = null;
    if (isNewJob) { st.tel = null; st.opFilter = ""; st.expandedErrs = {}; paint(panelEl); }
    try {
      const r = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/telemetry`);
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const tel = await r.json();
      if (reqId !== st.reqId) return;
      st.tel = tel; st.loading = false;
      paint(panelEl);
    } catch (err) {
      if (reqId !== st.reqId) return;
      st.loading = false; st.err = String(err); paint(panelEl);
    }
  }

  function toggle(panelEl, jobId, callbacks, forceOpen, tab) {
    if (callbacks && callbacks.onToggle) st.onToggle = callbacks.onToggle;
    if (tab && st.open && st.tab === tab && forceOpen === undefined) {
      st.open = false; paint(panelEl); if (st.onToggle) st.onToggle(false); return false;
    }
    st.open = forceOpen !== undefined ? forceOpen : (tab ? true : !st.open);
    if (tab) st.tab = tab;
    paint(panelEl);
    if (st.open && jobId && (st.jobId !== jobId || !st.tel)) load(panelEl, jobId);
    if (st.onToggle) st.onToggle(st.open, st.tab);
    return st.open;
  }

  function showResult(panelEl, mode, data, callbacks) {
    if (callbacks && callbacks.onToggle) st.onToggle = callbacks.onToggle;
    st.open = true; st.loading = false; st.err = data && data.error ? data.error : null;
    if (mode === "check") { st.tab = "problems"; st.diag = data; }
    paint(panelEl);
    if (st.onToggle) st.onToggle(true, st.tab);
  }

  return { load, toggle, showResult, isOpen: () => st.open };
})();
