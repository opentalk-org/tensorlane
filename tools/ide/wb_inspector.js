/* Context-Aware, Millions-Row-Capable Right Inspector (Rows, Diff, Op, Errors) */
window.FG_WB_INSPECTOR = (() => {
  const { esc, renderDiff: renderCodeDiff, highlightPySnippet } = window.FG_EDITOR;
  const fmtN = (n) => Number(n || 0).toLocaleString();
  const st = {
    pageSize: 50,
    offset: 0,
    sortBy: null,
    sortDir: "asc",
    where: "",
    onlyFailed: false,
    diffMode: "data",
    allErrors: false,
    rowReq: 0,
    lastKey: null,
    lastData: null,
    pyCache: {},
  };

  function resetPaging(key) {
    if (st.lastKey !== key) {
      st.lastKey = key;
      st.offset = 0;
      st.sortBy = null;
      st.sortDir = "asc";
      st.where = "";
      st.onlyFailed = false;
      st.lastData = null;
    }
  }

  function openCellModal(modal, ctx, rowId, colName, rawVal) {
    if (!modal) return;
    const bodyHtml = window.FG_INSPECTOR?.renderDetail
      ? window.FG_INSPECTOR.renderDetail(rawVal, colName)
      : `<pre class="wb-code-pre">${esc(String(rawVal ?? "null"))}</pre>`;
    modal.innerHTML = `<div class="wb-cell-dlg">
      <div class="wb-pop-hdr" style="padding:10px 14px;margin:0">
        <div>
          <div class="wb-pop-title">${esc(ctx.table)}.${esc(colName)}</div>
          <div class="wb-mono">row _id: ${esc(rowId || "—")} · commit ${esc(ctx.job.id)}</div>
        </div>
        <div style="display:flex;gap:6px">
          ${rowId ? '<button class="ghost wb-sm-btn" id="btnCellTrace">Trace Provenance</button>' : ""}
          <button class="ghost icon-btn" id="btnCellClose">×</button>
        </div>
      </div>
      <div class="wb-cell-body">${bodyHtml}</div>
    </div>`;
    modal.style.display = "flex";
    window.FG_MEDIA_UI?.hydrate?.(modal);
    modal.onclick = (e) => { if (e.target === modal) modal.style.display = "none"; };
    modal.querySelector("#btnCellClose")?.addEventListener("click", () => { modal.style.display = "none"; });
    modal.querySelector("#btnCellTrace")?.addEventListener("click", () => {
      modal.style.display = "none";
      ctx.onTraceRow?.(ctx.table, rowId);
    });
  }

  async function renderRows(el, ctx) {
    const { job, table, column, syms, telemetry } = ctx;
    if (!job || !table) {
      el.innerHTML = '<div class="empty">Select a table or column from Code or Graph to browse rows.</div>';
      return;
    }
    const key = `${job.id}:${table}:${column || ""}`;
    resetPaging(key);
    const tInfo = (syms.tables || {})[table] || {};
    const colsMeta = tInfo.columns || [];
    const jobErrs = (telemetry?.errors || []).filter((e) => !table || true);
    const failedIds = [...new Set(jobErrs.map((e) => e._id).filter(Boolean))];

    el.innerHTML = `
      <div class="wb-rows-bar">
        <input id="wbWhereIn" class="wb-input" placeholder='Filter WHERE (e.g. word_count > 500) or _id…' value="${esc(st.where)}" />
        <button id="wbApplyFilter" class="ghost wb-sm-btn">Filter</button>
        <button id="wbFailedOnly" class="wb-chip ${st.onlyFailed ? "active" : ""}" title="Jump straight to failed _id rows via fg.errors">Failed (${failedIds.length})</button>
        <div class="wb-jump-wrap">
          <span>#</span>
          <input id="wbJumpRow" class="wb-input wb-jump-in" type="number" min="0" value="${st.offset}" title="Jump to row position (0-based)" />
          <select id="wbPageSz" class="wb-select wb-select-sm" title="Window size">
            ${[50, 100, 250].map((n) => `<option value="${n}" ${st.pageSize === n ? "selected" : ""}>${n}/pg</option>`).join("")}
          </select>
        </div>
      </div>
      ${colsMeta.length ? `<div class="wb-col-pills">
        <button class="wb-chip ${!column ? "active" : ""}" data-col-pick="">All (${colsMeta.length})</button>
        ${colsMeta.map((c) => `<button class="wb-chip ${column === c.name ? "active" : ""}" data-col-pick="${esc(c.name)}" title="${esc(c.op || c.type || "")}">${esc(c.name)}</button>`).join("")}
      </div>` : ""}
      <div id="wbGridWrap" class="wb-grid-wrap"><div class="empty">Loading window…</div></div>
      <div id="wbRowsFoot" class="wb-rows-foot"><span>Loading…</span></div>
    `;

    el.querySelectorAll("[data-col-pick]").forEach((b) => {
      b.onclick = () => ctx.onSelectTarget?.({ kind: b.dataset.colPick ? "column" : "table", table, column: b.dataset.colPick || null });
    });
    const whereIn = el.querySelector("#wbWhereIn");
    const runFilter = () => { st.where = whereIn.value.trim(); st.offset = 0; renderRows(el, ctx); };
    el.querySelector("#wbApplyFilter").onclick = runFilter;
    whereIn.onkeydown = (e) => { if (e.key === "Enter") runFilter(); };
    el.querySelector("#wbFailedOnly").onclick = () => { st.onlyFailed = !st.onlyFailed; st.offset = 0; renderRows(el, ctx); };
    el.querySelector("#wbJumpRow").onchange = (e) => { st.offset = Math.max(0, Number(e.target.value) || 0); renderRows(el, ctx); };
    el.querySelector("#wbPageSz").onchange = (e) => { st.pageSize = Number(e.target.value) || 50; renderRows(el, ctx); };

    const reqId = ++st.rowReq;
    const grid = el.querySelector("#wbGridWrap");
    const foot = el.querySelector("#wbRowsFoot");
    try {
      let data;
      if (st.onlyFailed) {
        if (!failedIds.length) {
          grid.innerHTML = '<div class="empty">No failed rows recorded in fg.errors for this commit.</div>';
          foot.innerHTML = '<span>0 failed rows</span>';
          return;
        }
        const idList = failedIds.slice(0, 100).map((x) => `'${String(x).replace(/'/g, "''")}'`).join(", ");
        const q = `SELECT * FROM "${table.replace(/"/g, '""')}" WHERE _id IN (${idList}) LIMIT ${st.pageSize}`;
        const r = await fetch(`/api/jobs/${encodeURIComponent(job.id)}/sql`, {
          method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ query: q, scope: "lane" }),
        });
        data = await r.json();
        data.total_rows = data.row_count ?? (data.rows || []).length;
      } else if (st.where) {
        const w = /^[\w-]+$/.test(st.where) ? `_id = '${st.where.replace(/'/g, "''")}'` : st.where;
        const proj = column ? `_id, "${column.replace(/"/g, '""')}"` : "*";
        const q = `SELECT ${proj} FROM "${table.replace(/"/g, '""')}" WHERE ${w} LIMIT ${st.pageSize}`;
        const r = await fetch(`/api/jobs/${encodeURIComponent(job.id)}/sql`, {
          method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ query: q, scope: "lane" }),
        });
        data = await r.json();
        data.total_rows = data.row_count ?? (data.rows || []).length;
      } else {
        const qs = new URLSearchParams({ table, limit: String(st.pageSize), offset: String(st.offset), max_len: "160" });
        if (column) qs.set("column", column);
        if (st.sortBy) { qs.set("sort_by", st.sortBy); qs.set("sort_dir", st.sortDir); }
        const r = await fetch(`/api/jobs/${encodeURIComponent(job.id)}/sample?${qs}`);
        data = await r.json();
      }
      if (reqId !== st.rowReq) return;
      st.lastData = data;
      ctx.onRowsLoaded?.(data);
      if (data.error || data.note) {
        grid.innerHTML = `<div class="empty" style="color:var(--warn)">${esc(data.error || data.note)}</div>`;
        foot.innerHTML = `<span>${esc(data.elapsed_ms ? `${data.elapsed_ms} ms` : "error")}</span>`;
        return;
      }
      const cols = data.columns || [];
      const rows = data.rows || [];
      const total = Number(data.total_rows ?? rows.length);
      const idIdx = cols.indexOf("_id");
      const preview = (v) => (window.FG_INSPECTOR?.cellPreview ? window.FG_INSPECTOR.cellPreview(v) : esc(String(v ?? "null")));

      if (!rows.length) {
        grid.innerHTML = '<div class="empty">0 rows in this window.</div>';
      } else {
        grid.innerHTML = `<table class="wb-tbl"><thead><tr>${cols.map((c) => {
          const arrow = st.sortBy === c ? (st.sortDir === "asc" ? " ▲" : " ▼") : "";
          return `<th data-sort="${esc(c)}" title="Click to sort">${esc(c)}${arrow}</th>`;
        }).join("")}</tr></thead><tbody>${rows.map((row, ri) => `<tr data-ri="${ri}">${row.map((cell, ci) => `<td data-ci="${ci}">${preview(cell)}</td>`).join("")}</tr>`).join("")}</tbody></table>`;

        grid.querySelectorAll("th[data-sort]").forEach((th) => {
          th.onclick = () => {
            if (total > 100000 && !window.confirm(`Table has ${fmtN(total)} rows. Global ORDER BY may scan many fragments — sort anyway?`)) return;
            const c = th.dataset.sort;
            st.sortDir = st.sortBy === c && st.sortDir === "asc" ? "desc" : "asc";
            st.sortBy = c; st.offset = 0;
            renderRows(el, ctx);
          };
        });
        grid.querySelectorAll("td[data-ci]").forEach((td) => {
          td.onclick = () => {
            const ri = Number(td.parentElement.dataset.ri), ci = Number(td.dataset.ci);
            const row = rows[ri];
            const rid = idIdx >= 0 ? String(row[idIdx]) : "";
            openCellModal(ctx.cellModal, ctx, rid, cols[ci], row[ci]);
          };
        });
      }

      const start = rows.length ? st.offset + 1 : 0;
      const end = st.offset + rows.length;
      const statsStr = data.stats ? ` · nulls ${fmtN(data.stats.nulls)} · distinct ${fmtN(data.stats.distinct)}` : "";
      const msStr = data.elapsed_ms ? ` · ${data.elapsed_ms} ms` : "";
      foot.innerHTML = `
        <span>${fmtN(start)}–${fmtN(end)} of ${fmtN(total)} rows${statsStr}${msStr}</span>
        <div style="display:flex;gap:4px">
          <button class="wb-chip" id="wbPgPrev" ${st.offset <= 0 ? "disabled" : ""}>← Prev</button>
          <button class="wb-chip" id="wbPgNext" ${end >= total ? "disabled" : ""}>Next →</button>
        </div>`;
      foot.querySelector("#wbPgPrev")?.addEventListener("click", () => { st.offset = Math.max(0, st.offset - st.pageSize); renderRows(el, ctx); });
      foot.querySelector("#wbPgNext")?.addEventListener("click", () => { st.offset = st.offset + st.pageSize; renderRows(el, ctx); });
    } catch (err) {
      if (reqId !== st.rowReq) return;
      grid.innerHTML = `<div class="empty" style="color:var(--err)">${esc(err)}</div>`;
    }
  }

  async function renderDiff(el, ctx) {
    const { job, compareTarget, table, column, syms } = ctx;
    if (!job || !compareTarget) {
      el.innerHTML = `<div class="empty" style="padding:28px;text-align:center">
        <div>Pick a branch or commit in <b>Compare</b> (top bar) to diff code &amp; rows side-by-side.</div>
      </div>`;
      return;
    }
    const baseLabel = compareTarget.label;
    const headLabel = ctx.activeRefShort || job.id;
    el.innerHTML = `
      <div class="wb-rows-bar">
        <span class="wb-mono">Diff: <b>${esc(baseLabel)}</b> → <b>${esc(headLabel)}</b></span>
        <div style="margin-left:auto;display:flex;gap:4px">
          <button class="wb-chip ${st.diffMode === "data" ? "active" : ""}" data-dm="data">Data Diff</button>
          <button class="wb-chip ${st.diffMode === "code" ? "active" : ""}" data-dm="code">.tlane Diff</button>
        </div>
      </div>
      <div id="wbDiffBody" class="wb-scroll"><div class="empty">Computing diff…</div></div>
    `;
    el.querySelectorAll("[data-dm]").forEach((b) => { b.onclick = () => { st.diffMode = b.dataset.dm; renderDiff(el, ctx); }; });
    const body = el.querySelector("#wbDiffBody");

    if (st.diffMode === "code") {
      const baseTlane = compareTarget.job?.tlane || "";
      body.innerHTML = renderCodeDiff(baseTlane, job.tlane || "", syms, "");
      return;
    }
    if (!table) {
      body.innerHTML = '<div class="empty">Select a table in Code or Graph to diff rows.</div>';
      return;
    }
    const col = column || (((syms.tables || {})[table]?.columns || []).find((c) => c.name !== "_id")?.name);
    if (compareTarget.refShort && ctx.activeRefShort && compareTarget.refShort !== ctx.activeRefShort) {
      const q = col
        ? `SELECT COALESCE(a._id, b._id) AS _id, a."${col}" AS base_val, b."${col}" AS head_val FROM "${compareTarget.refShort}".${table} a FULL OUTER JOIN "${ctx.activeRefShort}".${table} b ON a._id = b._id WHERE a."${col}" IS DISTINCT FROM b."${col}" LIMIT 100`
        : `SELECT a._id FROM "${compareTarget.refShort}".${table} a LIMIT 50`;
      const r = await fetch("/api/sql", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ query: q }) });
      const res = await r.json();
      if (res.error) { body.innerHTML = `<div class="wb-card" style="color:var(--warn)">${esc(res.error)}</div>`; return; }
      const rows = res.rows || [];
      body.innerHTML = `<div class="wb-mono" style="margin-bottom:8px">${rows.length} changed rows shown (${res.elapsed_ms || 0} ms) · column <b>${esc(col || "*")}</b></div>`
        + (rows.length ? `<table class="wb-tbl"><thead><tr>${(res.columns || []).map((c) => `<th>${esc(c)}</th>`).join("")}</tr></thead><tbody>${rows.map((rw) => `<tr>${rw.map((v) => `<td>${esc(String(v ?? "null"))}</td>`).join("")}</tr>`).join("")}</tbody></table>` : '<div class="empty">0 changed rows in sampled diff.</div>');
      return;
    }
    // Commit-to-commit sample diff fallback when comparing two historical job commits directly
    const baseJob = compareTarget.job;
    if (!baseJob) { body.innerHTML = '<div class="empty">Selected compare target has no commit.</div>'; return; }
    const [rA, rB] = await Promise.all([
      fetch(`/api/jobs/${encodeURIComponent(baseJob.id)}/sample?table=${encodeURIComponent(table)}&limit=100&max_len=160`).then((x) => x.json()),
      fetch(`/api/jobs/${encodeURIComponent(job.id)}/sample?table=${encodeURIComponent(table)}&limit=100&max_len=160`).then((x) => x.json()),
    ]);
    const idA = (rA.columns || []).indexOf("_id"), idB = (rB.columns || []).indexOf("_id");
    const cA = (rA.columns || []).indexOf(col), cB = (rB.columns || []).indexOf(col);
    const mapA = new Map((rA.rows || []).map((r) => [idA >= 0 ? String(r[idA]) : "", cA >= 0 ? r[cA] : null]));
    const diffs = [];
    for (const r of (rB.rows || [])) {
      const id = idB >= 0 ? String(r[idB]) : "", vB = cB >= 0 ? r[cB] : null, vA = mapA.get(id);
      if (String(vA ?? "") !== String(vB ?? "")) diffs.push([id, vA ?? "—", vB ?? "—"]);
    }
    body.innerHTML = `
      <div class="wb-mono" style="margin-bottom:8px">Sampled first 100 rows · ${esc(table)}.${esc(col || "*")} · <b>${fmtN(rA.total_rows)}</b> → <b>${fmtN(rB.total_rows)}</b> total rows · <b>${diffs.length}</b> deltas in window</div>
      ${diffs.length ? `<table class="wb-tbl"><thead><tr><th>_id</th><th>${esc(baseJob.id)}</th><th>${esc(job.id)}</th></tr></thead><tbody>${diffs.map(([id, a, b]) => `<tr><td>${esc(id)}</td><td style="color:var(--fg-muted)">${esc(String(a))}</td><td style="color:var(--warn)">${esc(String(b))}</td></tr>`).join("")}</tbody></table>` : '<div class="empty">Values match across sampled window.</div>'}
    `;
  }

  async function renderOp(el, ctx) {
    const { job, opName, table, syms, telemetry } = ctx;
    const ops = syms.ops || {};
    if (!opName) {
      const tOps = table ? Object.entries(ops).filter(([name]) => ((syms.tables || {})[table]?.columns || []).some((c) => String(c.op || "").startsWith(name + "("))) : Object.entries(ops);
      const list = tOps.length ? tOps : Object.entries(ops);
      if (!list.length) { el.innerHTML = '<div class="empty">No Python ops in this commit.</div>'; return; }
      el.innerHTML = `<div class="wb-scroll">${list.map(([k, o]) => {
        const out = o.job_outcome;
        const badge = out ? `<span class="wb-mpill ${out.status === "failed" ? "err" : "ok"}">${esc(out.status)} ${out.out ? fmtN(out.out) + "r" : ""}</span>` : "";
        return `<div class="wb-card" style="cursor:pointer" data-pick-op="${esc(k)}">
          <div class="wb-card-hdr"><span style="font-family:var(--mono);color:var(--fn)">${esc(k)}</span><div style="display:flex;gap:5px">${o.version ? `<span class="wb-mpill">v${o.version}</span>` : ""}${badge}</div></div>
          <div class="wb-mono">${esc(o.signature || "")}</div>
          ${o.doc ? `<div style="font-size:12px;color:var(--fg-secondary);margin-top:4px">${esc(o.doc)}</div>` : ""}
        </div>`;
      }).join("")}</div>`;
      el.querySelectorAll("[data-pick-op]").forEach((c) => { c.onclick = () => ctx.onSelectTarget?.({ kind: "op", opName: c.dataset.pickOp, table }); });
      return;
    }
    const info = ops[opName] || {};
    const calls = (telemetry?.calls || []).filter((c) => c.op === opName || String(c.op || "").endsWith("." + opName));
    const totOut = calls.reduce((s, c) => s + Number(c.rows_out || 0), 0);
    const totHit = calls.reduce((s, c) => s + Number(c.rows_cached || 0), 0);
    const totSec = calls.reduce((s, c) => s + Number(c.worker_s || 0), 0);
    let srcHtml = '<div class="wb-mono">No Python source path recorded.</div>';
    if (info.source && job) {
      const ck = `${job.id}:${info.source}`;
      if (!st.pyCache[ck]) {
        const r = await fetch(`/api/jobs/${encodeURIComponent(job.id)}/py_source?path=${encodeURIComponent(info.source)}`);
        st.pyCache[ck] = r.ok ? await r.json() : null;
      }
      const py = st.pyCache[ck];
      if (py?.content) {
        const lines = py.content.split("\n"), sLn = Math.max(0, (info.py_line || 1) - 1);
        const snippet = lines.slice(sLn, Math.min(lines.length, sLn + 45)).join("\n");
        srcHtml = `<pre class="wb-code-pre">${highlightPySnippet ? highlightPySnippet(snippet) : esc(snippet)}</pre>`;
      }
    }
    el.innerHTML = `<div class="wb-scroll">
      <div class="wb-card">
        <div class="wb-card-hdr"><span style="font-family:var(--mono);color:var(--fn)">${esc(opName)}</span>${info.source ? `<button class="ghost wb-sm-btn" id="wbOpenFullPy">Open file ↗</button>` : ""}</div>
        <div class="wb-mono">${esc(info.signature || "")}</div>
        ${info.doc ? `<div style="margin-top:6px;font-size:12px;color:var(--fg-secondary)">${esc(info.doc)}</div>` : ""}
        <div class="wb-insp-pills" style="margin-top:8px">
          ${info.version ? `<span class="wb-mpill">v${info.version}</span>` : ""}
          <span class="wb-mpill ok">${fmtN(totOut)} computed</span>
          <span class="wb-mpill">${fmtN(totHit)} cached</span>
          <span class="wb-mpill">${totSec.toFixed(2)}s worker</span>
        </div>
      </div>
      <div class="wb-card">
        <div class="wb-card-hdr"><span>Reached Python Source</span><span class="wb-mono">${esc((info.source || "").split("/").pop() || "")}:${info.py_line || 1}</span></div>
        ${srcHtml}
      </div>
    </div>`;
    el.querySelector("#wbOpenFullPy")?.addEventListener("click", () => ctx.onOpenPy?.(info.source, info.py_line || 1));
  }

  function renderErrors(el, ctx) {
    const { telemetry, opName, table } = ctx;
    const all = telemetry?.errors || [];
    const list = (!st.allErrors && opName) ? all.filter((e) => e.op === opName || String(e.op || "").endsWith("." + opName)) : all;
    el.innerHTML = `
      <div class="wb-rows-bar">
        <span class="wb-mono">${list.length} error${list.length === 1 ? "" : "s"} shown (${all.length} in commit)</span>
        ${opName ? `<button class="wb-chip ${st.allErrors ? "active" : ""}" id="wbToggleAllErr" style="margin-left:auto">All commit errors</button>` : ""}
      </div>
      <div class="wb-scroll">
        ${list.length ? list.map((e) => `<div class="wb-card wb-err-card">
          <div class="wb-card-hdr">
            <span style="color:var(--err);font-family:var(--mono)">${esc(e.error_type || "Error")} · ${esc(e.op || "")}</span>
            <div style="display:flex;gap:5px;align-items:center">
              <span class="wb-mono">_id: ${esc(e._id || "—")}</span>
              ${e._id && table ? `<button class="wb-chip" data-trace-id="${esc(e._id)}">Trace</button>` : ""}
            </div>
          </div>
          <div style="font-size:12px">${esc(e.message || "")}</div>
          ${e.traceback ? `<details style="margin-top:6px"><summary class="wb-mono" style="cursor:pointer">Traceback (${e.attempts || 1} attempt${(e.attempts || 1) === 1 ? "" : "s"})</summary><pre class="wb-err-tb">${esc(e.traceback)}</pre></details>` : ""}
        </div>`).join("") : '<div class="empty">0 errors recorded.</div>'}
      </div>
    `;
    el.querySelector("#wbToggleAllErr")?.addEventListener("click", () => { st.allErrors = !st.allErrors; renderErrors(el, ctx); });
    el.querySelectorAll("[data-trace-id]").forEach((b) => { b.onclick = () => ctx.onTraceRow?.(table, b.dataset.traceId); });
  }

  function render(el, tab, ctx) {
    if (!el) return;
    if (tab === "rows") return renderRows(el, ctx);
    if (tab === "diff") return renderDiff(el, ctx);
    if (tab === "op") return renderOp(el, ctx);
    if (tab === "errors") return renderErrors(el, ctx);
  }

  return { render };
})();
