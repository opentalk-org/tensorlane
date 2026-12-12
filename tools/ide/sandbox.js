/* Unified Live Syntax-Highlighted Editor, Sandbox Runner & Command Palette */
window.FG_SANDBOX = (() => {
  const { esc, renderCode } = window.FG_EDITOR;

  function gutterHtml(text) {
    const n = (text || "").replace(/\n$/, "").split("\n").length;
    let out = "";
    for (let i = 1; i <= n; i++) out += `<div>${i}</div>`;
    return out;
  }

  function hitPre(ta, ev) {
    ta.style.pointerEvents = "none";
    const el = document.elementFromPoint(ev.clientX, ev.clientY);
    ta.style.pointerEvents = "";
    return el;
  }

  function mountLiveEditor(container, text, opts) {
    const val = text || "";
    const editable = !!opts.editable;
    const plan = opts.planResult;
    const planBar = plan
      ? `<div class="plan-bar">
          <span class="plan-sum">
            <span><i class="cm-dot" style="background:var(--ok)"></i>${plan.cached || 0} cached</span>
            <span><i class="cm-dot" style="background:var(--warn)"></i>${plan.stale || 0} stale</span>
            <span><i class="cm-dot" style="background:var(--accent)"></i>${plan.new_nodes || 0} new</span>
          </span>
          <button class="ghost" id="planClear" style="height:22px;padding:0 6px">Clear</button>
        </div>`
      : "";
    container.innerHTML = `${planBar}<div class="ed-wrap">
      <div class="ed-gutter" id="edGutter">${gutterHtml(val)}</div>
      <div class="ed-main">
        <pre class="ed-pre" id="edPre">${renderCode(val, opts)}</pre>
        ${editable ? `<textarea class="ed-ta" id="edTa" spellcheck="false" autocomplete="off" autocorrect="off" autocapitalize="off"></textarea>` : ""}
      </div>
    </div>`;
    const clr = container.querySelector("#planClear");
    if (clr && opts.onClearPlan) clr.onclick = () => opts.onClearPlan();
    const pre = container.querySelector("#edPre");
    const gut = container.querySelector("#edGutter");
    const ta = container.querySelector("#edTa");
    if (!ta) return;
    ta.value = val;

    ta.addEventListener("input", () => {
      const v = ta.value;
      if (opts.onChange) opts.onChange(v);
      gut.innerHTML = gutterHtml(v);
      pre.innerHTML = renderCode(v, opts);
    });
    ta.addEventListener("keydown", (e) => {
      if (e.key === "Tab") {
        e.preventDefault();
        const s = ta.selectionStart, end = ta.selectionEnd;
        ta.value = ta.value.slice(0, s) + "  " + ta.value.slice(end);
        ta.selectionStart = ta.selectionEnd = s + 2;
        ta.dispatchEvent(new Event("input"));
      }
    });
    ta.addEventListener("mousemove", (e) => {
      const el = hitPre(ta, e);
      const cl = el && el.closest(".cl-link");
      const hov = el && el.closest(".hov");
      ta.style.cursor = (cl || ((e.ctrlKey || e.metaKey) && hov)) ? "pointer" : "text";
      if (opts.onHover) opts.onHover(hov, e);
    });
    ta.addEventListener("mouseleave", () => { if (opts.onLeave) opts.onLeave(); });
    ta.addEventListener("mousedown", (e) => {
      const el = hitPre(ta, e);
      const cl = el && el.closest(".cl-link");
      if (cl && opts.onLensClick) { e.preventDefault(); opts.onLensClick(cl); return; }
      const hov = el && el.closest(".hov");
      if (hov && (e.ctrlKey || e.metaKey) && opts.onGoto) { e.preventDefault(); opts.onGoto(hov); }
    });
  }

  async function runAction(buffers, mode, branch) {
    const r = await fetch("/api/sandbox", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ tlane: buffers.tlane || "", trun: buffers.trun || "", tvar: buffers.tvar || null, mode, branch: branch || null }),
    });
    const data = await r.json();
    return { ok: r.ok && !data.error, data };
  }

  function openPalette(modalEl, items) {
    let q = "", idx = 0;
    const filtered = () => {
      const s = q.trim().toLowerCase();
      return s ? items.filter((it) => (it.label + " " + (it.sub || "")).toLowerCase().includes(s)).slice(0, 30) : items.slice(0, 30);
    };
    const paintPal = () => {
      const list = filtered();
      if (idx >= list.length) idx = Math.max(0, list.length - 1);
      const rows = list.length
        ? list.map((it, i) => `<div class="pal-item${i === idx ? " active" : ""}" data-pi="${i}"><span>${esc(it.label)}</span><span class="out-ln">${esc(it.sub || "")}</span></div>`).join("")
        : '<div class="empty" style="padding:18px">No matching commands or symbols</div>';
      const slot = modalEl.querySelector("#palList");
      if (slot) {
        slot.innerHTML = rows;
        slot.querySelectorAll(".pal-item").forEach((el) => {
          el.onclick = () => { const chosen = list[Number(el.dataset.pi)]; modalEl.style.display = "none"; if (chosen) chosen.run(); };
        });
      }
    };
    modalEl.innerHTML = `<div class="modal-box pal-box"><input id="palInput" class="pal-input" placeholder="Search commands, runs, tables, ops…" /><div id="palList" class="pal-list"></div></div>`;
    modalEl.style.display = "flex";
    const inp = modalEl.querySelector("#palInput");
    paintPal(); inp.focus();
    inp.oninput = (e) => { q = e.target.value; idx = 0; paintPal(); };
    inp.onkeydown = (e) => {
      const list = filtered();
      if (e.key === "ArrowDown") { e.preventDefault(); idx = (idx + 1) % Math.max(1, list.length); paintPal(); }
      else if (e.key === "ArrowUp") { e.preventDefault(); idx = (idx - 1 + Math.max(1, list.length)) % Math.max(1, list.length); paintPal(); }
      else if (e.key === "Enter" && list[idx]) { e.preventDefault(); modalEl.style.display = "none"; list[idx].run(); }
      else if (e.key === "Escape") { modalEl.style.display = "none"; }
    };
    modalEl.onclick = (e) => { if (e.target === modalEl) modalEl.style.display = "none"; };
  }

  const pyFileCache = {};
  async function fetchPySnippet(jobId, path, startLine, maxLines = 22) {
    if (!jobId || !path) return null;
    const key = `${jobId}:${path}`;
    if (pyFileCache[key] === undefined) {
      const r = await fetch(`/api/jobs/${encodeURIComponent(jobId)}/py_source?path=${encodeURIComponent(path)}`);
      pyFileCache[key] = r.ok ? ((await r.json()).content || "") : "";
    }
    const content = pyFileCache[key];
    if (!content) return null;
    const lines = content.split("\n");
    let s = Math.max(0, (startLine || 1) - 1);
    while (s > 0 && /^\s*@/.test(lines[s - 1])) s--;
    const baseIndent = (lines[s] || "").match(/^(\s*)/)[1].length;
    const out = [lines[s]];
    for (let i = s + 1; i < lines.length && out.length < maxLines; i++) {
      const l = lines[i];
      if (l.trim() && (l.match(/^(\s*)/)[1].length <= baseIndent) && !/^\s*[@)\]}]/.test(l) && out.length > 1) break;
      out.push(l);
    }
    while (out.length > 1 && !out[out.length - 1].trim()) out.pop();
    if (s + out.length < lines.length && lines[s + out.length].trim() && (lines[s + out.length].match(/^(\s*)/)[1].length > baseIndent)) out.push("    ...");
    return out.join("\n");
  }

  let allFullPy = false;

  async function renderAllCode(container, job, syms, callbacks) {
    const { renderCode, highlightPySnippet } = window.FG_EDITOR;
    const opsByFile = new Map();
    Object.values((syms && syms.ops) || {}).forEach((o) => {
      if (!o || !o.source) return;
      if (!opsByFile.has(o.source)) opsByFile.set(o.source, []);
      opsByFile.get(o.source).push(o);
    });
    const sections = [];
    const rawParts = [];
    const addSec = (title, sub, lang, raw, html, pyPath) => {
      rawParts.push(`# === ${title} ===\n${raw}`);
      const openBtn = pyPath ? `<button class="ghost all-open" data-path="${esc(pyPath)}">Open tab</button>` : "";
      sections.push(`<section class="all-sec">
        <div class="all-hdr"><span><strong>${esc(title)}</strong>${sub ? ` <span class="hc-src">${esc(sub)}</span>` : ""}</span>${openBtn}</div>
        <pre class="all-pre">${html}</pre>
      </section>`);
    };
    const laneOpts = { lang: "lane", syms: syms || { tables: {}, ops: {}, types: {}, values: {}, consts: {} }, find: "", inlayHints: false, codeLens: false };
    if (job.tlane) addSec("pipeline.tlane", "", "lane", job.tlane, renderCode(job.tlane, laneOpts));
    if (job.trun) addSec("pipeline.trun", "", "lane", job.trun, renderCode(job.trun, laneOpts));
    if (job.tvar) addSec("pipeline.tvar", "", "lane", job.tvar, renderCode(job.tvar, laneOpts));

    container.innerHTML = `<div class="all-wrap"><div class="empty">Loading Python sources…</div></div>`;
    for (const [path, ops] of opsByFile.entries()) {
      const base = path.split("/").pop() || path;
      ops.sort((a, b) => (a.py_line || 0) - (b.py_line || 0));
      const key = `${job.id}:${path}`;
      if (pyFileCache[key] === undefined) {
        const r = await fetch(`/api/jobs/${encodeURIComponent(job.id)}/py_source?path=${encodeURIComponent(path)}`);
        pyFileCache[key] = r.ok ? ((await r.json()).content || "") : "";
      }
      const full = pyFileCache[key];
      if (!full) continue;
      if (allFullPy) {
        addSec(base, `${ops.length} op(s) · full file`, "python", full, highlightPySnippet(full), path);
      } else {
        const snips = [];
        for (const o of ops) {
          const s = await fetchPySnippet(job.id, path, o.py_line, 200);
          if (s) snips.push(s);
        }
        const joined = snips.join("\n\n");
        if (joined) addSec(base, ops.map((o) => o.py_name || o.name).join(", "), "python", joined, highlightPySnippet(joined), path);
      }
    }
    const allRaw = rawParts.join("\n\n");
    container.innerHTML = `<div class="all-wrap">
      <div class="all-top">
        <div class="seg">
          <button data-am="ops" class="${!allFullPy ? "active" : ""}">Reached ops</button>
          <button data-am="full" class="${allFullPy ? "active" : ""}">Full Python files</button>
        </div>
        <button class="ghost" id="allCopyBtn">Copy all</button>
      </div>
      ${sections.join("") || '<div class="empty">No code recorded for this job.</div>'}
    </div>`;
    container.querySelectorAll("[data-am]").forEach((b) => {
      b.onclick = () => { allFullPy = b.dataset.am === "full"; renderAllCode(container, job, syms, callbacks); };
    });
    const cp = container.querySelector("#allCopyBtn");
    if (cp) cp.onclick = async () => { await navigator.clipboard.writeText(allRaw); cp.textContent = "Copied"; setTimeout(() => { cp.textContent = "Copy all"; }, 1200); };
    container.querySelectorAll(".all-open").forEach((b) => {
      b.onclick = () => { if (callbacks && callbacks.onOpenPy) callbacks.onOpenPy(b.dataset.path, 1); };
    });
  }

  function syncRefs(bs, cmpBtn, state, cbs) {
    if (!bs) return;
    const refs = state.refs || [];
    const byKind = (k) => refs.filter((r) => r.kind === k);
    const grp = (lbl, rs) => rs.length ? `<optgroup label="${lbl}">${rs.map((r) => `<option value="${esc(r.name)}">${esc(r.short)} (${esc(r.run_id || "")})</option>`).join("")}</optgroup>` : "";
    bs.innerHTML = grp("Branches", byKind("branch")) + grp("Tags", byKind("tag")) + grp("Failed", byKind("failed")) + '<option value="">all refs</option>';
    if (state.activeRef === null || state.activeRef === undefined) {
      const def = refs.find((r) => r.kind === "branch" && r.short === "main") || byKind("branch")[0];
      state.activeRef = def ? def.name : "";
    } else if (state.activeRef && !refs.some((r) => r.name === state.activeRef)) {
      state.activeRef = "";
    }
    bs.value = state.activeRef;
    const syncCmp = () => {
      if (!cmpBtn) return;
      const r = (state.refs || []).find((x) => x.name === state.activeRef);
      const hasMain = (state.refs || []).some((x) => x.kind === "branch" && x.short === "main");
      cmpBtn.style.display = (r && !(r.kind === "branch" && r.short === "main") && hasMain) ? "" : "none";
    };
    syncCmp();
    if (!bs.dataset.bound) {
      bs.dataset.bound = "1";
      bs.onchange = () => {
        state.activeRef = bs.value; syncCmp();
        const r = (state.refs || []).find((x) => x.name === state.activeRef);
        const vis = filterJobsByRef(state.jobs || [], state.refs, state.activeRef);
        if (r && r.run_id && (state.jobs || []).some((j) => j.id === r.run_id)) state.selectedId = r.run_id;
        else if (vis.length) state.selectedId = vis[0].id;
        cbs.onSelect();
      };
    }
    if (cmpBtn && !cmpBtn.dataset.bound) {
      cmpBtn.dataset.bound = "1";
      cmpBtn.onclick = () => {
        const r = (state.refs || []).find((x) => x.name === state.activeRef); if (!r) return;
        const qi = (s) => '"' + String(s).replace(/"/g, '""') + '"';
        const syms = state.syms[state.selectedId];
        const tbl = (syms && syms.tables && Object.keys(syms.tables)[0]) || "corpus";
        const cols = ((syms && syms.tables && syms.tables[tbl] && syms.tables[tbl].columns) || [])
          .map((c) => c.name).filter((c) => c && c !== "_id").slice(0, 6);
        const sel = cols.length
          ? ["m._id", ...cols.flatMap((c) => [`m.${qi(c)} AS ${qi("main_" + c)}`, `e.${qi(c)} AS ${qi("ref_" + c)}`])].join(", ")
          : "m._id";
        const q = `SELECT ${sel} FROM "main".${qi(tbl)} m JOIN ${qi(r.short)}.${qi(tbl)} e ON m._id = e._id LIMIT 50`;
        cbs.onCompare(q);
      };
    }
  }

  function jobOpts(j) {
    if (j._opts !== undefined) return j._opts;
    let o = {};
    try { o = (typeof j.options === "string" ? JSON.parse(j.options) : j.options) || {}; } catch {}
    return (j._opts = o);
  }
  function jobBranch(j) {
    const o = jobOpts(j);
    return (o.branch && String(o.branch).trim().replace(/^refs\/heads\//, "")) || "main";
  }
  function jobParent(j) {
    const p = jobOpts(j).parent_job;
    return p ? String(p) : null;
  }
  const jobNum = (id) => { const m = /^job-(\d+)$/.exec(String(id || "")); return m ? Number(m[1]) : Infinity; };
  function filterJobsByRef(jobs, refs, activeRef) {
    if (!activeRef) return jobs;
    const r = (refs || []).find((x) => x.name === activeRef);
    if (!r) return jobs;
    const byId = new Map((jobs || []).map((j) => [j.id, j]));
    const chain = new Set();
    let cur = r.run_id, tail = null;
    while (cur && !chain.has(cur)) {
      chain.add(cur);
      const j = byId.get(cur);
      tail = cur;
      cur = j ? jobParent(j) : null;
    }
    // Legacy pre-parent_job stores: include main ancestors created before a non-main branch forked.
    const tailJob = tail && byId.get(tail);
    if (r.kind === "branch" && r.short !== "main" && tailJob && !jobParent(tailJob)) {
      const cut = jobNum(tail);
      const mainRef = (refs || []).find((x) => x.kind === "branch" && x.short === "main");
      let m = mainRef ? mainRef.run_id : null;
      while (m && !chain.has(m)) {
        if (jobNum(m) < cut) chain.add(m);
        const mj = byId.get(m);
        m = mj ? jobParent(mj) : null;
      }
      if (chain.size === 1) {
        for (const j of jobs || []) if (jobBranch(j) === "main" && jobNum(j.id) < cut) chain.add(j.id);
      }
    }
    return (jobs || []).filter((j) => chain.has(j.id));
  }
  function refBadgesHtml(j, refs, activeRef) {
    const hits = (refs || []).filter((r) => r.run_id === j.id);
    const pills = hits.map((r) => `<span class="ref-pill" title="${esc(r.name)}">${esc(r.kind === "failed" ? "failed" : r.short)}</span>`);
    if (!pills.length && !activeRef) {
      const b = jobBranch(j);
      if (b && b !== "main") pills.push(`<span class="ref-pill">${esc(b)}</span>`);
    }
    return pills.join("");
  }

  function defaultJobForRef(jobs, refs, activeRef, isSysJob) {
    const vis = filterJobsByRef(jobs || [], refs, activeRef);
    const r = (refs || []).find((x) => x.name === activeRef);
    if (r && r.run_id && vis.some((j) => j.id === r.run_id)) return r.run_id;
    const hit = vis.find((j) => !isSysJob(j)) || vis[0];
    return hit ? hit.id : null;
  }

  return { mountLiveEditor, runAction, fetchPySnippet, renderAllCode, openPalette, syncRefs, filterJobsByRef, refBadgesHtml, defaultJobForRef };
})();
