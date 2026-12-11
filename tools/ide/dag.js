/* ELK Orthogonal Column & Op Graph (metrics-viewer layout/routing, click-to-code, in-place live updates) */
window.FG_DAG = (() => {
  const { esc } = window.FG_EDITOR;
  const viewState = { scale: 1, tx: 24, ty: 24, jobKey: null };
  const trunc = (s, n) => (s.length <= n ? s : s.slice(0, n - 1) + "…");
  let lastCtx = null;
  let renderSeq = 0;

  const KIND_COLOR = {
    editable: "var(--ok)", table: "#39c5cf", op: "var(--accent)", view: "var(--purple)", value: "var(--warn)",
  };
  const KIND_ICON = {
    editable: '<rect x="2" y="3" width="12" height="10" rx="1.5"/><line x1="2" y1="6.5" x2="14" y2="6.5"/>',
    table: '<rect x="2" y="3" width="12" height="10" rx="1.5"/><line x1="2" y1="6.5" x2="14" y2="6.5"/><line x1="6.5" y1="6.5" x2="6.5" y2="13"/>',
    op: '<polygon points="6,3 13,8 6,13"/>',
    view: '<circle cx="8" cy="8" r="4.8"/><circle cx="8" cy="8" r="1.6"/>',
    value: '<path d="M4 4h8M8 4v9"/>',
  };

  function lineageSets(startId, parents, children) {
    const up = new Set([startId]), down = new Set([startId]);
    const walk = (id, map, dst) => {
      (map.get(id) || []).forEach((nxt) => { if (!dst.has(nxt)) { dst.add(nxt); walk(nxt, map, dst); } });
    };
    walk(startId, parents, up); walk(startId, children, down);
    return { up, down, both: new Set([...up, ...down]) };
  }

  function cacheForNode(node, cacheSummary) {
    if (!cacheSummary || !cacheSummary.items) return null;
    const matches = cacheSummary.items.filter((it) =>
      (node.opName && it.op_name === node.opName) || (!node.opName && node.tableName && it.label === node.tableName)
    );
    if (!matches.length) return null;
    const bytes = matches.reduce((s, x) => s + (x.bytes || 0), 0);
    const cpuS = matches.reduce((s, x) => s + (x.cpu_s || 0), 0);
    const gpuS = matches.reduce((s, x) => s + (x.gpu_s || 0), 0);
    return { bytes, cpuS, gpuS, pinned: matches.some((x) => x.status === "pinned") };
  }

  function liveForNode(node, liveData, jobId) {
    if (!liveData || !jobId) return null;
    const isRunning = (liveData.active_job_ids || []).includes(jobId);
    const opKey = node.opName || "";
    const st = opKey ? ((liveData.op_stats && liveData.op_stats[jobId]) || []).find((r) => r.op === opKey || (r.op || "").endsWith("." + opKey)) : null;
    const errs = opKey ? Number(((liveData.error_counts && liveData.error_counts[jobId]) || {})[opKey] || 0) : 0;
    const edgeRows = (liveData.edges || []).filter((e) => e.job === jobId && opKey && (e.op === opKey || (e.op || "").endsWith("." + opKey)));
    const edgeMaxIn = edgeRows.reduce((m, e) => Math.max(m, Number(e.rows_in || 0)), 0);
    const done = Number(st?.rows_out || 0), cached = Number(st?.rows_cached || 0);
    const finishedTotal = done + cached + errs;
    const rowsIn = isRunning ? Math.max(Number(st?.rows_in || 0), edgeMaxIn, finishedTotal, 1) : Math.max(finishedTotal, 1);
    const queued = edgeRows.reduce((s, e) => s + Number(e.queued || 0), 0);
    const workerS = Number(st?.worker_s || 0);
    const rate = workerS > 0.01 ? done / workerS : 0;
    const active = isRunning && (queued > 0 || (done > 0 && done + cached < rowsIn));
    if (!done && !cached && !errs && !active) return null;
    return { running: isRunning, active, done, cached, rowsIn, errs, rate };
  }

  function footerMarkup(node, w, h, cp, lv) {
    const fmtBytes = window.FG_CACHE?.fmtBytes || ((b) => b + " B");
    const fmtDur = window.FG_CACHE?.fmtDur || (() => "");
    const y = h - 22;
    if (lv) {
      const bw = w - 20, tot = lv.rowsIn;
      const wDone = Math.round((bw * lv.done) / tot);
      const wHit = Math.round((bw * lv.cached) / tot);
      const wErr = Math.round((bw * lv.errs) / tot);
      const parts = [];
      if (lv.done) parts.push(`${lv.done} run`);
      if (lv.cached) parts.push(`${lv.cached} hit`);
      if (lv.errs) parts.push(`${lv.errs} err`);
      return `<rect x="10" y="${y}" width="${bw}" height="2.5" rx="1" fill="var(--inset)" />
        ${wDone ? `<rect x="10" y="${y}" width="${wDone}" height="2.5" rx="1" fill="var(--ok)" />` : ""}
        ${wHit ? `<rect x="${10 + wDone}" y="${y}" width="${wHit}" height="2.5" rx="1" fill="var(--accent)" />` : ""}
        ${wErr ? `<rect x="${10 + wDone + wHit}" y="${y}" width="${wErr}" height="2.5" rx="1" fill="var(--err)" />` : ""}
        <text class="cg-foot" x="10" y="${y + 14}">${esc(parts.join(" · "))}</text>`;
    }
    if (cp && cp.bytes > 0) {
      const dur = fmtDur(cp.cpuS, cp.gpuS);
      return `<text class="cg-foot" x="10" y="${y + 13}">${esc(fmtBytes(cp.bytes))}${dur ? " · " + esc(dur) : ""}${cp.pinned ? " · pinned" : ""}</text>`;
    }
    return "";
  }

  let rafId = 0;
  function scheduleVp(vp) {
    if (!vp || rafId) return;
    rafId = requestAnimationFrame(() => {
      rafId = 0;
      vp.style.transform = `translate3d(${viewState.tx}px, ${viewState.ty}px, 0) scale(${viewState.scale})`;
    });
  }

  function fitViewport(container, pos) {
    const svg = container.querySelector("#dagSvg");
    const rects = Object.values(pos || {});
    if (!svg || !rects.length) return;
    const box = svg.getBoundingClientRect();
    if (!box.width || !box.height) return;
    const minX = Math.min(...rects.map((p) => p.x)), minY = Math.min(...rects.map((p) => p.y));
    const maxX = Math.max(...rects.map((p) => p.x + p.w)), maxY = Math.max(...rects.map((p) => p.y + p.h));
    const gw = Math.max(1, maxX - minX + 72), gh = Math.max(1, maxY - minY + 72);
    const sc = Math.max(0.35, Math.min(1.15, Math.min(box.width / gw, box.height / gh)));
    viewState.scale = sc;
    viewState.tx = Math.round((box.width - gw * sc) / 2 - (minX - 36) * sc);
    viewState.ty = Math.round((box.height - gh * sc) / 2 - (minY - 36) * sc);
    const vp = container.querySelector("#dagViewport");
    if (vp) vp.style.transform = `translate3d(${viewState.tx}px, ${viewState.ty}px, 0) scale(${viewState.scale})`;
  }

  function zoomAt(svg, factor, cx, cy) {
    const rect = svg.getBoundingClientRect();
    const mx = cx ?? rect.width / 2, my = cy ?? rect.height / 2;
    const oldS = viewState.scale;
    const newS = Math.max(0.25, Math.min(2.5, oldS * factor));
    viewState.tx = mx - (mx - viewState.tx) * (newS / oldS);
    viewState.ty = my - (my - viewState.ty) * (newS / oldS);
    viewState.scale = newS;
    scheduleVp(svg.querySelector("#dagViewport"));
  }

  function applyHoverHighlight(svg, graph, hoverId) {
    if (!hoverId) {
      svg.querySelectorAll(".is-dim, .is-hi").forEach((el) => el.classList.remove("is-dim", "is-hi"));
      return;
    }
    const lin = lineageSets(hoverId, graph.parents, graph.children);
    svg.querySelectorAll(".cg-node").forEach((el) => {
      const id = el.dataset.node;
      el.classList.toggle("is-dim", !lin.both.has(id));
      el.classList.toggle("is-hi", id === hoverId);
    });
    svg.querySelectorAll(".cg-edge-g").forEach((el) => {
      const f = el.dataset.from, t = el.dataset.to;
      const hi = (lin.up.has(f) && lin.up.has(t)) || (lin.down.has(f) && lin.down.has(t));
      el.classList.toggle("is-hi", hi);
      el.classList.toggle("is-dim", !hi);
    });
  }

  function patchLiveInPlace(svg, graph, liveData, cacheSummary, jobId) {
    const isLiveRun = Boolean(liveData && jobId && (liveData.active_job_ids || []).includes(jobId));
    const liveBadge = svg.closest(".dag-wrap")?.querySelector(".cg-live-txt");
    if (liveBadge) liveBadge.style.display = isLiveRun ? "" : "none";

    svg.querySelectorAll(".cg-node").forEach((g) => {
      const n = graph.nodes.get(g.dataset.node);
      if (!n) return;
      const lv = liveForNode(n, liveData, jobId);
      const cp = cacheForNode(n, cacheSummary);
      g.classList.toggle("is-executing", Boolean(lv?.active));
      g.classList.toggle("is-failed", Boolean(lv?.errs > 0));
      const meta = g.querySelector(".cg-hdr-meta");
      if (meta) {
        const fmtBytes = window.FG_CACHE?.fmtBytes || ((b) => b + " B");
        meta.textContent = lv && lv.rate > 0 ? `${lv.rate >= 10 ? Math.round(lv.rate) : lv.rate.toFixed(1)}/s`
          : (cp && cp.bytes > 0 ? fmtBytes(cp.bytes) : "");
      }
      const foot = g.querySelector(".cg-foot-g");
      if (foot) foot.innerHTML = footerMarkup(n, n.w, n.h, cp, lv);
    });

    svg.querySelectorAll(".cg-edge-g").forEach((eg) => {
      const b = graph.nodes.get(eg.dataset.to), a = graph.nodes.get(eg.dataset.from);
      const lv = (b && liveForNode(b, liveData, jobId)) || (a && liveForNode(a, liveData, jobId));
      const show = Boolean(isLiveRun && lv && (lv.done > 0 || lv.cached > 0 || lv.errs > 0 || lv.active));
      const col = lv?.errs > 0 ? "var(--err)" : (lv?.done > 0 ? "var(--ok)" : "var(--accent)");
      const existing = eg.querySelectorAll(".cg-dot");
      if (!show) {
        existing.forEach((d) => d.remove());
      } else if (!existing.length) {
        const p = eg.querySelector(".cg-wire")?.getAttribute("d");
        if (p) {
          const ns = "http://www.w3.org/2000/svg";
          [0, 1].forEach((i) => {
            const c = document.createElementNS(ns, "circle");
            c.setAttribute("class", "cg-dot"); c.setAttribute("r", "2.8"); c.setAttribute("fill", col);
            const am = document.createElementNS(ns, "animateMotion");
            am.setAttribute("dur", "2.4s"); am.setAttribute("begin", `${-i * 1.2}s`); am.setAttribute("repeatCount", "indefinite"); am.setAttribute("path", p);
            c.appendChild(am); eg.appendChild(c);
          });
        }
      } else {
        existing.forEach((d) => d.setAttribute("fill", col));
      }
    });
  }

  async function render(container, syms, focusNode, callbacks, cacheSummary, liveData, jobId) {
    const seq = ++renderSeq;
    const GB = window.FG_GRAPH_BUILD;
    const graph = GB.build(syms);
    if (!graph.nodes.size) {
      container.innerHTML = '<div class="empty">No tables, ops, or views in this run to plot.</div>';
      lastCtx = null;
      return;
    }

    const newJob = viewState.jobKey !== (jobId || "__");
    if (newJob) viewState.jobKey = jobId || "__";

    const { pos, routes } = await window.FG_GRAPH_LAYOUT.layout(graph);
    if (seq !== renderSeq || !document.body.contains(container)) return;

    const fmtBytes = window.FG_CACHE?.fmtBytes || ((b) => b + " B");
    const svgEdges = graph.edges.map((e) => {
      const a = graph.nodes.get(e.fromNode), b = graph.nodes.get(e.toNode);
      const rt = routes.get(e.id);
      if (!a || !b || !rt || !rt.path) return "";
      const isTable = e.type === "rows" || e.isStream;
      const isScalar = !isTable && String(e.fromNode || "").startsWith("val:");
      const edgeCls = isTable ? " is-table" : (isScalar ? " is-scalar" : "");
      const kindLbl = isTable ? (e.isStream ? "stream(table)" : "table (rows)") : (isScalar ? "scalar value" : "cell value");
      const tip = `${a.title}.${e.fromPort} → ${b.title}.${e.toPort} · ${kindLbl}${e.type && e.type !== "rows" ? ` (${e.type})` : ""}`;
      return `<g class="cg-edge-g${edgeCls}" data-edge="${esc(e.id)}" data-from="${esc(e.fromNode)}" data-to="${esc(e.toNode)}">
        <title>${esc(tip)}</title>
        <path class="cg-wire-hit" d="${rt.path}" />
        <path class="cg-wire" d="${rt.path}" style="--wire-color:${esc(e.color)}" />
        ${isTable ? `<path class="cg-wire-cut" d="${rt.path}" />` : ""}
      </g>`;
    }).join("");

    const svgNodes = [...graph.nodes.values()].map((n) => {
      const p = pos[n.id];
      if (!p) return "";
      const accent = KIND_COLOR[n.kind] || "var(--accent)";
      const cp = cacheForNode(n, cacheSummary);
      const lv = liveForNode(n, liveData, jobId);
      const rx = n.kind === "editable" ? 4 : (n.kind === "table" || n.kind === "view" ? 8 : 6);
      const stripe = n.kind === "editable"
        ? `<rect x="0" y="0" width="4" height="${p.h}" rx="2" fill="${accent}" />`
        : `<rect x="0" y="0" width="${p.w}" height="3" rx="1.5" fill="${accent}" />`;
      const stack = n.kind === "table"
        ? `<rect class="cg-stack" x="4" y="4" width="${p.w}" height="${p.h}" rx="${rx}" />` : "";

      const sock = (cx, cy, pt) => pt.type === "rows"
        ? `<rect class="cg-sock" x="${cx - 4}" y="${cy - 4}" width="8" height="8" rx="1.5" fill="${pt.color}" />`
        : `<circle class="cg-sock" cx="${cx}" cy="${cy}" r="3.6" fill="${pt.color}" />`;
      const inSvg = n.inPorts.map((pt, i) => {
        const cy = GB.SOCKET_TOP + (i + 0.5) * GB.SOCKET_ROW;
        return `${sock(0, cy, pt)}
          <text class="cg-port-lbl" x="10" y="${cy + 3.5}">${esc(trunc(pt.name, 16))}</text>`;
      }).join("");

      const outSvg = n.outPorts.map((pt, i) => {
        const cy = GB.SOCKET_TOP + (i + 0.5) * GB.SOCKET_ROW;
        const showTy = pt.type && pt.type !== pt.name;
        return `${sock(p.w, cy, pt)}
          <text class="cg-port-lbl cg-port-r" x="${p.w - 10}" y="${cy + 3.5}">${esc(trunc(pt.name, 15))}${showTy ? `<tspan class="cg-port-ty"> ${esc(trunc(pt.type, 8))}</tspan>` : ""}</text>`;
      }).join("");

      const hdrMeta = lv && lv.rate > 0 ? `${lv.rate >= 10 ? Math.round(lv.rate) : lv.rate.toFixed(1)}/s`
        : (cp && cp.bytes > 0 ? fmtBytes(cp.bytes) : "");

      return `<g class="cg-node" data-node="${esc(n.id)}" data-kind="${esc(n.kind)}" transform="translate(${p.x},${p.y})">
        <title>Click to jump to ${esc(n.title)} (:${n.line || 1})${n.pyPath ? " · Alt+click for Python" : ""}</title>
        ${stack}
        <rect class="cg-bg" width="${p.w}" height="${p.h}" rx="${rx}" style="--node-color:${accent}" />
        ${stripe}
        <g transform="translate(10,11)" fill="none" stroke="${accent}" stroke-width="1.5">${KIND_ICON[n.kind] || ""}</g>
        <text class="cg-title" x="30" y="23">${esc(trunc(n.title, 20))}</text>
        <text class="cg-hdr-meta" x="${p.w - 10}" y="23">${esc(trunc(hdrMeta, 10))}</text>
        ${inSvg}${outSvg}
        <g class="cg-foot-g">${footerMarkup(n, p.w, p.h, cp, lv)}</g>
      </g>`;
    }).join("");

    container.innerHTML = `<div class="dag-wrap">
      <div class="dag-toolbar">
        <span class="cg-stats">${graph.nodes.size} nodes · ${graph.edges.length} edges <span class="cg-live-txt" style="display:none">· ● running</span></span>
        <div class="cg-legend">
          <span><i style="background:var(--ok)"></i>Source</span>
          <span><i style="background:var(--accent)"></i>Op</span>
          <span><i style="background:#39c5cf"></i>Table</span>
          <span><i style="background:var(--purple)"></i>View</span>
          <span><i style="background:var(--warn)"></i>Value</span>
          <span class="cg-leg-sep"></span>
          <span title="Full table / row stream edge"><svg width="18" height="8" viewBox="0 0 18 8"><line x1="0" y1="2.2" x2="18" y2="2.2" stroke="#39c5cf" stroke-width="1.4"/><line x1="0" y1="5.8" x2="18" y2="5.8" stroke="#39c5cf" stroke-width="1.4"/></svg>Table</span>
          <span title="Per-row column / cell value edge"><svg width="18" height="8" viewBox="0 0 18 8"><line x1="0" y1="4" x2="18" y2="4" stroke="var(--fg-muted)" stroke-width="1.5"/></svg>Cell</span>
          <span title="Scalar / reduced value edge"><svg width="18" height="8" viewBox="0 0 18 8"><line x1="0" y1="4" x2="18" y2="4" stroke="var(--warn)" stroke-width="1.5" stroke-dasharray="3.5 2.5"/></svg>Scalar</span>
        </div>
        <div style="display:flex;gap:4px">
          <button class="ghost" id="dagFit" title="Fit graph (f)">Fit</button>
          <button class="ghost" id="dagZoomIn">+</button>
          <button class="ghost" id="dagZoomOut">−</button>
        </div>
      </div>
      <svg id="dagSvg" class="dag-svg cg-canvas">
        <g id="dagViewport" style="transform-origin:0 0;will-change:transform;transform:translate3d(${viewState.tx}px,${viewState.ty}px,0) scale(${viewState.scale})">${svgEdges}${svgNodes}</g>
      </svg>
    </div>`;

    const svg = container.querySelector("#dagSvg"), vp = container.querySelector("#dagViewport");
    lastCtx = { container, svg, graph, pos, callbacks, cacheSummary, jobId };
    patchLiveInPlace(svg, graph, liveData, cacheSummary, jobId);
    if (newJob || focusNode) requestAnimationFrame(() => fitViewport(container, pos));

    let dragging = false, sx = 0, sy = 0;
    svg.addEventListener("pointerdown", (e) => {
      if (e.target.closest(".cg-node")) return;
      dragging = true; sx = e.clientX - viewState.tx; sy = e.clientY - viewState.ty;
      svg.setPointerCapture(e.pointerId);
    });
    svg.addEventListener("pointermove", (e) => { if (!dragging) return; viewState.tx = e.clientX - sx; viewState.ty = e.clientY - sy; scheduleVp(vp); });
    svg.addEventListener("pointerup", () => { dragging = false; });
    svg.addEventListener("pointercancel", () => { dragging = false; });
    svg.addEventListener("wheel", (e) => {
      e.preventDefault();
      const rect = svg.getBoundingClientRect();
      const dy = Math.max(-120, Math.min(120, e.deltaY));
      zoomAt(svg, Math.exp(-dy * 0.0025), e.clientX - rect.left, e.clientY - rect.top);
    }, { passive: false });

    container.querySelector("#dagFit").onclick = () => fitViewport(container, pos);
    container.querySelector("#dagZoomIn").onclick = () => zoomAt(svg, 1.18);
    container.querySelector("#dagZoomOut").onclick = () => zoomAt(svg, 1 / 1.18);

    svg.querySelectorAll(".cg-node").forEach((g) => {
      const n = graph.nodes.get(g.dataset.node);
      g.onmouseenter = () => applyHoverHighlight(svg, graph, n.id);
      g.onmouseleave = () => applyHoverHighlight(svg, graph, null);
      g.onclick = (e) => {
        if (e.altKey && n.pyPath && callbacks.onOpenPy) callbacks.onOpenPy(n.pyPath, n.pyLine);
        else if (n.line) callbacks.onGotoLine(n.line);
      };
    });
  }

  function updateLive(liveData) {
    if (!lastCtx || !document.body.contains(lastCtx.svg)) return;
    patchLiveInPlace(lastCtx.svg, lastCtx.graph, liveData, lastCtx.cacheSummary, lastCtx.jobId);
  }

  return { render, updateLive };
})();
