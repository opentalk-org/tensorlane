"use strict";

const vscode = require("vscode");
const fs = require("fs");
const path = require("path");

const dagPanels = new Map();

const TLANE_NON_OP_CALLS = new Set([
  "stream",
  "actor",
  "loop",
  "sql",
  "param",
  "env",
  "secret",
  "remote",
  "Batch",
  "python",
  "from",
  "let",
  "fn",
  "return",
  "run",
  "tune",
  "storage",
  "worker",
  "project",
]);

// ---------------------------------------------------------------------------
// Text & range utilities
// ---------------------------------------------------------------------------

function readDocumentText(filePath, helpers) {
  for (const doc of vscode.workspace.textDocuments) {
    if (doc.uri.scheme === "file" && doc.uri.fsPath === filePath) {
      return doc.getText();
    }
  }
  if (helpers && typeof helpers.readTextCached === "function") {
    const cached = helpers.readTextCached(filePath);
    if (cached != null) return cached;
  }
  try {
    return fs.readFileSync(filePath, "utf8");
  } catch {
    return "";
  }
}

function buildLineStarts(text) {
  const starts = [0];
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) === 10) starts.push(i + 1);
  }
  return starts;
}

function posToOffset(lineStarts, pos) {
  if (!pos) return 0;
  const line = Math.max(0, Math.min(pos.line || 0, lineStarts.length - 1));
  return lineStarts[line] + (pos.character || 0);
}

function rangeContains(outer, inner) {
  if (!outer || !inner) return false;
  const os = outer.start;
  const oe = outer.end;
  const is = inner.start;
  const ie = inner.end;
  const afterStart = is.line > os.line || (is.line === os.line && is.character >= os.character);
  const beforeEnd = ie.line < oe.line || (ie.line === oe.line && ie.character <= oe.character);
  return afterStart && beforeEnd;
}

// ---------------------------------------------------------------------------
// Plan status classification
// ---------------------------------------------------------------------------

function classifyNodeStatus(nodeName, columns, planState) {
  if (!planState) {
    return { status: "unknown", reason: "No plan data yet", counts: { cached: 0, stale: 0, fresh: 0, error: 0 } };
  }

  const counts = { cached: 0, stale: 0, fresh: 0, error: 0 };
  const reasons = [];

  if (planState.errorsByNode && planState.errorsByNode.get && planState.errorsByNode.get(nodeName)) {
    counts.error += Number(planState.errorsByNode.get(nodeName)) || 1;
    reasons.push("Has recorded errors in fg.errors");
  }
  if (planState.errorNodes && planState.errorNodes.has && planState.errorNodes.has(nodeName)) {
    counts.error = Math.max(1, counts.error);
    reasons.push("Has recorded errors");
  }

  const entries =
    planState.report && Array.isArray(planState.report.entries) ? planState.report.entries : [];
  const prefix = nodeName + ".";

  for (const entry of entries) {
    if (!entry || typeof entry.node !== "string") continue;
    if (entry.node === nodeName || entry.node.startsWith(prefix)) {
      const st = String(entry.status || "");
      if (st === "Error" || st === "Failed" || (entry.errors && entry.errors > 0)) {
        counts.error++;
      } else if (st === "StaleOp" || st === "StaleRecipe" || st === "Stale") {
        counts.stale++;
      } else if (st === "New") {
        counts.fresh++;
      } else if (st === "Cached") {
        counts.cached++;
      }
      if (entry.reason && reasons.length < 3) {
        reasons.push(`${entry.node}: ${entry.reason}`);
      }
    }
  }

  let status = "unknown";
  if (counts.error > 0) status = "error";
  else if (counts.stale > 0) status = "stale";
  else if (counts.fresh > 0) status = "new";
  else if (counts.cached > 0) status = "cached";

  return { status, reason: reasons.join(" · "), counts };
}

// ---------------------------------------------------------------------------
// Graph extraction & Sugiyama-style layered layout
// ---------------------------------------------------------------------------

function extractPipelineGraph(parsed, rawText, planState) {
  const letList = (parsed && Array.isArray(parsed.letList)) ? parsed.letList : [];
  const pyImports = (parsed && parsed.pyImports instanceof Map) ? parsed.pyImports : new Map();
  const fns = (parsed && Array.isArray(parsed.fns)) ? parsed.fns : [];
  const lineStarts = (parsed && parsed.lineStarts) || buildLineStarts(rawText);
  const masked = (parsed && parsed.masked) || rawText;

  const nodeNames = new Set(letList.map((l) => l.name));
  const loopEntries = letList.filter((l) => l.kind === "loop");

  const nodes = [];
  const edges = [];
  const edgeSet = new Set();

  for (const item of letList) {
    const startOff = posToOffset(lineStarts, item.fullRange && item.fullRange.start);
    const endOff = posToOffset(lineStarts, item.fullRange && item.fullRange.end);
    const rawSlice = rawText.slice(startOff, endOff);
    const maskedSlice = masked.slice(startOff, endOff);

    // Strip the `let name <tier>` header so we only scan the RHS expression
    const eqMatch = /^let\s+(?:\([^)]+\)|[A-Za-z_][A-Za-z0-9_]*)\s*(?:\*=|\$=|~=|=)/.exec(rawSlice);
    const bodyOffset = eqMatch ? eqMatch[0].length : 0;
    const rawBody = rawSlice.slice(bodyOffset);
    const maskedBody = maskedSlice.slice(bodyOffset);

    // 1. Collect upstream references
    const deps = new Set();

    // SQL `${table}` or `${table@"tag"}` interpolations (rawBody because backticks are masked)
    const sqlInterpRe = /\$\{\s*([A-Za-z_][A-Za-z0-9_]*)(?:@"[^"]*")?\s*\}/g;
    let m;
    while ((m = sqlInterpRe.exec(rawBody)) !== null) {
      const ref = m[1];
      if (nodeNames.has(ref) && ref !== item.name) deps.add(ref);
    }

    // Code identifier references in maskedBody (skipping `.prop` member accesses)
    const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
    while ((m = identRe.exec(maskedBody)) !== null) {
      const ref = m[1];
      if (!nodeNames.has(ref) || ref === item.name) continue;
      // Ignore property accesses like `foo.bar` where `bar` is preceded by `.`
      let prevIdx = m.index - 1;
      while (prevIdx >= 0 && (maskedBody[prevIdx] === " " || maskedBody[prevIdx] === "\t")) {
        prevIdx--;
      }
      if (prevIdx >= 0 && maskedBody[prevIdx] === ".") continue;
      deps.add(ref);
    }

    // 2. Collect op names used inside this node
    const ops = [];
    const opSeen = new Set();
    if (item.kind === "actor") {
      const actorMatch = /\bactor\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)/.exec(rawBody);
      if (actorMatch) {
        ops.push(actorMatch[1]);
        opSeen.add(actorMatch[1]);
      }
    }
    const callRe = /\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/g;
    while ((m = callRe.exec(maskedBody)) !== null) {
      const fnName = m[1];
      if (TLANE_NON_OP_CALLS.has(fnName) || nodeNames.has(fnName) || opSeen.has(fnName)) continue;
      if (pyImports.has(fnName) || /^[a-z_][a-z0-9_]*$/.test(fnName)) {
        opSeen.add(fnName);
        ops.push(fnName);
      }
    }

    // 3. Determine group membership (`loop` or `fn` container)
    let groupId = null;
    let groupLabel = null;
    let groupKind = null;
    for (const lp of loopEntries) {
      if (lp.name !== item.name && rangeContains(lp.fullRange, item.fullRange)) {
        groupId = `loop:${lp.name}`;
        groupLabel = `loop ${lp.name}`;
        groupKind = "loop";
        break;
      }
    }
    if (!groupId) {
      for (const fnItem of fns) {
        if (rangeContains(fnItem.fullRange, item.fullRange)) {
          groupId = `fn:${fnItem.name}`;
          groupLabel = `fn ${fnItem.name}()`;
          groupKind = "fn";
          break;
        }
      }
    }

    const planInfo = classifyNodeStatus(item.name, item.columns || [], planState);
    const line = item.nameRange ? item.nameRange.start.line : 0;
    const col = item.nameRange ? item.nameRange.start.character : 0;

    nodes.push({
      id: item.name,
      name: item.name,
      kind: item.kind || "value",
      tier: item.tier || "=",
      tierLabel: item.tierLabel || item.tier || "",
      isEditableRoot: Boolean(item.isEditableRoot),
      isStreamSplit: Boolean(item.isStreamSplit),
      ops,
      columns: (item.columns || []).map((c) => ({
        name: c.name,
        kind: c.kind || "column",
        tier: c.tier || null,
        typeStr: c.typeStr || null,
      })),
      line,
      col,
      groupId,
      groupLabel,
      groupKind,
      status: planInfo.status,
      statusReason: planInfo.reason,
      statusCounts: planInfo.counts,
      inDegree: 0,
      outDegree: 0,
    });

    for (const dep of deps) {
      const ek = `${dep}->${item.name}`;
      if (!edgeSet.has(ek)) {
        edgeSet.add(ek);
        edges.push({ from: dep, to: item.name, isBackEdge: false });
      }
    }
  }

  return layoutDag(nodes, edges);
}

function layoutDag(nodes, edges) {
  const nodeById = new Map(nodes.map((n) => [n.id, n]));
  const outAdj = new Map(nodes.map((n) => [n.id, []]));
  const inAdj = new Map(nodes.map((n) => [n.id, []]));

  for (const e of edges) {
    if (!nodeById.has(e.from) || !nodeById.has(e.to)) continue;
    outAdj.get(e.from).push(e);
    inAdj.get(e.to).push(e);
    nodeById.get(e.from).outDegree++;
    nodeById.get(e.to).inDegree++;
  }

  // 1. Cycle detection (mark back-edges so ranking terminates cleanly)
  const color = new Map(); // 0=unvisited, 1=visiting, 2=done
  function dfs(u) {
    color.set(u, 1);
    for (const e of outAdj.get(u) || []) {
      const c = color.get(e.to) || 0;
      if (c === 1) {
        e.isBackEdge = true;
      } else if (c === 0) {
        dfs(e.to);
      }
    }
    color.set(u, 2);
  }
  for (const n of nodes) {
    if ((color.get(n.id) || 0) === 0) dfs(n.id);
  }

  // 2. Longest-path topological ranking
  const rankMap = new Map();
  function computeRank(id) {
    if (rankMap.has(id)) return rankMap.get(id);
    let maxParent = -1;
    for (const e of inAdj.get(id) || []) {
      if (e.isBackEdge) continue;
      const pr = computeRank(e.from);
      if (pr > maxParent) maxParent = pr;
    }
    const r = maxParent + 1;
    rankMap.set(id, r);
    return r;
  }
  for (const n of nodes) {
    n.rank = computeRank(n.id);
  }

  // 3. Group into rank layers
  const maxRank = nodes.reduce((acc, n) => Math.max(acc, n.rank), 0);
  const layers = Array.from({ length: maxRank + 1 }, () => []);
  for (const n of nodes) {
    layers[n.rank].push(n);
  }

  // 4. Barycenter crossing minimization (4 sweeps)
  for (let pass = 0; pass < 4; pass++) {
    const forward = pass % 2 === 0;
    const start = forward ? 1 : maxRank - 1;
    const end = forward ? maxRank + 1 : -1;
    const step = forward ? 1 : -1;

    for (let r = start; r !== end; r += step) {
      const prevLayer = layers[r - step];
      if (!prevLayer || !prevLayer.length) continue;
      const posIndex = new Map(prevLayer.map((n, idx) => [n.id, idx]));

      const scores = new Map();
      layers[r].forEach((n, origIdx) => {
        const relEdges = forward ? inAdj.get(n.id) : outAdj.get(n.id);
        let sum = 0;
        let cnt = 0;
        for (const e of relEdges || []) {
          if (e.isBackEdge) continue;
          const other = forward ? e.from : e.to;
          if (posIndex.has(other)) {
            sum += posIndex.get(other);
            cnt++;
          }
        }
        scores.set(n.id, cnt > 0 ? sum / cnt : origIdx);
      });

      layers[r].sort((a, b) => (scores.get(a.id) || 0) - (scores.get(b.id) || 0));
    }
  }

  // 5. Assign (x, y, w, h) coordinates
  const NODE_W = 216;
  const COL_GAP = 88;
  const ROW_GAP = 26;
  const MARGIN_X = 48;
  const MARGIN_Y = 56;

  for (const n of nodes) {
    n.w = NODE_W;
    n.h = n.columns.length > 0 || n.ops.length > 0 ? 74 : 58;
  }

  const colHeights = layers.map((layer) =>
    layer.reduce((acc, n, i) => acc + n.h + (i > 0 ? ROW_GAP : 0), 0)
  );
  const maxColHeight = colHeights.reduce((a, b) => Math.max(a, b), 0);

  layers.forEach((layer, r) => {
    const x = MARGIN_X + r * (NODE_W + COL_GAP);
    let y = MARGIN_Y + Math.max(0, (maxColHeight - colHeights[r]) / 2);
    for (const n of layer) {
      n.x = x;
      n.y = y;
      y += n.h + ROW_GAP;
    }
  });

  // 6. Compute group containers (`loop` / `fn`)
  const groupMembers = new Map();
  for (const n of nodes) {
    if (!n.groupId) continue;
    if (!groupMembers.has(n.groupId)) {
      groupMembers.set(n.groupId, {
        id: n.groupId,
        label: n.groupLabel,
        kind: n.groupKind,
        members: [],
      });
    }
    groupMembers.get(n.groupId).members.push(n);
  }

  const groups = [];
  for (const g of groupMembers.values()) {
    let minX = Infinity;
    let minY = Infinity;
    let maxX = -Infinity;
    let maxY = -Infinity;
    for (const m of g.members) {
      minX = Math.min(minX, m.x);
      minY = Math.min(minY, m.y);
      maxX = Math.max(maxX, m.x + m.w);
      maxY = Math.max(maxY, m.y + m.h);
    }
    groups.push({
      id: g.id,
      label: g.label,
      kind: g.kind,
      x: minX - 18,
      y: minY - 30,
      w: maxX - minX + 36,
      h: maxY - minY + 46,
    });
  }

  const totalW =
    nodes.length > 0
      ? nodes.reduce((acc, n) => Math.max(acc, n.x + n.w), 0) + MARGIN_X
      : 600;
  const totalH =
    nodes.length > 0
      ? nodes.reduce((acc, n) => Math.max(acc, n.y + n.h), 0) + MARGIN_Y
      : 400;

  return { nodes, edges, groups, bounds: { width: totalW, height: totalH } };
}

// ---------------------------------------------------------------------------
// Webview HTML builder
// ---------------------------------------------------------------------------

function escapeHtml(str) {
  return String(str == null ? "" : str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function buildDagHtml(fileName, graphData) {
  const safeName = escapeHtml(fileName);
  const initJson = JSON.stringify(graphData).replace(/<\//g, "<\\/");

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Graph — ${safeName}</title>
<style>
  :root { color-scheme: light dark; }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: var(--vscode-font-family, -apple-system, BlinkMacSystemFont, sans-serif);
    font-size: 12px;
    color: var(--vscode-foreground);
    background: var(--vscode-editor-background);
    display: flex;
    flex-direction: column;
    height: 100vh;
    overflow: hidden;
    user-select: none;
  }

  /* Toolbar */
  .toolbar {
    height: 38px;
    padding: 0 12px;
    display: flex;
    align-items: center;
    gap: 8px;
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.24));
    flex-shrink: 0;
  }
  .title {
    font-weight: 700;
    font-size: 12.5px;
    font-family: var(--vscode-editor-font-family, monospace);
    white-space: nowrap;
  }
  .legend {
    display: flex;
    align-items: center;
    gap: 10px;
    font-size: 11px;
    opacity: 0.85;
    white-space: nowrap;
  }
  .leg-item {
    display: inline-flex;
    align-items: center;
    gap: 4px;
  }
  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    display: inline-block;
  }
  .dot.cached { background: #3fb950; }
  .dot.stale { background: #d29922; }
  .dot.new { background: #58a6ff; }
  .dot.error { background: #f85149; }
  .spacer { flex: 1; }
  .search-input {
    width: 150px;
    height: 24px;
    padding: 0 6px;
    font-size: 11.5px;
    color: var(--vscode-input-foreground, var(--vscode-foreground));
    background: transparent;
    border: none;
    border-bottom: 1px solid transparent;
    outline: none;
  }
  .search-input:hover {
    border-bottom-color: rgba(128,128,128,0.28);
  }
  .search-input:focus {
    border-bottom-color: var(--vscode-focusBorder, #007acc);
  }
  .search-input::placeholder {
    color: var(--vscode-input-placeholderForeground, rgba(150,150,150,0.6));
  }
  button.tb-btn {
    height: 24px;
    min-width: 24px;
    padding: 0 6px;
    border: none;
    border-radius: 4px;
    background: transparent;
    color: var(--vscode-descriptionForeground, var(--vscode-foreground));
    cursor: pointer;
    font-size: 11.5px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
  }
  button.tb-btn:hover {
    background: var(--vscode-toolbar-hoverBackground, rgba(128,128,128,0.16));
    color: var(--vscode-foreground);
  }
  .zoom-label {
    font-size: 11px;
    opacity: 0.72;
    min-width: 38px;
    text-align: center;
    font-variant-numeric: tabular-nums;
  }

  /* Canvas */
  .canvas-wrap {
    flex: 1;
    position: relative;
    overflow: hidden;
    cursor: grab;
    background-image: radial-gradient(rgba(128,128,128,0.16) 1px, transparent 1px);
    background-size: 20px 20px;
  }
  .canvas-wrap.dragging { cursor: grabbing; }
  svg#dagSvg {
    width: 100%;
    height: 100%;
    display: block;
  }

  /* SVG node & edge styling */
  .group-box {
    fill: rgba(128, 128, 128, 0.06);
    stroke: rgba(128, 128, 128, 0.42);
    stroke-width: 1.2;
    stroke-dasharray: 5 4;
    rx: 8;
  }
  .group-box.loop {
    fill: rgba(210, 153, 34, 0.06);
    stroke: rgba(210, 153, 34, 0.55);
  }
  .group-label {
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 11px;
    font-weight: 600;
    fill: var(--vscode-foreground);
    opacity: 0.75;
  }
  .edge-path {
    fill: none;
    stroke: rgba(140, 155, 175, 0.45);
    stroke-width: 1.6;
    transition: stroke 0.12s, stroke-width 0.12s, opacity 0.12s;
  }
  .edge-path.back-edge {
    stroke-dasharray: 5 4;
    stroke: rgba(210, 153, 34, 0.65);
  }
  .edge-path.highlighted {
    stroke: var(--vscode-textLink-foreground, #58a6ff);
    stroke-width: 2.4;
    opacity: 1;
  }
  .edge-path.dimmed { opacity: 0.15; }

  .dag-node {
    cursor: pointer;
    transition: opacity 0.12s;
  }
  .dag-node.dimmed { opacity: 0.25; }
  .node-card {
    fill: var(--vscode-sideBar-background, #1e1e1e);
    stroke: rgba(128,128,128,0.42);
    stroke-width: 1.4;
  }
  .dag-node:hover .node-card {
    stroke-width: 2.2;
    filter: drop-shadow(0 3px 10px rgba(0,0,0,0.4));
  }
  .dag-node.search-match .node-card {
    stroke: var(--vscode-focusBorder, #007acc);
    stroke-width: 2.6;
  }

  /* Distinct node-kind styling (shape + color = kind; top-right dot = sync status) */
  .dag-node.kind-root .node-card { stroke: #34d399; fill: rgba(52, 211, 153, 0.07); }
  .dag-node.kind-root .node-kind { fill: #34d399; }
  .dag-node.kind-root .kind-accent { fill: #34d399; }

  .dag-node.kind-table .node-card { stroke: #38bdf8; fill: rgba(56, 189, 248, 0.05); }
  .dag-node.kind-table .node-kind { fill: #38bdf8; }
  .dag-node.kind-table .kind-accent { fill: #38bdf8; }

  .dag-node.kind-view .node-card { stroke: #f59e0b; fill: rgba(245, 158, 11, 0.07); }
  .dag-node.kind-view.ephemeral .node-card { stroke-dasharray: 5 3; }
  .dag-node.kind-view .node-kind { fill: #f59e0b; }

  .dag-node.kind-value .node-card { stroke: #a78bfa; fill: rgba(167, 139, 250, 0.08); }
  .dag-node.kind-value .node-kind { fill: #a78bfa; }

  .dag-node.kind-actor .node-card { stroke: #f472b6; fill: rgba(244, 114, 182, 0.07); }
  .dag-node.kind-actor .node-inner { fill: none; stroke: rgba(244, 114, 182, 0.45); stroke-width: 1; stroke-dasharray: 3 2; }
  .dag-node.kind-actor .node-kind { fill: #f472b6; }

  .op-pill-bg { fill: rgba(167, 139, 250, 0.14); stroke: rgba(167, 139, 250, 0.35); stroke-width: 0.8; }
  .op-pill-txt { fill: #c4b5fd; font-family: var(--vscode-editor-font-family, monospace); font-size: 10px; }

  /* Sync status dots */
  .status-dot.status-cached { fill: #3fb950; }
  .status-dot.status-stale { fill: #d29922; }
  .status-dot.status-new { fill: #58a6ff; }
  .status-dot.status-error { fill: #f85149; }
  .status-dot.status-unknown { fill: rgba(128,128,128,0.45); }

  .node-title {
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12.5px;
    font-weight: 700;
    fill: var(--vscode-foreground);
  }
  .node-kind {
    font-family: var(--vscode-font-family, sans-serif);
    font-size: 10px;
    fill: var(--vscode-foreground);
    opacity: 0.65;
  }
  .node-tier {
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 10.5px;
    font-weight: 700;
    fill: var(--vscode-textLink-foreground, #58a6ff);
  }
  .node-sub {
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 10.5px;
    fill: var(--vscode-foreground);
    opacity: 0.72;
  }

  /* Floating tooltip */
  .tooltip {
    display: none;
    position: fixed;
    z-index: 60;
    pointer-events: none;
    max-width: 300px;
    padding: 8px 10px;
    border-radius: 5px;
    background: var(--vscode-editorHoverWidget-background, #252526);
    color: var(--vscode-editorHoverWidget-foreground, var(--vscode-foreground));
    border: 1px solid var(--vscode-editorHoverWidget-border, rgba(128,128,128,0.38));
    box-shadow: 0 6px 22px rgba(0,0,0,0.42);
    font-size: 11.5px;
    line-height: 1.45;
  }
  .tooltip.open { display: block; }
  .tt-head {
    display: flex;
    align-items: center;
    gap: 6px;
    font-family: var(--vscode-editor-font-family, monospace);
    font-weight: 700;
    margin-bottom: 4px;
  }
  .tt-status {
    display: inline-block;
    padding: 1px 6px;
    border-radius: 3px;
    font-size: 10.5px;
    font-weight: 600;
    margin-bottom: 5px;
  }
  .tt-status.cached { background: rgba(63,185,80,0.18); color: #3fb950; }
  .tt-status.stale { background: rgba(210,153,34,0.2); color: #d29922; }
  .tt-status.new { background: rgba(88,166,255,0.2); color: #58a6ff; }
  .tt-status.error { background: rgba(248,81,73,0.2); color: #f85149; }
  .tt-status.unknown { background: rgba(128,128,128,0.18); opacity: 0.8; }
  .tt-section {
    margin-top: 5px;
    padding-top: 5px;
    border-top: 1px solid rgba(128,128,128,0.18);
  }
  .tt-cols {
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 11px;
    opacity: 0.88;
  }
  .hint-bar {
    position: absolute;
    bottom: 8px;
    left: 12px;
    font-size: 11px;
    opacity: 0.55;
    pointer-events: none;
  }
</style>
</head>
<body>
  <div class="toolbar">
    <span class="title">${safeName}</span>
    <div class="legend" id="legend"></div>
    <span class="spacer"></span>
    <input class="search-input" id="searchInput" type="text" placeholder="Filter nodes…" />
    <button class="tb-btn" id="zoomOutBtn" title="Zoom out (-)">−</button>
    <span class="zoom-label" id="zoomLabel">100%</span>
    <button class="tb-btn" id="zoomInBtn" title="Zoom in (+)">+</button>
    <button class="tb-btn" id="fitBtn" title="Fit graph to view (0)">Fit</button>
    <button class="tb-btn" id="refreshBtn" title="Refresh fg plan status">↻ Plan</button>
  </div>

  <div class="canvas-wrap" id="canvasWrap">
    <svg id="dagSvg" xmlns="http://www.w3.org/2000/svg">
      <defs>
        <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
          <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="rgba(140,155,175,0.65)" />
        </marker>
        <marker id="arrow-hi" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
          <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="#58a6ff" />
        </marker>
        <marker id="arrow-back" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
          <path d="M 0 1.5 L 10 5 L 0 8.5 z" fill="#d29922" />
        </marker>
      </defs>
      <g id="viewport"></g>
    </svg>
    <div class="hint-bar">Drag to pan · Scroll to zoom · Click node to jump to .tlane · Double-click to open Table Explorer</div>
  </div>

  <div class="tooltip" id="tooltip"></div>

<script>
  const vscode = acquireVsCodeApi();
  const SVG_NS = "http://www.w3.org/2000/svg";

  const canvasWrap = document.getElementById("canvasWrap");
  const svg = document.getElementById("dagSvg");
  const viewport = document.getElementById("viewport");
  const legend = document.getElementById("legend");
  const tooltip = document.getElementById("tooltip");
  const searchInput = document.getElementById("searchInput");
  const zoomLabel = document.getElementById("zoomLabel");

  let graph = ${initJson};
  let tx = 0;
  let ty = 0;
  let scale = 1;
  let dragging = false;
  let dragStartX = 0;
  let dragStartY = 0;
  let clickTimer = null;

  function svgEl(tag, attrs) {
    const el = document.createElementNS(SVG_NS, tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      el.setAttribute(k, String(v));
    }
    return el;
  }

  function escHtml(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function applyTransform() {
    viewport.setAttribute("transform", "translate(" + tx.toFixed(1) + "," + ty.toFixed(1) + ") scale(" + scale.toFixed(3) + ")");
    zoomLabel.textContent = Math.round(scale * 100) + "%";
  }

  function fitToView() {
    const rect = canvasWrap.getBoundingClientRect();
    const bw = Math.max(1, (graph.bounds && graph.bounds.width) || 600);
    const bh = Math.max(1, (graph.bounds && graph.bounds.height) || 400);
    const pad = 28;
    const sx = (rect.width - pad * 2) / bw;
    const sy = (rect.height - pad * 2) / bh;
    scale = Math.max(0.25, Math.min(1.35, Math.min(sx, sy)));
    tx = (rect.width - bw * scale) / 2;
    ty = (rect.height - bh * scale) / 2;
    applyTransform();
  }

  function zoomBy(factor, cx, cy) {
    const rect = canvasWrap.getBoundingClientRect();
    const px = cx !== undefined ? cx - rect.left : rect.width / 2;
    const py = cy !== undefined ? cy - rect.top : rect.height / 2;
    const nextScale = Math.max(0.18, Math.min(3.0, scale * factor));
    const ratio = nextScale / scale;
    tx = px - (px - tx) * ratio;
    ty = py - (py - ty) * ratio;
    scale = nextScale;
    applyTransform();
  }

  function kindIcon(kind, isEditableRoot) {
    if (kind === "table") return isEditableRoot ? "⊞ root" : "⊞ table";
    if (kind === "view") return "◈ view";
    if (kind === "actor") return "⚙ actor";
    if (kind === "loop") return "↻ loop";
    return "• value";
  }

  function statusLabel(status) {
    if (status === "cached") return "✓ Cached";
    if (status === "stale") return "⟳ Stale";
    if (status === "new") return "✦ New";
    if (status === "error") return "✕ Errors";
    return "○ Unplanned";
  }

  function renderLegend() {
    const tally = { cached: 0, stale: 0, new: 0, error: 0 };
    for (const n of graph.nodes || []) {
      if (n.status in tally) tally[n.status]++;
    }
    legend.innerHTML =
      '<span class="leg-item"><span class="dot cached"></span>' + tally.cached + ' cached</span>' +
      '<span class="leg-item"><span class="dot stale"></span>' + tally.stale + ' stale</span>' +
      '<span class="leg-item"><span class="dot new"></span>' + tally.new + ' new</span>' +
      (tally.error > 0
        ? '<span class="leg-item"><span class="dot error"></span>' + tally.error + ' errors</span>'
        : "");
  }

  function showTooltip(node, ev) {
    const opsLine =
      node.ops && node.ops.length
        ? '<div class="tt-section"><b>Ops:</b> ' + escHtml(node.ops.join(", ")) + "</div>"
        : "";
    let colsLine = "";
    if (node.columns && node.columns.length) {
      const shown = node.columns.slice(0, 10).map((c) => {
        const suffix = c.typeStr ? ": " + c.typeStr : c.tier ? " " + c.tier : "";
        return escHtml(c.name + suffix);
      });
      if (node.columns.length > 10) shown.push("… +" + (node.columns.length - 10) + " more");
      colsLine =
        '<div class="tt-section"><b>Columns (' +
        node.columns.length +
        '):</b><div class="tt-cols">' +
        shown.join("<br/>") +
        "</div></div>";
    }
    const reasonLine = node.statusReason
      ? '<div style="opacity:0.72;font-size:11px;margin-top:2px;">' + escHtml(node.statusReason) + "</div>"
      : "";

    tooltip.innerHTML =
      '<div class="tt-head">' +
      escHtml(node.name) +
      ' <span style="opacity:0.65;font-weight:500;">' +
      escHtml(node.tier) +
      "</span></div>" +
      '<span class="tt-status ' +
      escHtml(node.status) +
      '">' +
      escHtml(statusLabel(node.status)) +
      "</span>" +
      reasonLine +
      '<div style="opacity:0.75;font-size:11px;">' +
      escHtml(node.kind) +
      " · " +
      escHtml(node.tierLabel) +
      " · " +
      node.inDegree +
      " in / " +
      node.outDegree +
      " out</div>" +
      opsLine +
      colsLine;

    tooltip.classList.add("open");
    positionTooltip(ev);
  }

  function positionTooltip(ev) {
    const pad = 14;
    const rect = tooltip.getBoundingClientRect();
    let left = ev.clientX + pad;
    let top = ev.clientY + pad;
    if (left + rect.width > window.innerWidth - 8) left = Math.max(8, ev.clientX - rect.width - pad);
    if (top + rect.height > window.innerHeight - 8) top = Math.max(8, ev.clientY - rect.height - pad);
    tooltip.style.left = left + "px";
    tooltip.style.top = top + "px";
  }

  function renderGraph() {
    viewport.innerHTML = "";
    renderLegend();

    const nodes = graph.nodes || [];
    const edges = graph.edges || [];
    const groups = graph.groups || [];
    const nodeMap = new Map(nodes.map((n) => [n.id, n]));

    if (!nodes.length) {
      const empty = svgEl("text", { x: 40, y: 60, fill: "var(--vscode-foreground)", opacity: 0.6 });
      empty.textContent = "No let bindings found in this .tlane file.";
      viewport.appendChild(empty);
      return;
    }

    // 1. Group containers (loop, fn)
    const groupLayer = svgEl("g", { class: "layer-groups" });
    for (const g of groups) {
      const rect = svgEl("rect", {
        class: "group-box " + (g.kind || ""),
        x: g.x,
        y: g.y,
        width: g.w,
        height: g.h,
      });
      const lbl = svgEl("text", { class: "group-label", x: g.x + 10, y: g.y + 16 });
      lbl.textContent = g.label;
      groupLayer.appendChild(rect);
      groupLayer.appendChild(lbl);
    }
    viewport.appendChild(groupLayer);

    // 2. Bezier edges
    const edgeLayer = svgEl("g", { class: "layer-edges" });
    const edgeEls = [];
    for (const e of edges) {
      const src = nodeMap.get(e.from);
      const dst = nodeMap.get(e.to);
      if (!src || !dst) continue;

      let d;
      if (e.isBackEdge) {
        const x1 = src.x + src.w / 2;
        const y1 = src.y;
        const x2 = dst.x + dst.w / 2;
        const y2 = dst.y;
        const arch = Math.min(y1, y2) - 48;
        d = "M " + x1 + " " + y1 + " C " + x1 + " " + arch + ", " + x2 + " " + arch + ", " + x2 + " " + y2;
      } else {
        const x1 = src.x + src.w;
        const y1 = src.y + src.h / 2;
        const x2 = dst.x;
        const y2 = dst.y + dst.h / 2;
        const dx = Math.max(36, Math.abs(x2 - x1) * 0.45);
        d = "M " + x1 + " " + y1 + " C " + (x1 + dx) + " " + y1 + ", " + (x2 - dx) + " " + y2 + ", " + x2 + " " + y2;
      }

      const pathEl = svgEl("path", {
        class: "edge-path" + (e.isBackEdge ? " back-edge" : ""),
        d,
        "marker-end": e.isBackEdge ? "url(#arrow-back)" : "url(#arrow)",
      });
      pathEl.dataset.from = e.from;
      pathEl.dataset.to = e.to;
      edgeLayer.appendChild(pathEl);
      edgeEls.push(pathEl);
    }
    viewport.appendChild(edgeLayer);

    // 3. Nodes
    const nodeLayer = svgEl("g", { class: "layer-nodes" });
    const nodeEls = new Map();

    for (const n of nodes) {
      const visualKind = n.isEditableRoot ? "root" : (n.kind || "table");
      const ephCls = n.tier === "=" ? " ephemeral" : "";
      const g = svgEl("g", {
        class: "dag-node kind-" + visualKind + " status-" + (n.status || "unknown") + ephCls,
        transform: "translate(" + n.x + "," + n.y + ")",
      });
      g.dataset.id = n.id;

      // Distinct SVG shape per node kind
      if (visualKind === "view") {
        // Chamfered octagon for SQL Views
        const c = 10;
        const pts = [
          [c, 0], [n.w - c, 0], [n.w, c], [n.w, n.h - c],
          [n.w - c, n.h], [c, n.h], [0, n.h - c], [0, c],
        ].map((p) => p.join(",")).join(" ");
        g.appendChild(svgEl("polygon", { class: "node-card", points: pts }));
      } else if (visualKind === "value") {
        // Stadium / full pill for scalar Values
        const r = Math.min(28, n.h / 2);
        g.appendChild(svgEl("rect", { class: "node-card", width: n.w, height: n.h, rx: r, ry: r }));
      } else if (visualKind === "actor") {
        // Double-framed card for Actors
        g.appendChild(svgEl("rect", { class: "node-card", width: n.w, height: n.h, rx: 6 }));
        g.appendChild(svgEl("rect", { class: "node-inner", x: 4, y: 4, width: n.w - 8, height: n.h - 8, rx: 4 }));
      } else if (visualKind === "root") {
        // Editable Root with emerald top database cap
        g.appendChild(svgEl("rect", { class: "node-card", width: n.w, height: n.h, rx: 6 }));
        g.appendChild(svgEl("rect", { class: "kind-accent", x: 1, y: 1, width: n.w - 2, height: 4, rx: 2 }));
      } else {
        // Derived Table with sky-blue left bar
        g.appendChild(svgEl("rect", { class: "node-card", width: n.w, height: n.h, rx: 8 }));
        g.appendChild(svgEl("rect", { class: "kind-accent", x: 0, y: 0, width: 4, height: n.h, rx: 2 }));
      }

      const xPad = visualKind === "value" ? 20 : 14;

      // Kind label (top-left)
      const kindTxt = svgEl("text", { class: "node-kind", x: xPad, y: 17 });
      kindTxt.textContent = kindIcon(n.kind, n.isEditableRoot);
      g.appendChild(kindTxt);

      // Sync status dot + tier sigil (top-right)
      g.appendChild(svgEl("circle", {
        class: "status-dot status-" + (n.status || "unknown"),
        cx: n.w - xPad - 22,
        cy: 13,
        r: 3.5,
      }));
      const tierTxt = svgEl("text", { class: "node-tier", x: n.w - xPad + 2, y: 17, "text-anchor": "end" });
      tierTxt.textContent = n.tier;
      g.appendChild(tierTxt);

      // Node name
      const titleTxt = svgEl("text", { class: "node-title", x: xPad, y: 37 });
      const dispName = n.name.length > 21 ? n.name.slice(0, 20) + "…" : n.name;
      titleTxt.textContent = dispName;
      g.appendChild(titleTxt);

      // Subtitle: purple op pill when op(s) exist, or muted col count
      if (n.ops && n.ops.length) {
        const opLabel = "ƒ " + n.ops[0] + (n.ops.length > 1 ? " +" + (n.ops.length - 1) : "");
        const trimmed = opLabel.length > 24 ? opLabel.slice(0, 23) + "…" : opLabel;
        const pillW = Math.min(n.w - xPad * 2, trimmed.length * 6.4 + 14);
        g.appendChild(svgEl("rect", { class: "op-pill-bg", x: xPad, y: 46, width: pillW, height: 18, rx: 9 }));
        const opTxt = svgEl("text", { class: "op-pill-txt", x: xPad + 7, y: 58 });
        opTxt.textContent = trimmed;
        g.appendChild(opTxt);
      } else if (n.columns && n.columns.length) {
        const subTxt = svgEl("text", { class: "node-sub", x: xPad, y: 58 });
        subTxt.textContent = n.columns.length + " cols";
        g.appendChild(subTxt);
      }

      // Hover interactions (tooltip + edge highlight)
      g.addEventListener("mouseenter", (ev) => {
        showTooltip(n, ev);
        const connected = new Set([n.id]);
        for (const pe of edgeEls) {
          const hit = pe.dataset.from === n.id || pe.dataset.to === n.id;
          pe.classList.toggle("highlighted", hit);
          pe.classList.toggle("dimmed", !hit);
          if (hit) {
            pe.setAttribute("marker-end", "url(#arrow-hi)");
            connected.add(pe.dataset.from);
            connected.add(pe.dataset.to);
          }
        }
        for (const [id, el] of nodeEls.entries()) {
          el.classList.toggle("dimmed", !connected.has(id));
        }
      });

      g.addEventListener("mousemove", (ev) => positionTooltip(ev));

      g.addEventListener("mouseleave", () => {
        tooltip.classList.remove("open");
        for (const pe of edgeEls) {
          pe.classList.remove("highlighted", "dimmed");
          pe.setAttribute("marker-end", pe.classList.contains("back-edge") ? "url(#arrow-back)" : "url(#arrow)");
        }
        for (const el of nodeEls.values()) {
          el.classList.remove("dimmed");
        }
      });

      // Single click -> jump to .tlane line; double-click -> open Table Explorer
      g.addEventListener("click", (ev) => {
        ev.stopPropagation();
        if (clickTimer) clearTimeout(clickTimer);
        clickTimer = setTimeout(() => {
          clickTimer = null;
          vscode.postMessage({ type: "jumpToNode", line: n.line, col: n.col, name: n.name });
        }, 210);
      });

      g.addEventListener("dblclick", (ev) => {
        ev.stopPropagation();
        if (clickTimer) {
          clearTimeout(clickTimer);
          clickTimer = null;
        }
        vscode.postMessage({ type: "openExplorer", name: n.name });
      });

      nodeLayer.appendChild(g);
      nodeEls.set(n.id, g);
    }
    viewport.appendChild(nodeLayer);
    applySearchHighlight();
  }

  function applySearchHighlight() {
    const q = (searchInput.value || "").trim().toLowerCase();
    const allNodes = viewport.querySelectorAll(".dag-node");
    allNodes.forEach((el) => {
      if (!q) {
        el.classList.remove("search-match", "dimmed");
      } else {
        const hit = (el.dataset.id || "").toLowerCase().includes(q);
        el.classList.toggle("search-match", hit);
        el.classList.toggle("dimmed", !hit);
      }
    });
  }

  // Pan & Zoom handlers
  canvasWrap.addEventListener("mousedown", (ev) => {
    if (ev.button !== 0 || ev.target.closest(".dag-node")) return;
    dragging = true;
    dragStartX = ev.clientX - tx;
    dragStartY = ev.clientY - ty;
    canvasWrap.classList.add("dragging");
  });
  window.addEventListener("mousemove", (ev) => {
    if (!dragging) return;
    tx = ev.clientX - dragStartX;
    ty = ev.clientY - dragStartY;
    applyTransform();
  });
  window.addEventListener("mouseup", () => {
    dragging = false;
    canvasWrap.classList.remove("dragging");
  });

  canvasWrap.addEventListener(
    "wheel",
    (ev) => {
      ev.preventDefault();
      const factor = ev.deltaY < 0 ? 1.12 : 1 / 1.12;
      zoomBy(factor, ev.clientX, ev.clientY);
    },
    { passive: false }
  );

  document.getElementById("zoomInBtn").onclick = () => zoomBy(1.2);
  document.getElementById("zoomOutBtn").onclick = () => zoomBy(1 / 1.2);
  document.getElementById("fitBtn").onclick = () => fitToView();
  document.getElementById("refreshBtn").onclick = () => vscode.postMessage({ type: "refreshPlan" });
  searchInput.addEventListener("input", applySearchHighlight);

  document.addEventListener("keydown", (ev) => {
    if (document.activeElement === searchInput) return;
    if (ev.key === "+" || ev.key === "=") zoomBy(1.2);
    else if (ev.key === "-") zoomBy(1 / 1.2);
    else if (ev.key === "0") fitToView();
  });

  window.addEventListener("message", (event) => {
    const msg = event.data;
    if (msg.type === "updateGraph" && msg.graph) {
      graph = msg.graph;
      renderGraph();
    }
  });

  renderGraph();
  requestAnimationFrame(fitToView);
</script>
</body>
</html>`;
}

// ---------------------------------------------------------------------------
// Public entry point
// ---------------------------------------------------------------------------

function openDagView(context, opts) {
  const { uri, parsed, planState, helpers = {} } = opts || {};
  const filePath = uri && uri.fsPath ? uri.fsPath : parsed && parsed.filePath;
  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane file to view its Pipeline DAG.");
    return;
  }

  const docUri = uri || vscode.Uri.file(filePath);
  const rawText = readDocumentText(filePath, helpers);
  const effectiveParsed =
    parsed || (helpers.parseTlaneDocument ? helpers.parseTlaneDocument(rawText, filePath) : null);

  const graphData = extractPipelineGraph(effectiveParsed, rawText, planState);

  const existing = dagPanels.get(filePath);
  if (existing) {
    existing.reveal(vscode.ViewColumn.Beside);
    existing.webview.postMessage({ type: "updateGraph", graph: graphData });
    return existing;
  }

  const fileName = path.basename(filePath);
  const panel = vscode.window.createWebviewPanel(
    "tlanePipelineDag",
    `Graph — ${fileName}`,
    vscode.ViewColumn.Beside,
    { enableScripts: true, retainContextWhenHidden: true }
  );
  dagPanels.set(filePath, panel);
  panel.onDidDispose(() => dagPanels.delete(filePath));

  panel.webview.html = buildDagHtml(fileName, graphData);

  panel.webview.onDidReceiveMessage(async (msg) => {
    if (msg.type === "jumpToNode") {
      try {
        const doc = await vscode.workspace.openTextDocument(docUri);
        const line = Math.max(0, Math.min(Number(msg.line) || 0, doc.lineCount - 1));
        const col = Math.max(0, Number(msg.col) || 0);
        const pos = new vscode.Position(line, col);
        const range = new vscode.Range(pos, pos);
        const editor = await vscode.window.showTextDocument(doc, {
          viewColumn: vscode.ViewColumn.One,
          selection: range,
          preserveFocus: false,
        });
        editor.revealRange(range, vscode.TextEditorRevealType.InCenter);
      } catch (err) {
        vscode.window.showErrorMessage(`Could not jump to ${msg.name}: ${err.message}`);
      }
      return;
    }

    if (msg.type === "openExplorer") {
      const latestText = readDocumentText(filePath, helpers);
      const latestParsed = helpers.parseTlaneDocument
        ? helpers.parseTlaneDocument(latestText, filePath)
        : effectiveParsed;
      const syncSummary = helpers.summarizeTablePlan
        ? helpers.summarizeTablePlan(filePath, msg.name)
        : null;
      const openExplorerFn =
        helpers.openTableExplorer || require("./explorer").openTableExplorer;
      openExplorerFn(context, {
        uri: docUri,
        tableName: msg.name,
        parsed: latestParsed,
        syncSummary,
        helpers,
      });
      return;
    }

    if (msg.type === "refreshPlan") {
      const doc = vscode.workspace.textDocuments.find(
        (d) => d.uri.scheme === "file" && d.uri.fsPath === filePath
      );
      if (helpers.runFgPlan && doc) {
        helpers.runFgPlan(doc, (newState) => {
          const latestText = readDocumentText(filePath, helpers);
          const latestParsed = helpers.parseTlaneDocument
            ? helpers.parseTlaneDocument(latestText, filePath)
            : effectiveParsed;
          const updated = extractPipelineGraph(latestParsed, latestText, newState);
          panel.webview.postMessage({ type: "updateGraph", graph: updated });
        });
      } else {
        await vscode.commands.executeCommand("tlane.refreshPlan");
      }
    }
  });

  return panel;
}

module.exports = { openDagView };
