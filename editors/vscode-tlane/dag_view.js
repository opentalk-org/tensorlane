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
    return {
      status: "unknown",
      reason: "No plan data yet",
      counts: { cached: 0, stale: 0, fresh: 0, error: 0 },
    };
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
// Graph extraction & ComfyUI-aware Sugiyama layered layout
// ---------------------------------------------------------------------------

function extractPipelineGraph(parsed, rawText, planState) {
  const letList = parsed && Array.isArray(parsed.letList) ? parsed.letList : [];
  const pyImports = parsed && parsed.pyImports instanceof Map ? parsed.pyImports : new Map();
  const fns = parsed && Array.isArray(parsed.fns) ? parsed.fns : [];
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

    const eqMatch = /^let\s+(?:\([^)]+\)|[A-Za-z_][A-Za-z0-9_]*)\s*(?:\*=|\$=|~=|=)/.exec(rawSlice);
    const bodyOffset = eqMatch ? eqMatch[0].length : 0;
    const rawBody = rawSlice.slice(bodyOffset);
    const maskedBody = maskedSlice.slice(bodyOffset);

    // 1. Collect upstream references & edge kinds
    const deps = new Map(); // depName -> depKind ("sql" | "stream" | "from" | "ref")

    // SQL `${table}` or `${table@"tag"}` interpolations
    const sqlInterpRe = /\$\{\s*([A-Za-z_][A-Za-z0-9_]*)(?:@"[^"]*")?\s*\}/g;
    let m;
    while ((m = sqlInterpRe.exec(rawBody)) !== null) {
      const ref = m[1];
      if (nodeNames.has(ref) && ref !== item.name) {
        deps.set(ref, "sql");
      }
    }

    // `stream(x)` references
    const streamRefRe = /\bstream\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)/g;
    while ((m = streamRefRe.exec(maskedBody)) !== null) {
      const ref = m[1];
      if (nodeNames.has(ref) && ref !== item.name) {
        deps.set(ref, "stream");
      }
    }

    // `from x` references
    const fromRefRe = /\bfrom\s+([A-Za-z_][A-Za-z0-9_]*)/g;
    while ((m = fromRefRe.exec(maskedBody)) !== null) {
      const ref = m[1];
      if (nodeNames.has(ref) && ref !== item.name && !deps.has(ref)) {
        deps.set(ref, "from");
      }
    }

    // General identifier references in maskedBody (skipping `.prop` member accesses)
    const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
    while ((m = identRe.exec(maskedBody)) !== null) {
      const ref = m[1];
      if (!nodeNames.has(ref) || ref === item.name) continue;
      let prevIdx = m.index - 1;
      while (prevIdx >= 0 && (maskedBody[prevIdx] === " " || maskedBody[prevIdx] === "\t")) {
        prevIdx--;
      }
      if (prevIdx >= 0 && maskedBody[prevIdx] === ".") continue;
      if (!deps.has(ref)) deps.set(ref, "ref");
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

    // 3. Group membership (`loop` or `fn` container)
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

    const allCols = (item.columns || []).map((c) => ({
      name: c.name,
      kind: c.kind || "column",
      tier: c.tier || null,
      typeStr: c.typeStr || null,
      line: c.nameRange ? c.nameRange.start.line : line,
      col: c.nameRange ? c.nameRange.start.character : col,
    }));
    const schemaCols = allCols.filter((c) => c.kind === "field");
    const computedCols = allCols.filter((c) => c.kind !== "field");
    const hasOpExpansion = item.kind === "table" && computedCols.length > 0;
    const tblGroupId = hasOpExpansion ? `table:${item.name}` : groupId;
    const tblGroupLabel = hasOpExpansion ? `table ${item.name} (${item.tier || "="})` : groupLabel;
    const tblGroupKind = hasOpExpansion ? "fn" : groupKind;

    nodes.push({
      id: item.name,
      name: item.name,
      kind: item.kind || "value",
      tier: item.tier || "=",
      tierLabel: item.tierLabel || item.tier || "",
      isEditableRoot: Boolean(item.isEditableRoot || (hasOpExpansion && !item.hasFrom)),
      isStreamSplit: Boolean(item.isStreamSplit),
      ops: hasOpExpansion ? [] : ops,
      columns: hasOpExpansion ? schemaCols : allCols,
      line,
      col,
      groupId: tblGroupId,
      groupLabel: tblGroupLabel,
      groupKind: tblGroupKind,
      status: planInfo.status,
      statusReason: planInfo.reason,
      statusCounts: planInfo.counts,
      inDegree: 0,
      outDegree: 0,
    });

    for (const [dep, depKind] of deps.entries()) {
      const ek = `${dep}->${item.name}`;
      if (!edgeSet.has(ek)) {
        edgeSet.add(ek);
        edges.push({ from: dep, to: item.name, depKind, isBackEdge: false });
      }
    }

    // Expand every computed column inside this table into its own first-class ComfyUI Op node!
    if (hasOpExpansion) {
      const computedNames = new Set(computedCols.map((c) => c.name));
      const schemaNames = new Set(schemaCols.map((c) => c.name));
      const rawLines = rawText.split(/\r?\n/);

      for (const cc of computedCols) {
        const opNodeId = `${item.name}.${cc.name}`;
        // Grab the column's assignment expression (up to balanced parens)
        let exprText = "";
        let pDepth = 0;
        for (let ln = cc.line; ln < Math.min(rawLines.length, cc.line + 12); ln++) {
          const l = rawLines[ln];
          exprText += (exprText ? " " : "") + l;
          for (const ch of l) {
            if (ch === "(") pDepth++;
            else if (ch === ")") pDepth = Math.max(0, pDepth - 1);
          }
          if (pDepth === 0 && ln >= cc.line && l.includes("=")) break;
        }
        const rhs = exprText.includes("=") ? exprText.slice(exprText.indexOf("=") + 1) : exprText;
        const opMatch = /\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(rhs);
        const opName = opMatch && !TLANE_NON_OP_CALLS.has(opMatch[1]) ? opMatch[1] : cc.name;
        const ccPlan = classifyNodeStatus(opNodeId, [], planState);

        nodes.push({
          id: opNodeId,
          name: opName,
          parentTable: item.name,
          outputCol: cc.name,
          kind: "op",
          tier: cc.tier || item.tier || "=",
          tierLabel: cc.tier || item.tier || "",
          isEditableRoot: false,
          isStreamSplit: false,
          ops: [opName],
          columns: [{ name: cc.name, kind: "column", tier: cc.tier, typeStr: cc.typeStr }],
          line: cc.line,
          col: cc.col,
          groupId: tblGroupId,
          groupLabel: tblGroupLabel,
          groupKind: tblGroupKind,
          status: ccPlan.status,
          statusReason: ccPlan.reason,
          statusCounts: ccPlan.counts,
          inDegree: 0,
          outDegree: 0,
        });

        // Wire exact column-to-column edges: `readings.<col>` -> this op node
        const colRefRe = new RegExp(`\\b${item.name}\\.([A-Za-z_][A-Za-z0-9_]*)\\b`, "g");
        let cm;
        let wiredAny = false;
        while ((cm = colRefRe.exec(rhs)) !== null) {
          const refCol = cm[1];
          if (refCol === cc.name) continue;
          if (computedNames.has(refCol)) {
            const fromId = `${item.name}.${refCol}`;
            const ek = `${fromId}->${opNodeId}`;
            if (!edgeSet.has(ek)) {
              edgeSet.add(ek);
              edges.push({ from: fromId, to: opNodeId, fromPort: refCol, depKind: "col", isBackEdge: false });
              wiredAny = true;
            }
          } else if (schemaNames.has(refCol) || !computedNames.has(refCol)) {
            const ek = `${item.name}:${refCol}->${opNodeId}`;
            if (!edgeSet.has(ek)) {
              edgeSet.add(ek);
              edges.push({ from: item.name, to: opNodeId, fromPort: refCol, depKind: "col", isBackEdge: false });
              wiredAny = true;
            }
          }
        }
        // Fallback edge from parent table if op takes no explicit `table.col` args
        if (!wiredAny) {
          const ek = `${item.name}->${opNodeId}`;
          if (!edgeSet.has(ek)) {
            edgeSet.add(ek);
            edges.push({ from: item.name, to: opNodeId, depKind: "from", isBackEdge: false });
          }
        }
      }
    }
  }

  return layoutDag(nodes, edges);
}

function estimateNodeHeight(n) {
  const HEADER_H = 30;
  const OP_BAR_H = n.ops && n.ops.length > 0 ? 24 : 0;
  const SOCKET_ROW_H = 20;
  const PAD_TOP = 8;
  const PAD_BOT = 10;
  const MAX_VIS_COLS = 64;

  const inCount = Math.max(0, n.inDegree || 0);
  const colCount = (n.columns || []).length;
  const visCols = Math.min(colCount, MAX_VIS_COLS);
  const outCount = 1 + visCols; // primary output + columns
  const hasMoreFooter = colCount > MAX_VIS_COLS ? 22 : 0;
  const rows = Math.max(1, inCount, outCount);

  return HEADER_H + OP_BAR_H + PAD_TOP + rows * SOCKET_ROW_H + hasMoreFooter + PAD_BOT;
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
  const color = new Map();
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

  // 5. Assign (x, y, w, h) coordinates with ComfyUI spacing
  const NODE_W = 248;
  const COL_GAP = 104;
  const ROW_GAP = 32;
  const MARGIN_X = 64;
  const MARGIN_Y = 64;

  for (const n of nodes) {
    n.w = NODE_W;
    n.h = estimateNodeHeight(n);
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
        memberIds: [],
      });
    }
    groupMembers.get(n.groupId).memberIds.push(n.id);
  }

  const groups = Array.from(groupMembers.values());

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
// Webview HTML builder (HiDPI HTML5 Canvas ComfyUI / LiteGraph Renderer)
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
  :root {
    --canvas: #141518;
    --surface: #1e2026;
    --raised: #252b32;
    --inset: #0d1116;
    --line: #2f353c;
    --strong: #5b6470;
    --fg: #e5e8ec;
    --fg-secondary: #b9bec4;
    --fg-muted: #999fa7;
    --fg-disabled: #646971;
    --accent: #609efa;
    --shadow-popover: 0 8px 28px rgba(0, 0, 0, 0.52);
    --font-sans: var(--vscode-font-family, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif);
    --font-mono: var(--vscode-editor-font-family, "JetBrains Mono", "Fira Code", ui-monospace, SFMono-Regular, Menlo, monospace);
  }
  * { box-sizing: border-box; }
  html, body {
    margin: 0;
    padding: 0;
    width: 100%;
    height: 100%;
    overflow: hidden;
    background: var(--canvas);
    color: var(--fg);
    font-family: var(--font-sans);
    font-size: 12px;
    user-select: none;
    -webkit-font-smoothing: antialiased;
  }

  #stage {
    position: relative;
    width: 100vw;
    height: 100vh;
    overflow: hidden;
    background: var(--canvas);
  }

  canvas#dagCanvas {
    position: absolute;
    inset: 0;
    width: 100%;
    height: 100%;
    display: block;
    cursor: grab;
  }
  canvas#dagCanvas.panning { cursor: grabbing; }
  canvas#dagCanvas.dragging-node { cursor: grabbing; }
  canvas#dagCanvas.pointer { cursor: pointer; }

  /* Subtle floating file pill (top-left, unobtrusive) */
  .file-pill {
    position: absolute;
    top: 12px;
    left: 14px;
    pointer-events: none;
    display: inline-flex;
    align-items: center;
    gap: 8px;
    padding: 4px 10px;
    border-radius: 8px;
    background: rgba(20, 21, 24, 0.72);
    backdrop-filter: blur(8px);
    -webkit-backdrop-filter: blur(8px);
    border: 1px solid rgba(255, 255, 255, 0.06);
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--fg-muted);
    letter-spacing: 0.01em;
  }
  .file-pill strong {
    color: var(--fg-secondary);
    font-weight: 600;
  }

  /* Empty state */
  .empty-overlay {
    position: absolute;
    inset: 0;
    display: none;
    align-items: center;
    justify-content: center;
    pointer-events: none;
    text-align: center;
    color: var(--fg-muted);
  }
  .empty-overlay.visible { display: flex; }
  .empty-card {
    padding: 20px 28px;
    border-radius: 12px;
    background: rgba(30, 32, 38, 0.85);
    border: 1px solid var(--line);
    box-shadow: var(--shadow-popover);
  }
  .empty-card h3 {
    margin: 0 0 6px;
    font-size: 13px;
    font-weight: 600;
    color: var(--fg);
  }
  .empty-card p {
    margin: 0;
    font-size: 11.5px;
    color: var(--fg-muted);
  }

  /* Floating bottom-center Figma/ComfyUI glass HUD */
  .hud-pill {
    position: absolute;
    bottom: 16px;
    left: 50%;
    transform: translateX(-50%);
    display: flex;
    align-items: center;
    gap: 4px;
    padding: 5px 8px;
    border-radius: 12px;
    background: rgba(24, 27, 33, 0.84);
    backdrop-filter: blur(8px);
    -webkit-backdrop-filter: blur(8px);
    border: 1px solid rgba(255, 255, 255, 0.09);
    box-shadow: var(--shadow-popover);
    z-index: 20;
    max-width: calc(100vw - 260px);
  }
  .hud-search-wrap {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 0 6px;
    height: 26px;
    border-radius: 7px;
    background: rgba(255, 255, 255, 0.04);
    transition: background 0.12s;
  }
  .hud-search-wrap:focus-within {
    background: rgba(96, 158, 250, 0.12);
    box-shadow: inset 0 0 0 1px rgba(96, 158, 250, 0.35);
  }
  .hud-search-icon {
    color: var(--fg-muted);
    font-size: 12px;
    line-height: 1;
    pointer-events: none;
  }
  .hud-search {
    width: 128px;
    height: 24px;
    border: none;
    outline: none;
    background: transparent;
    color: var(--fg);
    font-family: var(--font-sans);
    font-size: 11.5px;
  }
  .hud-search::placeholder {
    color: var(--fg-disabled);
  }
  .hud-div {
    width: 1px;
    height: 16px;
    background: rgba(255, 255, 255, 0.09);
    margin: 0 3px;
    flex-shrink: 0;
  }
  .hud-btn {
    height: 26px;
    min-width: 26px;
    padding: 0 8px;
    border: none;
    border-radius: 7px;
    background: transparent;
    color: var(--fg-secondary);
    font-family: var(--font-sans);
    font-size: 11.5px;
    font-weight: 500;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 4px;
    white-space: nowrap;
    transition: background 0.1s, color 0.1s;
  }
  .hud-btn:hover {
    background: rgba(255, 255, 255, 0.09);
    color: var(--fg);
  }
  .hud-btn:active {
    background: rgba(255, 255, 255, 0.14);
  }
  .hud-btn.icon-only {
    padding: 0;
    width: 26px;
    font-size: 14px;
  }
  .hud-zoom {
    min-width: 44px;
    padding: 0 4px;
    font-family: var(--font-mono);
    font-size: 11px;
    font-variant-numeric: tabular-nums;
    color: var(--fg-muted);
  }
  .hud-counts {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    padding: 0 6px;
    font-size: 11px;
    color: var(--fg-muted);
    white-space: nowrap;
    font-variant-numeric: tabular-nums;
  }
  .hud-count-item {
    display: inline-flex;
    align-items: center;
    gap: 4px;
  }
  .status-dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    display: inline-block;
    flex-shrink: 0;
  }

  /* Bottom-right Minimap */
  .minimap-wrap {
    position: absolute;
    right: 16px;
    bottom: 16px;
    width: 192px;
    height: 126px;
    border-radius: 10px;
    background: rgba(18, 20, 24, 0.88);
    backdrop-filter: blur(8px);
    -webkit-backdrop-filter: blur(8px);
    border: 1px solid rgba(255, 255, 255, 0.09);
    box-shadow: var(--shadow-popover);
    overflow: hidden;
    z-index: 20;
    cursor: crosshair;
  }
  canvas#minimapCanvas {
    width: 100%;
    height: 100%;
    display: block;
  }

  /* Hover tooltip */
  .tooltip {
    position: absolute;
    pointer-events: none;
    z-index: 30;
    max-width: 300px;
    padding: 8px 10px;
    border-radius: 8px;
    background: rgba(24, 27, 33, 0.96);
    border: 1px solid var(--line);
    box-shadow: var(--shadow-popover);
    color: var(--fg);
    font-size: 11px;
    line-height: 1.45;
    display: none;
  }
  .tooltip.visible { display: block; }
  .tooltip-title {
    font-family: var(--font-mono);
    font-weight: 700;
    font-size: 11.5px;
    margin-bottom: 4px;
    color: var(--fg);
  }
  .tooltip-sub {
    color: var(--fg-muted);
    font-size: 10.5px;
    margin-bottom: 4px;
  }
  .tooltip-cols {
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
    margin-top: 5px;
    max-height: 140px;
    overflow: hidden;
  }
  .tooltip-chip {
    font-family: var(--font-mono);
    font-size: 10px;
    padding: 1px 5px;
    border-radius: 4px;
    background: rgba(255, 255, 255, 0.06);
    color: var(--fg-secondary);
  }

  /* Context menu */
  .ctx-menu {
    position: absolute;
    z-index: 40;
    min-width: 176px;
    padding: 4px;
    border-radius: 9px;
    background: #1c2127;
    border: 1px solid var(--line);
    box-shadow: var(--shadow-popover);
    display: none;
  }
  .ctx-menu.visible { display: block; }
  .ctx-header {
    padding: 5px 9px 4px;
    font-family: var(--font-mono);
    font-size: 10.5px;
    font-weight: 600;
    color: var(--fg-muted);
    border-bottom: 1px solid rgba(255, 255, 255, 0.06);
    margin-bottom: 3px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .ctx-item {
    display: flex;
    align-items: center;
    justify-content: space-between;
    width: 100%;
    padding: 6px 9px;
    border: none;
    border-radius: 6px;
    background: transparent;
    color: var(--fg);
    font-family: var(--font-sans);
    font-size: 11.5px;
    text-align: left;
    cursor: pointer;
  }
  .ctx-item:hover {
    background: rgba(96, 158, 250, 0.18);
    color: #ffffff;
  }
  .ctx-sep {
    height: 1px;
    background: rgba(255, 255, 255, 0.07);
    margin: 3px 6px;
  }
  .ctx-hint {
    font-size: 10px;
    color: var(--fg-disabled);
    font-family: var(--font-mono);
  }
</style>
</head>
<body>
<div id="stage">
  <canvas id="dagCanvas"></canvas>

  <div class="file-pill">
    <strong>${safeName}</strong>
    <span id="nodeCountBadge"></span>
  </div>

  <div class="empty-overlay" id="emptyOverlay">
    <div class="empty-card">
      <h3>No pipeline nodes found</h3>
      <p>Define <code>let</code> tables, views, actors, or values in ${safeName} to visualize the DAG.</p>
    </div>
  </div>

  <div class="hud-pill" id="hudPill">
    <div class="hud-search-wrap">
      <span class="hud-search-icon">⌕</span>
      <input id="searchInput" class="hud-search" type="text" placeholder="Filter nodes..." spellcheck="false" />
    </div>
    <div class="hud-div"></div>
    <button class="hud-btn" id="fitBtn" title="Fit graph to view (0)">Fit</button>
    <button class="hud-btn icon-only" id="zoomOutBtn" title="Zoom out (-)">−</button>
    <button class="hud-btn hud-zoom" id="zoomResetBtn" title="Reset zoom to 100%">100%</button>
    <button class="hud-btn icon-only" id="zoomInBtn" title="Zoom in (+)">+</button>
    <div class="hud-div"></div>
    <button class="hud-btn" id="autoLayoutBtn" title="Recompute layered layout">Auto-Layout</button>
    <button class="hud-btn" id="refreshBtn" title="Refresh fg plan status">Refresh Plan</button>
    <div class="hud-div" id="countsDiv"></div>
    <div class="hud-counts" id="hudCounts"></div>
  </div>

  <div class="minimap-wrap" id="minimapWrap" title="Click or drag to pan">
    <canvas id="minimapCanvas"></canvas>
  </div>

  <div class="tooltip" id="tooltip"></div>

  <div class="ctx-menu" id="ctxMenu">
    <div class="ctx-header" id="ctxHeader"></div>
    <button class="ctx-item" data-act="inspect"><span>Inspect Table</span><span class="ctx-hint">dbl-click</span></button>
    <button class="ctx-item" data-act="run"><span>Run Target</span><span class="ctx-hint">▶</span></button>
    <button class="ctx-item" data-act="jump"><span>Jump to Definition</span><span class="ctx-hint">click</span></button>
    <div class="ctx-sep"></div>
    <button class="ctx-item" data-act="toggleCollapse"><span id="ctxCollapseLabel">Collapse</span></button>
    <button class="ctx-item" data-act="resetLayout"><span>Reset Layout</span></button>
  </div>
</div>

<script>
(function () {
  "use strict";

  const vscode = acquireVsCodeApi();
  let rawGraph = ${initJson};

  // -------------------------------------------------------------------------
  // Theme & ComfyUI / metrics-viewer Palette
  // -------------------------------------------------------------------------
  const PALETTE = {
    canvas: "#141518",
    gridDot: "rgba(185, 190, 196, 0.14)",
    gridMajor: "rgba(185, 190, 196, 0.055)",
    nodeBg: "#1e2026",
    nodeBgCollapsed: "#1e2026",
    nodeBorder: "#2f353c",
    nodeBorderHover: "#5b6470",
    nodeBorderSelected: "#609efa",
    opBarBg: "#17191f",
    opBarBorder: "rgba(255, 255, 255, 0.05)",
    fg: "#e5e8ec",
    fgSecondary: "#b9bec4",
    fgMuted: "#999fa7",
    fgDisabled: "#646971",
    socketHole: "#141518",
    backEdge: "#f59e0b",
  };

  const KIND_HEADERS = {
    editable: { bg: "#1f5f4a", accent: "#34d399", label: "root" },
    table: { bg: "#1e4b7a", accent: "#60a5fa", label: "table" },
    op: { bg: "#3b2f7a", accent: "#818cf8", label: "ƒ op" },
    view: { bg: "#7a4f12", accent: "#f59e0b", label: "view" },
    value: { bg: "#4e337a", accent: "#a78bfa", label: "value" },
    actor: { bg: "#7a284b", accent: "#fb7185", label: "actor" },
  };

  const STATUS_COLORS = {
    cached: "#3fb950",
    stale: "#d29922",
    new: "#58a6ff",
    error: "#f85149",
    unknown: "#646971",
  };

  const TYPE_COLORS = {
    str: "#4ade80",
    num: "#38bdf8",
    blob: "#fb923c",
    tensor: "#c084fc",
    json: "#facc15",
    table: "#60a5fa",
    default: "#94a3b8",
  };

  const FONT_SANS = getComputedStyle(document.documentElement).getPropertyValue("--font-sans").trim() || "sans-serif";
  const FONT_MONO = getComputedStyle(document.documentElement).getPropertyValue("--font-mono").trim() || "monospace";

  // Geometry constants
  const HEADER_H = 30;
  const OP_BAR_H = 24;
  const SOCKET_ROW_H = 20;
  const PAD_TOP = 8;
  const PAD_BOT = 10;
  const MORE_FOOTER_H = 22;
  const NODE_RADIUS = 8;
  const SOCKET_R = 4.6;
  const MAX_VISIBLE_COLS = 64;
  const DEFAULT_NODE_W = 248;

  // -------------------------------------------------------------------------
  // State
  // -------------------------------------------------------------------------
  const canvas = document.getElementById("dagCanvas");
  const ctx = canvas.getContext("2d");
  const minimapCanvas = document.getElementById("minimapCanvas");
  const mctx = minimapCanvas.getContext("2d");
  const minimapWrap = document.getElementById("minimapWrap");
  const emptyOverlay = document.getElementById("emptyOverlay");
  const searchInput = document.getElementById("searchInput");
  const zoomResetBtn = document.getElementById("zoomResetBtn");
  const hudCounts = document.getElementById("hudCounts");
  const countsDiv = document.getElementById("countsDiv");
  const nodeCountBadge = document.getElementById("nodeCountBadge");
  const tooltipEl = document.getElementById("tooltip");
  const ctxMenuEl = document.getElementById("ctxMenu");
  const ctxHeaderEl = document.getElementById("ctxHeader");
  const ctxCollapseLabel = document.getElementById("ctxCollapseLabel");

  let viewW = window.innerWidth;
  let viewH = window.innerHeight;
  let dpr = Math.max(1, window.devicePixelRatio || 1);

  // Camera transform: screen = world * scale + (tx, ty)
  let tx = 40;
  let ty = 40;
  let scale = 1;

  // Persistent UI state across plan refreshes
  const collapsedNodes = new Set();
  const expandedColsNodes = new Set();
  const userPositions = new Map(); // id -> { x, y }

  // Live graph structures
  let nodes = [];
  let edges = [];
  let groups = [];
  let nodeMap = new Map();
  let incomingByNode = new Map();
  let outgoingByNode = new Map();

  // Interaction state
  let hoveredNodeId = null;
  let hoveredChevronId = null;
  let hoveredMoreId = null;
  let selectedNodeId = null;
  let searchQuery = "";
  let searchMatches = new Set();
  let contextTargetId = null;

  let pointerMode = "none"; // "none" | "pan" | "dragNode" | "minimap"
  let dragNodeId = null;
  let dragStartScreenX = 0;
  let dragStartScreenY = 0;
  let dragStartWorldX = 0;
  let dragStartWorldY = 0;
  let dragMoved = false;
  let panStartTx = 0;
  let panStartTy = 0;
  let lastClickTime = 0;
  let lastClickNodeId = null;

  // Minimap cached transform
  let mmTransform = { minX: 0, minY: 0, s: 1, ox: 0, oy: 0 };

  // Dirty-flag rAF scheduler (zero idle CPU)
  let dirty = false;
  let rafId = 0;
  function scheduleRender() {
    if (dirty) return;
    dirty = true;
    rafId = requestAnimationFrame(() => {
      dirty = false;
      rafId = 0;
      renderFrame();
    });
  }

  // -------------------------------------------------------------------------
  // Classification & Geometry Helpers
  // -------------------------------------------------------------------------
  function classifyNodeHeader(n) {
    if (n.kind === "op") return KIND_HEADERS.op;
    if (n.isEditableRoot) return KIND_HEADERS.editable;
    if (n.kind === "actor") return KIND_HEADERS.actor;
    if (n.kind === "view") return KIND_HEADERS.view;
    if (n.kind === "table" || n.kind === "loop") return KIND_HEADERS.table;
    return KIND_HEADERS.value;
  }

  function socketColorForType(typeStr) {
    if (!typeStr) return TYPE_COLORS.default;
    const t = String(typeStr).toLowerCase();
    if (/str|text|utf8|char/.test(t)) return TYPE_COLORS.str;
    if (/int|float|double|decimal|num|bool|f16|f32|f64|i32|i64|u32|u64/.test(t)) return TYPE_COLORS.num;
    if (/blob|bytes|binary|audio|image|img|video|file|path|wav|png|jpg/.test(t)) return TYPE_COLORS.blob;
    if (/tensor|vec|embed|array|list|ndarray/.test(t)) return TYPE_COLORS.tensor;
    if (/json|struct|map|dict|object/.test(t)) return TYPE_COLORS.json;
    if (/table|stream|rows|view|dataset/.test(t)) return TYPE_COLORS.table;
    return TYPE_COLORS.default;
  }

  function primaryOutputMeta(n) {
    if (n.isStreamSplit) return { label: "stream", color: TYPE_COLORS.table, typeStr: "stream" };
    if (n.kind === "actor") return { label: "actor", color: KIND_HEADERS.actor.accent, typeStr: "actor" };
    if (n.kind === "view") return { label: "view", color: KIND_HEADERS.view.accent, typeStr: "view" };
    if (n.kind === "table" || n.kind === "loop" || n.isEditableRoot) {
      return { label: "table", color: TYPE_COLORS.table, typeStr: "table" };
    }
    return { label: "value", color: KIND_HEADERS.value.accent, typeStr: "value" };
  }

  function shortTypeLabel(typeStr) {
    if (!typeStr) return "";
    const s = String(typeStr).trim();
    if (s.length <= 12) return s;
    return s.slice(0, 11) + "…";
  }

  function computeNodeSocketsAndSize(n) {
    const isCollapsed = collapsedNodes.has(n.id);
    const inEdges = incomingByNode.get(n.id) || [];
    const cols = n.columns || [];
    const expandAll = expandedColsNodes.has(n.id);
    const hasMore = cols.length > MAX_VISIBLE_COLS;
    const visibleCols = expandAll ? cols : cols.slice(0, MAX_VISIBLE_COLS);

    const primaryOut = primaryOutputMeta(n);
    const inputs = inEdges.map((e, idx) => {
      const srcNode = nodeMap.get(e.from);
      const srcCol =
        e.fromPort && srcNode && srcNode.columns
          ? srcNode.columns.find((c) => c.name === e.fromPort)
          : null;
      const srcMeta = srcNode ? primaryOutputMeta(srcNode) : { color: TYPE_COLORS.table, typeStr: "table" };
      const portColor = srcCol ? socketColorForType(srcCol.typeStr) : srcMeta.color;
      const label = e.fromPort
        ? e.fromPort
        : e.depKind === "stream"
        ? "stream(" + e.from + ")"
        : e.from;
      return {
        edge: e,
        from: e.from,
        label,
        color: e.isBackEdge ? PALETTE.backEdge : portColor,
        isBackEdge: Boolean(e.isBackEdge),
        idx,
        x: 0,
        y: 0,
      };
    });

    const outputs = [];
    if (!(n.kind === "op" && visibleCols.length > 0)) {
      outputs.push({
        key: "__primary__",
        label: primaryOut.label,
        typeStr: "",
        color: primaryOut.color,
        isPrimary: true,
        x: 0,
        y: 0,
      });
    }
    for (const c of visibleCols) {
      outputs.push({
        key: c.name,
        label: c.name,
        typeStr: shortTypeLabel(c.typeStr),
        color: socketColorForType(c.typeStr),
        isPrimary: false,
        x: 0,
        y: 0,
      });
    }

    n.w = n.w || DEFAULT_NODE_W;
    n._inputs = inputs;
    n._outputs = outputs;
    n._hasMore = hasMore;
    n._hiddenColCount = hasMore && !expandAll ? cols.length - MAX_VISIBLE_COLS : 0;
    n._expandedCols = expandAll;

    if (isCollapsed) {
      n.h = HEADER_H;
      const midY = n.y + HEADER_H / 2;
      for (const inp of inputs) {
        inp.x = n.x;
        inp.y = midY;
      }
      for (const out of outputs) {
        out.x = n.x + n.w;
        out.y = midY;
      }
      n._moreRect = null;
    } else {
      const hasOps = n.ops && n.ops.length > 0;
      const opH = hasOps ? OP_BAR_H : 0;
      const rows = Math.max(1, inputs.length, outputs.length);
      const moreH = hasMore ? MORE_FOOTER_H : 0;
      n.h = HEADER_H + opH + PAD_TOP + rows * SOCKET_ROW_H + moreH + PAD_BOT;

      const bodyStartY = n.y + HEADER_H + opH + PAD_TOP;
      for (let i = 0; i < inputs.length; i++) {
        inputs[i].x = n.x;
        inputs[i].y = bodyStartY + i * SOCKET_ROW_H + SOCKET_ROW_H / 2;
      }
      for (let i = 0; i < outputs.length; i++) {
        outputs[i].x = n.x + n.w;
        outputs[i].y = bodyStartY + i * SOCKET_ROW_H + SOCKET_ROW_H / 2;
      }
      if (hasMore) {
        n._moreRect = {
          x: n.x + 8,
          y: bodyStartY + rows * SOCKET_ROW_H + 2,
          w: n.w - 16,
          h: MORE_FOOTER_H - 2,
        };
      } else {
        n._moreRect = null;
      }
    }

    n._chevronRect = { x: n.x + 6, y: n.y + 5, w: 20, h: 20 };
  }

  function updateAllNodeGeometry() {
    for (const n of nodes) {
      computeNodeSocketsAndSize(n);
    }
    recomputeGroupBounds();
  }

  function recomputeGroupBounds() {
    for (const g of groups) {
      let minX = Infinity;
      let minY = Infinity;
      let maxX = -Infinity;
      let maxY = -Infinity;
      let count = 0;
      for (const id of g.memberIds || []) {
        const m = nodeMap.get(id);
        if (!m) continue;
        minX = Math.min(minX, m.x);
        minY = Math.min(minY, m.y);
        maxX = Math.max(maxX, m.x + m.w);
        maxY = Math.max(maxY, m.y + m.h);
        count++;
      }
      if (count > 0) {
        g.x = minX - 20;
        g.y = minY - 36;
        g.w = maxX - minX + 40;
        g.h = maxY - minY + 54;
        g.visible = true;
      } else {
        g.visible = false;
      }
    }
  }

  // -------------------------------------------------------------------------
  // Client-side Auto-Layout (Sugiyama layered, respects live node heights)
  // -------------------------------------------------------------------------
  function runAutoLayout() {
    userPositions.clear();
    if (!nodes.length) return;

    updateAllNodeGeometry();

    const maxRank = nodes.reduce((acc, n) => Math.max(acc, n.rank || 0), 0);
    const layers = Array.from({ length: maxRank + 1 }, () => []);
    for (const n of nodes) {
      layers[n.rank || 0].push(n);
    }

    // Barycenter ordering
    for (let pass = 0; pass < 4; pass++) {
      const forward = pass % 2 === 0;
      const start = forward ? 1 : maxRank - 1;
      const end = forward ? maxRank + 1 : -1;
      const step = forward ? 1 : -1;
      for (let r = start; r !== end; r += step) {
        const prev = layers[r - step];
        if (!prev || !prev.length) continue;
        const posIdx = new Map(prev.map((n, i) => [n.id, i]));
        const scores = new Map();
        layers[r].forEach((n, idx) => {
          const rel = forward ? incomingByNode.get(n.id) : outgoingByNode.get(n.id);
          let sum = 0;
          let cnt = 0;
          for (const e of rel || []) {
            if (e.isBackEdge) continue;
            const other = forward ? e.from : e.to;
            if (posIdx.has(other)) {
              sum += posIdx.get(other);
              cnt++;
            }
          }
          scores.set(n.id, cnt > 0 ? sum / cnt : idx);
        });
        layers[r].sort((a, b) => (scores.get(a.id) || 0) - (scores.get(b.id) || 0));
      }
    }

    const COL_GAP = 104;
    const ROW_GAP = 32;
    const MARGIN_X = 64;
    const MARGIN_Y = 64;

    const colHeights = layers.map((layer) =>
      layer.reduce((acc, n, i) => acc + n.h + (i > 0 ? ROW_GAP : 0), 0)
    );
    const maxColH = colHeights.reduce((a, b) => Math.max(a, b), 0);

    layers.forEach((layer, r) => {
      const x = MARGIN_X + r * (DEFAULT_NODE_W + COL_GAP);
      let y = MARGIN_Y + Math.max(0, (maxColH - colHeights[r]) / 2);
      for (const n of layer) {
        n.x = x;
        n.y = y;
        y += n.h + ROW_GAP;
      }
    });

    updateAllNodeGeometry();
    scheduleRender();
  }

  // -------------------------------------------------------------------------
  // Graph Loading
  // -------------------------------------------------------------------------
  function loadGraph(data, preservePositions) {
    rawGraph = data || { nodes: [], edges: [], groups: [] };
    nodes = (rawGraph.nodes || []).map((n) => {
      const copy = Object.assign({}, n);
      if (preservePositions && userPositions.has(copy.id)) {
        const pos = userPositions.get(copy.id);
        copy.x = pos.x;
        copy.y = pos.y;
      }
      return copy;
    });
    edges = (rawGraph.edges || []).map((e) => Object.assign({}, e));
    groups = (rawGraph.groups || []).map((g) => Object.assign({}, g));

    nodeMap = new Map(nodes.map((n) => [n.id, n]));
    incomingByNode = new Map(nodes.map((n) => [n.id, []]));
    outgoingByNode = new Map(nodes.map((n) => [n.id, []]));

    for (const e of edges) {
      if (!nodeMap.has(e.from) || !nodeMap.has(e.to)) continue;
      outgoingByNode.get(e.from).push(e);
      incomingByNode.get(e.to).push(e);
    }

    updateAllNodeGeometry();
    updateHudCounts();
    applySearchFilter();
    emptyOverlay.classList.toggle("visible", nodes.length === 0);
    nodeCountBadge.textContent = nodes.length ? nodes.length + " nodes · " + edges.length + " wires" : "";
    scheduleRender();
  }

  function updateHudCounts() {
    const c = { cached: 0, stale: 0, new: 0, error: 0 };
    for (const n of nodes) {
      if (n.status === "cached") c.cached++;
      else if (n.status === "stale") c.stale++;
      else if (n.status === "new") c.new++;
      else if (n.status === "error") c.error++;
    }
    const items = [];
    if (c.error > 0) {
      items.push('<span class="hud-count-item"><span class="status-dot" style="background:#f85149"></span>' + c.error + " err</span>");
    }
    if (c.stale > 0) {
      items.push('<span class="hud-count-item"><span class="status-dot" style="background:#d29922"></span>' + c.stale + " stale</span>");
    }
    items.push('<span class="hud-count-item"><span class="status-dot" style="background:#3fb950"></span>' + c.cached + " cached</span>");
    items.push('<span class="hud-count-item"><span class="status-dot" style="background:#58a6ff"></span>' + c.new + " new</span>");

    if (nodes.length === 0) {
      hudCounts.innerHTML = "";
      countsDiv.style.display = "none";
    } else {
      countsDiv.style.display = "";
      hudCounts.innerHTML = items.join("");
    }
  }

  function applySearchFilter() {
    const q = searchQuery.trim().toLowerCase();
    searchMatches.clear();
    if (!q) {
      scheduleRender();
      return;
    }
    for (const n of nodes) {
      const hay = [
        n.name,
        n.kind,
        ...(n.ops || []),
        ...(n.columns || []).map((c) => c.name),
      ]
        .join(" ")
        .toLowerCase();
      if (hay.includes(q)) searchMatches.add(n.id);
    }
    scheduleRender();
  }

  // -------------------------------------------------------------------------
  // Camera / Coordinate Transforms
  // -------------------------------------------------------------------------
  function screenToWorld(sx, sy) {
    return { x: (sx - tx) / scale, y: (sy - ty) / scale };
  }

  function getGraphBounds() {
    if (!nodes.length) return { minX: 0, minY: 0, maxX: 600, maxY: 400 };
    let minX = Infinity;
    let minY = Infinity;
    let maxX = -Infinity;
    let maxY = -Infinity;
    for (const n of nodes) {
      minX = Math.min(minX, n.x);
      minY = Math.min(minY, n.y);
      maxX = Math.max(maxX, n.x + n.w);
      maxY = Math.max(maxY, n.y + n.h);
    }
    for (const g of groups) {
      if (!g.visible) continue;
      minX = Math.min(minX, g.x);
      minY = Math.min(minY, g.y);
      maxX = Math.max(maxX, g.x + g.w);
      maxY = Math.max(maxY, g.y + g.h);
    }
    return { minX, minY, maxX, maxY };
  }

  function fitToView() {
    if (!nodes.length) {
      tx = 40;
      ty = 40;
      scale = 1;
      updateZoomLabel();
      scheduleRender();
      return;
    }
    const b = getGraphBounds();
    const bw = Math.max(1, b.maxX - b.minX);
    const bh = Math.max(1, b.maxY - b.minY);
    const padX = 72;
    const padTop = 56;
    const padBot = 92; // leave room for floating bottom HUD
    const availW = Math.max(120, viewW - padX * 2);
    const availH = Math.max(120, viewH - padTop - padBot);
    scale = Math.min(1.15, Math.max(0.2, Math.min(availW / bw, availH / bh)));
    tx = (viewW - bw * scale) / 2 - b.minX * scale;
    ty = padTop + (availH - bh * scale) / 2 - b.minY * scale;
    updateZoomLabel();
    scheduleRender();
  }

  function centerOnNode(n) {
    if (!n) return;
    scale = Math.max(scale, 0.85);
    tx = viewW / 2 - (n.x + n.w / 2) * scale;
    ty = viewH / 2 - (n.y + n.h / 2) * scale;
    updateZoomLabel();
    scheduleRender();
  }

  function zoomAt(factor, cx, cy) {
    const newScale = Math.min(2.5, Math.max(0.15, scale * factor));
    const ratio = newScale / scale;
    tx = cx - (cx - tx) * ratio;
    ty = cy - (cy - ty) * ratio;
    scale = newScale;
    updateZoomLabel();
    scheduleRender();
  }

  function updateZoomLabel() {
    zoomResetBtn.textContent = Math.round(scale * 100) + "%";
  }

  // -------------------------------------------------------------------------
  // Canvas Drawing Primitives
  // -------------------------------------------------------------------------
  function roundRectPath(c, x, y, w, h, rTop, rBot) {
    const rt = Math.min(rTop, w / 2, h / 2);
    const rb = Math.min(rBot != null ? rBot : rTop, w / 2, h / 2);
    c.beginPath();
    c.moveTo(x + rt, y);
    c.lineTo(x + w - rt, y);
    c.quadraticCurveTo(x + w, y, x + w, y + rt);
    c.lineTo(x + w, y + h - rb);
    c.quadraticCurveTo(x + w, y + h, x + w - rb, y + h);
    c.lineTo(x + rb, y + h);
    c.quadraticCurveTo(x, y + h, x, y + h - rb);
    c.lineTo(x, y + rt);
    c.quadraticCurveTo(x, y, x + rt, y);
    c.closePath();
  }

  function truncateText(c, text, maxW) {
    if (!text) return "";
    if (c.measureText(text).width <= maxW) return text;
    const ell = "…";
    const ellW = c.measureText(ell).width;
    let lo = 0;
    let hi = text.length;
    while (lo < hi) {
      const mid = (lo + hi + 1) >> 1;
      if (c.measureText(text.slice(0, mid)).width + ellW <= maxW) lo = mid;
      else hi = mid - 1;
    }
    return text.slice(0, lo) + ell;
  }

  // -------------------------------------------------------------------------
  // Multi-Scale ComfyUI Grid Renderer
  // -------------------------------------------------------------------------
  function drawGrid() {
    ctx.fillStyle = PALETTE.canvas;
    ctx.fillRect(0, 0, viewW, viewH);

    const minorStep = 20 * scale;
    const majorStep = 100 * scale;

    // Major gridlines (fade gently when very zoomed out)
    if (majorStep >= 16) {
      const majorAlpha = Math.min(1, (majorStep - 16) / 36) * 0.055;
      ctx.strokeStyle = "rgba(185, 190, 196, " + majorAlpha.toFixed(4) + ")";
      ctx.lineWidth = 1;
      const startX = ((tx % majorStep) + majorStep) % majorStep;
      const startY = ((ty % majorStep) + majorStep) % majorStep;
      ctx.beginPath();
      for (let x = startX; x < viewW; x += majorStep) {
        const px = Math.round(x) + 0.5;
        ctx.moveTo(px, 0);
        ctx.lineTo(px, viewH);
      }
      for (let y = startY; y < viewH; y += majorStep) {
        const py = Math.round(y) + 0.5;
        ctx.moveTo(0, py);
        ctx.lineTo(viewW, py);
      }
      ctx.stroke();
    }

    // Minor dots (ComfyUI signature dot grid, fades smoothly below 0.45x)
    if (minorStep >= 8) {
      const dotAlpha = Math.min(1, (minorStep - 8) / 14) * 0.16;
      ctx.fillStyle = "rgba(185, 190, 196, " + dotAlpha.toFixed(4) + ")";
      const startX = ((tx % minorStep) + minorStep) % minorStep;
      const startY = ((ty % minorStep) + minorStep) % minorStep;
      const dotSize = scale >= 1.2 ? 1.5 : 1.2;
      for (let x = startX; x < viewW; x += minorStep) {
        for (let y = startY; y < viewH; y += minorStep) {
          ctx.fillRect(Math.round(x), Math.round(y), dotSize, dotSize);
        }
      }
    }
  }

  // -------------------------------------------------------------------------
  // Group Frames (loop / fn)
  // -------------------------------------------------------------------------
  function drawGroups() {
    for (const g of groups) {
      if (!g.visible) continue;
      const isLoop = g.kind === "loop";
      const fill = isLoop ? "rgba(245, 158, 11, 0.055)" : "rgba(96, 158, 250, 0.05)";
      const headerFill = isLoop ? "rgba(245, 158, 11, 0.13)" : "rgba(96, 158, 250, 0.11)";
      const stroke = isLoop ? "rgba(245, 158, 11, 0.42)" : "rgba(96, 158, 250, 0.34)";
      const textCol = isLoop ? "#fbbf24" : "#93c5fd";

      ctx.save();
      roundRectPath(ctx, g.x, g.y, g.w, g.h, 10, 10);
      ctx.fillStyle = fill;
      ctx.fill();
      ctx.strokeStyle = stroke;
      ctx.lineWidth = 1.2;
      ctx.setLineDash([6, 4]);
      ctx.stroke();
      ctx.setLineDash([]);

      // Group header strip
      roundRectPath(ctx, g.x, g.y, g.w, 24, 10, 0);
      ctx.fillStyle = headerFill;
      ctx.fill();

      ctx.font = "600 11px " + FONT_MONO;
      ctx.fillStyle = textCol;
      ctx.textBaseline = "middle";
      ctx.textAlign = "left";
      ctx.fillText(g.label || g.id, g.x + 12, g.y + 12);
      ctx.restore();
    }
  }

  // -------------------------------------------------------------------------
  // Bezier Noodles (ComfyUI Wires)
  // -------------------------------------------------------------------------
  function getConnectedSet(focusId) {
    if (!focusId) return null;
    const set = new Set([focusId]);
    for (const e of edges) {
      if (e.from === focusId) set.add(e.to);
      if (e.to === focusId) set.add(e.from);
    }
    return set;
  }

  function findEdgeEndpoints(e) {
    const src = nodeMap.get(e.from);
    const dst = nodeMap.get(e.to);
    if (!src || !dst) return null;

    const srcOut =
      (e.fromPort && src._outputs && src._outputs.find((o) => o.key === e.fromPort)) ||
      (src._outputs && src._outputs[0]);
    const sx = srcOut ? srcOut.x : src.x + src.w;
    const sy = srcOut ? srcOut.y : src.y + HEADER_H / 2;

    let dstIn = null;
    if (dst._inputs) {
      for (const inp of dst._inputs) {
        if (inp.edge === e || inp.from === e.from) {
          dstIn = inp;
          break;
        }
      }
    }
    const txp = dstIn ? dstIn.x : dst.x;
    const typ = dstIn ? dstIn.y : dst.y + HEADER_H / 2;

    return {
      sx,
      sy,
      tx: txp,
      ty: typ,
      color: e.isBackEdge ? PALETTE.backEdge : srcOut ? srcOut.color : TYPE_COLORS.table,
    };
  }

  function traceNoodlePath(sx, sy, txp, typ, isBackEdge) {
    ctx.beginPath();
    ctx.moveTo(sx, sy);
    if (isBackEdge || txp < sx - 12) {
      // Feedback / back-edge graceful loop curve
      const span = Math.max(90, Math.abs(sx - txp) * 0.45);
      const archY = Math.min(sy, typ) - Math.max(58, Math.min(130, Math.abs(sx - txp) * 0.22));
      ctx.bezierCurveTo(sx + span, archY, txp - span, archY, txp, typ);
    } else {
      const dx = Math.max(48, Math.min(220, Math.abs(txp - sx) * 0.48));
      ctx.bezierCurveTo(sx + dx, sy, txp - dx, typ, txp, typ);
    }
  }

  function drawEdges(focusId) {
    const hasSearch = searchQuery.trim().length > 0;

    // Pass 1: dim / normal edges; Pass 2: highlighted edges on top
    const normalEdges = [];
    const activeEdges = [];

    for (const e of edges) {
      const isHighlighted = focusId && (e.from === focusId || e.to === focusId);
      if (isHighlighted) activeEdges.push(e);
      else normalEdges.push(e);
    }

    for (const e of normalEdges) {
      const pt = findEdgeEndpoints(e);
      if (!pt) continue;
      let alpha = 0.62;
      if (focusId) alpha = 0.14;
      else if (hasSearch) {
        alpha = searchMatches.has(e.from) && searchMatches.has(e.to) ? 0.72 : 0.12;
      }

      ctx.save();
      ctx.globalAlpha = alpha;
      ctx.strokeStyle = pt.color;
      ctx.lineWidth = e.isBackEdge ? 2 : 2.1;
      ctx.lineCap = "round";
      if (e.isBackEdge) ctx.setLineDash([6, 4]);
      traceNoodlePath(pt.sx, pt.sy, pt.tx, pt.ty, e.isBackEdge);
      ctx.stroke();
      ctx.restore();
    }

    for (const e of activeEdges) {
      const pt = findEdgeEndpoints(e);
      if (!pt) continue;

      ctx.save();
      ctx.lineCap = "round";
      if (e.isBackEdge) ctx.setLineDash([6, 4]);

      // Soft outer glow
      ctx.shadowColor = pt.color;
      ctx.shadowBlur = 10;
      ctx.strokeStyle = pt.color;
      ctx.lineWidth = 3;
      traceNoodlePath(pt.sx, pt.sy, pt.tx, pt.ty, e.isBackEdge);
      ctx.stroke();

      // Bright inner core
      ctx.shadowBlur = 0;
      ctx.strokeStyle = "#ffffff";
      ctx.globalAlpha = 0.45;
      ctx.lineWidth = 1;
      traceNoodlePath(pt.sx, pt.sy, pt.tx, pt.ty, e.isBackEdge);
      ctx.stroke();
      ctx.restore();
    }
  }

  // -------------------------------------------------------------------------
  // ComfyUI Node Renderer
  // -------------------------------------------------------------------------
  function drawNode(n, connectedSet) {
    const hdr = classifyNodeHeader(n);
    const isCollapsed = collapsedNodes.has(n.id);
    const isHovered = hoveredNodeId === n.id;
    const isSelected = selectedNodeId === n.id;
    const isEphemeralView = n.kind === "view" && n.tier === "=";
    const hasSearch = searchQuery.trim().length > 0;
    const isSearchHit = hasSearch && searchMatches.has(n.id);

    let alpha = 1;
    if (connectedSet && !connectedSet.has(n.id)) alpha = 0.26;
    else if (hasSearch && !isSearchHit) alpha = 0.24;

    ctx.save();
    ctx.globalAlpha = alpha;

    // 1. Node shadow & body fill
    ctx.save();
    ctx.shadowColor = "rgba(0, 0, 0, 0.42)";
    ctx.shadowBlur = isHovered || isSelected ? 18 : 10;
    ctx.shadowOffsetY = isHovered ? 5 : 3;
    roundRectPath(ctx, n.x, n.y, n.w, n.h, NODE_RADIUS, NODE_RADIUS);
    ctx.fillStyle = PALETTE.nodeBg;
    ctx.fill();
    ctx.restore();

    // 2. Header bar
    roundRectPath(
      ctx,
      n.x,
      n.y,
      n.w,
      HEADER_H,
      NODE_RADIUS,
      isCollapsed ? NODE_RADIUS : 0
    );
    ctx.fillStyle = hdr.bg;
    ctx.fill();

    // Subtle top highlight inside header
    ctx.save();
    ctx.beginPath();
    ctx.moveTo(n.x + NODE_RADIUS, n.y + 0.5);
    ctx.lineTo(n.x + n.w - NODE_RADIUS, n.y + 0.5);
    ctx.strokeStyle = "rgba(255, 255, 255, 0.14)";
    ctx.lineWidth = 1;
    ctx.stroke();
    ctx.restore();

    // 3. Outer border (dashed for ephemeral SQL view =)
    roundRectPath(ctx, n.x, n.y, n.w, n.h, NODE_RADIUS, NODE_RADIUS);
    if (isSelected) {
      ctx.strokeStyle = PALETTE.nodeBorderSelected;
      ctx.lineWidth = 1.8;
    } else if (isSearchHit) {
      ctx.strokeStyle = "#facc15";
      ctx.lineWidth = 1.8;
    } else if (isHovered) {
      ctx.strokeStyle = hdr.accent;
      ctx.lineWidth = 1.4;
    } else {
      ctx.strokeStyle = isEphemeralView ? "rgba(245, 158, 11, 0.55)" : PALETTE.nodeBorder;
      ctx.lineWidth = 1;
    }
    if (isEphemeralView && !isSelected) ctx.setLineDash([5, 3]);
    ctx.stroke();
    ctx.setLineDash([]);

    // 4. Header content: chevron + status dot + title + tier sigil
    const midHdrY = n.y + HEADER_H / 2;

    // Collapse chevron
    ctx.fillStyle = hoveredChevronId === n.id ? "#ffffff" : "rgba(229, 232, 236, 0.78)";
    ctx.font = "600 11px " + FONT_SANS;
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText(isCollapsed ? "▸" : "▾", n.x + 15, midHdrY + 0.5);

    // Sync status dot with crisp dark ring
    const statusCol = STATUS_COLORS[n.status] || STATUS_COLORS.unknown;
    ctx.beginPath();
    ctx.arc(n.x + 30, midHdrY, 4.2, 0, Math.PI * 2);
    ctx.fillStyle = statusCol;
    ctx.fill();
    ctx.strokeStyle = "rgba(14, 16, 20, 0.65)";
    ctx.lineWidth = 1.2;
    ctx.stroke();

    // Storage tier sigil on right
    const tierText = n.tier || "";
    let tierW = 0;
    if (tierText) {
      ctx.font = "600 10.5px " + FONT_MONO;
      tierW = ctx.measureText(tierText).width + 10;
      ctx.fillStyle = "rgba(255, 255, 255, 0.58)";
      ctx.textAlign = "right";
      ctx.textBaseline = "middle";
      ctx.fillText(tierText, n.x + n.w - 10, midHdrY + 0.5);
    }

    // Bold node name
    ctx.font = "700 12px " + FONT_MONO;
    ctx.fillStyle = "#f4f6f9";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    const titleMaxW = n.w - 42 - tierW - 8;
    ctx.fillText(truncateText(ctx, n.name, titleMaxW), n.x + 40, midHdrY + 0.5);

    // 5. Body content (when expanded)
    if (!isCollapsed) {
      let curY = n.y + HEADER_H;

      // Header/body separator
      ctx.beginPath();
      ctx.moveTo(n.x + 0.5, curY + 0.5);
      ctx.lineTo(n.x + n.w - 0.5, curY + 0.5);
      ctx.strokeStyle = "rgba(0, 0, 0, 0.35)";
      ctx.lineWidth = 1;
      ctx.stroke();

      // Inline op badge row (ƒ op_name)
      if (n.ops && n.ops.length > 0) {
        ctx.fillStyle = PALETTE.opBarBg;
        ctx.fillRect(n.x + 1, curY + 1, n.w - 2, OP_BAR_H - 1);

        ctx.beginPath();
        ctx.moveTo(n.x + 1, curY + OP_BAR_H + 0.5);
        ctx.lineTo(n.x + n.w - 1, curY + OP_BAR_H + 0.5);
        ctx.strokeStyle = PALETTE.opBarBorder;
        ctx.lineWidth = 1;
        ctx.stroke();

        const opLabel = n.ops.length === 1 ? n.ops[0] : n.ops.slice(0, 2).join(" · ") + (n.ops.length > 2 ? " +" + (n.ops.length - 2) : "");
        ctx.font = "italic 600 11px " + FONT_SANS;
        ctx.fillStyle = hdr.accent;
        ctx.textAlign = "left";
        ctx.textBaseline = "middle";
        ctx.fillText("ƒ", n.x + 10, curY + OP_BAR_H / 2 + 0.5);

        ctx.font = "500 11px " + FONT_MONO;
        ctx.fillStyle = PALETTE.fgSecondary;
        ctx.fillText(truncateText(ctx, opLabel, n.w - 30), n.x + 22, curY + OP_BAR_H / 2 + 0.5);

        curY += OP_BAR_H;
      }

      // Compute available label widths so left & right labels never collide
      const hasInputs = n._inputs.length > 0;
      const leftMaxW = hasInputs ? n.w * 0.44 - 12 : 0;
      const rightMaxW = hasInputs ? n.w * 0.52 - 12 : n.w - 26;

      // Left input socket labels
      ctx.font = "500 11px " + FONT_MONO;
      ctx.textAlign = "left";
      ctx.textBaseline = "middle";
      for (const inp of n._inputs) {
        ctx.fillStyle = PALETTE.fgSecondary;
        ctx.fillText(truncateText(ctx, inp.label, leftMaxW), n.x + 11, inp.y + 0.5);
      }

      // Right output socket labels (primary + columns)
      ctx.textAlign = "right";
      ctx.textBaseline = "middle";
      for (const out of n._outputs) {
        if (out.isPrimary) {
          ctx.font = "600 10.5px " + FONT_SANS;
          ctx.fillStyle = out.color;
          ctx.fillText(out.label, n.x + n.w - 11, out.y + 0.5);
        } else {
          let typeW = 0;
          if (out.typeStr) {
            ctx.font = "500 9.5px " + FONT_MONO;
            ctx.fillStyle = PALETTE.fgDisabled;
            ctx.fillText(out.typeStr, n.x + n.w - 11, out.y + 0.5);
            typeW = ctx.measureText(out.typeStr).width + 6;
          }
          ctx.font = "500 11px " + FONT_MONO;
          ctx.fillStyle = PALETTE.fg;
          const maxColW = Math.max(24, rightMaxW - typeW);
          ctx.fillText(truncateText(ctx, out.label, maxColW), n.x + n.w - 11 - typeW, out.y + 0.5);
        }
      }

      // Expandable "+N more columns" footer
      if (n._hasMore && n._moreRect) {
        const mr = n._moreRect;
        const isHoverMore = hoveredMoreId === n.id;
        roundRectPath(ctx, mr.x, mr.y, mr.w, mr.h, 5, 5);
        ctx.fillStyle = isHoverMore ? "rgba(96, 158, 250, 0.16)" : "rgba(255, 255, 255, 0.04)";
        ctx.fill();
        ctx.font = "500 10.5px " + FONT_SANS;
        ctx.fillStyle = isHoverMore ? "#93c5fd" : PALETTE.fgMuted;
        ctx.textAlign = "center";
        ctx.textBaseline = "middle";
        const footerTxt = n._expandedCols
          ? "▴ Show fewer columns"
          : "▾ +" + n._hiddenColCount + " more columns (" + n.columns.length + " total)";
        ctx.fillText(footerTxt, mr.x + mr.w / 2, mr.y + mr.h / 2 + 0.5);
      }
    }

    // 6. Draw ComfyUI sockets (● ports on exact left & right edges)
    const drawSocket = (sx, sy, color, filled) => {
      ctx.beginPath();
      ctx.arc(sx, sy, SOCKET_R + 1.4, 0, Math.PI * 2);
      ctx.fillStyle = PALETTE.canvas;
      ctx.fill();

      ctx.beginPath();
      ctx.arc(sx, sy, SOCKET_R, 0, Math.PI * 2);
      ctx.fillStyle = filled ? color : PALETTE.nodeBg;
      ctx.fill();
      ctx.strokeStyle = color;
      ctx.lineWidth = 1.6;
      ctx.stroke();
    };

    if (isCollapsed) {
      if (n._inputs.length > 0) {
        drawSocket(n.x, n.y + HEADER_H / 2, n._inputs[0].color, true);
      }
      if (n._outputs.length > 0) {
        drawSocket(n.x + n.w, n.y + HEADER_H / 2, n._outputs[0].color, true);
      }
    } else {
      for (const inp of n._inputs) {
        drawSocket(inp.x, inp.y, inp.color, true);
      }
      const hasOutWires = (outgoingByNode.get(n.id) || []).length > 0;
      for (const out of n._outputs) {
        drawSocket(out.x, out.y, out.color, out.isPrimary ? hasOutWires : true);
      }
    }

    ctx.restore();
  }

  // -------------------------------------------------------------------------
  // Minimap Renderer (HiDPI)
  // -------------------------------------------------------------------------
  function renderMinimap() {
    const mw = minimapWrap.clientWidth || 192;
    const mh = minimapWrap.clientHeight || 126;
    const targetW = Math.round(mw * dpr);
    const targetH = Math.round(mh * dpr);
    if (minimapCanvas.width !== targetW || minimapCanvas.height !== targetH) {
      minimapCanvas.width = targetW;
      minimapCanvas.height = targetH;
    }

    mctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    mctx.clearRect(0, 0, mw, mh);

    if (!nodes.length) return;

    const b = getGraphBounds();
    const pad = 40;
    const minX = b.minX - pad;
    const minY = b.minY - pad;
    const bw = Math.max(1, b.maxX - b.minX + pad * 2);
    const bh = Math.max(1, b.maxY - b.minY + pad * 2);

    const s = Math.min((mw - 12) / bw, (mh - 12) / bh);
    const ox = (mw - bw * s) / 2;
    const oy = (mh - bh * s) / 2;
    mmTransform = { minX, minY, s, ox, oy };

    // Edges
    mctx.strokeStyle = "rgba(148, 163, 184, 0.28)";
    mctx.lineWidth = 1;
    mctx.beginPath();
    for (const e of edges) {
      const src = nodeMap.get(e.from);
      const dst = nodeMap.get(e.to);
      if (!src || !dst) continue;
      const x1 = ox + (src.x + src.w - minX) * s;
      const y1 = oy + (src.y + src.h / 2 - minY) * s;
      const x2 = ox + (dst.x - minX) * s;
      const y2 = oy + (dst.y + dst.h / 2 - minY) * s;
      mctx.moveTo(x1, y1);
      mctx.lineTo(x2, y2);
    }
    mctx.stroke();

    // Nodes
    for (const n of nodes) {
      const hdr = classifyNodeHeader(n);
      const nx = ox + (n.x - minX) * s;
      const ny = oy + (n.y - minY) * s;
      const nw = Math.max(3, n.w * s);
      const nh = Math.max(2.5, n.h * s);
      mctx.fillStyle = n.id === selectedNodeId ? "#609efa" : hdr.accent;
      mctx.globalAlpha = n.id === selectedNodeId || n.id === hoveredNodeId ? 0.95 : 0.72;
      mctx.fillRect(nx, ny, nw, nh);
    }
    mctx.globalAlpha = 1;

    // Viewport rectangle
    const vx0 = -tx / scale;
    const vy0 = -ty / scale;
    const vw = viewW / scale;
    const vh = viewH / scale;
    const rx = ox + (vx0 - minX) * s;
    const ry = oy + (vy0 - minY) * s;
    const rw = vw * s;
    const rh = vh * s;

    mctx.fillStyle = "rgba(96, 158, 250, 0.14)";
    mctx.strokeStyle = "rgba(96, 158, 250, 0.85)";
    mctx.lineWidth = 1.2;
    mctx.fillRect(rx, ry, rw, rh);
    mctx.strokeRect(rx, ry, rw, rh);
  }

  // -------------------------------------------------------------------------
  // Main Frame Renderer
  // -------------------------------------------------------------------------
  function renderFrame() {
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    drawGrid();

    if (nodes.length > 0) {
      ctx.save();
      ctx.translate(tx, ty);
      ctx.scale(scale, scale);

      drawGroups();

      const focusId = hoveredNodeId || null;
      const connectedSet = getConnectedSet(focusId);

      drawEdges(focusId);

      // Draw nodes (draw hovered/selected node last so it sits cleanly on top)
      for (const n of nodes) {
        if (n.id === hoveredNodeId || n.id === selectedNodeId) continue;
        drawNode(n, connectedSet);
      }
      if (selectedNodeId && selectedNodeId !== hoveredNodeId && nodeMap.has(selectedNodeId)) {
        drawNode(nodeMap.get(selectedNodeId), connectedSet);
      }
      if (hoveredNodeId && nodeMap.has(hoveredNodeId)) {
        drawNode(nodeMap.get(hoveredNodeId), connectedSet);
      }

      ctx.restore();
    }

    renderMinimap();
  }

  // -------------------------------------------------------------------------
  // Hit Testing & Tooltips
  // -------------------------------------------------------------------------
  function hitTestNode(wx, wy) {
    // Test in reverse draw order (hovered/selected first)
    const check = (n) => wx >= n.x && wx <= n.x + n.w && wy >= n.y && wy <= n.y + n.h;
    if (hoveredNodeId && nodeMap.has(hoveredNodeId) && check(nodeMap.get(hoveredNodeId))) {
      return nodeMap.get(hoveredNodeId);
    }
    if (selectedNodeId && nodeMap.has(selectedNodeId) && check(nodeMap.get(selectedNodeId))) {
      return nodeMap.get(selectedNodeId);
    }
    for (let i = nodes.length - 1; i >= 0; i--) {
      if (check(nodes[i])) return nodes[i];
    }
    return null;
  }

  function inRect(wx, wy, r) {
    return r && wx >= r.x && wx <= r.x + r.w && wy >= r.y && wy <= r.y + r.h;
  }

  function updateTooltip(node, clientX, clientY) {
    if (!node || pointerMode !== "none" || ctxMenuEl.classList.contains("visible")) {
      tooltipEl.classList.remove("visible");
      return;
    }
    const showForMore = hoveredMoreId === node.id && node.columns && node.columns.length > MAX_VISIBLE_COLS;
    const hasReason = Boolean(node.statusReason);
    if (!showForMore && !hasReason && !collapsedNodes.has(node.id)) {
      tooltipEl.classList.remove("visible");
      return;
    }

    let html = '<div class="tooltip-title">' + esc(node.name) + ' <span style="opacity:0.55;font-weight:500">' + esc(node.tier || "") + "</span></div>";
    if (hasReason) {
      html += '<div class="tooltip-sub">' + esc(node.statusReason) + "</div>";
    }
    if (node.columns && node.columns.length > 0 && (showForMore || collapsedNodes.has(node.id))) {
      html += '<div class="tooltip-sub">' + node.columns.length + " columns:</div>";
      html += '<div class="tooltip-cols">';
      const limit = 28;
      for (let i = 0; i < Math.min(node.columns.length, limit); i++) {
        const c = node.columns[i];
        html += '<span class="tooltip-chip">' + esc(c.name) + (c.typeStr ? ":" + esc(c.typeStr) : "") + "</span>";
      }
      if (node.columns.length > limit) {
        html += '<span class="tooltip-chip">+' + (node.columns.length - limit) + " more</span>";
      }
      html += "</div>";
    }

    tooltipEl.innerHTML = html;
    tooltipEl.classList.add("visible");

    const pad = 14;
    const tw = tooltipEl.offsetWidth || 220;
    const th = tooltipEl.offsetHeight || 80;
    let left = clientX + pad;
    let top = clientY + pad;
    if (left + tw > viewW - 12) left = clientX - tw - pad;
    if (top + th > viewH - 12) top = clientY - th - pad;
    tooltipEl.style.left = Math.max(8, left) + "px";
    tooltipEl.style.top = Math.max(8, top) + "px";
  }

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;");
  }

  // -------------------------------------------------------------------------
  // Context Menu
  // -------------------------------------------------------------------------
  function hideContextMenu() {
    ctxMenuEl.classList.remove("visible");
    contextTargetId = null;
  }

  function showContextMenu(node, clientX, clientY) {
    contextTargetId = node.id;
    ctxHeaderEl.textContent = node.name + (node.tier ? "  " + node.tier : "");
    ctxCollapseLabel.textContent = collapsedNodes.has(node.id) ? "Expand Node" : "Collapse Node";
    ctxMenuEl.classList.add("visible");
    tooltipEl.classList.remove("visible");

    const mw = ctxMenuEl.offsetWidth || 180;
    const mh = ctxMenuEl.offsetHeight || 160;
    const left = Math.min(viewW - mw - 8, Math.max(8, clientX));
    const top = Math.min(viewH - mh - 8, Math.max(8, clientY));
    ctxMenuEl.style.left = left + "px";
    ctxMenuEl.style.top = top + "px";
  }

  ctxMenuEl.addEventListener("click", (ev) => {
    const btn = ev.target.closest(".ctx-item");
    if (!btn) return;
    const act = btn.getAttribute("data-act");
    const node = contextTargetId ? nodeMap.get(contextTargetId) : null;
    hideContextMenu();
    if (!node && act !== "resetLayout") return;

    if (act === "inspect") {
      vscode.postMessage({ type: "openExplorer", name: node.parentTable || node.name });
    } else if (act === "run") {
      vscode.postMessage({ type: "runTarget", name: node.id || node.name });
    } else if (act === "jump") {
      vscode.postMessage({ type: "jumpToNode", name: node.name, line: node.line, col: node.col });
    } else if (act === "toggleCollapse") {
      toggleNodeCollapse(node.id);
    } else if (act === "resetLayout") {
      runAutoLayout();
      fitToView();
    }
  });

  function toggleNodeCollapse(id) {
    if (collapsedNodes.has(id)) collapsedNodes.delete(id);
    else collapsedNodes.add(id);
    updateAllNodeGeometry();
    scheduleRender();
  }

  // -------------------------------------------------------------------------
  // Pointer & Wheel Handlers
  // -------------------------------------------------------------------------
  function updateCursor() {
    canvas.classList.remove("panning", "dragging-node", "pointer");
    if (pointerMode === "pan") canvas.classList.add("panning");
    else if (pointerMode === "dragNode") canvas.classList.add("dragging-node");
    else if (hoveredChevronId || hoveredMoreId || hoveredNodeId) canvas.classList.add("pointer");
  }

  canvas.addEventListener("mousedown", (ev) => {
    hideContextMenu();
    if (ev.button !== 0) return;

    const w = screenToWorld(ev.clientX, ev.clientY);
    const hit = hitTestNode(w.x, w.y);

    if (hit) {
      // Check collapse chevron click
      if (inRect(w.x, w.y, hit._chevronRect)) {
        toggleNodeCollapse(hit.id);
        return;
      }
      // Check "+N more columns" footer click
      if (hit._moreRect && inRect(w.x, w.y, hit._moreRect)) {
        if (expandedColsNodes.has(hit.id)) expandedColsNodes.delete(hit.id);
        else expandedColsNodes.add(hit.id);
        updateAllNodeGeometry();
        scheduleRender();
        return;
      }

      pointerMode = "dragNode";
      dragNodeId = hit.id;
      dragStartScreenX = ev.clientX;
      dragStartScreenY = ev.clientY;
      dragStartWorldX = hit.x;
      dragStartWorldY = hit.y;
      dragMoved = false;
      selectedNodeId = hit.id;
      tooltipEl.classList.remove("visible");
      updateCursor();
      scheduleRender();
      return;
    }

    pointerMode = "pan";
    dragStartScreenX = ev.clientX;
    dragStartScreenY = ev.clientY;
    panStartTx = tx;
    panStartTy = ty;
    dragMoved = false;
    updateCursor();
  });

  window.addEventListener("mousemove", (ev) => {
    if (pointerMode === "pan") {
      tx = panStartTx + (ev.clientX - dragStartScreenX);
      ty = panStartTy + (ev.clientY - dragStartScreenY);
      scheduleRender();
      return;
    }

    if (pointerMode === "dragNode" && dragNodeId) {
      const dxScreen = ev.clientX - dragStartScreenX;
      const dyScreen = ev.clientY - dragStartScreenY;
      if (!dragMoved && Math.hypot(dxScreen, dyScreen) > 4) {
        dragMoved = true;
      }
      if (dragMoved) {
        const n = nodeMap.get(dragNodeId);
        if (n) {
          n.x = dragStartWorldX + dxScreen / scale;
          n.y = dragStartWorldY + dyScreen / scale;
          userPositions.set(n.id, { x: n.x, y: n.y });
          computeNodeSocketsAndSize(n);
          recomputeGroupBounds();
          scheduleRender();
        }
      }
      return;
    }

    if (pointerMode === "minimap") {
      panFromMinimapEvent(ev);
      return;
    }

    // Hover hit-testing
    if (ev.target !== canvas) {
      if (hoveredNodeId || hoveredChevronId || hoveredMoreId) {
        hoveredNodeId = null;
        hoveredChevronId = null;
        hoveredMoreId = null;
        tooltipEl.classList.remove("visible");
        scheduleRender();
      }
      return;
    }

    const w = screenToWorld(ev.clientX, ev.clientY);
    const hit = hitTestNode(w.x, w.y);
    const nextHover = hit ? hit.id : null;
    const nextChev = hit && inRect(w.x, w.y, hit._chevronRect) ? hit.id : null;
    const nextMore = hit && hit._moreRect && inRect(w.x, w.y, hit._moreRect) ? hit.id : null;

    if (nextHover !== hoveredNodeId || nextChev !== hoveredChevronId || nextMore !== hoveredMoreId) {
      hoveredNodeId = nextHover;
      hoveredChevronId = nextChev;
      hoveredMoreId = nextMore;
      updateCursor();
      scheduleRender();
    }
    updateTooltip(hit, ev.clientX, ev.clientY);
  });

  window.addEventListener("mouseup", (ev) => {
    if (pointerMode === "dragNode" && dragNodeId) {
      const n = nodeMap.get(dragNodeId);
      if (n && !dragMoved) {
        const now = performance.now();
        if (lastClickNodeId === n.id && now - lastClickTime < 340) {
          // Double-click -> Open Table Explorer
          lastClickNodeId = null;
          lastClickTime = 0;
          vscode.postMessage({ type: "openExplorer", name: n.parentTable || n.name });
        } else {
          // Single-click -> Jump to definition in .tlane
          lastClickNodeId = n.id;
          lastClickTime = now;
          vscode.postMessage({ type: "jumpToNode", name: n.name, line: n.line, col: n.col });
        }
      }
    }
    if (pointerMode !== "none") {
      pointerMode = "none";
      dragNodeId = null;
      updateCursor();
    }
  });

  canvas.addEventListener("contextmenu", (ev) => {
    ev.preventDefault();
    const w = screenToWorld(ev.clientX, ev.clientY);
    const hit = hitTestNode(w.x, w.y);
    if (hit) {
      selectedNodeId = hit.id;
      scheduleRender();
      showContextMenu(hit, ev.clientX, ev.clientY);
    } else {
      hideContextMenu();
    }
  });

  canvas.addEventListener(
    "wheel",
    (ev) => {
      ev.preventDefault();
      hideContextMenu();
      const factor = ev.deltaY < 0 ? 1.12 : 1 / 1.12;
      zoomAt(factor, ev.clientX, ev.clientY);
    },
    { passive: false }
  );

  // Minimap click & drag
  function panFromMinimapEvent(ev) {
    const rect = minimapWrap.getBoundingClientRect();
    const mx = ev.clientX - rect.left;
    const my = ev.clientY - rect.top;
    const worldX = mmTransform.minX + (mx - mmTransform.ox) / mmTransform.s;
    const worldY = mmTransform.minY + (my - mmTransform.oy) / mmTransform.s;
    tx = viewW / 2 - worldX * scale;
    ty = viewH / 2 - worldY * scale;
    scheduleRender();
  }

  minimapWrap.addEventListener("mousedown", (ev) => {
    if (ev.button !== 0) return;
    ev.stopPropagation();
    hideContextMenu();
    pointerMode = "minimap";
    panFromMinimapEvent(ev);
  });

  // -------------------------------------------------------------------------
  // HUD & Keyboard Controls
  // -------------------------------------------------------------------------
  document.getElementById("fitBtn").onclick = () => fitToView();
  document.getElementById("zoomInBtn").onclick = () => zoomAt(1.2, viewW / 2, viewH / 2);
  document.getElementById("zoomOutBtn").onclick = () => zoomAt(1 / 1.2, viewW / 2, viewH / 2);
  zoomResetBtn.onclick = () => {
    const factor = 1 / scale;
    zoomAt(factor, viewW / 2, viewH / 2);
  };
  document.getElementById("autoLayoutBtn").onclick = () => {
    runAutoLayout();
    fitToView();
  };
  document.getElementById("refreshBtn").onclick = () => {
    vscode.postMessage({ type: "refreshPlan" });
  };

  searchInput.addEventListener("input", () => {
    searchQuery = searchInput.value;
    applySearchFilter();
  });
  searchInput.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter" && searchMatches.size > 0) {
      const firstId = searchMatches.values().next().value;
      const n = nodeMap.get(firstId);
      if (n) {
        selectedNodeId = n.id;
        centerOnNode(n);
      }
    } else if (ev.key === "Escape") {
      searchInput.value = "";
      searchQuery = "";
      applySearchFilter();
      searchInput.blur();
    }
  });

  document.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape") {
      hideContextMenu();
    }
    if (document.activeElement === searchInput) return;
    if (ev.key === "+" || ev.key === "=") zoomAt(1.2, viewW / 2, viewH / 2);
    else if (ev.key === "-") zoomAt(1 / 1.2, viewW / 2, viewH / 2);
    else if (ev.key === "0") fitToView();
    else if (ev.key === "/" || ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === "f")) {
      ev.preventDefault();
      searchInput.focus();
      searchInput.select();
    }
  });

  // -------------------------------------------------------------------------
  // HiDPI Resize Handling
  // -------------------------------------------------------------------------
  function resizeCanvas() {
    viewW = window.innerWidth;
    viewH = window.innerHeight;
    dpr = Math.max(1, window.devicePixelRatio || 1);
    canvas.width = Math.round(viewW * dpr);
    canvas.height = Math.round(viewH * dpr);
    canvas.style.width = viewW + "px";
    canvas.style.height = viewH + "px";
    scheduleRender();
  }

  window.addEventListener("resize", resizeCanvas);

  window.addEventListener("message", (event) => {
    const msg = event.data;
    if (msg && msg.type === "updateGraph" && msg.graph) {
      loadGraph(msg.graph, true);
    }
  });

  // Init
  resizeCanvas();
  loadGraph(rawGraph, false);
  fitToView();
})();
</script>
</body>
</html>`;
}

// ---------------------------------------------------------------------------
// Public entry point (preserved exact signature)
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

    if (msg.type === "runTarget") {
      await vscode.commands.executeCommand("tlane.runTarget", {
        filePath,
        target: msg.name,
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
