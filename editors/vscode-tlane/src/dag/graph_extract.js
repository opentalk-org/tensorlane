"use strict";

const { layoutDag } = require("./layout");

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
  const groupMetaById = new Map();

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
    const tblGroupLabel = hasOpExpansion ? item.name : groupLabel;
    const tblGroupKind = hasOpExpansion ? "table" : groupKind;
    if (hasOpExpansion) {
      groupMetaById.set(tblGroupId, {
        id: tblGroupId,
        kind: "table",
        tableId: item.name,
        label: item.name,
        tier: item.tier || "=",
        status: planInfo.status,
        statusReason: planInfo.reason,
        colCount: allCols.length,
        schemaColCount: schemaCols.length,
        opCount: computedCols.length,
        line,
        col,
      });
    }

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

  return layoutDag(nodes, edges, groupMetaById);
}

module.exports = {
  extractPipelineGraph,
  classifyNodeStatus,
  buildLineStarts,
  posToOffset,
  rangeContains,
};
