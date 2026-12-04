"use strict";

const { layoutDag } = require("./layout");
const {
  TLANE_NON_OP_CALLS,
  buildLineStarts,
  posToOffset,
  rangeContains,
  classifyNodeStatus,
  parseTuneAndPlace,
  readColumnExpr,
  collectBodyDeps,
  findGroupForItem,
} = require("./parse_helpers");

async function extractPipelineGraph(parsed, rawText, planState) {
  const letList = parsed && Array.isArray(parsed.letList) ? parsed.letList : [];
  const pyImports = parsed && parsed.pyImports instanceof Map ? parsed.pyImports : new Map();
  const fns = parsed && Array.isArray(parsed.fns) ? parsed.fns : [];
  const lineStarts = (parsed && parsed.lineStarts) || buildLineStarts(rawText);
  const masked = (parsed && parsed.masked) || rawText;
  const rawLines = rawText.split(/\r?\n/);

  const tunePlaceMap = parseTuneAndPlace(rawText);
  const nodeNames = new Set(letList.map((l) => l.name));
  const loopEntries = letList.filter((l) => l.kind === "loop");

  const nodes = [];
  const edges = [];
  const edgeSet = new Set();
  const addEdge = (from, to, opts) => {
    const fromPort = (opts && opts.fromPort) || null;
    const toPort = (opts && opts.toPort) || null;
    const depKind = (opts && opts.depKind) || "ref";
    const ek = `${from}:${fromPort || ""}->${to}:${toPort || ""}`;
    if (edgeSet.has(ek) || from === to) return;
    edgeSet.add(ek);
    edges.push({ from, to, fromPort, toPort, depKind, isBackEdge: false });
  };

  const colNodeByTable = new Map();
  const fieldColsByTable = new Map();
  const pendingColEdges = [];
  const pendingViewEdges = [];

  for (const item of letList) {
    const startOff = posToOffset(lineStarts, item.fullRange && item.fullRange.start);
    const endOff = posToOffset(lineStarts, item.fullRange && item.fullRange.end);
    const rawSlice = rawText.slice(startOff, endOff);
    const maskedSlice = masked.slice(startOff, endOff);

    const eqMatch = /^let\s+(?:\([^)]+\)|[A-Za-z_][A-Za-z0-9_]*)\s*(?:\*=|\$=|~=|=)/.exec(rawSlice);
    const bodyOffset = eqMatch ? eqMatch[0].length : 0;
    const rawBody = rawSlice.slice(bodyOffset);
    const maskedBody = maskedSlice.slice(bodyOffset);

    const deps = collectBodyDeps(rawBody, maskedBody, nodeNames, item.name);
    const grp = findGroupForItem(item, loopEntries, fns);
    const planInfo = classifyNodeStatus(item.name, item.columns || [], planState);
    const line = item.nameRange ? item.nameRange.start.line : 0;
    const col = item.nameRange ? item.nameRange.start.character : 0;
    const tier = item.tier || "=";

    const fieldCols = [];
    const computedCols = [];
    for (const c of item.columns || []) {
      const colLine = c.nameRange ? c.nameRange.start.line : line;
      const colChar = c.nameRange ? c.nameRange.start.character : col;
      if (c.kind === "field") {
        fieldCols.push({
          name: c.name,
          kind: "field",
          isComputed: false,
          typeStr: c.typeStr || null,
          line: colLine,
          col: colChar,
        });
      } else {
        computedCols.push({
          name: c.name,
          kind: "column",
          isComputed: true,
          tier: c.tier || tier,
          typeStr: c.typeStr || null,
          line: colLine,
          col: colChar,
        });
      }
    }

    if (item.kind === "table" || item.kind === "loop") {
      fieldColsByTable.set(item.name, new Set(fieldCols.map((c) => c.name)));
      const fromOpMatch = /\bfrom\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(maskedBody);
      const producerOp =
        fromOpMatch && !TLANE_NON_OP_CALLS.has(fromOpMatch[1]) && !nodeNames.has(fromOpMatch[1])
          ? fromOpMatch[1]
          : null;
      const isEditable = Boolean(
        !producerOp && (item.isEditableRoot || (fieldCols.length > 0 && deps.size === 0))
      );

      nodes.push({
        id: item.name,
        name: item.name,
        kind: isEditable ? "editable" : "table",
        tier,
        isEditableRoot: isEditable,
        columns: fieldCols,
        ops: [],
        line,
        col,
        ...grp,
        status: planInfo.status,
        statusReason: planInfo.reason,
        statusCounts: planInfo.counts,
      });

      if (producerOp) {
        const opId = `op:${item.name}.${producerOp}`;
        const tp = tunePlaceMap.get(producerOp) || { tuningBadges: [], concurrency: 1 };
        nodes.push({
          id: opId,
          name: producerOp,
          kind: "op",
          parentTable: item.name,
          table: item.name,
          tier,
          tuningBadges: tp.tuningBadges,
          concurrency: tp.concurrency,
          columns: [],
          ops: [producerOp],
          line,
          col,
          ...grp,
          status: planInfo.status,
          statusReason: planInfo.reason,
          statusCounts: planInfo.counts,
        });
        for (const [dep, depKind] of deps.entries()) addEdge(dep, opId, { depKind });
        addEdge(opId, item.name, { depKind: "produces" });
      } else {
        for (const [dep, depKind] of deps.entries()) addEdge(dep, item.name, { depKind });
      }

      if (computedCols.length > 0) {
        const colMap = new Map();
        colNodeByTable.set(item.name, colMap);
        for (const c of computedCols) {
          const rhs = readColumnExpr(rawLines, c.line);
          const opMatch = /\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(rhs);
          const opName = opMatch && !TLANE_NON_OP_CALLS.has(opMatch[1]) ? opMatch[1] : null;
          const opId = `op:${item.name}.${c.name}`;
          const colId = `col:${item.name}.${c.name}`;
          const colPlan = classifyNodeStatus(`${item.name}.${c.name}`, [], planState);
          const tp = (opName && tunePlaceMap.get(opName)) || { tuningBadges: [], concurrency: 1 };

          colMap.set(c.name, colId);
          nodes.push({
            id: opId,
            name: opName || c.name,
            kind: "op",
            parentTable: item.name,
            table: item.name,
            targetColumn: c.name,
            tier: c.tier,
            tuningBadges: tp.tuningBadges,
            concurrency: tp.concurrency,
            columns: [],
            ops: opName ? [opName] : [],
            line: c.line,
            col: c.col,
            ...grp,
            status: colPlan.status,
            statusReason: colPlan.reason,
            statusCounts: colPlan.counts,
          });
          nodes.push({
            id: colId,
            name: c.name,
            kind: "column",
            table: item.name,
            parentTable: item.name,
            tier: c.tier,
            typeStr: c.typeStr,
            opName,
            columns: [],
            ops: opName ? [opName] : [],
            line: c.line,
            col: c.col,
            ...grp,
            status: colPlan.status,
            statusReason: colPlan.reason,
            statusCounts: colPlan.counts,
          });
          addEdge(opId, colId, { depKind: "produces" });
          pendingColEdges.push({ table: item.name, colName: c.name, opId, rhs });
        }
      }
      continue;
    }

    if (item.kind === "view") {
      nodes.push({
        id: item.name,
        name: item.name,
        kind: "view",
        tier,
        columns: fieldCols,
        ops: [],
        line,
        col,
        ...grp,
        status: planInfo.status,
        statusReason: planInfo.reason,
        statusCounts: planInfo.counts,
      });
      pendingViewEdges.push({ viewId: item.name, deps, rawBody });
      continue;
    }

    if (item.kind === "value") {
      const callRe = /\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/g;
      let valOp = null;
      let cm;
      while ((cm = callRe.exec(maskedBody)) !== null) {
        const fn = cm[1];
        if (TLANE_NON_OP_CALLS.has(fn) || nodeNames.has(fn)) continue;
        if (pyImports.has(fn) || /^[a-z_][a-z0-9_]*$/.test(fn)) {
          valOp = fn;
          break;
        }
      }
      nodes.push({
        id: item.name,
        name: item.name,
        kind: "value",
        tier,
        isStreamSplit: Boolean(item.isStreamSplit),
        columns: [],
        ops: valOp ? [valOp] : [],
        line,
        col,
        ...grp,
        status: planInfo.status,
        statusReason: planInfo.reason,
        statusCounts: planInfo.counts,
      });
      if (valOp) {
        const opId = `op:${item.name}.${valOp}`;
        const tp = tunePlaceMap.get(valOp) || { tuningBadges: [], concurrency: 1 };
        nodes.push({
          id: opId,
          name: valOp,
          kind: "op",
          parentTable: item.name,
          tier,
          tuningBadges: tp.tuningBadges,
          concurrency: tp.concurrency,
          columns: [],
          ops: [valOp],
          line,
          col,
          ...grp,
          status: planInfo.status,
          statusReason: planInfo.reason,
          statusCounts: planInfo.counts,
        });
        for (const [dep, depKind] of deps.entries()) addEdge(dep, opId, { depKind });
        addEdge(opId, item.name, { depKind: "produces" });
      } else {
        for (const [dep, depKind] of deps.entries()) addEdge(dep, item.name, { depKind });
      }
      continue;
    }

    const actorOps = [];
    const actorMatch = /\bactor\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)/.exec(rawBody);
    if (actorMatch) actorOps.push(actorMatch[1]);
    nodes.push({
      id: item.name,
      name: item.name,
      kind: item.kind === "actor" ? "actor" : "value",
      tier,
      columns: fieldCols,
      ops: actorOps,
      line,
      col,
      ...grp,
      status: planInfo.status,
      statusReason: planInfo.reason,
      statusCounts: planInfo.counts,
    });
    for (const [dep, depKind] of deps.entries()) addEdge(dep, item.name, { depKind });
  }

  for (const item of pendingColEdges) {
    const { table, opId, rhs } = item;
    let wiredAny = false;
    const memberRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
    let m;
    while ((m = memberRe.exec(rhs)) !== null) {
      const refTbl = m[1];
      const refCol = m[2];
      if (!nodeNames.has(refTbl)) continue;
      const colMap = colNodeByTable.get(refTbl);
      if (colMap && colMap.has(refCol)) {
        addEdge(colMap.get(refCol), opId, { toPort: refCol, depKind: "col" });
        wiredAny = true;
      } else {
        const fields = fieldColsByTable.get(refTbl);
        const port = fields && fields.has(refCol) ? refCol : null;
        addEdge(refTbl, opId, { fromPort: port, toPort: refCol, depKind: "col" });
        wiredAny = true;
      }
    }
    if (!wiredAny) addEdge(table, opId, { depKind: "from" });
  }

  for (const v of pendingViewEdges) {
    for (const [dep, depKind] of v.deps.entries()) {
      const colMap = colNodeByTable.get(dep);
      let matchedCols = 0;
      if (colMap && colMap.size > 0) {
        for (const [colName, colId] of colMap.entries()) {
          if (new RegExp(`\\b${colName}\\b`).test(v.rawBody)) {
            addEdge(colId, v.viewId, { depKind: "sql", toPort: colName });
            matchedCols++;
          }
        }
      }
      if (matchedCols === 0) addEdge(dep, v.viewId, { depKind });
    }
  }

  return await layoutDag(nodes, edges);
}

module.exports = {
  extractPipelineGraph,
  classifyNodeStatus,
  parseTuneAndPlace,
  buildLineStarts,
  posToOffset,
  rangeContains,
};
