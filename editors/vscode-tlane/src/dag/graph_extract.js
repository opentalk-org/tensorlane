"use strict";

const { layoutDag } = require("./layout");
const { loadPipelineModules } = require("./module_loader");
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

function resolveScopeName(name, mod, globalNameMap) {
  if (mod.localNameMap.has(name)) return mod.localNameMap.get(name);
  if (globalNameMap.has(name)) return globalNameMap.get(name);
  return null;
}

function buildModuleNamespaces(modules) {
  const globalNameMap = new Map();
  const globExports = new Map();
  const allIds = new Set();
  const tunePlaceMap = new Map();
  const pyImports = new Map();

  for (const mod of modules) {
    parseTuneAndPlace(mod.rawText, tunePlaceMap);
    if (mod.parsed && mod.parsed.pyImports instanceof Map) {
      for (const [k, v] of mod.parsed.pyImports.entries()) {
        if (!pyImports.has(k)) pyImports.set(k, v);
      }
    }
    const letList = (mod.parsed && Array.isArray(mod.parsed.letList) && mod.parsed.letList) || [];
    for (const item of letList) {
      const nodeId = mod.globAlias ? `${mod.globAlias}.${mod.fileStem}.${item.name}` : item.name;
      mod.localNameMap.set(item.name, nodeId);
      allIds.add(nodeId);
      if (mod.globAlias) {
        const wildKey = `${mod.globAlias}.*.${item.name}`;
        if (!globExports.has(wildKey)) globExports.set(wildKey, []);
        const list = globExports.get(wildKey);
        if (!list.includes(nodeId)) list.push(nodeId);
      } else if (!globalNameMap.has(item.name)) {
        globalNameMap.set(item.name, nodeId);
      }
    }
  }

  return { globalNameMap, globExports, allIds, tunePlaceMap, pyImports };
}

async function extractPipelineGraph(parsed, rawText, planState, opts = {}) {
  const modules = loadPipelineModules(parsed, rawText, opts);
  const { globalNameMap, globExports, allIds, tunePlaceMap, pyImports } =
    buildModuleNamespaces(modules);

  const nodes = [];
  const nodeById = new Map();
  const edges = [];
  const edgeSet = new Set();
  const addNode = (node) => {
    if (nodeById.has(node.id)) return false;
    nodeById.set(node.id, node);
    nodes.push(node);
    return true;
  };
  const addEdge = (from, to, optsEdge) => {
    const fromPort = (optsEdge && optsEdge.fromPort) || null;
    const toPort = (optsEdge && optsEdge.toPort) || null;
    const depKind = (optsEdge && optsEdge.depKind) || "ref";
    const ek = `${from}:${fromPort || ""}->${to}:${toPort || ""}`;
    if (edgeSet.has(ek) || from === to) return;
    edgeSet.add(ek);
    edges.push({ from, to, fromPort, toPort, depKind, isBackEdge: false });
  };

  const pendingColEdges = [];
  const pendingViewEdges = [];

  for (const mod of modules) {
    const letList = (mod.parsed && Array.isArray(mod.parsed.letList) && mod.parsed.letList) || [];
    const fns = (mod.parsed && Array.isArray(mod.parsed.fns) && mod.parsed.fns) || [];
    const loopEntries = letList.filter((l) => l.kind === "loop");
    const scope = { local: mod.localNameMap, global: globalNameMap, globExports, allIds };
    const sourceMeta = { sourceFile: mod.filePath, moduleName: mod.moduleName };

    for (const item of letList) {
      const nodeId = mod.globAlias ? `${mod.globAlias}.${mod.fileStem}.${item.name}` : item.name;
      const displayName = mod.globAlias ? `${mod.fileStem}.${item.name}` : item.name;
      if (nodeById.has(nodeId)) continue;

      const startOff = posToOffset(mod.lineStarts, item.fullRange && item.fullRange.start);
      const endOff = posToOffset(mod.lineStarts, item.fullRange && item.fullRange.end);
      const rawSlice = mod.rawText.slice(startOff, endOff);
      const maskedSlice = mod.masked.slice(startOff, endOff);

      const eqMatch = /^let\s+(?:\([^)]+\)|[A-Za-z_][A-Za-z0-9_]*)\s*(?:\*=|\$=|~=|=)/.exec(rawSlice);
      const bodyOffset = eqMatch ? eqMatch[0].length : 0;
      const rawBody = rawSlice.slice(bodyOffset);
      const maskedBody = maskedSlice.slice(bodyOffset);

      const deps = collectBodyDeps(rawBody, maskedBody, scope, nodeId);
      const grp = findGroupForItem(item, loopEntries, fns);
      if (grp.groupId && mod.moduleName) grp.groupId = `${mod.moduleName}::${grp.groupId}`;
      const planInfo = classifyNodeStatus(item.name, item.columns || [], planState);
      const line = item.nameRange ? item.nameRange.start.line : 0;
      const col = item.nameRange ? item.nameRange.start.character : 0;
      const tier = item.tier || "=";

      const allCols = [];
      const computedCols = [];
      let fieldCount = 0;
      for (const c of item.columns || []) {
        const colLine = c.nameRange ? c.nameRange.start.line : line;
        const colChar = c.nameRange ? c.nameRange.start.character : col;
        if (c.kind === "field") {
          fieldCount++;
          allCols.push({
            name: c.name,
            kind: "field",
            isComputed: false,
            tier: null,
            typeStr: c.typeStr || null,
            line: colLine,
            col: colChar,
          });
        } else {
          const rhs = readColumnExpr(mod.rawLines, colLine);
          const opMatch = /\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(rhs);
          const opName = opMatch && !TLANE_NON_OP_CALLS.has(opMatch[1]) ? opMatch[1] : null;
          const colEntry = {
            name: c.name,
            kind: "computed",
            isComputed: true,
            tier: c.tier || tier,
            typeStr: c.typeStr || null,
            opName,
            rhs,
            line: colLine,
            col: colChar,
          };
          allCols.push({
            name: colEntry.name,
            kind: "computed",
            isComputed: true,
            tier: colEntry.tier,
            typeStr: colEntry.typeStr,
            opName: colEntry.opName,
            line: colEntry.line,
            col: colEntry.col,
          });
          computedCols.push(colEntry);
        }
      }

      if (item.kind === "table" || item.kind === "loop") {
        const fromOpMatch = /\bfrom\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(maskedBody);
        const producerOp =
          fromOpMatch &&
          !TLANE_NON_OP_CALLS.has(fromOpMatch[1]) &&
          !resolveScopeName(fromOpMatch[1], mod, globalNameMap)
            ? fromOpMatch[1]
            : null;
        const isEditable = Boolean(
          !producerOp && !item.hasFrom && (item.isEditableRoot || (fieldCount > 0 && deps.size === 0))
        );

        addNode({
          id: nodeId,
          name: displayName,
          kind: isEditable ? "editable" : "table",
          tier,
          isEditableRoot: isEditable,
          columns: allCols,
          ops: [],
          line,
          col,
          ...sourceMeta,
          ...grp,
          status: planInfo.status,
          statusReason: planInfo.reason,
          statusCounts: planInfo.counts,
        });

        if (producerOp) {
          const opId = `op:${nodeId}.${producerOp}`;
          const tp = tunePlaceMap.get(producerOp) || { tuningBadges: [], concurrency: 1 };
          addNode({
            id: opId,
            name: producerOp,
            kind: "op",
            parentTable: nodeId,
            table: nodeId,
            tier,
            tuningBadges: tp.tuningBadges,
            concurrency: tp.concurrency,
            columns: [],
            ops: [producerOp],
            line,
            col,
            ...sourceMeta,
            ...grp,
            status: planInfo.status,
            statusReason: planInfo.reason,
            statusCounts: planInfo.counts,
          });
          for (const [dep, depKind] of deps.entries()) addEdge(dep, opId, { depKind });
          addEdge(opId, nodeId, { depKind: "produces" });
        } else {
          for (const [dep, depKind] of deps.entries()) addEdge(dep, nodeId, { depKind });
        }

        for (const c of computedCols) {
          const opId = `op:${nodeId}.${c.name}`;
          const colPlan = classifyNodeStatus(`${item.name}.${c.name}`, [], planState);
          const tp = (c.opName && tunePlaceMap.get(c.opName)) || { tuningBadges: [], concurrency: 1 };
          addNode({
            id: opId,
            name: c.opName || c.name,
            kind: "op",
            parentTable: nodeId,
            table: nodeId,
            targetColumn: c.name,
            tier: c.tier,
            tuningBadges: tp.tuningBadges,
            concurrency: tp.concurrency,
            columns: [],
            ops: c.opName ? [c.opName] : [],
            line: c.line,
            col: c.col,
            ...sourceMeta,
            ...grp,
            status: colPlan.status,
            statusReason: colPlan.reason,
            statusCounts: colPlan.counts,
          });
          addEdge(opId, nodeId, { toPort: `inCol:${c.name}`, depKind: "produces" });
          pendingColEdges.push({ tableId: nodeId, colName: c.name, opId, rhs: c.rhs, mod });
        }
        continue;
      }

      if (item.kind === "view") {
        addNode({
          id: nodeId,
          name: displayName,
          kind: "view",
          tier,
          columns: allCols,
          ops: [],
          line,
          col,
          ...sourceMeta,
          ...grp,
          status: planInfo.status,
          statusReason: planInfo.reason,
          statusCounts: planInfo.counts,
        });
        pendingViewEdges.push({ viewId: nodeId, deps, rawBody });
        continue;
      }

      if (item.kind === "value") {
        const callRe = /\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/g;
        let valOp = null;
        let cm;
        while ((cm = callRe.exec(maskedBody)) !== null) {
          const fn = cm[1];
          if (TLANE_NON_OP_CALLS.has(fn) || resolveScopeName(fn, mod, globalNameMap)) continue;
          if (pyImports.has(fn) || /^[a-z_][a-z0-9_]*$/.test(fn)) {
            valOp = fn;
            break;
          }
        }
        addNode({
          id: nodeId,
          name: displayName,
          kind: "value",
          tier,
          isStreamSplit: Boolean(item.isStreamSplit),
          columns: [],
          ops: valOp ? [valOp] : [],
          line,
          col,
          ...sourceMeta,
          ...grp,
          status: planInfo.status,
          statusReason: planInfo.reason,
          statusCounts: planInfo.counts,
        });
        if (valOp) {
          const opId = `op:${nodeId}.${valOp}`;
          const tp = tunePlaceMap.get(valOp) || { tuningBadges: [], concurrency: 1 };
          addNode({
            id: opId,
            name: valOp,
            kind: "op",
            parentTable: nodeId,
            tier,
            tuningBadges: tp.tuningBadges,
            concurrency: tp.concurrency,
            columns: [],
            ops: [valOp],
            line,
            col,
            ...sourceMeta,
            ...grp,
            status: planInfo.status,
            statusReason: planInfo.reason,
            statusCounts: planInfo.counts,
          });
          for (const [dep, depKind] of deps.entries()) addEdge(dep, opId, { depKind });
          addEdge(opId, nodeId, { depKind: "produces" });
        } else {
          for (const [dep, depKind] of deps.entries()) addEdge(dep, nodeId, { depKind });
        }
        continue;
      }

      const actorOps = [];
      const actorMatch = /\bactor\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)/.exec(rawBody);
      if (actorMatch) actorOps.push(actorMatch[1]);
      addNode({
        id: nodeId,
        name: displayName,
        kind: item.kind === "actor" ? "actor" : "value",
        tier,
        columns: allCols,
        ops: actorOps,
        line,
        col,
        ...sourceMeta,
        ...grp,
        status: planInfo.status,
        statusReason: planInfo.reason,
        statusCounts: planInfo.counts,
      });
      for (const [dep, depKind] of deps.entries()) addEdge(dep, nodeId, { depKind });
    }
  }

  for (const item of pendingColEdges) {
    const { tableId, opId, rhs, mod } = item;
    let wiredAny = false;
    const memberRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
    let m;
    while ((m = memberRe.exec(rhs)) !== null) {
      const refNodeId = resolveScopeName(m[1], mod, globalNameMap);
      const refCol = m[2];
      if (!refNodeId) continue;
      const refNode = nodeById.get(refNodeId);
      const hasCol = Boolean(refNode && (refNode.columns || []).some((c) => c.name === refCol));
      addEdge(refNodeId, opId, {
        fromPort: hasCol ? `outCol:${refCol}` : null,
        toPort: refCol,
        depKind: "col",
      });
      wiredAny = true;
    }
    if (!wiredAny) addEdge(tableId, opId, { depKind: "from" });
  }

  for (const v of pendingViewEdges) {
    for (const [depId, depKind] of v.deps.entries()) {
      const depNode = nodeById.get(depId);
      const cols = (depNode && depNode.columns) || [];
      let matchedCols = 0;
      for (const c of cols) {
        if (new RegExp(`\\b${c.name}\\b`).test(v.rawBody)) {
          addEdge(depId, v.viewId, {
            fromPort: `outCol:${c.name}`,
            toPort: c.name,
            depKind: "sql",
          });
          matchedCols++;
        }
      }
      if (matchedCols === 0) addEdge(depId, v.viewId, { depKind });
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
