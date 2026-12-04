"use strict";

const path = require("path");
const { layoutDag } = require("./layout");
const { computeGraphCacheKey, getCachedGraph, setCachedGraph } = require("./layout_helpers");
const { loadPipelineModules } = require("./module_loader");
const { parseSqlView, orderPendingViews } = require("./sql_parse");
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
  parseFnSignatures,
  resolveFnCalls,
  groupComputedCols,
} = require("./parse_helpers");

function resolveScopeName(name, mod, globalNameMap) {
  return mod.localNameMap.get(name) || globalNameMap.get(name) || null;
}

function buildModuleNamespaces(modules) {
  const globalNameMap = new Map();
  const globExports = new Map();
  const allIds = new Set();
  const tunePlaceMap = new Map();
  const pyImports = new Map();
  const typesMap = new Map();

  for (const mod of modules) {
    parseTuneAndPlace(mod.rawText, tunePlaceMap);
    for (const [k, v] of (mod.parsed && mod.parsed.pyImports) || []) if (!pyImports.has(k)) pyImports.set(k, v);
    for (const [k, v] of (mod.parsed && mod.parsed.types) || []) if (!typesMap.has(k)) typesMap.set(k, v);
    const letList = (mod.parsed && Array.isArray(mod.parsed.letList) && mod.parsed.letList) || [];
    for (const item of letList) {
      if (item.kind === "loop") continue;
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

  return { globalNameMap, globExports, allIds, tunePlaceMap, pyImports, typesMap };
}

async function extractPipelineGraph(parsed, rawText, planState, opts = {}) {
  const modules = loadPipelineModules(parsed, rawText, opts);
  const cacheKey = computeGraphCacheKey(modules, planState);
  const cached = getCachedGraph(cacheKey);
  if (cached) return cached;
  const { globalNameMap, globExports, allIds, tunePlaceMap, pyImports, typesMap } =
    buildModuleNamespaces(modules);
  const fnDefs = parseFnSignatures(modules);
  const { fnParamBindings, skippedIds } = resolveFnCalls(modules, fnDefs, globalNameMap);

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
  const addOpNode = (id, name, opKey, extra, planInfo, sourceMeta, grpMeta) => {
    const tp = (opKey && tunePlaceMap.get(opKey)) || { tuningBadges: [], concurrency: 1 };
    addNode({
      id, name, kind: "op", tuningBadges: tp.tuningBadges, concurrency: tp.concurrency,
      columns: [], ops: opKey ? [opKey] : [], ...extra, ...sourceMeta, ...grpMeta,
      status: planInfo.status, statusReason: planInfo.reason, statusCounts: planInfo.counts,
    });
  };
  const addItemNode = (id, name, kind, extra, planInfo, sourceMeta, grpMeta) => {
    addNode({
      id, name, kind, ...extra, ...sourceMeta, ...grpMeta,
      status: planInfo.status, statusReason: planInfo.reason, statusCounts: planInfo.counts,
    });
  };

  const pendingColEdges = [];
  const pendingViewEdges = [];
  const callableLetIds = new Set();
  for (const mod of modules) {
    for (const l of (mod.parsed && mod.parsed.letList) || []) {
      if (l.kind === "op" || l.kind === "actor" || l.kind === "value") {
        callableLetIds.add(mod.localNameMap.get(l.name) || l.name);
      }
    }
  }
  const activeModules = modules.filter((m) =>
    ((m.parsed && m.parsed.letList) || []).some((l) => l.kind !== "loop")
  );
  const isMultiFile = activeModules.length > 1;
  const fileGroups = [];
  const groupMetaMap = new Map();

  for (const mod of modules) {
    const letList = (mod.parsed && Array.isArray(mod.parsed.letList) && mod.parsed.letList) || [];
    if (!letList.some((l) => l.kind !== "loop")) continue;
    const fns = (mod.parsed && Array.isArray(mod.parsed.fns) && mod.parsed.fns) || [];
    const loopEntries = letList.filter((l) => l.kind === "loop");
    const scope = { local: mod.localNameMap, global: globalNameMap, globExports, allIds };
    const fileLabel = mod.moduleName || (mod.filePath ? path.basename(mod.filePath) : "main.tlane");
    const fileGroupId = isMultiFile ? `file:${fileLabel}` : null;
    const fileGroupLabel = isMultiFile ? fileLabel : null;
    if (isMultiFile && !groupMetaMap.has(fileGroupId)) {
      const fg = { id: fileGroupId, label: fileGroupLabel, kind: "file", parentGroupId: null };
      fileGroups.push(fg);
      groupMetaMap.set(fileGroupId, fg);
    }
    const sourceMeta = { sourceFile: mod.filePath, moduleName: mod.moduleName, fileGroupId, fileGroupLabel };

    for (const item of letList) {
      if (item.kind === "loop") continue;
      const nodeId = mod.globAlias ? `${mod.globAlias}.${mod.fileStem}.${item.name}` : item.name;
      const displayName = mod.globAlias ? `${mod.fileStem}.${item.name}` : item.name;
      if (skippedIds.has(nodeId) || nodeById.has(nodeId)) continue;

      const startOff = posToOffset(mod.lineStarts, item.fullRange && item.fullRange.start);
      const endOff = posToOffset(mod.lineStarts, item.fullRange && item.fullRange.end);
      const rawSlice = mod.rawText.slice(startOff, endOff);
      const maskedSlice = mod.masked.slice(startOff, endOff);

      const eqMatch = /^(?:let|op|actor)\s+(?:\([^)]+\)|[A-Za-z_][A-Za-z0-9_]*)\s*(?:\*=|\$=|~=|=)/.exec(rawSlice);
      const bodyOffset = eqMatch ? eqMatch[0].length : 0;
      const rawBody = rawSlice.slice(bodyOffset);
      const maskedBody = maskedSlice.slice(bodyOffset);

      const grp = findGroupForItem(item, loopEntries, fns);
      if (grp.groupId && mod.moduleName) grp.groupId = `${mod.moduleName}::${grp.groupId}`;
      const parentGroupId = grp.groupId && isMultiFile ? fileGroupId : null;
      if (grp.groupId && !groupMetaMap.has(grp.groupId)) {
        groupMetaMap.set(grp.groupId, { id: grp.groupId, label: grp.groupLabel, kind: grp.groupKind, parentGroupId });
      }
      const grpMeta = { groupId: grp.groupId, groupLabel: grp.groupLabel, groupKind: grp.groupKind, parentGroupId };
      const fnParamMap = grp.groupFnName ? fnParamBindings.get(grp.groupFnName) : null;
      const itemScope = fnParamMap && fnParamMap.size ? { ...scope, local: new Map([...scope.local, ...fnParamMap]) } : scope;

      const deps = collectBodyDeps(rawBody, maskedBody, itemScope, nodeId);
      const typeDecl = item.typeName ? typesMap.get(item.typeName) : null;
      const itemKind = typeDecl ? "table" : item.kind;
      const itemCols = item.columns || [];
      const seenCols = new Set(itemCols.map((c) => c.name));
      const mergedCols = typeDecl
        ? [...(typeDecl.columns || []).filter((c) => !seenCols.has(c.name)), ...itemCols]
        : itemCols;
      const planInfo = classifyNodeStatus(item.name, mergedCols, planState);
      const line = item.nameRange ? item.nameRange.start.line : 0;
      const col = item.nameRange ? item.nameRange.start.character : 0;
      const tier = item.tier || "=";

      const allCols = [];
      const computedCols = [];
      let fieldCount = 0;
      for (const c of mergedCols) {
        const colLine = c.nameRange ? c.nameRange.start.line : line;
        const colChar = c.nameRange ? c.nameRange.start.character : col;
        if (c.kind === "field") {
          fieldCount++;
          allCols.push({
            name: c.name, kind: "field", isComputed: false, tier: null,
            typeStr: c.typeStr || null, line: colLine, col: colChar,
          });
        } else {
          const rhs = readColumnExpr(mod.rawLines, colLine);
          const opMatch = /\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(rhs);
          const opName = opMatch && !TLANE_NON_OP_CALLS.has(opMatch[1]) ? opMatch[1] : null;
          const colMeta = {
            name: c.name, kind: "computed", isComputed: true, tier: c.tier || tier,
            typeStr: c.typeStr || null, opName, line: colLine, col: colChar,
          };
          allCols.push(colMeta);
          computedCols.push({ ...colMeta, rhs });
        }
      }

      if (itemKind === "table") {
        const fromOpMatch = /\bfrom(?:\s*\[[^\]]*\])?\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(maskedBody);
        const fromScopeId = fromOpMatch ? resolveScopeName(fromOpMatch[1], mod, globalNameMap) : null;
        const fromCalleeId = fromScopeId && callableLetIds.has(fromScopeId) ? fromScopeId : null;
        const producerOp = fromOpMatch && !TLANE_NON_OP_CALLS.has(fromOpMatch[1]) && !fromScopeId ? fromOpMatch[1] : null;
        const isEditable = Boolean(
          !producerOp && !fromCalleeId && !item.hasFrom && (item.isEditableRoot || (fieldCount > 0 && deps.size === 0))
        );

        addItemNode(
          nodeId, displayName, isEditable ? "editable" : "table",
          { tier, isEditableRoot: isEditable, columns: allCols, ops: [], line, col },
          planInfo, sourceMeta, grpMeta
        );

        const colCalleeIds = new Set();
        for (const c of computedCols) {
          const cid = c.opName ? resolveScopeName(c.opName, mod, globalNameMap) : null;
          if (cid && callableLetIds.has(cid)) colCalleeIds.add(cid);
        }
        const tableDeps = new Map([...deps.entries()].filter(([dep]) => !colCalleeIds.has(dep)));

        if (producerOp) {
          const opId = `op:${nodeId}.${producerOp}`;
          addOpNode(opId, producerOp, producerOp, { parentTable: nodeId, table: nodeId, tier, line, col }, planInfo, sourceMeta, grpMeta);
          for (const [dep, depKind] of tableDeps.entries()) addEdge(dep, opId, { depKind });
          addEdge(opId, nodeId, { depKind: "produces" });
        } else if (fromCalleeId) {
          for (const [dep, depKind] of tableDeps.entries()) {
            if (dep !== fromCalleeId) addEdge(dep, fromCalleeId, { depKind });
          }
          addEdge(fromCalleeId, nodeId, { depKind: "produces" });
        } else {
          for (const [dep, depKind] of tableDeps.entries()) addEdge(dep, nodeId, { depKind });
        }

        for (const colGroup of groupComputedCols(computedCols)) {
          const first = colGroup[0];
          const calleeId = first.opName ? resolveScopeName(first.opName, mod, globalNameMap) : null;
          if (calleeId && callableLetIds.has(calleeId)) {
            for (const c of colGroup) addEdge(calleeId, nodeId, { toPort: `inCol:${c.name}`, depKind: "produces" });
            pendingColEdges.push({ tableId: nodeId, opId: calleeId, rhs: first.rhs, mod, fnParamMap });
            continue;
          }
          const isTuple = colGroup.length > 1 && Boolean(first.opName);
          let opId = isTuple ? `op:${nodeId}.${first.opName}` : `op:${nodeId}.${first.name}`;
          if (nodeById.has(opId)) opId = `${opId}_L${first.line}`;
          const colPlan = classifyNodeStatus(`${item.name}.${first.name}`, [], planState);
          const targetColumn = colGroup.map((c) => c.name).join(", ");
          addOpNode(
            opId, first.opName || first.name, first.opName,
            { parentTable: nodeId, table: nodeId, targetColumn, tier: first.tier, line: first.line, col: first.col },
            colPlan, sourceMeta, grpMeta
          );
          for (const c of colGroup) addEdge(opId, nodeId, { toPort: `inCol:${c.name}`, depKind: "produces" });
          pendingColEdges.push({ tableId: nodeId, opId, rhs: first.rhs, mod, fnParamMap });
        }
        continue;
      }

      if (item.kind === "view") {
        addItemNode(
          nodeId, displayName, "view",
          { tier, columns: allCols, sqlBadges: [], ops: [], line, col },
          planInfo, sourceMeta, grpMeta
        );
        pendingViewEdges.push({ viewId: nodeId, deps, rawBody, mod, fnParamMap });
        continue;
      }

      if (item.kind === "op") {
        const clsMatch = /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(maskedBody);
        const opClass = clsMatch ? clsMatch[1] : null;
        const tuneKey = tunePlaceMap.has(item.name) ? item.name : opClass || item.name;
        addOpNode(nodeId, displayName, tuneKey, { tier, ops: [opClass || item.name], line, col }, planInfo, sourceMeta, grpMeta);
        for (const [dep, depKind] of deps.entries()) addEdge(dep, nodeId, { depKind });
        continue;
      }

      if (item.kind === "value") {
        const clsMatch = /^\s*([A-Z][A-Za-z0-9_]*)\s*\(/.exec(maskedBody);
        if (clsMatch && !TLANE_NON_OP_CALLS.has(clsMatch[1]) && !resolveScopeName(clsMatch[1], mod, globalNameMap)) {
          const tuneKey = tunePlaceMap.has(item.name) ? item.name : clsMatch[1];
          addOpNode(nodeId, displayName, tuneKey, { tier, ops: [clsMatch[1]], line, col }, planInfo, sourceMeta, grpMeta);
          for (const [dep, depKind] of deps.entries()) addEdge(dep, nodeId, { depKind });
          continue;
        }
        const callRe = /\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/g;
        let valOp = null;
        let cm;
        while ((cm = callRe.exec(maskedBody)) !== null) {
          const fn = cm[1];
          if (TLANE_NON_OP_CALLS.has(fn) || resolveScopeName(fn, mod, globalNameMap)) continue;
          if (pyImports.has(fn) || /^[a-z_][a-z0-9_]*$/.test(fn)) { valOp = fn; break; }
        }
        addItemNode(
          nodeId, displayName, "value",
          { tier, isStreamSplit: Boolean(item.isStreamSplit), columns: [], ops: valOp ? [valOp] : [], line, col },
          planInfo, sourceMeta, grpMeta
        );
        if (valOp) {
          const opId = `op:${nodeId}.${valOp}`;
          addOpNode(opId, valOp, valOp, { parentTable: nodeId, tier, line, col }, planInfo, sourceMeta, grpMeta);
          for (const [dep, depKind] of deps.entries()) addEdge(dep, opId, { depKind });
          addEdge(opId, nodeId, { depKind: "produces" });
        } else {
          for (const [dep, depKind] of deps.entries()) addEdge(dep, nodeId, { depKind });
        }
        continue;
      }

      const actorMatch =
        /\bactor\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)/.exec(rawBody) ||
        /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(maskedBody);
      const actorOps = actorMatch ? [actorMatch[1]] : [];
      const tp = tunePlaceMap.get(item.name) || { tuningBadges: [], concurrency: 1 };
      addItemNode(
        nodeId, displayName, item.kind === "actor" ? "actor" : "value",
        { tier, tuningBadges: tp.tuningBadges, concurrency: tp.concurrency, columns: allCols, ops: actorOps, line, col },
        planInfo, sourceMeta, grpMeta
      );
      for (const [dep, depKind] of deps.entries()) addEdge(dep, nodeId, { depKind });
    }
  }

  for (const item of pendingColEdges) {
    const { tableId, opId, rhs, mod, fnParamMap } = item;
    let wiredAny = false;
    const memberRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
    let m;
    while ((m = memberRe.exec(rhs)) !== null) {
      const refNodeId =
        (fnParamMap && fnParamMap.get(m[1])) || resolveScopeName(m[1], mod, globalNameMap);
      const refCol = m[2];
      if (!refNodeId) continue;
      const refNode = nodeById.get(refNodeId);
      if (refNode && (refNode.kind === "table" || refNode.kind === "editable" || refNode.kind === "view") && !(refNode.columns || []).some((c) => c.name === refCol)) {
        const cols = refNode.columns || (refNode.columns = []);
        const idx = cols.findIndex((c) => c.isComputed);
        cols.splice(idx === -1 ? cols.length : idx, 0, { name: refCol, kind: "field", isComputed: false, tier: null, typeStr: null, line: refNode.line, col: refNode.col });
      }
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

  for (const v of orderPendingViews(pendingViewEdges)) {
    const viewNode = nodeById.get(v.viewId);
    const resolveViewRef = (name) =>
      (v.fnParamMap && v.fnParamMap.get(name)) || resolveScopeName(name, v.mod, globalNameMap);
    const sqlInfo = parseSqlView(v.rawBody, resolveViewRef, nodeById);
    if (viewNode) {
      viewNode.columns = sqlInfo.outputColumns.map((c) => ({
        name: c.name, kind: "field", isComputed: false, tier: null,
        typeStr: c.typeStr || null, line: viewNode.line, col: viewNode.col,
      }));
      viewNode.sqlBadges = sqlInfo.sqlBadges;
    }
    const isMultiSrc = sqlInfo.fromTables.length > 1;
    const outColSet = new Set(sqlInfo.outputColumns.map((c) => c.name));
    const wiredTables = new Set();
    for (const ref of sqlInfo.inputColRefs) {
      const depNode = nodeById.get(ref.tableId);
      if (!depNode || !(depNode.columns || []).some((c) => c.name === ref.colName)) continue;
      const targetCol = ref.targetCol || (outColSet.has(ref.colName) ? ref.colName : null);
      const prefix = depNode.name.length <= 12 ? depNode.name : ref.alias || depNode.name;
      addEdge(ref.tableId, v.viewId, {
        fromPort: `outCol:${ref.colName}`,
        toPort: targetCol ? `inCol:${targetCol}` : isMultiSrc ? `${prefix}.${ref.colName}` : ref.colName,
        depKind: "sql",
      });
      wiredTables.add(ref.tableId);
    }
    for (const [depId, depKind] of v.deps.entries()) {
      if (!wiredTables.has(depId)) addEdge(depId, v.viewId, { depKind: depKind || "sql" });
    }
  }

  const result = await layoutDag(nodes, edges, {
    fileGroups,
    groups: Array.from(groupMetaMap.values()),
  });
  setCachedGraph(cacheKey, result);
  return result;
}

module.exports = {
  extractPipelineGraph,
  classifyNodeStatus,
  parseTuneAndPlace,
  buildLineStarts,
  posToOffset,
  rangeContains,
};
