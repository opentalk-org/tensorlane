"use strict";

const TLANE_NON_OP_CALLS = new Set([
  "stream", "actor", "loop", "sql", "param", "env", "secret", "remote", "Batch",
  "python", "from", "let", "op", "fn", "return", "run", "tune", "place", "storage",
  "worker", "project", "vars", "from_jsonl", "from_parquet",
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
  const dottedMid = "." + nodeName + ".";
  const dottedEnd = "." + nodeName;

  for (const entry of entries) {
    if (!entry || typeof entry.node !== "string") continue;
    if (
      entry.node === nodeName ||
      entry.node.startsWith(prefix) ||
      entry.node.endsWith(dottedEnd) ||
      entry.node.includes(dottedMid)
    ) {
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

function applyTuneArgs(map, opName, args) {
  if (!map.has(opName)) {
    map.set(opName, { tuningBadges: [], concurrency: 1 });
  }
  const info = map.get(opName);
  const pushBadge = (b) => {
    if (!info.tuningBadges.includes(b)) info.tuningBadges.push(b);
  };

  const batchObj = /\bbatch\s*=\s*Batch\s*\(([^)]*)\)/.exec(args);
  if (batchObj) {
    const maxItems = /\bmax_items\s*=\s*(\d+)/.exec(batchObj[1]);
    if (maxItems) pushBadge("batch=" + maxItems[1]);
  } else {
    const batchNum = /\bbatch\s*=\s*(\d+)/.exec(args);
    if (batchNum) pushBadge("batch=" + batchNum[1]);
  }

  const concMatch = /\bconcurrency\s*=\s*(\d+)/.exec(args);
  if (concMatch) {
    const n = Number(concMatch[1]);
    if (n > 0) info.concurrency = n;
    pushBadge("conc=" + concMatch[1]);
  }

  const retriesMatch = /\bretries\s*=\s*(\d+)/.exec(args);
  if (retriesMatch) pushBadge("retries=" + retriesMatch[1]);

  const gpuMatch = /\bgpus?\s*=\s*(\d+)/.exec(args);
  if (gpuMatch) pushBadge("gpu=" + gpuMatch[1]);

  const workersMatch = /\bworkers\s*=\s*(\d+)/.exec(args);
  if (workersMatch) pushBadge("workers=" + workersMatch[1]);

  const hostMatch = /\b(?:host|node|pool)\s*=\s*"([^"]+)"/.exec(args);
  if (hostMatch) pushBadge(hostMatch[1]);
}

function parseTuneAndPlace(rawText, targetMap) {
  const map = targetMap || new Map();
  const stmtRe = /^\s*(tune|place)\s+(?:\[([^\]]+)\]|([A-Za-z_][A-Za-z0-9_]*))\s*\(/gm;
  let m;
  while ((m = stmtRe.exec(rawText)) !== null) {
    const listPart = m[2];
    const singleName = m[3];
    const openIdx = stmtRe.lastIndex - 1;
    const closeIdx = findMatchingCloseParen(rawText, openIdx);
    const args = rawText.slice(openIdx + 1, closeIdx);
    const opNames = listPart
      ? listPart.split(",").map((s) => s.trim()).filter((s) => /^[A-Za-z_][A-Za-z0-9_]*$/.test(s))
      : [singleName];
    for (const opName of opNames) applyTuneArgs(map, opName, args);
  }
  return map;
}

function readColumnExpr(rawLines, startLine) {
  let exprText = "";
  let pDepth = 0;
  for (let ln = startLine; ln < Math.min(rawLines.length, startLine + 16); ln++) {
    const l = rawLines[ln];
    exprText += (exprText ? " " : "") + l;
    for (const ch of l) {
      if (ch === "(") pDepth++;
      else if (ch === ")") pDepth = Math.max(0, pDepth - 1);
    }
    if (pDepth === 0 && ln >= startLine && l.includes("=")) break;
  }
  return exprText.includes("=") ? exprText.slice(exprText.indexOf("=") + 1) : exprText;
}

function collectBodyDeps(rawBody, maskedBody, scope, selfId) {
  const deps = new Map();
  const resolveRef = (name) => {
    if (scope instanceof Set) return scope.has(name) ? name : null;
    if (scope.local && scope.local.has(name)) return scope.local.get(name);
    if (scope.global && scope.global.has(name)) return scope.global.get(name);
    return null;
  };
  const addDep = (id, kind, overwrite) => {
    if (!id || id === selfId) return;
    if (overwrite || !deps.has(id)) deps.set(id, kind);
  };
  let m;

  // Glob wildcard references like `from adapters.*.takes`
  if (scope && scope.globExports) {
    const globWildRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.\*\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
    while ((m = globWildRe.exec(maskedBody)) !== null) {
      const ids = scope.globExports.get(`${m[1]}.*.${m[2]}`) || [];
      for (const id of ids) addDep(id, "from", false);
    }
    const globQualRe = /\b([A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*)\b/g;
    while ((m = globQualRe.exec(maskedBody)) !== null) {
      if (scope.allIds && scope.allIds.has(m[1])) addDep(m[1], "ref", false);
    }
  }

  const sqlInterpRe = /\$\{\s*([A-Za-z_][A-Za-z0-9_]*)(?:@"[^"]*")?\s*\}/g;
  while ((m = sqlInterpRe.exec(rawBody)) !== null) {
    addDep(resolveRef(m[1]), "sql", true);
  }

  const streamRefRe = /\bstream\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)/g;
  while ((m = streamRefRe.exec(maskedBody)) !== null) {
    addDep(resolveRef(m[1]), "stream", true);
  }

  const fromRefRe = /\bfrom\s+([A-Za-z_][A-Za-z0-9_]*)/g;
  while ((m = fromRefRe.exec(maskedBody)) !== null) {
    addDep(resolveRef(m[1]), "from", false);
  }

  const spreadRefRe = /\.\.\.\s*([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = spreadRefRe.exec(maskedBody)) !== null) {
    addDep(resolveRef(m[1]), "from", false);
  }

  const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = identRe.exec(maskedBody)) !== null) {
    const refId = resolveRef(m[1]);
    if (!refId || refId === selfId) continue;
    let prevIdx = m.index - 1;
    while (prevIdx >= 0 && (maskedBody[prevIdx] === " " || maskedBody[prevIdx] === "\t")) prevIdx--;
    const isSpread = prevIdx >= 2 && maskedBody.slice(prevIdx - 2, prevIdx + 1) === "...";
    if (prevIdx >= 0 && maskedBody[prevIdx] === "." && !isSpread) continue;
    addDep(refId, "ref", false);
  }
  return deps;
}

function findGroupForItem(item, loopEntries, fns) {
  for (const lp of loopEntries) {
    if (lp.name !== item.name && rangeContains(lp.fullRange, item.fullRange)) {
      return {
        groupId: `loop:${lp.name}`,
        groupLabel: `loop ${lp.name}`,
        groupKind: "loop",
        groupFnName: null,
      };
    }
  }
  for (const fnItem of fns) {
    if (rangeContains(fnItem.fullRange, item.fullRange)) {
      return {
        groupId: `fn:${fnItem.name}`,
        groupLabel: `fn ${fnItem.name}()`,
        groupKind: "fn",
        groupFnName: fnItem.name,
      };
    }
  }
  return { groupId: null, groupLabel: null, groupKind: null, groupFnName: null };
}

function splitTopLevelArgs(str) {
  const parts = [];
  let depth = 0;
  let start = 0;
  for (let i = 0; i < str.length; i++) {
    const ch = str[i];
    if (ch === "(" || ch === "[" || ch === "{") depth++;
    else if (ch === ")" || ch === "]" || ch === "}") depth = Math.max(0, depth - 1);
    else if (ch === "," && depth === 0) {
      const part = str.slice(start, i).trim();
      if (part) parts.push(part);
      start = i + 1;
    }
  }
  const tail = str.slice(start).trim();
  if (tail) parts.push(tail);
  return parts;
}

function findMatchingCloseParen(str, openIdx) {
  let depth = 0;
  for (let i = openIdx; i < str.length; i++) {
    if (str[i] === "(") depth++;
    else if (str[i] === ")") {
      depth--;
      if (depth === 0) return i;
    }
  }
  return str.length - 1;
}

function parseFnSignatures(modules) {
  const fnDefs = new Map();
  for (const mod of modules) {
    const fns = (mod.parsed && Array.isArray(mod.parsed.fns) && mod.parsed.fns) || [];
    for (const fnItem of fns) {
      const startOff = posToOffset(mod.lineStarts, fnItem.fullRange && fnItem.fullRange.start);
      const endOff = posToOffset(mod.lineStarts, fnItem.fullRange && fnItem.fullRange.end);
      const fnMasked = mod.masked.slice(startOff, endOff);
      const openParen = fnMasked.indexOf("(");
      const params = [];
      if (openParen !== -1) {
        const closeParen = findMatchingCloseParen(fnMasked, openParen);
        for (const p of splitTopLevelArgs(fnMasked.slice(openParen + 1, closeParen))) {
          const pm = /^([A-Za-z_][A-Za-z0-9_]*)/.exec(p);
          if (pm) params.push(pm[1]);
        }
      }
      const returns = [];
      const retRe = /\breturn\s+(?:\(([^)]+)\)|([A-Za-z_][A-Za-z0-9_]*))/g;
      let rm;
      let lastRet = null;
      while ((rm = retRe.exec(fnMasked)) !== null) lastRet = rm;
      if (lastRet) {
        if (lastRet[1]) {
          for (const r of splitTopLevelArgs(lastRet[1])) {
            const idm = /^([A-Za-z_][A-Za-z0-9_]*)/.exec(r);
            if (idm) returns.push(idm[1]);
          }
        } else if (lastRet[2]) {
          returns.push(lastRet[2]);
        }
      }
      fnDefs.set(fnItem.name, { name: fnItem.name, params, returns, mod, fnItem });
    }
  }
  return fnDefs;
}

function resolveFnCalls(modules, fnDefs, globalNameMap) {
  const fnParamBindings = new Map();
  const skippedIds = new Set();
  if (fnDefs.size === 0) return { fnParamBindings, skippedIds };

  const resolveInScope = (name, mod) =>
    mod.localNameMap.get(name) || globalNameMap.get(name) || null;

  for (const mod of modules) {
    const letList = (mod.parsed && Array.isArray(mod.parsed.letList) && mod.parsed.letList) || [];
    const groups = [];
    const byKey = new Map();
    for (const item of letList) {
      if (item.kind === "loop") continue;
      const st = item.fullRange && item.fullRange.start;
      const key = st ? `${st.line}:${st.character}` : item.name;
      if (!byKey.has(key)) {
        const arr = [];
        byKey.set(key, arr);
        groups.push(arr);
      }
      byKey.get(key).push(item);
    }

    for (const grp of groups) {
      const first = grp[0];
      const startOff = posToOffset(mod.lineStarts, first.fullRange && first.fullRange.start);
      const endOff = posToOffset(mod.lineStarts, first.fullRange && first.fullRange.end);
      const rawSlice = mod.rawText.slice(startOff, endOff);
      const maskedSlice = mod.masked.slice(startOff, endOff);
      const eqMatch = /^(?:let|op|actor)\s+(?:\([^)]+\)|[A-Za-z_][A-Za-z0-9_]*)\s*(?:\*=|\$=|~=|=)/.exec(rawSlice);
      const maskedBody = maskedSlice.slice(eqMatch ? eqMatch[0].length : 0);
      const callMatch = /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(maskedBody);
      if (!callMatch) continue;
      const fnDef = fnDefs.get(callMatch[1]);
      if (!fnDef) continue;

      const openIdx = callMatch[0].length - 1;
      const closeIdx = findMatchingCloseParen(maskedBody, openIdx);
      const args = splitTopLevelArgs(maskedBody.slice(openIdx + 1, closeIdx));
      if (!fnParamBindings.has(fnDef.name)) fnParamBindings.set(fnDef.name, new Map());
      const paramMap = fnParamBindings.get(fnDef.name);

      args.forEach((arg, idx) => {
        const kwm = /^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([\s\S]+)$/.exec(arg);
        const paramName = kwm ? kwm[1] : fnDef.params[idx];
        const valExpr = (kwm ? kwm[2] : arg).trim();
        if (!paramName) return;
        const idm = /^(?:stream\s*\(\s*)?([A-Za-z_][A-Za-z0-9_]*)/.exec(valExpr);
        const targetId = idm ? resolveInScope(idm[1], mod) : null;
        if (targetId) paramMap.set(paramName, targetId);
      });

      grp.forEach((item, idx) => {
        const callerId = mod.globAlias ? `${mod.globAlias}.${mod.fileStem}.${item.name}` : item.name;
        skippedIds.add(callerId);
        const retName = fnDef.returns[idx];
        const retTargetId = retName ? fnDef.mod.localNameMap.get(retName) : null;
        if (retTargetId) {
          mod.localNameMap.set(item.name, retTargetId);
          if (globalNameMap.get(item.name) === callerId) {
            globalNameMap.set(item.name, retTargetId);
          }
        }
      });
    }
  }
  return { fnParamBindings, skippedIds };
}

function groupComputedCols(computedCols) {
  const byKey = new Map();
  for (const c of computedCols) {
    const key = c.opName ? `${c.line}::${c.opName}` : `col::${c.line}::${c.name}`;
    if (!byKey.has(key)) byKey.set(key, []);
    byKey.get(key).push(c);
  }
  return Array.from(byKey.values());
}

module.exports = {
  TLANE_NON_OP_CALLS, buildLineStarts, posToOffset, rangeContains, classifyNodeStatus,
  parseTuneAndPlace, readColumnExpr, collectBodyDeps, findGroupForItem,
  parseFnSignatures, resolveFnCalls, groupComputedCols,
};
