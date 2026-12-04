"use strict";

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
  "place",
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

function parseTuneAndPlace(rawText) {
  const map = new Map();
  const stmtRe = /^\s*(tune|place)\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/gm;
  let m;
  while ((m = stmtRe.exec(rawText)) !== null) {
    const opName = m[2];
    const openIdx = stmtRe.lastIndex - 1;
    let depth = 0;
    let closeIdx = openIdx;
    for (let i = openIdx; i < rawText.length; i++) {
      const ch = rawText[i];
      if (ch === "(") depth++;
      else if (ch === ")") {
        depth--;
        if (depth === 0) {
          closeIdx = i;
          break;
        }
      }
    }
    const args = rawText.slice(openIdx + 1, closeIdx);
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

function collectBodyDeps(rawBody, maskedBody, nodeNames, selfName) {
  const deps = new Map();
  let m;

  const sqlInterpRe = /\$\{\s*([A-Za-z_][A-Za-z0-9_]*)(?:@"[^"]*")?\s*\}/g;
  while ((m = sqlInterpRe.exec(rawBody)) !== null) {
    if (nodeNames.has(m[1]) && m[1] !== selfName) deps.set(m[1], "sql");
  }

  const streamRefRe = /\bstream\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)/g;
  while ((m = streamRefRe.exec(maskedBody)) !== null) {
    if (nodeNames.has(m[1]) && m[1] !== selfName) deps.set(m[1], "stream");
  }

  const fromRefRe = /\bfrom\s+([A-Za-z_][A-Za-z0-9_]*)/g;
  while ((m = fromRefRe.exec(maskedBody)) !== null) {
    if (nodeNames.has(m[1]) && m[1] !== selfName && !deps.has(m[1])) deps.set(m[1], "from");
  }

  const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = identRe.exec(maskedBody)) !== null) {
    const ref = m[1];
    if (!nodeNames.has(ref) || ref === selfName) continue;
    let prevIdx = m.index - 1;
    while (prevIdx >= 0 && (maskedBody[prevIdx] === " " || maskedBody[prevIdx] === "\t")) prevIdx--;
    if (prevIdx >= 0 && maskedBody[prevIdx] === ".") continue;
    if (!deps.has(ref)) deps.set(ref, "ref");
  }
  return deps;
}

function findGroupForItem(item, loopEntries, fns) {
  for (const lp of loopEntries) {
    if (lp.name !== item.name && rangeContains(lp.fullRange, item.fullRange)) {
      return { groupId: `loop:${lp.name}`, groupLabel: `loop ${lp.name}`, groupKind: "loop" };
    }
  }
  for (const fnItem of fns) {
    if (rangeContains(fnItem.fullRange, item.fullRange)) {
      return { groupId: `fn:${fnItem.name}`, groupLabel: `fn ${fnItem.name}()`, groupKind: "fn" };
    }
  }
  return { groupId: null, groupLabel: null, groupKind: null };
}

module.exports = {
  TLANE_NON_OP_CALLS,
  buildLineStarts,
  posToOffset,
  rangeContains,
  classifyNodeStatus,
  parseTuneAndPlace,
  readColumnExpr,
  collectBodyDeps,
  findGroupForItem,
};
