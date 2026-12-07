"use strict";

const vscode = require("vscode");
const { layoutDag } = require("./layout");

function classifyNodeStatus(nodeName, _columns, planState) {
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
      if (st === "Error" || st === "Failed" || (entry.errors && entry.errors > 0)) counts.error++;
      else if (st === "StaleOp" || st === "StaleRecipe" || st === "Stale") counts.stale++;
      else if (st === "New") counts.fresh++;
      else if (st === "Cached") counts.cached++;
      if (entry.reason && reasons.length < 3) reasons.push(`${entry.node}: ${entry.reason}`);
    }
  }

  let status = "unknown";
  if (counts.error > 0) status = "error";
  else if (counts.stale > 0) status = "stale";
  else if (counts.fresh > 0) status = "new";
  else if (counts.cached > 0) status = "cached";
  return { status, reason: reasons.join(" · "), counts };
}

/**
 * Pass-through compiler graph transform:
 * - Mirrors `.tlane` code 1-to-1: 1 box per `let`/actor, computed columns live inside their
 *   table (`col $= op`), file containers match `.tlane` filenames.
 * - Preserves exact `column -> column` (`outCol:* -> inCol:*`) edges from `fg/graph`.
 */
function buildUnifiedGraph(rawNodes, rawEdges) {
  const nodeById = new Map(rawNodes.map((n) => [n.id, n]));
  const nodes = rawNodes.map((n) => ({ ...n }));
  const seen = new Set();
  const edges = [];

  for (const e of rawEdges) {
    const from = e.from;
    const to = e.to;
    const fromPort = e.fromPort || null;
    const toPort = e.toPort || null;
    if (!from || !to || from === to || !nodeById.has(from) || !nodeById.has(to)) continue;
    const key = `${from}|${fromPort || ""}|${to}|${toPort || ""}`;
    if (seen.has(key)) continue;
    seen.add(key);
    edges.push({
      from,
      to,
      fromPort,
      toPort,
      depKind: e.depKind || "ref",
      isBackEdge: false,
    });
  }

  return { nodes, edges };
}

async function extractPipelineGraph(_parsed, _rawText, planState, opts = {}) {
  const filePath = opts.filePath;
  const lsp = typeof opts.getLspClient === "function" ? opts.getLspClient() : null;
  if (!filePath || !lsp || !lsp.isReady()) {
    throw new Error("fg lsp is not ready yet — wait a moment and try again.");
  }

  const raw = await lsp.request("fg/graph", {
    uri: vscode.Uri.file(filePath).toString(),
    file: filePath,
  });
  if (!raw || !Array.isArray(raw.nodes)) {
    throw new Error("fg lsp returned an empty graph.");
  }

  const enrichedNodes = raw.nodes.map((n) => {
    const planInfo = classifyNodeStatus(n.name, n.columns, planState);
    return {
      ...n,
      status: planInfo.status,
      statusReason: planInfo.reason,
      statusCounts: planInfo.counts,
    };
  });
  const rawEdges = Array.isArray(raw.edges) ? raw.edges : [];
  const { nodes, edges } = buildUnifiedGraph(enrichedNodes, rawEdges);

  return layoutDag(nodes, edges, {
    fileGroups: Array.isArray(raw.fileGroups) ? raw.fileGroups : [],
    groups: Array.isArray(raw.groups) ? raw.groups : [],
  });
}

module.exports = { extractPipelineGraph, classifyNodeStatus, buildUnifiedGraph };
