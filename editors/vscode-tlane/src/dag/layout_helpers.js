"use strict";

const crypto = require("crypto");

const COMPONENT_GAP_X = 64;
const COMPONENT_GAP_Y = 48;
const MAX_VIS_COLS = 64;
const MOD_SUB_H = 15;
const FILE_PADDING = "[top=38,left=20,bottom=20,right=20]";
const GROUP_PADDING = "[top=34,left=16,bottom=16,right=16]";
const ELK_GROUP_PREFIX = "__grp__:";

const isTableKind = (n) =>
  Boolean(n && (n.kind === "editable" || n.kind === "table" || n.kind === "loop" || n.isEditableRoot));

const hasColumnRows = (n) =>
  isTableKind(n) || Boolean(n && n.kind === "view" && n.columns && n.columns.length > 0);

const ELK_OPTIONS = {
  "elk.algorithm": "layered",
  "elk.direction": "RIGHT",
  "elk.edgeRouting": "ORTHOGONAL",
  "elk.layered.mergeEdges": "false",
  "elk.hierarchyHandling": "INCLUDE_CHILDREN",
  "elk.spacing.nodeNode": "24",
  "elk.spacing.edgeNode": "18",
  "elk.spacing.edgeEdge": "12",
  "elk.layered.spacing.nodeNodeBetweenLayers": "56",
  "elk.layered.spacing.edgeNodeBetweenLayers": "18",
  "elk.layered.spacing.edgeEdgeBetweenLayers": "12",
  "elk.layered.crossingMinimization.strategy": "LAYER_SWEEP",
  "elk.layered.crossingMinimization.greedySwitch.type": "TWO_SIDED",
  "elk.layered.thoroughness": "7",
  "elk.layered.layering.strategy": "NETWORK_SIMPLEX",
  "elk.layered.nodePlacement.strategy": "BRANDES_KOEPF",
  "elk.layered.nodePlacement.bk.fixedAlignment": "BALANCED",
  "elk.layered.nodePlacement.favorStraightEdges": "true",
};

function buildElkOptions(nodeCount, isPrelim) {
  let thoroughness = "7";
  if (isPrelim) thoroughness = nodeCount > 60 ? "1" : "3";
  else if (nodeCount > 140) thoroughness = "1";
  else if (nodeCount > 60) thoroughness = "3";
  const greedySwitch = nodeCount > 120 ? "OFF" : isPrelim ? "ONE_SIDED" : "TWO_SIDED";
  return {
    ...ELK_OPTIONS,
    "elk.layered.thoroughness": thoroughness,
    "elk.layered.crossingMinimization.greedySwitch.type": greedySwitch,
  };
}

const GRAPH_CACHE_MAX = 8;
const graphCache = new Map();

function computeGraphCacheKey(modules, planState) {
  const h = crypto.createHash("sha1");
  for (const mod of modules) {
    h.update(mod.filePath || "");
    h.update("\0");
    h.update(mod.rawText || "");
    h.update("\0");
  }
  h.update(planState ? JSON.stringify(planState) : "");
  return h.digest("hex");
}

function getCachedGraph(key) {
  if (!graphCache.has(key)) return null;
  const val = graphCache.get(key);
  graphCache.delete(key);
  graphCache.set(key, val);
  return val;
}

function setCachedGraph(key, value) {
  if (graphCache.has(key)) graphCache.delete(key);
  graphCache.set(key, value);
  if (graphCache.size > GRAPH_CACHE_MAX) {
    const oldest = graphCache.keys().next().value;
    graphCache.delete(oldest);
  }
}

const round2 = (v) => Math.round(v * 100) / 100;

function computeNodeBox(n, inCount, hasPrimaryOut) {
  const modH = 0;
  if (n.kind === "op") {
    const headerH = 28;
    const tuneH = n.tuningBadges && n.tuningBadges.length > 0 ? 22 : 0;
    const padTop = 6;
    const rowH = 19;
    const padBot = 8;
    const rows = Math.max(1, inCount);
    const bodyStartY = headerH + modH + tuneH + padTop;
    return {
      w: 236,
      h: bodyStartY + rows * rowH + padBot,
      bodyStartY,
      rowH,
      topRows: 0,
    };
  }
  const headerH = 30;
  const badgeH = n.kind === "view" && n.sqlBadges && n.sqlBadges.length > 0 ? 22 : 0;
  const padTop = 8;
  const rowH = 20;
  const padBot = 10;
  const bodyStartY = headerH + modH + badgeH + padTop;
  if (hasColumnRows(n)) {
    const colCount = (n.columns || []).length;
    const visCols = Math.min(colCount, MAX_VIS_COLS);
    const topRows = Math.max(inCount, hasPrimaryOut ? 1 : 0);
    const totalRows = Math.max(1, topRows + visCols);
    const moreH = colCount > MAX_VIS_COLS ? 22 : 0;
    return {
      w: 256,
      h: bodyStartY + totalRows * rowH + moreH + padBot,
      bodyStartY,
      rowH,
      topRows,
    };
  }
  const rows = Math.max(1, inCount, 1);
  return {
    w: 248,
    h: bodyStartY + rows * rowH + padBot,
    bodyStartY,
    rowH,
    topRows: 0,
  };
}

function markBackEdges(nodes, edges) {
  const outAdj = new Map(nodes.map((n) => [n.id, []]));
  for (const e of edges) {
    if (outAdj.has(e.from) && outAdj.has(e.to) && e.from !== e.to) {
      outAdj.get(e.from).push(e);
    }
  }
  const color = new Map();
  function dfs(u) {
    color.set(u, 1);
    for (const e of outAdj.get(u) || []) {
      const c = color.get(e.to) || 0;
      if (c === 1) e.isBackEdge = true;
      else if (c === 0) dfs(e.to);
    }
    color.set(u, 2);
  }
  for (const n of nodes) {
    if ((color.get(n.id) || 0) === 0) dfs(n.id);
  }
}

function extractEdgeRoutes(root) {
  const offsets = new Map([[root.id, { x: 0, y: 0 }]]);
  const allEdges = [];
  const visit = (node, offset) => {
    if (node.edges) allEdges.push(...node.edges);
    for (const child of node.children || []) {
      const abs = { x: offset.x + (child.x || 0), y: offset.y + (child.y || 0) };
      offsets.set(child.id, abs);
      visit(child, abs);
    }
  };
  visit(root, { x: 0, y: 0 });

  const routes = new Map();
  for (const edge of allEdges) {
    const off = offsets.get(edge.container || root.id) || { x: 0, y: 0 };
    const pts = [];
    for (const sec of edge.sections || []) {
      const raw = [sec.startPoint, ...(sec.bendPoints || []), sec.endPoint];
      for (const p of raw) {
        const pt = { x: round2(p.x + off.x), y: round2(p.y + off.y) };
        const prev = pts[pts.length - 1];
        if (!prev || Math.hypot(pt.x - prev.x, pt.y - prev.y) > 0.05) {
          pts.push(pt);
        }
      }
    }
    routes.set(edge.id, pts);
  }
  return routes;
}

/** 2D shelf-packing of disconnected components targeting ~1.65:1 widescreen. */
function packComponents(components) {
  if (components.length <= 1) {
    return components.map((c) => ({ component: c, ox: 0, oy: 0 }));
  }
  const ordered = [...components].sort(
    (a, b) => b.nodeCount - a.nodeCount || b.width - a.width || a.key.localeCompare(b.key)
  );
  const maxWidth = Math.max(...ordered.map((c) => c.width));
  const totalArea = ordered.reduce(
    (sum, c) => sum + (c.width + COMPONENT_GAP_X) * (c.height + COMPONENT_GAP_Y),
    0
  );
  const targetWidth = Math.max(maxWidth, Math.sqrt(totalArea * 1.65));

  const shelves = [];
  const placed = [];
  for (const comp of ordered) {
    let chosen = null;
    for (const shelf of shelves) {
      const fitsWidth = shelf.cursorX + COMPONENT_GAP_X + comp.width <= targetWidth;
      const similarHeight = comp.height <= shelf.height * 1.25;
      if (fitsWidth && similarHeight) {
        chosen = shelf;
        break;
      }
    }
    if (chosen) {
      const ox = chosen.cursorX + COMPONENT_GAP_X;
      placed.push({ component: comp, ox, oy: chosen.y });
      chosen.cursorX = ox + comp.width;
      chosen.height = Math.max(chosen.height, comp.height);
    } else {
      const last = shelves[shelves.length - 1];
      const y = last ? last.y + last.height + COMPONENT_GAP_Y : 0;
      const shelf = { y, height: comp.height, cursorX: comp.width };
      shelves.push(shelf);
      placed.push({ component: comp, ox: 0, oy: y });
    }
  }
  return placed;
}

function buildComponentGroups(compNodes) {
  const fileGroups = new Map();
  const subGroups = new Map();

  for (const n of compNodes) {
    if (n.fileGroupId) {
      if (!fileGroups.has(n.fileGroupId)) {
        fileGroups.set(n.fileGroupId, {
          id: n.fileGroupId,
          elkId: ELK_GROUP_PREFIX + n.fileGroupId,
          label: n.fileGroupLabel || n.fileGroupId,
          kind: "file",
          parentGroupId: null,
          memberIds: [],
          childGroupIds: [],
        });
      }
      fileGroups.get(n.fileGroupId).memberIds.push(n.id);
    }
    if (n.groupId) {
      const parentId = n.fileGroupId || null;
      if (!subGroups.has(n.groupId)) {
        subGroups.set(n.groupId, {
          id: n.groupId,
          elkId: ELK_GROUP_PREFIX + n.groupId,
          label: n.groupLabel || n.groupId,
          kind: n.groupKind || "fn",
          parentGroupId: parentId,
          memberIds: [],
        });
      } else if (subGroups.get(n.groupId).parentGroupId !== parentId) {
        subGroups.get(n.groupId).parentGroupId = null;
      }
      subGroups.get(n.groupId).memberIds.push(n.id);
    }
  }

  for (const sg of subGroups.values()) {
    if (sg.parentGroupId && fileGroups.has(sg.parentGroupId)) {
      fileGroups.get(sg.parentGroupId).childGroupIds.push(sg.id);
    } else {
      sg.parentGroupId = null;
    }
  }

  const allGroups = [...fileGroups.values(), ...subGroups.values()];
  return { fileGroups, subGroups, allGroups };
}

function assembleElkHierarchy(compNodes, elkLeafById, groupInfo) {
  const { fileGroups, subGroups } = groupInfo;
  const subCompoundById = new Map();

  for (const sg of subGroups.values()) {
    const children = [];
    for (const id of sg.memberIds) {
      const leaf = elkLeafById.get(id);
      if (leaf) children.push(leaf);
    }
    if (children.length > 0) {
      subCompoundById.set(sg.id, {
        id: sg.elkId,
        layoutOptions: { "elk.padding": GROUP_PADDING },
        children,
      });
    }
  }

  const rootChildren = [];
  for (const fg of fileGroups.values()) {
    const children = [];
    for (const sgId of fg.childGroupIds) {
      const subNode = subCompoundById.get(sgId);
      if (subNode) children.push(subNode);
    }
    for (const n of compNodes) {
      if (n.fileGroupId === fg.id && !n.groupId) {
        const leaf = elkLeafById.get(n.id);
        if (leaf) children.push(leaf);
      }
    }
    if (children.length > 0) {
      rootChildren.push({
        id: fg.elkId,
        layoutOptions: { "elk.padding": FILE_PADDING },
        children,
      });
    }
  }

  for (const sg of subGroups.values()) {
    if (!sg.parentGroupId) {
      const subNode = subCompoundById.get(sg.id);
      if (subNode) rootChildren.push(subNode);
    }
  }

  for (const n of compNodes) {
    if (!n.fileGroupId && !n.groupId) {
      const leaf = elkLeafById.get(n.id);
      if (leaf) rootChildren.push(leaf);
    }
  }

  return rootChildren;
}

function collectPortOrder(elkNode, outMap) {
  for (const child of elkNode.children || []) {
    if (child.ports && child.ports.length) {
      const m = new Map();
      for (const p of child.ports) m.set(p.id, p.y || 0);
      outMap.set(child.id, m);
    }
    if (child.children && child.children.length) {
      collectPortOrder(child, outMap);
    }
  }
}

function collectAbsoluteBoxes(elkNode, offset, outMap) {
  for (const child of elkNode.children || []) {
    const absX = offset.x + (child.x || 0);
    const absY = offset.y + (child.y || 0);
    outMap.set(child.id, {
      x: absX,
      y: absY,
      w: child.width || 0,
      h: child.height || 0,
    });
    if (child.children && child.children.length) {
      collectAbsoluteBoxes(child, { x: absX, y: absY }, outMap);
    }
  }
}

module.exports = {
  MAX_VIS_COLS,
  MOD_SUB_H,
  isTableKind,
  hasColumnRows,
  ELK_OPTIONS,
  buildElkOptions,
  computeGraphCacheKey,
  getCachedGraph,
  setCachedGraph,
  round2,
  computeNodeBox,
  markBackEdges,
  extractEdgeRoutes,
  packComponents,
  buildComponentGroups,
  assembleElkHierarchy,
  collectPortOrder,
  collectAbsoluteBoxes,
};
