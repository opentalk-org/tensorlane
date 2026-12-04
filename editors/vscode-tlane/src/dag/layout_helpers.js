"use strict";

const COMPONENT_GAP_X = 64;
const COMPONENT_GAP_Y = 48;
const MAX_VIS_COLS = 64;
const MOD_SUB_H = 15;

const isTableKind = (n) =>
  Boolean(n && (n.kind === "editable" || n.kind === "table" || n.kind === "loop" || n.isEditableRoot));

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
  "elk.layered.thoroughness": "20",
  "elk.layered.layering.strategy": "NETWORK_SIMPLEX",
  "elk.layered.nodePlacement.strategy": "BRANDES_KOEPF",
  "elk.layered.nodePlacement.bk.fixedAlignment": "BALANCED",
  "elk.layered.nodePlacement.favorStraightEdges": "true",
};

const round2 = (v) => Math.round(v * 100) / 100;

function computeNodeBox(n, inCount, hasPrimaryOut) {
  const modH = n.moduleName ? MOD_SUB_H : 0;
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
  const padTop = 8;
  const rowH = 20;
  const padBot = 10;
  const bodyStartY = headerH + modH + padTop;
  if (isTableKind(n)) {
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

module.exports = {
  MAX_VIS_COLS,
  MOD_SUB_H,
  isTableKind,
  ELK_OPTIONS,
  round2,
  computeNodeBox,
  markBackEdges,
  extractEdgeRoutes,
  packComponents,
};
