"use strict";

const NODE_W = 272;
const CONTAINER_HEADER_H = 34;
const CONTAINER_PAD = 18;
const INNER_COL_GAP = 84;
const INNER_ROW_GAP = 32;
const OUTER_COL_GAP = 108;
const OUTER_ROW_GAP = 42;
const MARGIN_X = 64;
const MARGIN_Y = 64;

function estimateNodeHeight(n) {
  const HEADER_H = 30;
  const hasComputed = (n.columns || []).some((c) => c.isComputed);
  const OP_BAR_H = n.kind !== "op" && !hasComputed && n.ops && n.ops.length > 0 ? 24 : 0;
  const SOCKET_ROW_H = 20;
  const PAD_TOP = 8;
  const PAD_BOT = 10;
  const MAX_VIS_COLS = 64;

  const inCount = Math.max(0, n.inDegree || 0);
  const colCount = (n.columns || []).length;
  const visCols = Math.min(colCount, MAX_VIS_COLS);
  const outCount = n.kind === "op" && visCols > 0 ? visCols : 1 + visCols;
  const hasMoreFooter = colCount > MAX_VIS_COLS ? 22 : 0;
  const rows = Math.max(1, inCount, outCount);

  return HEADER_H + OP_BAR_H + PAD_TOP + rows * SOCKET_ROW_H + hasMoreFooter + PAD_BOT;
}

function runSugiyama(items, edgeList, opts) {
  const { colGap, rowGap, marginX, marginY, sweeps = 8 } = opts;
  if (!items.length) return { width: 0, height: 0, layers: [] };

  const itemById = new Map(items.map((it) => [it.id, it]));
  const outAdj = new Map(items.map((it) => [it.id, []]));
  const inAdj = new Map(items.map((it) => [it.id, []]));

  for (const e of edgeList) {
    if (!itemById.has(e.from) || !itemById.has(e.to) || e.from === e.to) continue;
    outAdj.get(e.from).push(e);
    inAdj.get(e.to).push(e);
  }

  // 1. Cycle detection (mark back-edges)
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
  for (const it of items) {
    if ((color.get(it.id) || 0) === 0) dfs(it.id);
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
  for (const it of items) {
    it.rank = computeRank(it.id);
  }

  // 3. Group into rank layers
  const maxRank = items.reduce((acc, it) => Math.max(acc, it.rank), 0);
  const layers = Array.from({ length: maxRank + 1 }, () => []);
  for (const it of items) {
    layers[it.rank].push(it);
  }

  // 4. Barycenter crossing minimization (forward & backward sweeps)
  for (let pass = 0; pass < sweeps; pass++) {
    const forward = pass % 2 === 0;
    const start = forward ? 1 : maxRank - 1;
    const end = forward ? maxRank + 1 : -1;
    const step = forward ? 1 : -1;

    for (let r = start; r !== end; r += step) {
      const refLayer = layers[r - step];
      if (!refLayer || !refLayer.length) continue;
      const posIdx = new Map(refLayer.map((it, idx) => [it.id, idx]));

      const scores = new Map();
      layers[r].forEach((it, origIdx) => {
        const rel = forward ? inAdj.get(it.id) : outAdj.get(it.id);
        let sum = 0;
        let cnt = 0;
        for (const e of rel || []) {
          if (e.isBackEdge) continue;
          const otherId = forward ? e.from : e.to;
          if (posIdx.has(otherId)) {
            sum += posIdx.get(otherId);
            cnt++;
          } else {
            // Also consider longer-span neighbors by their rank-layer index
            const other = itemById.get(otherId);
            if (other) {
              const otherLayer = layers[other.rank];
              const idx = otherLayer ? otherLayer.indexOf(other) : -1;
              if (idx >= 0) {
                sum += idx;
                cnt++;
              }
            }
          }
        }
        scores.set(it.id, cnt > 0 ? sum / cnt : origIdx);
      });

      layers[r].sort((a, b) => (scores.get(a.id) || 0) - (scores.get(b.id) || 0));
    }
  }

  // 5. Variable-width layer X positions & centered Y positions
  const layerMaxW = layers.map((layer) => layer.reduce((m, it) => Math.max(m, it.w), 0));
  const layerHeights = layers.map((layer) =>
    layer.reduce((acc, it, i) => acc + it.h + (i > 0 ? rowGap : 0), 0)
  );
  const maxColH = layerHeights.reduce((a, b) => Math.max(a, b), 0);

  let curX = marginX;
  layers.forEach((layer, r) => {
    let curY = marginY + Math.max(0, (maxColH - layerHeights[r]) / 2);
    for (const it of layer) {
      it.x = curX;
      it.y = curY;
      curY += it.h + rowGap;
    }
    curX += layerMaxW[r] + colGap;
  });

  // 6. Vertical alignment refinement (align source-only / sparse columns with neighbors)
  for (let pass = 0; pass < 2; pass++) {
    const order = pass === 0
      ? Array.from({ length: maxRank + 1 }, (_, i) => maxRank - i)
      : Array.from({ length: maxRank + 1 }, (_, i) => i);
    for (const r of order) {
      const layer = layers[r];
      if (!layer.length) continue;
      const desired = layer.map((it) => {
        const neighbors = [];
        for (const e of outAdj.get(it.id) || []) {
          if (!e.isBackEdge && itemById.has(e.to)) neighbors.push(itemById.get(e.to));
        }
        for (const e of inAdj.get(it.id) || []) {
          if (!e.isBackEdge && itemById.has(e.from)) neighbors.push(itemById.get(e.from));
        }
        if (!neighbors.length) return it.y;
        const avgCenterY =
          neighbors.reduce((s, nb) => s + nb.y + nb.h / 2, 0) / neighbors.length;
        return avgCenterY - it.h / 2;
      });

      // Apply desired Y while strictly preserving order and rowGap
      let minAllowedY = marginY;
      for (let i = 0; i < layer.length; i++) {
        const it = layer[i];
        it.y = Math.max(minAllowedY, desired[i]);
        minAllowedY = it.y + it.h + rowGap;
      }
      // Pull upward if bottom exceeded maxColH + marginY and there is slack above
      const maxBottom = marginY + maxColH;
      const last = layer[layer.length - 1];
      if (last.y + last.h > maxBottom) {
        let maxAllowedBot = maxBottom;
        for (let i = layer.length - 1; i >= 0; i--) {
          const it = layer[i];
          if (it.y + it.h > maxAllowedBot) {
            it.y = Math.max(marginY, maxAllowedBot - it.h);
          }
          maxAllowedBot = it.y - rowGap;
        }
        // Final forward sweep to ensure zero overlap if column is taller than maxColH
        let prevBot = marginY;
        for (let i = 0; i < layer.length; i++) {
          if (layer[i].y < prevBot) layer[i].y = prevBot;
          prevBot = layer[i].y + layer[i].h + rowGap;
        }
      }
    }
  }

  // Normalize so minX === marginX and minY === marginY
  let minY = Infinity;
  let maxX = 0;
  let maxY = 0;
  for (const it of items) {
    if (it.y < minY) minY = it.y;
  }
  const shiftY = Number.isFinite(minY) ? marginY - minY : 0;
  for (const it of items) {
    it.y += shiftY;
    maxX = Math.max(maxX, it.x + it.w);
    maxY = Math.max(maxY, it.y + it.h);
  }

  return { width: maxX - marginX, height: maxY - marginY, layers };
}

function layoutDag(nodes, edges, groupMetaById) {
  const nodeById = new Map(nodes.map((n) => [n.id, n]));
  const metaMap = groupMetaById instanceof Map ? groupMetaById : new Map();

  for (const n of nodes) {
    n.inDegree = 0;
    n.outDegree = 0;
  }
  for (const e of edges) {
    if (!nodeById.has(e.from) || !nodeById.has(e.to)) continue;
    nodeById.get(e.from).outDegree++;
    nodeById.get(e.to).inDegree++;
  }

  for (const n of nodes) {
    const hasComputed = (n.columns || []).some((c) => c.isComputed);
    n.w = hasComputed ? 364 : NODE_W;
    n.h = estimateNodeHeight(n);
  }

  // Build group descriptors
  const groupMembers = new Map();
  for (const n of nodes) {
    if (!n.groupId) continue;
    if (!groupMembers.has(n.groupId)) {
      const meta = metaMap.get(n.groupId);
      groupMembers.set(
        n.groupId,
        meta
          ? Object.assign({ memberIds: [], visible: true }, meta)
          : {
              id: n.groupId,
              label: n.groupLabel,
              kind: n.groupKind,
              memberIds: [],
              visible: true,
            }
      );
    }
    groupMembers.get(n.groupId).memberIds.push(n.id);
  }
  const groups = Array.from(groupMembers.values());

  // 1. Inner local Sugiyama layout for every table container
  const tableContainers = new Map();
  const nodeToContainer = new Map();
  const memberRelPos = new Map();

  for (const g of groups) {
    if (g.kind !== "table") continue;
    tableContainers.set(g.id, g);
    const memberSet = new Set(g.memberIds);
    const memberNodes = g.memberIds.map((id) => nodeById.get(id)).filter(Boolean);
    for (const m of memberNodes) nodeToContainer.set(m.id, g.id);

    const innerEdges = edges.filter((e) => memberSet.has(e.from) && memberSet.has(e.to));
    const innerItems = memberNodes.map((m) => ({ id: m.id, w: m.w, h: m.h, node: m }));
    const res = runSugiyama(innerItems, innerEdges, {
      colGap: INNER_COL_GAP,
      rowGap: INNER_ROW_GAP,
      marginX: 0,
      marginY: 0,
      sweeps: 8,
    });

    g.w = res.width + CONTAINER_PAD * 2;
    g.h = CONTAINER_HEADER_H + CONTAINER_PAD + res.height + CONTAINER_PAD;
    for (const it of innerItems) {
      it.node.localRank = it.rank;
      memberRelPos.set(it.id, {
        rx: CONTAINER_PAD + it.x,
        ry: CONTAINER_HEADER_H + CONTAINER_PAD + it.y,
      });
    }
  }

  // 2. Outer macro Sugiyama layout (containers + standalone nodes)
  const macroItems = [];
  for (const g of tableContainers.values()) {
    macroItems.push({ id: g.id, w: g.w, h: g.h, isContainer: true, group: g });
  }
  for (const n of nodes) {
    if (nodeToContainer.has(n.id)) continue;
    macroItems.push({ id: n.id, w: n.w, h: n.h, isContainer: false, node: n });
  }

  const macroEdgeMap = new Map();
  const macroEdges = [];
  for (const e of edges) {
    if (!nodeById.has(e.from) || !nodeById.has(e.to)) continue;
    const fromMacro = nodeToContainer.get(e.from) || e.from;
    const toMacro = nodeToContainer.get(e.to) || e.to;
    if (fromMacro === toMacro) continue;
    const key = `${fromMacro}->${toMacro}`;
    if (!macroEdgeMap.has(key)) {
      const me = { from: fromMacro, to: toMacro, isBackEdge: false, rawEdges: [e] };
      macroEdgeMap.set(key, me);
      macroEdges.push(me);
    } else {
      macroEdgeMap.get(key).rawEdges.push(e);
    }
  }

  runSugiyama(macroItems, macroEdges, {
    colGap: OUTER_COL_GAP,
    rowGap: OUTER_ROW_GAP,
    marginX: MARGIN_X,
    marginY: MARGIN_Y,
    sweeps: 8,
  });

  for (const me of macroEdges) {
    if (me.isBackEdge) {
      for (const e of me.rawEdges) e.isBackEdge = true;
    }
  }

  // 3. Commit final positions & shift container members
  for (const it of macroItems) {
    if (it.isContainer) {
      const g = it.group;
      g.x = it.x;
      g.y = it.y;
      g.rank = it.rank;
      g.visible = true;
      for (const mid of g.memberIds) {
        const m = nodeById.get(mid);
        const rel = memberRelPos.get(mid);
        if (!m || !rel) continue;
        m.x = g.x + rel.rx;
        m.y = g.y + rel.ry;
        m.rank = it.rank;
      }
    } else {
      it.node.x = it.x;
      it.node.y = it.y;
      it.node.rank = it.rank;
    }
  }

  // 4. Compute bounds for non-table groups (loop / fn)
  for (const g of groups) {
    if (g.kind === "table") continue;
    let minX = Infinity;
    let minY = Infinity;
    let maxX = -Infinity;
    let maxY = -Infinity;
    let cnt = 0;
    for (const id of g.memberIds) {
      const m = nodeById.get(id);
      if (!m) continue;
      minX = Math.min(minX, m.x);
      minY = Math.min(minY, m.y);
      maxX = Math.max(maxX, m.x + m.w);
      maxY = Math.max(maxY, m.y + m.h);
      cnt++;
    }
    if (cnt > 0) {
      g.x = minX - 20;
      g.y = minY - 36;
      g.w = maxX - minX + 40;
      g.h = maxY - minY + 54;
      g.visible = true;
    } else {
      g.visible = false;
    }
  }

  const totalW =
    macroItems.length > 0
      ? macroItems.reduce((acc, it) => Math.max(acc, it.x + it.w), 0) + MARGIN_X
      : 600;
  const totalH =
    macroItems.length > 0
      ? macroItems.reduce((acc, it) => Math.max(acc, it.y + it.h), 0) + MARGIN_Y
      : 400;

  return { nodes, edges, groups, bounds: { width: totalW, height: totalH } };
}

module.exports = { layoutDag, estimateNodeHeight, runSugiyama };
