// -------------------------------------------------------------------------
// Client-side Two-Level Sugiyama Layout, Collapse/Expand & Camera Controls
// -------------------------------------------------------------------------
function runSugiyamaClient(items, edgeList, opts) {
  const { colGap, rowGap, marginX, marginY, sweeps = 8 } = opts;
  if (!items.length) return { width: 0, height: 0 };

  const itemById = new Map(items.map((it) => [it.id, it]));
  const outAdj = new Map(items.map((it) => [it.id, []]));
  const inAdj = new Map(items.map((it) => [it.id, []]));

  for (const e of edgeList) {
    if (!itemById.has(e.from) || !itemById.has(e.to) || e.from === e.to) continue;
    outAdj.get(e.from).push(e);
    inAdj.get(e.to).push(e);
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
  for (const it of items) {
    if ((color.get(it.id) || 0) === 0) dfs(it.id);
  }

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
  for (const it of items) it.rank = computeRank(it.id);

  const maxRank = items.reduce((acc, it) => Math.max(acc, it.rank), 0);
  const layers = Array.from({ length: maxRank + 1 }, () => []);
  for (const it of items) layers[it.rank].push(it);

  for (let pass = 0; pass < sweeps; pass++) {
    const forward = pass % 2 === 0;
    const start = forward ? 1 : maxRank - 1;
    const end = forward ? maxRank + 1 : -1;
    const step = forward ? 1 : -1;
    for (let r = start; r !== end; r += step) {
      const refLayer = layers[r - step];
      if (!refLayer || !refLayer.length) continue;
      const posIdx = new Map(refLayer.map((it, i) => [it.id, i]));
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
            const other = itemById.get(otherId);
            if (other) {
              const idx = layers[other.rank] ? layers[other.rank].indexOf(other) : -1;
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

  // Vertical alignment refinement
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
        const avgY = neighbors.reduce((s, nb) => s + nb.y + nb.h / 2, 0) / neighbors.length;
        return avgY - it.h / 2;
      });

      let minY = marginY;
      for (let i = 0; i < layer.length; i++) {
        layer[i].y = Math.max(minY, desired[i]);
        minY = layer[i].y + layer[i].h + rowGap;
      }
      const maxBot = marginY + maxColH;
      const last = layer[layer.length - 1];
      if (last.y + last.h > maxBot) {
        let cap = maxBot;
        for (let i = layer.length - 1; i >= 0; i--) {
          if (layer[i].y + layer[i].h > cap) layer[i].y = Math.max(marginY, cap - layer[i].h);
          cap = layer[i].y - rowGap;
        }
        let prevBot = marginY;
        for (let i = 0; i < layer.length; i++) {
          if (layer[i].y < prevBot) layer[i].y = prevBot;
          prevBot = layer[i].y + layer[i].h + rowGap;
        }
      }
    }
  }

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
  return { width: maxX - marginX, height: maxY - marginY };
}

function runAutoLayout() {
  userPositions.clear();
  if (!nodes.length) return;

  for (const n of nodes) computeNodeSocketsAndSize(n);

  const memberRelPos = new Map();
  for (const g of containerById.values()) {
    if (collapsedContainers.has(g.id)) {
      g.w = COLLAPSED_CONTAINER_W;
      g.h = COLLAPSED_CONTAINER_H;
      continue;
    }
    const memberSet = new Set(g.memberIds || []);
    const memberNodes = (g.memberIds || []).map((id) => nodeMap.get(id)).filter(Boolean);
    const innerEdges = edges
      .filter((e) => memberSet.has(e.from) && memberSet.has(e.to))
      .map((e) => ({ from: e.from, to: e.to, isBackEdge: false }));
    const innerItems = memberNodes.map((m) => ({ id: m.id, w: m.w, h: m.h, node: m }));
    const res = runSugiyamaClient(innerItems, innerEdges, {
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

  const macroItems = [];
  for (const g of containerById.values()) {
    macroItems.push({ id: g.id, w: g.w, h: g.h, isContainer: true, group: g });
  }
  for (const n of nodes) {
    if (nodeToContainer.has(n.id)) continue;
    macroItems.push({ id: n.id, w: n.w, h: n.h, isContainer: false, node: n });
  }

  const macroEdgeSet = new Set();
  const macroEdges = [];
  for (const e of edges) {
    if (!nodeMap.has(e.from) || !nodeMap.has(e.to)) continue;
    const fm = nodeToContainer.get(e.from) || e.from;
    const tm = nodeToContainer.get(e.to) || e.to;
    if (fm === tm) continue;
    const k = fm + "->" + tm;
    if (!macroEdgeSet.has(k)) {
      macroEdgeSet.add(k);
      macroEdges.push({ from: fm, to: tm, isBackEdge: false });
    }
  }

  runSugiyamaClient(macroItems, macroEdges, {
    colGap: OUTER_COL_GAP,
    rowGap: OUTER_ROW_GAP,
    marginX: 64,
    marginY: 64,
    sweeps: 8,
  });

  for (const it of macroItems) {
    if (it.isContainer) {
      const g = it.group;
      g.x = it.x;
      g.y = it.y;
      g.rank = it.rank;
      for (const mid of g.memberIds || []) {
        const m = nodeMap.get(mid);
        if (!m) continue;
        const rel = memberRelPos.get(mid);
        if (rel) {
          m.x = g.x + rel.rx;
          m.y = g.y + rel.ry;
        }
        m.rank = it.rank;
      }
    } else {
      it.node.x = it.x;
      it.node.y = it.y;
      it.node.rank = it.rank;
    }
  }

  updateAllNodeGeometry();
  scheduleRender();
}

function updateToggleTablesBtn() {
  if (!toggleTablesBtn) return;
  const total = containerById.size;
  if (total === 0) {
    toggleTablesBtn.style.display = "none";
    return;
  }
  toggleTablesBtn.style.display = "";
  const allCollapsed = collapsedContainers.size >= total;
  toggleTablesBtn.textContent = allCollapsed ? "Expand Tables" : "Collapse Tables";
  toggleTablesBtn.classList.toggle("active", allCollapsed);
}

function toggleContainerCollapse(containerId) {
  if (!containerById.has(containerId)) return;
  if (collapsedContainers.has(containerId)) collapsedContainers.delete(containerId);
  else collapsedContainers.add(containerId);
  updateToggleTablesBtn();
  runAutoLayout();
}

function toggleAllContainers() {
  const total = containerById.size;
  if (total === 0) return;
  if (collapsedContainers.size >= total) {
    collapsedContainers.clear();
  } else {
    for (const id of containerById.keys()) collapsedContainers.add(id);
  }
  updateToggleTablesBtn();
  runAutoLayout();
  fitToView();
}

function loadGraph(data, preservePositions) {
  rawGraph = data || { nodes: [], edges: [], groups: [] };
  nodes = (rawGraph.nodes || []).map((n) => {
    const copy = Object.assign({}, n);
    if (preservePositions && userPositions.has(copy.id)) {
      const pos = userPositions.get(copy.id);
      copy.x = pos.x;
      copy.y = pos.y;
    }
    return copy;
  });
  edges = (rawGraph.edges || []).map((e) => Object.assign({}, e));
  groups = (rawGraph.groups || []).map((g) => Object.assign({}, g));

  nodeMap = new Map(nodes.map((n) => [n.id, n]));
  containerById = new Map();
  nodeToContainer = new Map();
  for (const g of groups) {
    if (g.kind === "table") {
      containerById.set(g.id, g);
      for (const mid of g.memberIds || []) nodeToContainer.set(mid, g.id);
    }
  }

  incomingByNode = new Map(nodes.map((n) => [n.id, []]));
  outgoingByNode = new Map(nodes.map((n) => [n.id, []]));
  for (const e of edges) {
    if (!nodeMap.has(e.from) || !nodeMap.has(e.to)) continue;
    outgoingByNode.get(e.from).push(e);
    incomingByNode.get(e.to).push(e);
  }

  updateAllNodeGeometry();
  updateToggleTablesBtn();
  updateHudCounts();
  applySearchFilter();
  emptyOverlay.classList.toggle("visible", nodes.length === 0);
  nodeCountBadge.textContent = nodes.length ? nodes.length + " nodes · " + edges.length + " wires" : "";
  scheduleRender();
}
