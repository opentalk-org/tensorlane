// -------------------------------------------------------------------------
// Flat Graph Loading & ELK Layout Restoration
// -------------------------------------------------------------------------
function runAutoLayout() {
  userPositions.clear();
  collapsedNodes.clear();
  if (!rawGraph || !rawGraph.nodes) return;
  loadGraph(rawGraph, false);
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
  incomingByNode = new Map(nodes.map((n) => [n.id, []]));
  outgoingByNode = new Map(nodes.map((n) => [n.id, []]));

  for (const e of edges) {
    if (!nodeMap.has(e.from) || !nodeMap.has(e.to)) continue;
    outgoingByNode.get(e.from).push(e);
    incomingByNode.get(e.to).push(e);
  }

  updateAllNodeGeometry();
  updateHudCounts();
  applySearchFilter();
  emptyOverlay.classList.toggle("visible", nodes.length === 0);
  nodeCountBadge.textContent = nodes.length ? nodes.length + " nodes · " + edges.length + " wires" : "";
  scheduleRender();
}
