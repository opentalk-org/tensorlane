"use strict";

const ELK = require("elkjs/lib/elk.bundled.js");
const {
  MAX_VIS_COLS,
  isTableKind,
  ELK_OPTIONS,
  round2,
  computeNodeBox,
  markBackEdges,
  extractEdgeRoutes,
  packComponents,
} = require("./layout_helpers");

const elk = new ELK();
const MARGIN_X = 64;
const MARGIN_Y = 64;

async function layoutComponent(compNodes, compEdges, edgeIndexMap) {
  const compNodeById = new Map(compNodes.map((n) => [n.id, n]));
  const visColSets = new Map();
  for (const n of compNodes) {
    if (isTableKind(n)) {
      visColSets.set(n.id, new Set((n.columns || []).slice(0, MAX_VIS_COLS).map((c) => c.name)));
    }
  }

  const inEdgesByNode = new Map(compNodes.map((n) => [n.id, []]));
  const outEdgesByNode = new Map(compNodes.map((n) => [n.id, []]));
  for (const e of compEdges) {
    inEdgesByNode.get(e.to).push(e);
    outEdgesByNode.get(e.from).push(e);
  }

  const outPortKey = (e) => {
    const src = compNodeById.get(e.from);
    if (src && isTableKind(src) && e.fromPort && e.fromPort.startsWith("outCol:")) {
      const colName = e.fromPort.slice(7);
      if (visColSets.get(e.from).has(colName)) return `out:${e.from}:outCol:${colName}`;
    }
    return `out:${e.from}:__primary__`;
  };
  const inPortKey = (e) => {
    const dst = compNodeById.get(e.to);
    if (dst && isTableKind(dst) && e.toPort && e.toPort.startsWith("inCol:")) {
      const colName = e.toPort.slice(6);
      if (visColSets.get(e.to).has(colName)) return `in:${e.to}:inCol:${colName}`;
    }
    return `in:${e.to}:e${edgeIndexMap.get(e)}`;
  };

  let needsPortOpt = false;
  const buildTree = (fixedPos, portOrder) => {
    const children = compNodes.map((n) => {
      const allIns = inEdgesByNode.get(n.id) || [];
      const allOuts = outEdgesByNode.get(n.id) || [];
      const isTbl = isTableKind(n);
      const visCols = isTbl ? (n.columns || []).slice(0, MAX_VIS_COLS) : [];
      const visColSet = visColSets.get(n.id) || new Set();

      const tableIns = [];
      const usedInCols = new Set();
      for (const e of allIns) {
        if (isTbl && e.toPort && e.toPort.startsWith("inCol:")) {
          const colName = e.toPort.slice(6);
          if (visColSet.has(colName)) {
            usedInCols.add(colName);
            continue;
          }
        }
        tableIns.push(e);
      }

      const order = portOrder && portOrder.get(n.id);
      if (order && tableIns.length > 1) {
        tableIns.sort((a, b) => (order.get(inPortKey(a)) || 0) - (order.get(inPortKey(b)) || 0));
      }
      if (tableIns.length > 1) needsPortOpt = true;

      const usedOuts = new Set(allOuts.map(outPortKey));
      const primaryOutId = `out:${n.id}:__primary__`;
      const hasPrimaryOut = usedOuts.has(primaryOutId);

      const box = computeNodeBox(n, tableIns.length, hasPrimaryOut);
      n.w = box.w;
      n.h = box.h;
      const ports = [];

      tableIns.forEach((e, idx) => {
        e.dstPortIdx = idx;
        ports.push({
          id: inPortKey(e),
          ...(fixedPos ? { x: 0, y: box.bodyStartY + (idx + 0.5) * box.rowH } : {}),
          width: 0,
          height: 0,
          layoutOptions: { "elk.port.side": "WEST" },
        });
      });

      if (hasPrimaryOut) {
        ports.push({
          id: primaryOutId,
          ...(fixedPos ? { x: box.w, y: box.bodyStartY + 0.5 * box.rowH } : {}),
          width: 0,
          height: 0,
          layoutOptions: { "elk.port.side": "EAST" },
        });
      }

      if (isTbl) {
        visCols.forEach((c, idx) => {
          const colY = box.bodyStartY + (box.topRows + idx + 0.5) * box.rowH;
          if (usedInCols.has(c.name)) {
            ports.push({
              id: `in:${n.id}:inCol:${c.name}`,
              ...(fixedPos ? { x: 0, y: colY } : {}),
              width: 0,
              height: 0,
              layoutOptions: { "elk.port.side": "WEST" },
            });
          }
          const outPid = `out:${n.id}:outCol:${c.name}`;
          if (usedOuts.has(outPid)) {
            ports.push({
              id: outPid,
              ...(fixedPos ? { x: box.w, y: colY } : {}),
              width: 0,
              height: 0,
              layoutOptions: { "elk.port.side": "EAST" },
            });
          }
        });
      }

      return {
        id: n.id,
        width: box.w,
        height: box.h,
        ports,
        layoutOptions: {
          "elk.portConstraints": fixedPos ? "FIXED_POS" : "FIXED_SIDE",
        },
      };
    });

    const elkEdges = compEdges.map((e) => ({
      id: `e${edgeIndexMap.get(e)}`,
      sources: [outPortKey(e)],
      targets: [inPortKey(e)],
    }));

    return { id: "root", layoutOptions: ELK_OPTIONS, children, edges: elkEdges };
  };

  let portOrder = null;
  const pass1 = buildTree(false, null);
  if (needsPortOpt) {
    const prelim = await elk.layout(pass1);
    portOrder = new Map();
    for (const child of prelim.children || []) {
      if (child.ports && child.ports.length) {
        const m = new Map();
        for (const p of child.ports) m.set(p.id, p.y || 0);
        portOrder.set(child.id, m);
      }
    }
  }

  const result = await elk.layout(buildTree(true, portOrder));
  const posById = new Map();
  let minX = Infinity;
  let minY = Infinity;
  for (const child of result.children || []) {
    const x = child.x || 0;
    const y = child.y || 0;
    posById.set(child.id, { x, y });
    if (x < minX) minX = x;
    if (y < minY) minY = y;
  }
  if (!Number.isFinite(minX)) minX = 0;
  if (!Number.isFinite(minY)) minY = 0;

  let maxX = 0;
  let maxY = 0;
  for (const n of compNodes) {
    const p = posById.get(n.id) || { x: 0, y: 0 };
    n.x = round2(p.x - minX);
    n.y = round2(p.y - minY);
    maxX = Math.max(maxX, n.x + n.w);
    maxY = Math.max(maxY, n.y + n.h);
  }

  const rawRoutes = extractEdgeRoutes(result);
  const routes = new Map();
  for (const e of compEdges) {
    const pts = rawRoutes.get(`e${edgeIndexMap.get(e)}`) || [];
    routes.set(
      e,
      pts.map((pt) => ({ x: round2(pt.x - minX), y: round2(pt.y - minY) }))
    );
  }

  return {
    key: compNodes.map((n) => n.id).sort()[0] || "",
    nodeCount: compNodes.length,
    width: maxX,
    height: maxY,
    nodes: compNodes,
    edges: compEdges,
    routes,
  };
}

async function layoutDag(nodes, edges) {
  const nodeById = new Map(nodes.map((n) => [n.id, n]));
  const validEdges = edges.filter(
    (e) => nodeById.has(e.from) && nodeById.has(e.to) && e.from !== e.to
  );

  for (const n of nodes) {
    n.inDegree = 0;
    n.outDegree = 0;
  }
  for (const e of validEdges) {
    nodeById.get(e.from).outDegree++;
    nodeById.get(e.to).inDegree++;
  }

  markBackEdges(nodes, validEdges);

  const adj = new Map(nodes.map((n) => [n.id, new Set()]));
  for (const e of validEdges) {
    adj.get(e.from).add(e.to);
    adj.get(e.to).add(e.from);
  }

  const visited = new Set();
  const components = [];
  for (const n of nodes) {
    if (visited.has(n.id)) continue;
    const compSet = new Set();
    const q = [n.id];
    visited.add(n.id);
    while (q.length) {
      const cur = q.shift();
      compSet.add(cur);
      for (const nxt of adj.get(cur) || []) {
        if (!visited.has(nxt)) {
          visited.add(nxt);
          q.push(nxt);
        }
      }
    }
    components.push({
      nodes: nodes.filter((x) => compSet.has(x.id)),
      edges: validEdges.filter((e) => compSet.has(e.from) && compSet.has(e.to)),
    });
  }

  const edgeIndexMap = new Map(validEdges.map((e, i) => [e, i]));
  const laidOut = await Promise.all(
    components.map((c) => layoutComponent(c.nodes, c.edges, edgeIndexMap))
  );
  const packed = packComponents(laidOut);

  let totalMaxX = 0;
  let totalMaxY = 0;
  for (const { component, ox, oy } of packed) {
    const sx = ox + MARGIN_X;
    const sy = oy + MARGIN_Y;
    for (const n of component.nodes) {
      n.x = round2(n.x + sx);
      n.y = round2(n.y + sy);
      totalMaxX = Math.max(totalMaxX, n.x + n.w);
      totalMaxY = Math.max(totalMaxY, n.y + n.h);
    }
    for (const e of component.edges) {
      const pts = (component.routes.get(e) || []).map((pt) => ({
        x: round2(pt.x + sx),
        y: round2(pt.y + sy),
      }));
      e.routePoints = pts;
      e.srcPortPos = pts.length > 0 ? pts[0] : null;
      e.dstPortPos = pts.length > 0 ? pts[pts.length - 1] : null;
    }
  }

  const groupMembers = new Map();
  for (const n of nodes) {
    if (!n.groupId) continue;
    if (!groupMembers.has(n.groupId)) {
      groupMembers.set(n.groupId, {
        id: n.groupId,
        label: n.groupLabel,
        kind: n.groupKind,
        memberIds: [],
        visible: true,
      });
    }
    groupMembers.get(n.groupId).memberIds.push(n.id);
  }
  const groups = Array.from(groupMembers.values());
  for (const g of groups) {
    let minX = Infinity;
    let minY = Infinity;
    let maxX = -Infinity;
    let maxY = -Infinity;
    for (const id of g.memberIds) {
      const m = nodeById.get(id);
      if (!m) continue;
      minX = Math.min(minX, m.x);
      minY = Math.min(minY, m.y);
      maxX = Math.max(maxX, m.x + m.w);
      maxY = Math.max(maxY, m.y + m.h);
    }
    if (Number.isFinite(minX)) {
      g.x = round2(minX - 20);
      g.y = round2(minY - 36);
      g.w = round2(maxX - minX + 40);
      g.h = round2(maxY - minY + 54);
      g.visible = true;
    } else {
      g.visible = false;
    }
  }

  return {
    nodes,
    edges: validEdges,
    groups,
    bounds: {
      width: nodes.length ? round2(totalMaxX + MARGIN_X) : 600,
      height: nodes.length ? round2(totalMaxY + MARGIN_Y) : 400,
    },
  };
}

module.exports = { layoutDag, computeNodeBox, packComponents, ELK_OPTIONS };
