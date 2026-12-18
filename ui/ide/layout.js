// Adapted from the Fieldgraph 1.8.13 graph layout.

import {
  MAX_VIS_COLS,
  hasColumnRows,
  ELK_OPTIONS,
  buildElkOptions,
  round2,
  computeNodeBox,
  markBackEdges,
  extractEdgeRoutes,
  packComponents,
  buildComponentGroups,
  assembleElkHierarchy,
  collectPortOrder,
  collectAbsoluteBoxes,
} from "./geometry.js";


const MARGIN_X = 64;
const MARGIN_Y = 64;

async function layoutComponent(compNodes, compEdges, edgeIndexMap, elk) {
  const compNodeById = new Map(compNodes.map((n) => [n.id, n]));
  const visColSets = new Map();
  for (const n of compNodes) {
    if (hasColumnRows(n)) {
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
    if (src && hasColumnRows(src) && e.fromPort && e.fromPort.startsWith("outCol:")) {
      const colName = e.fromPort.slice(7);
      if (visColSets.get(e.from).has(colName)) return `out:${e.from}:outCol:${colName}`;
    }
    return `out:${e.from}:__primary__`;
  };
  const inPortKey = (e) => {
    const dst = compNodeById.get(e.to);
    if (dst && hasColumnRows(dst)) {
      if (e.toPort && e.toPort.startsWith("inCol:")) {
        const colName = e.toPort.slice(6);
        if (visColSets.get(e.to).has(colName)) return `in:${e.to}:inCol:${colName}`;
      }
      return `in:${e.to}:__rows__`;
    }
    return `in:${e.to}:e${edgeIndexMap.get(e)}`;
  };

  const groupInfo = buildComponentGroups(compNodes);
  let needsPortOpt = false;
  const buildTree = (fixedPos, portOrder) => {
    const elkLeafById = new Map();
    for (const n of compNodes) {
      const allIns = inEdgesByNode.get(n.id) || [];
      const allOuts = outEdgesByNode.get(n.id) || [];
      const isTbl = hasColumnRows(n);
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
      if (!isTbl && order && tableIns.length > 1) {
        tableIns.sort((a, b) => (order.get(inPortKey(a)) || 0) - (order.get(inPortKey(b)) || 0));
      }
      if (!isTbl && tableIns.length > 1) needsPortOpt = true;

      const usedOuts = new Set(allOuts.map(outPortKey));
      const primaryOutId = `out:${n.id}:__primary__`;
      const hasPrimaryOut = usedOuts.has(primaryOutId);

      const inSlotCount = isTbl ? (tableIns.length > 0 ? 1 : 0) : tableIns.length;
      const box = computeNodeBox(n, inSlotCount, hasPrimaryOut);
      n.topRows = box.topRows;
      n.w = box.w;
      n.h = box.h;
      const ports = [];

      if (isTbl) {
        if (tableIns.length > 0) {
          tableIns.forEach((e) => {
            e.dstPortIdx = 0;
          });
          ports.push({
            id: `in:${n.id}:__rows__`,
            ...(fixedPos ? { x: 0, y: box.bodyStartY + 0.5 * box.rowH } : {}),
            width: 0,
            height: 0,
            layoutOptions: { "elk.port.side": "WEST" },
          });
        }
      } else {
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
      }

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

      elkLeafById.set(n.id, {
        id: n.id,
        width: box.w,
        height: box.h,
        ports,
        layoutOptions: {
          "elk.portConstraints": fixedPos ? "FIXED_POS" : "FIXED_SIDE",
        },
      });
    }

    const children = assembleElkHierarchy(compNodes, elkLeafById, groupInfo);
    const elkEdges = compEdges.map((e) => ({
      id: `e${edgeIndexMap.get(e)}`,
      sources: [outPortKey(e)],
      targets: [inPortKey(e)],
    }));

    const layoutOptions = buildElkOptions(compNodes.length, !fixedPos);
    // Let ELK pack independent branches inside a single file frame. Only
    // cross-file connections need routing through compound boundaries.
    if (groupInfo.allGroups.length === 1 && children.length === 1) {
      layoutOptions["elk.hierarchyHandling"] = "SEPARATE_CHILDREN";
      layoutOptions["elk.aspectRatio"] = "1.65";
      layoutOptions["elk.separateConnectedComponents"] = "true";
    }
    return {
      id: "root",
      layoutOptions,
      children,
      edges: elkEdges,
    };
  };

  let portOrder = null;
  if (compNodes.some(n => !hasColumnRows(n))) {
    const pass1 = buildTree(false, null);
    if (needsPortOpt) {
      const prelim = await elk.layout(pass1);
      portOrder = new Map();
      collectPortOrder(prelim, portOrder);
    }
  }

  const result = await elk.layout(buildTree(true, portOrder));
  const boxById = new Map();
  collectAbsoluteBoxes(result, { x: 0, y: 0 }, boxById);

  let minX = Infinity;
  let minY = Infinity;
  for (const box of boxById.values()) {
    if (box.x < minX) minX = box.x;
    if (box.y < minY) minY = box.y;
  }
  if (!Number.isFinite(minX)) minX = 0;
  if (!Number.isFinite(minY)) minY = 0;

  let maxX = 0;
  let maxY = 0;
  for (const n of compNodes) {
    const p = boxById.get(n.id) || { x: 0, y: 0 };
    n.x = round2(p.x - minX);
    n.y = round2(p.y - minY);
    maxX = Math.max(maxX, n.x + n.w);
    maxY = Math.max(maxY, n.y + n.h);
  }

  const compGroups = [];
  for (const g of groupInfo.allGroups) {
    const box = boxById.get(g.elkId);
    if (!box) continue;
    const gx = round2(box.x - minX);
    const gy = round2(box.y - minY);
    const gw = round2(box.w);
    const gh = round2(box.h);
    maxX = Math.max(maxX, gx + gw);
    maxY = Math.max(maxY, gy + gh);
    compGroups.push({
      id: g.id,
      label: g.label,
      kind: g.kind,
      parentGroupId: g.parentGroupId,
      memberIds: g.memberIds,
      x: gx,
      y: gy,
      w: gw,
      h: gh,
      visible: true,
    });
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
    groups: compGroups,
    routes,
  };
}

async function layoutDag(nodes, edges, elk) {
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
  const linkByKey = (keyFn) => {
    const firstByKey = new Map();
    for (const n of nodes) {
      const k = keyFn(n);
      if (!k) continue;
      const first = firstByKey.get(k);
      if (first) {
        adj.get(first).add(n.id);
        adj.get(n.id).add(first);
      } else {
        firstByKey.set(k, n.id);
      }
    }
  };
  linkByKey((n) => n.fileGroupId);
  linkByKey((n) => n.groupId);

  const visited = new Set();
  const components = [];
  for (const n of nodes) {
    if (visited.has(n.id)) continue;
    const compSet = new Set();
    const q = [n.id];
    visited.add(n.id);
    for (const cur of q) {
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
    components.map((c) => layoutComponent(c.nodes, c.edges, edgeIndexMap, elk))
  );
  const packed = packComponents(laidOut);

  let totalMaxX = 0;
  let totalMaxY = 0;
  const groups = [];
  for (const { component, ox, oy } of packed) {
    const sx = ox + MARGIN_X;
    const sy = oy + MARGIN_Y;
    for (const n of component.nodes) {
      n.x = round2(n.x + sx);
      n.y = round2(n.y + sy);
      totalMaxX = Math.max(totalMaxX, n.x + n.w);
      totalMaxY = Math.max(totalMaxY, n.y + n.h);
    }
    for (const g of component.groups || []) {
      g.x = round2(g.x + sx);
      g.y = round2(g.y + sy);
      totalMaxX = Math.max(totalMaxX, g.x + g.w);
      totalMaxY = Math.max(totalMaxY, g.y + g.h);
      groups.push(g);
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

  groups.sort((a, b) => (a.kind === "file" ? 0 : 1) - (b.kind === "file" ? 0 : 1));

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

export { layoutDag, computeNodeBox, packComponents, ELK_OPTIONS };
