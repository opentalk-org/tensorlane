/* ELKjs 2-Pass Orthogonal Layout, Port-Order Optimization, Rounded Routing & Shelf Packing (ported from metrics-viewer) */
window.FG_GRAPH_LAYOUT = (() => {
  const ELK_URLS = ["/assets/elk.bundled.js", "https://cdn.jsdelivr.net/npm/elkjs@0.9.3/lib/elk.bundled.js"];
  const COMPONENT_GAP_X = 64, COMPONENT_GAP_Y = 44;
  const ELK_OPTIONS = {
    "elk.algorithm": "layered",
    "elk.direction": "RIGHT",
    "elk.edgeRouting": "ORTHOGONAL",
    "elk.layered.mergeEdges": "false",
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

  let elkPromise = null;
  function getElk() {
    if (elkPromise) return elkPromise;
    elkPromise = (async () => {
      if (window.ELK) return new window.ELK();
      let code = "";
      for (const url of ELK_URLS) {
        try {
          const resp = await fetch(url);
          if (resp.ok) { code = await resp.text(); break; }
        } catch { /* try next */ }
      }
      if (!code) throw new Error("Failed to load elkjs");
      const mod = { exports: {} };
      new Function("module", "exports", "define", code)(mod, mod.exports, undefined);
      const Ctor = mod.exports.default || mod.exports || window.ELK;
      if (typeof Ctor !== "function") throw new Error("ELK constructor missing");
      window.ELK = Ctor;
      return new Ctor();
    })();
    return elkPromise;
  }

  const coord = (v) => Math.round(v * 100) / 100;

  function roundedPath(points) {
    if (!points || !points.length) return "";
    let d = `M ${points[0].x} ${points[0].y}`;
    for (let i = 1; i < points.length - 1; i++) {
      const before = points[i - 1], pt = points[i], after = points[i + 1];
      const a = Math.hypot(pt.x - before.x, pt.y - before.y);
      const b = Math.hypot(after.x - pt.x, after.y - pt.y);
      if (!a || !b) continue;
      const r = Math.min(6, a / 2, b / 2);
      const x1 = coord(pt.x + ((before.x - pt.x) / a) * r);
      const y1 = coord(pt.y + ((before.y - pt.y) / a) * r);
      const x2 = coord(pt.x + ((after.x - pt.x) / b) * r);
      const y2 = coord(pt.y + ((after.y - pt.y) / b) * r);
      d += ` L ${x1} ${y1} Q ${pt.x} ${pt.y} ${x2} ${y2}`;
    }
    const last = points[points.length - 1];
    return `${d} L ${last.x} ${last.y}`;
  }

  function extractRoutes(root) {
    const routes = new Map();
    for (const edge of root.edges || []) {
      const sections = (edge.sections || []).map((sec) =>
        [sec.startPoint, ...(sec.bendPoints || []), sec.endPoint].map((p) => ({ x: coord(p.x), y: coord(p.y) }))
      );
      routes.set(edge.id, { path: sections.map(roundedPath).join(" "), sections });
    }
    return routes;
  }

  function translateRoute(route, ox, oy) {
    if (!route || (ox === 0 && oy === 0)) return route;
    const sections = route.sections.map((sec) => sec.map((p) => ({ x: coord(p.x + ox), y: coord(p.y + oy) })));
    return { path: sections.map(roundedPath).join(" "), sections };
  }

  function packComponents(comps) {
    if (comps.length <= 1) return comps.map((c) => ({ c, ox: 0, oy: 0 }));
    const ordered = [...comps].sort((a, b) => b.nodeCount - a.nodeCount || b.width - a.width || a.key.localeCompare(b.key));
    const maxW = Math.max(...ordered.map((c) => c.width));
    const totalArea = ordered.reduce((s, c) => s + (c.width + COMPONENT_GAP_X) * (c.height + COMPONENT_GAP_Y), 0);
    const targetW = Math.max(maxW, Math.sqrt(totalArea * 1.65));
    const shelves = [], placed = [];
    for (const c of ordered) {
      let chosen = null;
      for (const sh of shelves) {
        if (sh.cursorX + COMPONENT_GAP_X + c.width <= targetW && c.height <= sh.height * 1.25) { chosen = sh; break; }
      }
      if (chosen) {
        const ox = chosen.cursorX + COMPONENT_GAP_X;
        placed.push({ c, ox, oy: chosen.y });
        chosen.cursorX = ox + c.width;
        chosen.height = Math.max(chosen.height, c.height);
      } else {
        const y = shelves.length ? shelves[shelves.length - 1].y + shelves[shelves.length - 1].height + COMPONENT_GAP_Y : 0;
        const sh = { y, height: c.height, cursorX: c.width };
        shelves.push(sh);
        placed.push({ c, ox: 0, oy: y });
      }
    }
    return placed;
  }

  function connectedComponents(nodesMap, edges) {
    const adj = new Map([...nodesMap.keys()].map((k) => [k, new Set()]));
    edges.forEach((e) => {
      if (adj.has(e.fromNode) && adj.has(e.toNode)) { adj.get(e.fromNode).add(e.toNode); adj.get(e.toNode).add(e.fromNode); }
    });
    const seen = new Set(), comps = [];
    for (const k of nodesMap.keys()) {
      if (seen.has(k)) continue;
      const comp = new Set(), q = [k]; seen.add(k);
      while (q.length) {
        const cur = q.shift(); comp.add(cur);
        for (const nxt of adj.get(cur) || []) { if (!seen.has(nxt)) { seen.add(nxt); q.push(nxt); } }
      }
      comps.push(comp);
    }
    return comps;
  }

  async function layout(graph) {
    const elk = await getElk();
    const { nodes, edges, SOCKET_TOP, SOCKET_ROW } = graph;
    const comps = connectedComponents(nodes, edges);

    const laidOut = await Promise.all(comps.map(async (memberIds) => {
      const compNodes = [...memberIds].map((id) => nodes.get(id));
      const compEdges = edges.filter((e) => memberIds.has(e.fromNode) && memberIds.has(e.toNode));

      const buildTree = (fixedPos, portOrder) => {
        let needsOpt = false;
        const children = compNodes.map((n) => {
          const ord = portOrder?.get(n.id);
          const ins = [...n.inPorts], outs = [...n.outPorts];
          if (ord) {
            ins.sort((a, b) => (ord.get(`in:${n.id}:${a.id}`) ?? 0) - (ord.get(`in:${n.id}:${b.id}`) ?? 0));
            outs.sort((a, b) => (ord.get(`out:${n.id}:${a.id}`) ?? 0) - (ord.get(`out:${n.id}:${b.id}`) ?? 0));
            n.inPorts = ins;
            n.outPorts = outs;
          }
          if (ins.length > 1 || outs.length > 1) needsOpt = true;
          const ports = [
            ...ins.map((p, i) => ({
              id: `in:${n.id}:${p.id}`, width: 0, height: 0,
              ...(fixedPos ? { x: 0, y: SOCKET_TOP + (i + 0.5) * SOCKET_ROW } : {}),
              layoutOptions: { "elk.port.side": "WEST" },
            })),
            ...outs.map((p, i) => ({
              id: `out:${n.id}:${p.id}`, width: 0, height: 0,
              ...(fixedPos ? { x: n.w, y: SOCKET_TOP + (i + 0.5) * SOCKET_ROW } : {}),
              layoutOptions: { "elk.port.side": "EAST" },
            })),
          ];
          return {
            id: n.id, width: n.w, height: n.h, ports,
            layoutOptions: { "elk.portConstraints": fixedPos ? "FIXED_POS" : "FIXED_SIDE" },
          };
        });
        return {
          tree: {
            id: "root", layoutOptions: ELK_OPTIONS, children,
            edges: compEdges.map((e) => ({
              id: e.id,
              sources: [`out:${e.fromNode}:${e.fromPort}`],
              targets: [`in:${e.toNode}:${e.toPort}`],
            })),
          },
          needsOpt,
        };
      };

      // Pass 1: let ELK's crossing minimizer pick optimal port order
      const p1 = buildTree(false);
      let portOrder = null;
      if (p1.needsOpt) {
        const prelim = await elk.layout(p1.tree);
        portOrder = new Map();
        for (const ch of prelim.children || []) {
          if (ch.ports?.length) {
            const m = new Map();
            ch.ports.forEach((pt) => m.set(pt.id, pt.y ?? 0));
            portOrder.set(ch.id, m);
          }
        }
      }

      // Pass 2: lock exact UI socket coordinates for pixel-accurate orthogonal routing
      const res = await elk.layout(buildTree(true, portOrder).tree);
      const chList = res.children || [];
      const minX = chList.length ? Math.min(...chList.map((c) => c.x ?? 0)) : 0;
      const minY = chList.length ? Math.min(...chList.map((c) => c.y ?? 0)) : 0;
      let maxX = 0, maxY = 0;
      const pos = {};
      for (const ch of chList) {
        const x = coord((ch.x ?? 0) - minX), y = coord((ch.y ?? 0) - minY);
        pos[ch.id] = { x, y, w: ch.width, h: ch.height };
        maxX = Math.max(maxX, x + ch.width);
        maxY = Math.max(maxY, y + ch.height);
      }
      const rawRoutes = extractRoutes(res);
      const routes = new Map();
      for (const [id, rt] of rawRoutes) routes.set(id, translateRoute(rt, -minX, -minY));
      return { key: [...memberIds].sort()[0] || "", nodeCount: memberIds.size, width: maxX, height: maxY, pos, routes };
    }));

    const packed = packComponents(laidOut);
    const pos = {}, routes = new Map();
    for (const { c, ox, oy } of packed) {
      for (const [id, p] of Object.entries(c.pos)) pos[id] = { x: coord(p.x + ox), y: coord(p.y + oy), w: p.w, h: p.h };
      for (const [id, rt] of c.routes) routes.set(id, translateRoute(rt, ox, oy));
    }
    return { pos, routes };
  }

  return { layout, roundedPath, preload: () => getElk().catch(() => {}) };
})();
