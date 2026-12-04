// -------------------------------------------------------------------------
// Classification, Socket Ordering & Container Geometry Helpers
// -------------------------------------------------------------------------
function classifyNodeHeader(n) {
  if (n.kind === "op") return KIND_HEADERS.op;
  if (n.isEditableRoot) return KIND_HEADERS.editable;
  if (n.kind === "actor") return KIND_HEADERS.actor;
  if (n.kind === "view") return KIND_HEADERS.view;
  if (n.kind === "table" || n.kind === "loop") return KIND_HEADERS.table;
  return KIND_HEADERS.value;
}

function socketColorForType(typeStr) {
  if (!typeStr) return TYPE_COLORS.default;
  const t = String(typeStr).toLowerCase();
  if (/str|text|utf8|char/.test(t)) return TYPE_COLORS.str;
  if (/int|float|double|decimal|num|bool|f16|f32|f64|i32|i64|u32|u64/.test(t)) return TYPE_COLORS.num;
  if (/blob|bytes|binary|audio|image|img|video|file|path|wav|png|jpg/.test(t)) return TYPE_COLORS.blob;
  if (/tensor|vec|embed|array|list|ndarray/.test(t)) return TYPE_COLORS.tensor;
  if (/json|struct|map|dict|object/.test(t)) return TYPE_COLORS.json;
  if (/table|stream|rows|view|dataset/.test(t)) return TYPE_COLORS.table;
  return TYPE_COLORS.default;
}

function primaryOutputMeta(n) {
  if (n.isStreamSplit) return { label: "stream", color: TYPE_COLORS.table, typeStr: "stream" };
  if (n.kind === "actor") return { label: "actor", color: KIND_HEADERS.actor.accent, typeStr: "actor" };
  if (n.kind === "view") return { label: "view", color: KIND_HEADERS.view.accent, typeStr: "view" };
  if (n.kind === "table" || n.kind === "loop" || n.isEditableRoot) {
    return { label: "table", color: TYPE_COLORS.table, typeStr: "table" };
  }
  return { label: "value", color: KIND_HEADERS.value.accent, typeStr: "value" };
}

function shortTypeLabel(typeStr) {
  if (!typeStr) return "";
  const s = String(typeStr).trim();
  if (s.length <= 12) return s;
  return s.slice(0, 11) + "…";
}

function isNodeHiddenByContainer(n) {
  if (!n) return false;
  const cid = nodeToContainer.get(n.id);
  return Boolean(cid && collapsedContainers.has(cid));
}

function isContainerInMacroLod(g) {
  return Boolean(g && g.kind === "table" && !collapsedContainers.has(g.id) && scale < LOD_MACRO_SCALE);
}

function computeNodeSocketsAndSize(n) {
  const isCollapsed = collapsedNodes.has(n.id);
  const inEdges = incomingByNode.get(n.id) || [];
  const cols = n.columns || [];
  const expandAll = expandedColsNodes.has(n.id);
  const hasMore = cols.length > MAX_VISIBLE_COLS;
  const visibleCols = expandAll ? cols : cols.slice(0, MAX_VISIBLE_COLS);

  const primaryOut = primaryOutputMeta(n);
  const inputs = inEdges.map((e, idx) => {
    const srcNode = nodeMap.get(e.from);
    const srcCol =
      e.fromPort && srcNode && srcNode.columns
        ? srcNode.columns.find((c) => c.name === e.fromPort)
        : null;
    const srcMeta = srcNode ? primaryOutputMeta(srcNode) : { color: TYPE_COLORS.table, typeStr: "table" };
    const portColor = srcCol ? socketColorForType(srcCol.typeStr) : srcMeta.color;
    const label = e.fromPort
      ? e.fromPort
      : e.depKind === "stream"
      ? "stream(" + e.from + ")"
      : e.from;
    return {
      edge: e,
      from: e.from,
      label,
      color: e.isBackEdge ? PALETTE.backEdge : portColor,
      isBackEdge: Boolean(e.isBackEdge),
      idx,
      x: 0,
      y: 0,
    };
  });

  const outputs = [];
  if (!(n.kind === "op" && visibleCols.length > 0)) {
    outputs.push({
      key: "__primary__",
      label: primaryOut.label,
      typeStr: "",
      color: primaryOut.color,
      isPrimary: true,
      x: 0,
      y: 0,
    });
  }
  for (const c of visibleCols) {
    outputs.push({
      key: c.name,
      label: c.name,
      typeStr: shortTypeLabel(c.typeStr),
      color: socketColorForType(c.typeStr),
      isPrimary: false,
      x: 0,
      y: 0,
    });
  }

  n.w = n.w || DEFAULT_NODE_W;
  n._inputs = inputs;
  n._outputs = outputs;
  n._hasMore = hasMore;
  n._hiddenColCount = hasMore && !expandAll ? cols.length - MAX_VISIBLE_COLS : 0;
  n._expandedCols = expandAll;

  if (isCollapsed) {
    n.h = HEADER_H;
    const midY = n.y + HEADER_H / 2;
    for (const inp of inputs) {
      inp.x = n.x;
      inp.y = midY;
    }
    for (const out of outputs) {
      out.x = n.x + n.w;
      out.y = midY;
    }
    n._moreRect = null;
  } else {
    const hasOps = n.kind !== "op" && n.ops && n.ops.length > 0;
    const opH = hasOps ? OP_BAR_H : 0;
    const rows = Math.max(1, inputs.length, outputs.length);
    const moreH = hasMore ? MORE_FOOTER_H : 0;
    n.h = HEADER_H + opH + PAD_TOP + rows * SOCKET_ROW_H + moreH + PAD_BOT;

    const bodyStartY = n.y + HEADER_H + opH + PAD_TOP;
    for (let i = 0; i < inputs.length; i++) {
      inputs[i].x = n.x;
      inputs[i].y = bodyStartY + i * SOCKET_ROW_H + SOCKET_ROW_H / 2;
    }
    for (let i = 0; i < outputs.length; i++) {
      outputs[i].x = n.x + n.w;
      outputs[i].y = bodyStartY + i * SOCKET_ROW_H + SOCKET_ROW_H / 2;
    }
    if (hasMore) {
      n._moreRect = {
        x: n.x + 8,
        y: bodyStartY + rows * SOCKET_ROW_H + 2,
        w: n.w - 16,
        h: MORE_FOOTER_H - 2,
      };
    } else {
      n._moreRect = null;
    }
  }

  n._chevronRect = { x: n.x + 6, y: n.y + 5, w: 20, h: 20 };
}

function getSourceEndpointY(e) {
  const srcCid = nodeToContainer.get(e.from);
  const dstCid = nodeToContainer.get(e.to);
  if (srcCid && srcCid !== dstCid) {
    const g = containerById.get(srcCid);
    if (g && g._outPorts && g._outPorts.has(e)) return g._outPorts.get(e).y;
    if (g) return g.y + g.h / 2;
  }
  const src = nodeMap.get(e.from);
  if (!src) return 0;
  const out =
    (e.fromPort && src._outputs && src._outputs.find((o) => o.key === e.fromPort)) ||
    (src._outputs && src._outputs[0]);
  return out ? out.y : src.y + HEADER_H / 2;
}

function sortInputsBySourceY() {
  for (const n of nodes) {
    if (!n._inputs || n._inputs.length <= 1 || collapsedNodes.has(n.id)) continue;
    n._inputs.sort((a, b) => getSourceEndpointY(a.edge) - getSourceEndpointY(b.edge));
    const hasOps = n.kind !== "op" && n.ops && n.ops.length > 0;
    const opH = hasOps ? OP_BAR_H : 0;
    const bodyStartY = n.y + HEADER_H + opH + PAD_TOP;
    for (let i = 0; i < n._inputs.length; i++) {
      n._inputs[i].idx = i;
      n._inputs[i].x = n.x;
      n._inputs[i].y = bodyStartY + i * SOCKET_ROW_H + SOCKET_ROW_H / 2;
    }
  }
}

function recomputeContainerRailPorts(g) {
  const memberSet = new Set(g.memberIds || []);
  const isCollapsed = collapsedContainers.has(g.id);

  // External outgoing edges leaving this container
  const extOut = [];
  const extIn = [];
  for (const e of edges) {
    const fromIn = memberSet.has(e.from);
    const toIn = memberSet.has(e.to);
    if (fromIn && !toIn) extOut.push(e);
    else if (!fromIn && toIn) extIn.push(e);
  }

  extOut.sort((a, b) => {
    const da = nodeMap.get(a.to);
    const db = nodeMap.get(b.to);
    const ya = da ? da.y + da.h / 2 : 0;
    const yb = db ? db.y + db.h / 2 : 0;
    return ya - yb;
  });
  extIn.sort((a, b) => {
    const sa = nodeMap.get(a.from);
    const sb = nodeMap.get(b.from);
    const ya = sa ? sa.y + sa.h / 2 : 0;
    const yb = sb ? sb.y + sb.h / 2 : 0;
    return ya - yb;
  });

  const outPorts = new Map();
  const outList = [];
  if (extOut.length > 0) {
    const bodyTop = isCollapsed ? g.y + 16 : g.y + CONTAINER_HEADER_H + 34;
    const bodyBot = isCollapsed ? g.y + g.h - 16 : g.y + g.h - 34;
    const midY = (bodyTop + bodyBot) / 2;
    const span = Math.min(bodyBot - bodyTop, (extOut.length - 1) * 34);
    const startY = midY - span / 2;
    const step = extOut.length > 1 ? span / (extOut.length - 1) : 0;
    for (let i = 0; i < extOut.length; i++) {
      const e = extOut[i];
      const py = extOut.length === 1 ? midY : startY + i * step;
      const port = { x: g.x + g.w, y: py, color: TYPE_COLORS.table, edge: e };
      outPorts.set(e, port);
      outList.push(port);
    }
  }
  g._outPorts = outPorts;
  g._outPortList = outList;

  const inPorts = new Map();
  const inList = [];
  if (extIn.length > 0) {
    const bodyTop = isCollapsed ? g.y + 16 : g.y + CONTAINER_HEADER_H + 34;
    const bodyBot = isCollapsed ? g.y + g.h - 16 : g.y + g.h - 34;
    const midY = (bodyTop + bodyBot) / 2;
    const span = Math.min(bodyBot - bodyTop, (extIn.length - 1) * 34);
    const startY = midY - span / 2;
    const step = extIn.length > 1 ? span / (extIn.length - 1) : 0;
    for (let i = 0; i < extIn.length; i++) {
      const e = extIn[i];
      const py = extIn.length === 1 ? midY : startY + i * step;
      const port = { x: g.x, y: py, color: TYPE_COLORS.table, edge: e };
      inPorts.set(e, port);
      inList.push(port);
    }
  }
  g._inPorts = inPorts;
  g._inPortList = inList;
}

function recomputeGroupBounds() {
  for (const g of groups) {
    if (g.kind === "table") {
      if (collapsedContainers.has(g.id)) {
        g.w = COLLAPSED_CONTAINER_W;
        g.h = COLLAPSED_CONTAINER_H;
        g.visible = true;
        g._headerRect = { x: g.x, y: g.y, w: g.w, h: g.h };
        g._chevronRect = { x: g.x + g.w - 28, y: g.y + 6, w: 22, h: 22 };
        recomputeContainerRailPorts(g);
        continue;
      }

      let minX = Infinity;
      let minY = Infinity;
      let maxX = -Infinity;
      let maxY = -Infinity;
      let count = 0;
      for (const id of g.memberIds || []) {
        const m = nodeMap.get(id);
        if (!m) continue;
        minX = Math.min(minX, m.x);
        minY = Math.min(minY, m.y);
        maxX = Math.max(maxX, m.x + m.w);
        maxY = Math.max(maxY, m.y + m.h);
        count++;
      }
      if (count > 0) {
        g.x = minX - CONTAINER_PAD;
        g.y = minY - CONTAINER_HEADER_H - CONTAINER_PAD;
        g.w = maxX - minX + CONTAINER_PAD * 2;
        g.h = maxY - minY + CONTAINER_HEADER_H + CONTAINER_PAD * 2;
        g.visible = true;
        g._headerRect = { x: g.x, y: g.y, w: g.w, h: CONTAINER_HEADER_H };
        g._chevronRect = { x: g.x + g.w - 28, y: g.y + 6, w: 22, h: 22 };
        recomputeContainerRailPorts(g);
      } else {
        g.visible = false;
      }
      continue;
    }

    // Non-table groups (loop / fn)
    let minX = Infinity;
    let minY = Infinity;
    let maxX = -Infinity;
    let maxY = -Infinity;
    let count = 0;
    for (const id of g.memberIds || []) {
      const m = nodeMap.get(id);
      if (!m) continue;
      minX = Math.min(minX, m.x);
      minY = Math.min(minY, m.y);
      maxX = Math.max(maxX, m.x + m.w);
      maxY = Math.max(maxY, m.y + m.h);
      count++;
    }
    if (count > 0) {
      g.x = minX - 20;
      g.y = minY - 36;
      g.w = maxX - minX + 40;
      g.h = maxY - minY + 54;
      g.visible = true;
    } else {
      g.visible = false;
    }
  }
}

function updateAllNodeGeometry() {
  for (const n of nodes) {
    computeNodeSocketsAndSize(n);
  }
  recomputeGroupBounds();
  sortInputsBySourceY();
  for (const g of groups) {
    if (g.kind === "table" && g.visible) recomputeContainerRailPorts(g);
  }
}
