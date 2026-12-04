// -------------------------------------------------------------------------
// Flat 5-Kind Classification, Socket Positioning & Group Bounds Geometry
// -------------------------------------------------------------------------
function classifyNodeHeader(n) {
  if (n.kind === "column") return KIND_HEADERS.column;
  if (n.kind === "op") return KIND_HEADERS.op;
  if (n.kind === "editable" || n.isEditableRoot) return KIND_HEADERS.editable;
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
  if (n.kind === "column") return { label: n.name, color: TYPE_COLORS.table, typeStr: n.typeStr || "col" };
  if (n.kind === "op") return { label: n.targetColumn || "out", color: KIND_HEADERS.op.accent, typeStr: "op" };
  if (n.isStreamSplit) return { label: "stream", color: TYPE_COLORS.table, typeStr: "stream" };
  if (n.kind === "actor") return { label: "actor", color: KIND_HEADERS.actor.accent, typeStr: "actor" };
  if (n.kind === "view") return { label: "view", color: KIND_HEADERS.view.accent, typeStr: "view" };
  if (n.kind === "editable" || n.kind === "table" || n.kind === "loop" || n.isEditableRoot) {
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

function computeNodeSocketsAndSize(n) {
  const inEdges = (incomingByNode.get(n.id) || []).slice();
  inEdges.sort((a, b) => (a.dstPortIdx != null ? a.dstPortIdx : 0) - (b.dstPortIdx != null ? b.dstPortIdx : 0));

  // Compact column card (178 x 56, single left & right sockets at y = 28)
  if (n.kind === "column") {
    n.w = COLUMN_W;
    n.h = COLUMN_H;
    const parentNode = n.table ? nodeMap.get(n.table) : null;
    const accent =
      parentNode && (parentNode.kind === "editable" || parentNode.isEditableRoot)
        ? KIND_HEADERS.editable.accent
        : KIND_HEADERS.table.accent;
    n._colAccent = accent;
    n._inputs = inEdges.map((e, idx) => ({
      edge: e,
      from: e.from,
      label: e.toPort || e.from,
      color: e.isBackEdge ? PALETTE.backEdge : KIND_HEADERS.op.accent,
      isBackEdge: Boolean(e.isBackEdge),
      idx,
      x: n.x,
      y: n.y + COLUMN_H / 2,
    }));
    n._outputs = [
      {
        key: "__primary__",
        label: n.name,
        typeStr: "",
        color: accent,
        isPrimary: true,
        x: n.x + n.w,
        y: n.y + COLUMN_H / 2,
      },
    ];
    n._hasMore = false;
    n._moreRect = null;
    n._chevronRect = null;
    return;
  }

  const isCollapsed = collapsedNodes.has(n.id);
  const isOp = n.kind === "op";
  const hdrH = isOp ? OP_HEADER_H : HEADER_H;
  const rowH = isOp ? OP_SOCKET_ROW_H : SOCKET_ROW_H;
  const padTop = isOp ? 6 : PAD_TOP;
  const padBot = isOp ? 8 : PAD_BOT;
  const cols = n.columns || [];
  const expandAll = expandedColsNodes.has(n.id);
  const hasMore = !isOp && cols.length > MAX_VISIBLE_COLS;
  const visibleCols = isOp ? [] : expandAll ? cols : cols.slice(0, MAX_VISIBLE_COLS);

  const primaryOut = primaryOutputMeta(n);
  const inputs = inEdges.map((e, idx) => {
    const srcNode = nodeMap.get(e.from);
    const srcCol =
      e.fromPort && srcNode && srcNode.columns
        ? srcNode.columns.find((c) => c.name === e.fromPort)
        : null;
    const srcMeta = srcNode ? primaryOutputMeta(srcNode) : { color: TYPE_COLORS.table };
    const portColor = srcCol ? socketColorForType(srcCol.typeStr) : srcMeta.color;
    const label = e.toPort
      ? e.toPort
      : e.fromPort
      ? e.fromPort
      : e.depKind === "stream"
      ? "stream(" + (srcNode ? srcNode.name : e.from) + ")"
      : srcNode
      ? srcNode.name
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

  const outputs = [
    {
      key: "__primary__",
      label: primaryOut.label,
      typeStr: "",
      color: primaryOut.color,
      isPrimary: true,
      x: 0,
      y: 0,
    },
  ];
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

  n.w = isOp ? OP_NODE_W : DEFAULT_NODE_W;
  n._inputs = inputs;
  n._outputs = outputs;
  n._hasMore = hasMore;
  n._hiddenColCount = hasMore && !expandAll ? cols.length - MAX_VISIBLE_COLS : 0;
  n._expandedCols = expandAll;

  if (isCollapsed) {
    n.h = hdrH;
    const midY = n.y + hdrH / 2;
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
    const hasTune = isOp && n.tuningBadges && n.tuningBadges.length > 0;
    const tuneH = hasTune ? TUNE_BAR_H : 0;
    const rows = Math.max(1, inputs.length, outputs.length);
    const moreH = hasMore ? MORE_FOOTER_H : 0;
    n.h = hdrH + tuneH + padTop + rows * rowH + moreH + padBot;

    const bodyStartY = n.y + hdrH + tuneH + padTop;
    for (let i = 0; i < inputs.length; i++) {
      inputs[i].x = n.x;
      inputs[i].y = bodyStartY + (i + 0.5) * rowH;
    }
    for (let i = 0; i < outputs.length; i++) {
      outputs[i].x = n.x + n.w;
      outputs[i].y = bodyStartY + (i + 0.5) * rowH;
    }
    if (hasMore) {
      n._moreRect = {
        x: n.x + 8,
        y: bodyStartY + rows * rowH + 2,
        w: n.w - 16,
        h: MORE_FOOTER_H - 2,
      };
    } else {
      n._moreRect = null;
    }
  }

  n._chevronRect = { x: n.x + 6, y: n.y + 4, w: 20, h: hdrH - 8 };
}

function recomputeGroupBounds() {
  for (const g of groups) {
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
}
