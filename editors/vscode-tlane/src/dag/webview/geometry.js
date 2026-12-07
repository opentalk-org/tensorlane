// -------------------------------------------------------------------------
// Node Classification, Unified Table Row/Socket Positioning & Group Bounds
// -------------------------------------------------------------------------
function isTableKind(n) {
  return Boolean(
    n && (n.kind === "editable" || n.kind === "table" || n.kind === "loop" || n.isEditableRoot)
  );
}

function hasColumnRows(n) {
  return isTableKind(n) || Boolean(n && n.kind === "view" && n.columns && n.columns.length > 0);
}

function classifyNodeHeader(n) {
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
  if (n.kind === "op") return { label: n.targetColumn || "out", color: KIND_HEADERS.op.accent, typeStr: "op" };
  if (n.isStreamSplit) return { label: "stream", color: TYPE_COLORS.table, typeStr: "stream" };
  if (n.kind === "actor") return { label: "actor", color: KIND_HEADERS.actor.accent, typeStr: "actor" };
  if (n.kind === "view") return { label: "", color: KIND_HEADERS.view.accent, typeStr: "rows" };
  if (isTableKind(n)) return { label: "", color: TYPE_COLORS.table, typeStr: "rows" };
  return { label: "value", color: KIND_HEADERS.value.accent, typeStr: "value" };
}

function shortTypeLabel(typeStr) {
  if (!typeStr) return "";
  const s = String(typeStr).trim();
  if (s.length <= 12) return s;
  return s.slice(0, 11) + "…";
}

function buildInputPortInfo(e, idx) {
  const srcNode = nodeMap.get(e.from);
  const srcColName =
    e.fromPort && e.fromPort.startsWith("outCol:") ? e.fromPort.slice(7) : e.fromPort;
  const srcCol =
    srcColName && srcNode && srcNode.columns
      ? srcNode.columns.find((c) => c.name === srcColName)
      : null;
  const srcMeta = srcNode ? primaryOutputMeta(srcNode) : { color: TYPE_COLORS.table };
  const portColor = srcCol ? socketColorForType(srcCol.typeStr) : srcMeta.color;
  const label = e.toPort
    ? e.toPort.replace(/^inCol:/, "")
    : srcColName
    ? srcColName
    : e.depKind === "stream"
    ? "stream(" + (srcNode ? srcNode.name : e.from) + ")"
    : srcNode
    ? srcNode.name
    : e.from;
  return {
    key: null,
    edge: e,
    from: e.from,
    label,
    color: e.isBackEdge ? PALETTE.backEdge : portColor,
    isBackEdge: Boolean(e.isBackEdge),
    idx,
    x: 0,
    y: 0,
  };
}

function computeTableNodeGeometry(n, inEdges, outEdges, isCollapsed) {
  const hdrH = HEADER_H;
  const modH = 0;
  const rowH = SOCKET_ROW_H;
  const cols = n.columns || [];
  const expandAll = expandedColsNodes.has(n.id);
  const hasMore = cols.length > MAX_VISIBLE_COLS;
  const visibleCols = expandAll ? cols : cols.slice(0, MAX_VISIBLE_COLS);
  const visColSet = new Set(visibleCols.map((c) => c.name));

  const tableInEdges = [];
  const colInSet = new Set();
  for (const e of inEdges) {
    if (e.toPort && e.toPort.startsWith("inCol:") && visColSet.has(e.toPort.slice(6))) {
      colInSet.add(e.toPort.slice(6));
    } else {
      tableInEdges.push(e);
    }
  }
  tableInEdges.sort((a, b) => (a.dstPortIdx != null ? a.dstPortIdx : 0) - (b.dstPortIdx != null ? b.dstPortIdx : 0));

  const usedOutCols = new Set();
  let hasPrimaryOut = false;
  for (const e of outEdges) {
    if (e.fromPort && e.fromPort.startsWith("outCol:") && visColSet.has(e.fromPort.slice(7))) {
      usedOutCols.add(e.fromPort.slice(7));
    } else {
      hasPrimaryOut = true;
    }
  }

  const primaryOut = primaryOutputMeta(n);
  const tableInputs =
    tableInEdges.length === 0
      ? []
      : tableInEdges.length === 1
      ? [{ ...buildInputPortInfo(tableInEdges[0], 0), key: "__rows__" }]
      : [
          {
            key: "__rows__",
            edge: null,
            from: null,
            label: "from (" + tableInEdges.length + " sources)",
            color: TYPE_COLORS.table,
            isBackEdge: false,
            idx: 0,
            x: 0,
            y: 0,
          },
        ];
  const topRows = Math.max(tableInputs.length, hasPrimaryOut && primaryOut.label ? 1 : 0);
  const totalRows = Math.max(1, topRows + visibleCols.length);

  n.w = TABLE_NODE_W;
  n._hasMore = hasMore;
  n._hiddenColCount = hasMore && !expandAll ? cols.length - MAX_VISIBLE_COLS : 0;
  n._expandedCols = expandAll;
  n._topRows = topRows;

  const primaryOutput = hasPrimaryOut
    ? { key: "__primary__", label: primaryOut.label, color: primaryOut.color, isPrimary: true, x: 0, y: 0 }
    : null;

  const allInputs = [...tableInputs];
  const allOutputs = primaryOutput ? [primaryOutput] : [];
  const colRows = [];

  if (isCollapsed) {
    n.h = hdrH;
    const midY = n.y + hdrH / 2;
    for (const inp of tableInputs) {
      inp.x = n.x;
      inp.y = midY;
    }
    if (primaryOutput) {
      primaryOutput.x = n.x + n.w;
      primaryOutput.y = midY;
    }
    for (const c of visibleCols) {
      const hasL = colInSet.has(c.name);
      const hasR = usedOutCols.has(c.name);
      if (hasL) {
        allInputs.push({ key: "inCol:" + c.name, edge: null, label: c.name, color: KIND_HEADERS.op.accent, x: n.x, y: midY });
      }
      if (hasR) {
        allOutputs.push({ key: "outCol:" + c.name, label: c.name, color: socketColorForType(c.typeStr), isPrimary: false, x: n.x + n.w, y: midY });
      }
    }
    n._moreRect = null;
  } else {
    const badgeH = n.kind === "view" && n.sqlBadges && n.sqlBadges.length > 0 ? TUNE_BAR_H : 0;
    const bodyStartY = n.y + hdrH + modH + badgeH + PAD_TOP;
    const moreH = hasMore ? MORE_FOOTER_H : 0;
    n.h = hdrH + modH + badgeH + PAD_TOP + totalRows * rowH + moreH + PAD_BOT;

    for (let i = 0; i < tableInputs.length; i++) {
      tableInputs[i].x = n.x;
      tableInputs[i].y = bodyStartY + (i + 0.5) * rowH;
    }
    if (primaryOutput) {
      primaryOutput.x = n.x + n.w;
      primaryOutput.y = primaryOutput.label ? bodyStartY + 0.5 * rowH : n.y + hdrH / 2;
    }

    visibleCols.forEach((c, idx) => {
      const colY = bodyStartY + (topRows + idx + 0.5) * rowH;
      const hasL = colInSet.has(c.name);
      const hasR = usedOutCols.has(c.name);
      const rColor = c.typeStr
        ? socketColorForType(c.typeStr)
        : n.kind === "view"
        ? KIND_HEADERS.view.accent
        : KIND_HEADERS.table.accent;
      const opClean = c.opName
        ? String(c.opName).replace(/^(?:\$~=|\$=|~=\s*|=\s*)\s*/, "").replace(/\(.*\)$/, "").trim()
        : null;
      const opShort = opClean ? opClean.split(".").pop() : null;
      colRows.push({
        name: c.name,
        typeStr: shortTypeLabel(c.typeStr),
        opName: opShort ? shortTypeLabel(opShort) : null,
        isComputed: Boolean(c.isComputed),
        tier: c.tier || null,
        hasLeftSocket: hasL,
        hasRightSocket: hasR,
        leftColor: KIND_HEADERS.op.accent,
        rightColor: rColor,
        y: colY,
      });
      if (hasL) {
        allInputs.push({ key: "inCol:" + c.name, edge: null, label: c.name, color: KIND_HEADERS.op.accent, x: n.x, y: colY });
      }
      if (hasR) {
        allOutputs.push({ key: "outCol:" + c.name, label: c.name, color: rColor, isPrimary: false, x: n.x + n.w, y: colY });
      }
    });

    n._moreRect = hasMore
      ? { x: n.x + 8, y: bodyStartY + totalRows * rowH + 2, w: n.w - 16, h: MORE_FOOTER_H - 2 }
      : null;
  }

  n._tableInputs = tableInputs;
  n._primaryOutput = primaryOutput;
  n._colRows = colRows;
  n._inputs = allInputs;
  n._outputs = allOutputs;
  n._chevronRect = { x: n.x + 6, y: n.y + 4, w: 20, h: hdrH - 8 };
}

function computeNodeSocketsAndSize(n) {
  const inEdges = (incomingByNode.get(n.id) || []).slice();
  const outEdges = outgoingByNode.get(n.id) || [];
  const isCollapsed = collapsedNodes.has(n.id);

  if (hasColumnRows(n)) {
    computeTableNodeGeometry(n, inEdges, outEdges, isCollapsed);
    return;
  }

  inEdges.sort((a, b) => (a.dstPortIdx != null ? a.dstPortIdx : 0) - (b.dstPortIdx != null ? b.dstPortIdx : 0));
  const isOp = n.kind === "op";
  const hdrH = isOp ? OP_HEADER_H : HEADER_H;
  const modH = 0;
  const rowH = isOp ? OP_SOCKET_ROW_H : SOCKET_ROW_H;
  const padTop = isOp ? 6 : PAD_TOP;
  const padBot = isOp ? 8 : PAD_BOT;

  const primaryOut = primaryOutputMeta(n);
  const inputs = inEdges.map((e, idx) => buildInputPortInfo(e, idx));
  const outputs = [
    { key: "__primary__", label: primaryOut.label, typeStr: "", color: primaryOut.color, isPrimary: true, x: 0, y: 0 },
  ];

  n.w = isOp ? OP_NODE_W : DEFAULT_NODE_W;
  n._inputs = inputs;
  n._outputs = outputs;
  n._tableInputs = inputs;
  n._primaryOutput = outputs[0];
  n._colRows = [];
  n._topRows = 0;
  n._hasMore = false;
  n._hiddenColCount = 0;
  n._expandedCols = false;
  n._moreRect = null;

  if (isCollapsed) {
    n.h = hdrH;
    const midY = n.y + hdrH / 2;
    for (const inp of inputs) {
      inp.x = n.x;
      inp.y = midY;
    }
    outputs[0].x = n.x + n.w;
    outputs[0].y = midY;
  } else {
    const hasTune =
      (isOp && n.tuningBadges && n.tuningBadges.length > 0) ||
      (n.kind === "view" && n.sqlBadges && n.sqlBadges.length > 0);
    const tuneH = hasTune ? TUNE_BAR_H : 0;
    const rows = Math.max(1, inputs.length, outputs.length);
    n.h = hdrH + modH + tuneH + padTop + rows * rowH + padBot;
    const bodyStartY = n.y + hdrH + modH + tuneH + padTop;
    for (let i = 0; i < inputs.length; i++) {
      inputs[i].x = n.x;
      inputs[i].y = bodyStartY + (i + 0.5) * rowH;
    }
    outputs[0].x = n.x + n.w;
    outputs[0].y = bodyStartY + 0.5 * rowH;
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
  for (const n of nodes) computeNodeSocketsAndSize(n);
  recomputeGroupBounds();
  invalidateEdgeRoutes();
}
