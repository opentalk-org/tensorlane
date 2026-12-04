// -------------------------------------------------------------------------
// Blended ComfyUI + metrics-viewer Node Renderer, Minimap & Frame Renderer
// -------------------------------------------------------------------------
function drawSocket(sx, sy, color, filled) {
  ctx.beginPath();
  ctx.arc(sx, sy, SOCKET_R + 1.4, 0, Math.PI * 2);
  ctx.fillStyle = PALETTE.canvas;
  ctx.fill();

  ctx.beginPath();
  ctx.arc(sx, sy, SOCKET_R, 0, Math.PI * 2);
  ctx.fillStyle = filled ? color : PALETTE.nodeBg;
  ctx.fill();
  ctx.strokeStyle = color;
  ctx.lineWidth = 1.5;
  ctx.stroke();
}

function drawStackedShadow(x, y, w, h, radius, borderCol, layers) {
  for (let i = layers; i >= 1; i--) {
    const off = i * 4;
    ctx.save();
    ctx.globalAlpha = i === 1 ? 0.72 : 0.44;
    roundRectPath(ctx, x + off, y + off, w, h, radius, radius);
    ctx.fillStyle = PALETTE.nodeBg;
    ctx.fill();
    ctx.strokeStyle = borderCol;
    ctx.lineWidth = 1.1;
    ctx.stroke();
    ctx.restore();
  }
}

function drawColumnNode(n, lineage) {
  const pm = persistenceMeta(n.tier);
  const isHovered = hoveredNodeId === n.id;
  const isSelected = selectedNodeId === n.id;
  const hasSearch = searchQuery.trim().length > 0;
  const isSearchHit = hasSearch && searchMatches.has(n.id);
  const accent = n._colAccent || KIND_HEADERS.table.accent;

  let alpha = pm.opacity;
  if (lineage && !lineage.nodes.has(n.id)) alpha = 0.2;
  else if (hasSearch && !isSearchHit) alpha = 0.2;

  ctx.save();
  ctx.globalAlpha = alpha;

  // Inset card body
  ctx.save();
  ctx.shadowColor = "rgba(0, 0, 0, 0.36)";
  ctx.shadowBlur = isHovered || isSelected ? 14 : 7;
  ctx.shadowOffsetY = isHovered ? 4 : 2;
  roundRectPath(ctx, n.x, n.y, n.w, n.h, 6, 6);
  ctx.fillStyle = PALETTE.columnBg;
  ctx.fill();
  ctx.restore();

  // Left 3px table-color accent bar
  ctx.save();
  roundRectPath(ctx, n.x, n.y, n.w, n.h, 6, 6);
  ctx.clip();
  ctx.fillStyle = accent;
  ctx.fillRect(n.x, n.y, 3.5, n.h);
  ctx.restore();

  // Border (dashed when ephemeral =)
  roundRectPath(ctx, n.x, n.y, n.w, n.h, 6, 6);
  if (isSelected) {
    ctx.strokeStyle = PALETTE.nodeBorderSelected;
    ctx.lineWidth = 2;
  } else if (isSearchHit) {
    ctx.strokeStyle = "#facc15";
    ctx.lineWidth = 2;
  } else if (isHovered) {
    ctx.strokeStyle = accent;
    ctx.lineWidth = 1.6;
  } else {
    ctx.strokeStyle = pm.dashed ? pm.border : "rgba(96, 165, 250, 0.36)";
    ctx.lineWidth = 1.1;
  }
  if (pm.dashed && !isSelected && !isSearchHit) ctx.setLineDash([4, 3]);
  ctx.stroke();
  ctx.setLineDash([]);

  // Row 1: subtle table label + persistence pill
  const row1Y = n.y + 17;
  const pillW = drawPersistencePill(n.x + n.w - 8, row1Y, n.tier, {
    sigilOnly: true,
    compact: true,
    alignRight: true,
    fontSize: 9,
    padX: 5,
    height: 15,
  });

  const statusCol = STATUS_COLORS[n.status] || STATUS_COLORS.unknown;
  ctx.beginPath();
  ctx.arc(n.x + 13, row1Y, 3.2, 0, Math.PI * 2);
  ctx.fillStyle = statusCol;
  ctx.fill();

  ctx.font = "500 9.5px " + FONT_MONO;
  ctx.fillStyle = PALETTE.fgMuted;
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  ctx.fillText(truncateText(ctx, n.table || "col", n.w - pillW - 32), n.x + 21, row1Y + 0.5);

  // Row 2: bold column name
  const row2Y = n.y + 39;
  ctx.font = "700 11.5px " + FONT_MONO;
  ctx.fillStyle = "#f4f6f9";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  ctx.fillText(truncateText(ctx, n.name, n.w - 22), n.x + 11, row2Y + 0.5);

  // Single left & right sockets
  if (n._inputs.length > 0) drawSocket(n.x, n.y + n.h / 2, KIND_HEADERS.op.accent, true);
  const hasOut = (outgoingByNode.get(n.id) || []).length > 0;
  drawSocket(n.x + n.w, n.y + n.h / 2, accent, hasOut);

  ctx.restore();
}

function drawTuningChipsBar(n, curY) {
  const badges = n.tuningBadges || [];
  if (!badges.length) return curY;

  ctx.fillStyle = PALETTE.tuneBarBg;
  ctx.fillRect(n.x + 1, curY + 1, n.w - 2, TUNE_BAR_H - 1);

  ctx.beginPath();
  ctx.moveTo(n.x + 1, curY + TUNE_BAR_H + 0.5);
  ctx.lineTo(n.x + n.w - 1, curY + TUNE_BAR_H + 0.5);
  ctx.strokeStyle = PALETTE.tuneBarBorder;
  ctx.lineWidth = 1;
  ctx.stroke();

  let cx = n.x + 8;
  const midY = curY + TUNE_BAR_H / 2;
  ctx.font = "600 9px " + FONT_MONO;
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  for (const b of badges) {
    const bw = Math.ceil(ctx.measureText(b).width) + 10;
    if (cx + bw > n.x + n.w - 6) break;
    roundRectPath(ctx, cx, midY - 7.5, bw, 15, 4, 4);
    ctx.fillStyle = "rgba(129, 140, 248, 0.14)";
    ctx.fill();
    ctx.strokeStyle = "rgba(129, 140, 248, 0.35)";
    ctx.lineWidth = 0.8;
    ctx.stroke();
    ctx.fillStyle = "#c7d2fe";
    ctx.fillText(b, cx + 5, midY + 0.5);
    cx += bw + 4;
  }
  return curY + TUNE_BAR_H;
}

function drawStandardNode(n, lineage) {
  const hdr = classifyNodeHeader(n);
  const pm = persistenceMeta(n.tier);
  const isOp = n.kind === "op";
  const isEditable = n.kind === "editable" || n.isEditableRoot;
  const isTable = n.kind === "table" && !isEditable;
  const isView = n.kind === "view";
  const isCollapsed = collapsedNodes.has(n.id);
  const isHovered = hoveredNodeId === n.id;
  const isSelected = selectedNodeId === n.id;
  const hasSearch = searchQuery.trim().length > 0;
  const isSearchHit = hasSearch && searchMatches.has(n.id);
  const hdrH = isOp ? OP_HEADER_H : HEADER_H;
  const radius = isEditable ? 5 : NODE_RADIUS;

  let alpha = pm.opacity;
  if (lineage && !lineage.nodes.has(n.id)) alpha = 0.2;
  else if (hasSearch && !isSearchHit) alpha = 0.2;

  ctx.save();
  ctx.globalAlpha = alpha;

  // Stacked-card silhouettes (metrics-viewer style)
  if (isTable) {
    drawStackedShadow(n.x, n.y, n.w, n.h, radius, hdr.accent, 1);
  } else if (isOp && n.concurrency > 1) {
    drawStackedShadow(n.x, n.y, n.w, n.h, radius, hdr.accent, n.concurrency > 2 ? 2 : 1);
  }

  // 1. Node drop shadow & body fill
  ctx.save();
  ctx.shadowColor = "rgba(0, 0, 0, 0.42)";
  ctx.shadowBlur = isHovered || isSelected ? 18 : 10;
  ctx.shadowOffsetY = isHovered ? 5 : 3;
  roundRectPath(ctx, n.x, n.y, n.w, n.h, radius, radius);
  ctx.fillStyle = PALETTE.nodeBg;
  ctx.fill();
  ctx.restore();

  // 2. ComfyUI colored header bar
  roundRectPath(ctx, n.x, n.y, n.w, hdrH, radius, isCollapsed ? radius : 0);
  ctx.fillStyle = hdr.bg;
  ctx.fill();

  // Editable root table: left 5px emerald accent bar
  if (isEditable) {
    ctx.save();
    roundRectPath(ctx, n.x, n.y, n.w, n.h, radius, radius);
    ctx.clip();
    ctx.fillStyle = KIND_HEADERS.editable.accent;
    ctx.fillRect(n.x, n.y, 5, n.h);
    ctx.restore();
  }

  // Subtle top sheen
  ctx.save();
  ctx.beginPath();
  ctx.moveTo(n.x + radius, n.y + 0.5);
  ctx.lineTo(n.x + n.w - radius, n.y + 0.5);
  ctx.strokeStyle = "rgba(255, 255, 255, 0.14)";
  ctx.lineWidth = 1;
  ctx.stroke();
  ctx.restore();

  // 3. Outer border (persistence-driven; dashed for ephemeral =)
  roundRectPath(ctx, n.x, n.y, n.w, n.h, radius, radius);
  if (isSelected) {
    ctx.strokeStyle = PALETTE.nodeBorderSelected;
    ctx.lineWidth = 2;
  } else if (isSearchHit) {
    ctx.strokeStyle = "#facc15";
    ctx.lineWidth = 2;
  } else if (isHovered) {
    ctx.strokeStyle = hdr.accent;
    ctx.lineWidth = Math.max(1.6, pm.borderWidth);
  } else {
    ctx.strokeStyle = pm.dashed ? pm.border : hdr.accent;
    ctx.lineWidth = pm.dashed ? 1.2 : 1.3;
  }
  if (pm.dashed && !isSelected && !isSearchHit) ctx.setLineDash([5, 3]);
  ctx.stroke();
  ctx.setLineDash([]);

  // 4. Header content: chevron + status dot + title + tag/pill
  const midHdrY = n.y + hdrH / 2;
  const leftPad = isEditable ? 4 : 0;

  ctx.fillStyle = hoveredChevronId === n.id ? "#ffffff" : "rgba(229, 232, 236, 0.78)";
  ctx.font = "600 11px " + FONT_SANS;
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillText(isCollapsed ? "▸" : "▾", n.x + 14 + leftPad, midHdrY + 0.5);

  const statusCol = STATUS_COLORS[n.status] || STATUS_COLORS.unknown;
  ctx.beginPath();
  ctx.arc(n.x + 28 + leftPad, midHdrY, 3.8, 0, Math.PI * 2);
  ctx.fillStyle = statusCol;
  ctx.fill();
  ctx.strokeStyle = "rgba(14, 16, 20, 0.65)";
  ctx.lineWidth = 1.1;
  ctx.stroke();

  let rightEdge = n.x + n.w - 7;
  const pillW = drawPersistencePill(rightEdge, midHdrY, n.tier, {
    sigilOnly: isOp || isView,
    compact: true,
    alignRight: true,
    fontSize: 8.8,
    padX: 5,
    height: 15,
  });
  rightEdge -= pillW + 5;

  if (isView) {
    const tagTxt = "SQL VIEW";
    ctx.font = "700 8px " + FONT_MONO;
    const tw = Math.ceil(ctx.measureText(tagTxt).width) + 8;
    roundRectPath(ctx, rightEdge - tw, midHdrY - 7, tw, 14, 3, 3);
    ctx.fillStyle = "rgba(245, 158, 11, 0.2)";
    ctx.fill();
    ctx.fillStyle = "#fcd34d";
    ctx.textAlign = "center";
    ctx.fillText(tagTxt, rightEdge - tw / 2, midHdrY + 0.5);
    rightEdge -= tw + 5;
  }

  let nameStartX = n.x + 37 + leftPad;
  if (isOp) {
    ctx.font = "italic 700 11px " + FONT_SANS;
    ctx.fillStyle = hdr.accent;
    ctx.textAlign = "left";
    ctx.fillText("ƒ", nameStartX, midHdrY + 0.5);
    nameStartX += 10;
  }
  ctx.font = "700 11px " + FONT_MONO;
  ctx.fillStyle = "#f4f6f9";
  ctx.textAlign = "left";
  ctx.fillText(truncateText(ctx, n.name, Math.max(20, rightEdge - nameStartX)), nameStartX, midHdrY + 0.5);

  // 5. Body content (when expanded)
  if (!isCollapsed) {
    let curY = n.y + hdrH;
    ctx.beginPath();
    ctx.moveTo(n.x + 0.5, curY + 0.5);
    ctx.lineTo(n.x + n.w - 0.5, curY + 0.5);
    ctx.strokeStyle = "rgba(0, 0, 0, 0.35)";
    ctx.lineWidth = 1;
    ctx.stroke();

    if (isOp && n.tuningBadges && n.tuningBadges.length > 0) {
      curY = drawTuningChipsBar(n, curY);
    }

    const hasInputs = n._inputs.length > 0;
    const leftMaxW = hasInputs ? n.w * 0.52 - 12 : 0;
    const rightMaxW = hasInputs ? n.w * 0.44 - 12 : n.w - 26;

    ctx.font = "500 10.5px " + FONT_MONO;
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    for (const inp of n._inputs) {
      ctx.fillStyle = PALETTE.fgSecondary;
      ctx.fillText(truncateText(ctx, inp.label, leftMaxW), n.x + 10 + leftPad, inp.y + 0.5);
    }

    ctx.textAlign = "right";
    for (const out of n._outputs) {
      if (out.isPrimary) {
        ctx.font = "600 10px " + FONT_SANS;
        ctx.fillStyle = out.color;
        ctx.fillText(truncateText(ctx, out.label, rightMaxW), n.x + n.w - 10, out.y + 0.5);
      } else {
        let typeW = 0;
        if (out.typeStr) {
          ctx.font = "500 9px " + FONT_MONO;
          ctx.fillStyle = PALETTE.fgDisabled;
          ctx.fillText(out.typeStr, n.x + n.w - 10, out.y + 0.5);
          typeW = ctx.measureText(out.typeStr).width + 5;
        }
        ctx.font = "500 10.5px " + FONT_MONO;
        ctx.fillStyle = PALETTE.fg;
        ctx.fillText(truncateText(ctx, out.label, Math.max(20, rightMaxW - typeW)), n.x + n.w - 10 - typeW, out.y + 0.5);
      }
    }

    if (n._hasMore && n._moreRect) {
      const mr = n._moreRect;
      const isHoverMore = hoveredMoreId === n.id;
      roundRectPath(ctx, mr.x, mr.y, mr.w, mr.h, 5, 5);
      ctx.fillStyle = isHoverMore ? "rgba(96, 158, 250, 0.16)" : "rgba(255, 255, 255, 0.04)";
      ctx.fill();
      ctx.font = "500 10px " + FONT_SANS;
      ctx.fillStyle = isHoverMore ? "#93c5fd" : PALETTE.fgMuted;
      ctx.textAlign = "center";
      const footerTxt = n._expandedCols
        ? "▴ Show fewer columns"
        : "▾ +" + n._hiddenColCount + " more (" + n.columns.length + " total)";
      ctx.fillText(footerTxt, mr.x + mr.w / 2, mr.y + mr.h / 2 + 0.5);
    }
  }

  // 6. ComfyUI sockets
  if (isCollapsed) {
    if (n._inputs.length > 0) drawSocket(n.x, n.y + hdrH / 2, n._inputs[0].color, true);
    if (n._outputs.length > 0) drawSocket(n.x + n.w, n.y + hdrH / 2, n._outputs[0].color, true);
  } else {
    for (const inp of n._inputs) drawSocket(inp.x, inp.y, inp.color, true);
    const hasOutWires = (outgoingByNode.get(n.id) || []).length > 0;
    for (const out of n._outputs) {
      drawSocket(out.x, out.y, out.color, out.isPrimary ? hasOutWires : true);
    }
  }

  ctx.restore();
}

function drawNode(n, lineage) {
  if (n.kind === "column") drawColumnNode(n, lineage);
  else drawStandardNode(n, lineage);
}
