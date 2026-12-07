// -------------------------------------------------------------------------
// Blended ComfyUI + metrics-viewer Node Renderer (Unified Table Boxes)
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

function drawModuleSubtitleBar(n, curY, leftPad) {
  if (!n.moduleName) return curY;
  ctx.fillStyle = "rgba(15, 17, 22, 0.72)";
  ctx.fillRect(n.x + 1 + leftPad, curY + 1, n.w - 2 - leftPad, MOD_SUB_H - 1);

  ctx.beginPath();
  ctx.moveTo(n.x + 1, curY + MOD_SUB_H + 0.5);
  ctx.lineTo(n.x + n.w - 1, curY + MOD_SUB_H + 0.5);
  ctx.strokeStyle = "rgba(255, 255, 255, 0.05)";
  ctx.lineWidth = 1;
  ctx.stroke();

  ctx.font = "500 8.8px " + FONT_MONO;
  ctx.fillStyle = PALETTE.fgMuted;
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  ctx.fillText(truncateText(ctx, n.moduleName, n.w - 18 - leftPad), n.x + 10 + leftPad, curY + MOD_SUB_H / 2 + 0.5);
  return curY + MOD_SUB_H;
}

function drawTuningChipsBar(n, curY, customBadges, isSql) {
  const badges = customBadges || n.tuningBadges || [];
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
    ctx.fillStyle = isSql ? "rgba(245, 158, 11, 0.14)" : "rgba(129, 140, 248, 0.14)";
    ctx.fill();
    ctx.strokeStyle = isSql ? "rgba(245, 158, 11, 0.38)" : "rgba(129, 140, 248, 0.35)";
    ctx.lineWidth = 0.8;
    ctx.stroke();
    ctx.fillStyle = isSql ? "#fcd34d" : "#c7d2fe";
    ctx.fillText(b, cx + 5, midY + 0.5);
    cx += bw + 4;
  }
  return curY + TUNE_BAR_H;
}

function drawTableBody(n, leftPad) {
  const tableInputs = n._tableInputs || [];
  const primaryOut = n._primaryOutput;
  const colRows = n._colRows || [];
  const hasTop = tableInputs.length > 0 || Boolean(primaryOut);

  if (hasTop) {
    const leftMaxW = primaryOut ? n.w * 0.56 - 12 : n.w - 24 - leftPad;
    ctx.font = "500 10.5px " + FONT_MONO;
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    for (const inp of tableInputs) {
      ctx.fillStyle = PALETTE.fgSecondary;
      ctx.fillText(truncateText(ctx, inp.label, leftMaxW), n.x + 12 + leftPad, inp.y + 0.5);
    }
    if (primaryOut) {
      ctx.font = "600 10px " + FONT_SANS;
      ctx.fillStyle = primaryOut.color;
      ctx.textAlign = "right";
      ctx.fillText(primaryOut.label, n.x + n.w - 12, primaryOut.y + 0.5);
    }
    if (colRows.length > 0) {
      const divY = colRows[0].y - SOCKET_ROW_H / 2;
      ctx.beginPath();
      ctx.moveTo(n.x + 8 + leftPad, divY);
      ctx.lineTo(n.x + n.w - 8, divY);
      ctx.strokeStyle = "rgba(255, 255, 255, 0.07)";
      ctx.lineWidth = 1;
      ctx.stroke();
    }
  }

  ctx.textBaseline = "middle";
  for (const row of colRows) {
    let rightUsedW = 0;
    let cursorR = n.x + n.w - 12;

    if (row.isComputed && row.opName) {
      const tierStr = row.tier ? row.tier + " " : "";
      const cpm = persistenceMeta(row.tier || "$=");
      ctx.font = "500 9.5px " + FONT_MONO;
      ctx.fillStyle = KIND_HEADERS.op.accent;
      ctx.textAlign = "right";
      ctx.fillText(row.opName, cursorR, row.y + 0.5);
      const ow = ctx.measureText(row.opName).width + 4;
      cursorR -= ow;
      rightUsedW += ow;
      if (tierStr) {
        ctx.font = "700 9px " + FONT_MONO;
        ctx.fillStyle = cpm.color;
        ctx.fillText(cpm.sigil, cursorR, row.y + 0.5);
        const sw = ctx.measureText(cpm.sigil).width + 5;
        cursorR -= sw;
        rightUsedW += sw;
      }
    } else {
      if (row.isComputed && row.tier) {
        const cpm = persistenceMeta(row.tier);
        ctx.font = "700 9px " + FONT_MONO;
        ctx.fillStyle = cpm.color;
        ctx.textAlign = "right";
        ctx.fillText(cpm.sigil, cursorR, row.y + 0.5);
        const sw = ctx.measureText(cpm.sigil).width + 5;
        cursorR -= sw;
        rightUsedW += sw;
      }

      if (row.typeStr) {
        ctx.font = "500 9.5px " + FONT_MONO;
        ctx.fillStyle = PALETTE.fgDisabled;
        ctx.textAlign = "right";
        ctx.fillText(row.typeStr, cursorR, row.y + 0.5);
        rightUsedW += ctx.measureText(row.typeStr).width + 6;
      }
    }

    const nameMaxW = Math.max(36, n.w - 24 - leftPad - rightUsedW);
    ctx.font = (row.isComputed ? "600 " : "500 ") + "10.5px " + FONT_MONO;
    ctx.fillStyle = row.isComputed ? "#e2e8f0" : PALETTE.fg;
    ctx.textAlign = "left";
    ctx.fillText(truncateText(ctx, row.name, nameMaxW), n.x + 12 + leftPad, row.y + 0.5);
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

function drawTableSockets(n) {
  for (const inp of n._tableInputs || []) {
    drawSocket(inp.x, inp.y, inp.color, true);
  }
  if (n._primaryOutput) {
    drawSocket(n._primaryOutput.x, n._primaryOutput.y, n._primaryOutput.color, true);
  }
  for (const row of n._colRows || []) {
    if (row.hasLeftSocket) drawSocket(n.x, row.y, row.leftColor, true);
    if (row.hasRightSocket) drawSocket(n.x + n.w, row.y, row.rightColor, true);
  }
}

function drawNode(n, lineage) {
  const hdr = classifyNodeHeader(n);
  const pm = persistenceMeta(n.tier);
  const isOp = n.kind === "op";
  const isTbl = hasColumnRows(n);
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

  if (isTable) {
    drawStackedShadow(n.x, n.y, n.w, n.h, radius, hdr.accent, 1);
  } else if (isOp && n.concurrency > 1) {
    drawStackedShadow(n.x, n.y, n.w, n.h, radius, hdr.accent, n.concurrency > 2 ? 2 : 1);
  }

  // 1. Crisp offset shadow & body fill (no shadowBlur for 60fps)
  roundRectPath(ctx, n.x + 2, n.y + 4, n.w, n.h, radius, radius);
  ctx.fillStyle = "rgba(0, 0, 0, 0.28)";
  ctx.fill();
  roundRectPath(ctx, n.x, n.y, n.w, n.h, radius, radius);
  ctx.fillStyle = PALETTE.nodeBg;
  ctx.fill();

  // 2. ComfyUI colored header bar
  roundRectPath(ctx, n.x, n.y, n.w, hdrH, radius, isCollapsed ? radius : 0);
  ctx.fillStyle = hdr.bg;
  ctx.fill();

  if (isEditable) {
    ctx.save();
    roundRectPath(ctx, n.x, n.y, n.w, n.h, radius, radius);
    ctx.clip();
    ctx.fillStyle = KIND_HEADERS.editable.accent;
    ctx.fillRect(n.x, n.y, 5, n.h);
    ctx.restore();
  }

  ctx.save();
  ctx.beginPath();
  ctx.moveTo(n.x + radius, n.y + 0.5);
  ctx.lineTo(n.x + n.w - radius, n.y + 0.5);
  ctx.strokeStyle = "rgba(255, 255, 255, 0.14)";
  ctx.lineWidth = 1;
  ctx.stroke();
  ctx.restore();

  // 3. Outer border (dashed for ephemeral =)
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

  // 4. Header content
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

  // 5. Body content (LOD skip tiny body/column text when zoomed way out)
  if (!isCollapsed && scale >= 0.35) {
    let curY = n.y + hdrH;
    ctx.beginPath();
    ctx.moveTo(n.x + 0.5, curY + 0.5);
    ctx.lineTo(n.x + n.w - 0.5, curY + 0.5);
    ctx.strokeStyle = "rgba(0, 0, 0, 0.35)";
    ctx.lineWidth = 1;
    ctx.stroke();

    if (isOp && n.tuningBadges && n.tuningBadges.length > 0) curY = drawTuningChipsBar(n, curY);
    else if (isView && n.sqlBadges && n.sqlBadges.length > 0) curY = drawTuningChipsBar(n, curY, n.sqlBadges, true);

    if (isTbl) {
      drawTableBody(n, leftPad);
    } else {
      const hasInputs = n._inputs.length > 0;
      const leftMaxW = hasInputs ? n.w * 0.58 - 12 : 0;
      const rightMaxW = hasInputs ? n.w * 0.38 - 10 : n.w - 24;
      ctx.font = "500 10.5px " + FONT_MONO;
      ctx.textAlign = "left";
      ctx.textBaseline = "middle";
      for (const inp of n._inputs) {
        ctx.fillStyle = PALETTE.fgSecondary;
        ctx.fillText(truncateText(ctx, inp.label, leftMaxW), n.x + 10, inp.y + 0.5);
      }
      ctx.textAlign = "right";
      for (const out of n._outputs) {
        ctx.font = "600 10px " + FONT_SANS;
        ctx.fillStyle = out.color;
        ctx.fillText(truncateText(ctx, out.label, rightMaxW), n.x + n.w - 10, out.y + 0.5);
      }
    }
  }

  // 6. Sockets
  if (isCollapsed) {
    if (n._inputs.length > 0) drawSocket(n.x, n.y + hdrH / 2, n._inputs[0].color, true);
    if (n._outputs.length > 0) drawSocket(n.x + n.w, n.y + hdrH / 2, n._outputs[0].color, true);
  } else if (isTbl) {
    drawTableSockets(n);
  } else {
    for (const inp of n._inputs) drawSocket(inp.x, inp.y, inp.color, true);
    const hasOutWires = (outgoingByNode.get(n.id) || []).length > 0;
    for (const out of n._outputs) drawSocket(out.x, out.y, out.color, hasOutWires);
  }

  ctx.restore();
}
