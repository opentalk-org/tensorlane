// -------------------------------------------------------------------------
// ComfyUI Node Renderer, Minimap & Main Frame Renderer
// -------------------------------------------------------------------------
function shouldSkipNodeDraw(n) {
  if (isNodeHiddenByContainer(n)) return true;
  const cid = nodeToContainer.get(n.id);
  if (cid && isContainerInMacroLod(containerById.get(cid))) return true;
  return false;
}

function drawNode(n, lineage) {
  if (shouldSkipNodeDraw(n)) return;

  const hdr = classifyNodeHeader(n);
  const pm = persistenceMeta(n.tier);
  const isCollapsed = collapsedNodes.has(n.id);
  const isHovered = hoveredNodeId === n.id;
  const isSelected = selectedNodeId === n.id;
  const hasSearch = searchQuery.trim().length > 0;
  const isSearchHit = hasSearch && searchMatches.has(n.id);

  let alpha = pm.opacity;
  if (lineage && !lineage.nodes.has(n.id)) alpha = 0.22;
  else if (hasSearch && !isSearchHit) alpha = 0.22;

  ctx.save();
  ctx.globalAlpha = alpha;

  // 1. Node shadow & body fill
  ctx.save();
  ctx.shadowColor = "rgba(0, 0, 0, 0.42)";
  ctx.shadowBlur = isHovered || isSelected ? 18 : 10;
  ctx.shadowOffsetY = isHovered ? 5 : 3;
  roundRectPath(ctx, n.x, n.y, n.w, n.h, NODE_RADIUS, NODE_RADIUS);
  ctx.fillStyle = PALETTE.nodeBg;
  ctx.fill();
  ctx.restore();

  // 2. Header bar
  roundRectPath(
    ctx,
    n.x,
    n.y,
    n.w,
    HEADER_H,
    NODE_RADIUS,
    isCollapsed ? NODE_RADIUS : 0
  );
  ctx.fillStyle = hdr.bg;
  ctx.fill();

  // Subtle top highlight inside header
  ctx.save();
  ctx.beginPath();
  ctx.moveTo(n.x + NODE_RADIUS, n.y + 0.5);
  ctx.lineTo(n.x + n.w - NODE_RADIUS, n.y + 0.5);
  ctx.strokeStyle = "rgba(255, 255, 255, 0.14)";
  ctx.lineWidth = 1;
  ctx.stroke();
  ctx.restore();

  // 3. Outer border (persistence-driven: emerald/blue/purple solid, muted dashed for =)
  roundRectPath(ctx, n.x, n.y, n.w, n.h, NODE_RADIUS, NODE_RADIUS);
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
    ctx.strokeStyle = pm.border;
    ctx.lineWidth = pm.borderWidth;
  }
  if (pm.dashed && !isSelected && !isSearchHit) ctx.setLineDash([5, 3]);
  ctx.stroke();
  ctx.setLineDash([]);

  // 4. Header content: chevron + status dot + title + persistence pill
  const midHdrY = n.y + HEADER_H / 2;

  // Collapse chevron
  ctx.fillStyle = hoveredChevronId === n.id ? "#ffffff" : "rgba(229, 232, 236, 0.78)";
  ctx.font = "600 11px " + FONT_SANS;
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillText(isCollapsed ? "▸" : "▾", n.x + 15, midHdrY + 0.5);

  // Sync status dot with crisp dark ring
  const statusCol = STATUS_COLORS[n.status] || STATUS_COLORS.unknown;
  ctx.beginPath();
  ctx.arc(n.x + 30, midHdrY, 4.2, 0, Math.PI * 2);
  ctx.fillStyle = statusCol;
  ctx.fill();
  ctx.strokeStyle = "rgba(14, 16, 20, 0.65)";
  ctx.lineWidth = 1.2;
  ctx.stroke();

  // Persistence pill on right of header
  const pillW = drawPersistencePill(n.x + n.w - 8, midHdrY, n.tier, {
    compact: true,
    alignRight: true,
    fontSize: 9,
    padX: 5,
    height: 16,
  });

  // Bold node name (with subtle ƒ prefix for op nodes)
  let nameStartX = n.x + 40;
  if (n.kind === "op") {
    ctx.font = "italic 700 11.5px " + FONT_SANS;
    ctx.fillStyle = hdr.accent;
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText("ƒ", nameStartX, midHdrY + 0.5);
    nameStartX += 11;
  }
  ctx.font = "700 11.5px " + FONT_MONO;
  ctx.fillStyle = "#f4f6f9";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  const titleMaxW = Math.max(24, n.x + n.w - pillW - 14 - nameStartX);
  ctx.fillText(truncateText(ctx, n.name, titleMaxW), nameStartX, midHdrY + 0.5);

  // 5. Body content (when expanded)
  if (!isCollapsed) {
    let curY = n.y + HEADER_H;

    // Header/body separator
    ctx.beginPath();
    ctx.moveTo(n.x + 0.5, curY + 0.5);
    ctx.lineTo(n.x + n.w - 0.5, curY + 0.5);
    ctx.strokeStyle = "rgba(0, 0, 0, 0.35)";
    ctx.lineWidth = 1;
    ctx.stroke();

    // Inline op badge row for nodes whose ops aren't already listed per-column
    if (n.kind !== "op" && !n._hasComputedCols && n.ops && n.ops.length > 0) {
      ctx.fillStyle = PALETTE.opBarBg;
      ctx.fillRect(n.x + 1, curY + 1, n.w - 2, OP_BAR_H - 1);

      ctx.beginPath();
      ctx.moveTo(n.x + 1, curY + OP_BAR_H + 0.5);
      ctx.lineTo(n.x + n.w - 1, curY + OP_BAR_H + 0.5);
      ctx.strokeStyle = PALETTE.opBarBorder;
      ctx.lineWidth = 1;
      ctx.stroke();

      const opLabel =
        n.ops.length === 1
          ? n.ops[0]
          : n.ops.slice(0, 2).join(" · ") + (n.ops.length > 2 ? " +" + (n.ops.length - 2) : "");
      ctx.font = "italic 600 11px " + FONT_SANS;
      ctx.fillStyle = hdr.accent;
      ctx.textAlign = "left";
      ctx.textBaseline = "middle";
      ctx.fillText("ƒ", n.x + 10, curY + OP_BAR_H / 2 + 0.5);

      ctx.font = "500 11px " + FONT_MONO;
      ctx.fillStyle = PALETTE.fgSecondary;
      ctx.fillText(truncateText(ctx, opLabel, n.w - 30), n.x + 22, curY + OP_BAR_H / 2 + 0.5);

      curY += OP_BAR_H;
    }

    // Available label widths so left & right labels never collide
    const hasInputs = n._inputs.length > 0;
    const leftMaxW = hasInputs ? n.w * 0.44 - 12 : 0;
    const rightMaxW = hasInputs ? n.w * 0.52 - 12 : n.w - 26;

    // Left input socket labels
    ctx.font = "500 11px " + FONT_MONO;
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    for (const inp of n._inputs) {
      ctx.fillStyle = PALETTE.fgSecondary;
      ctx.fillText(truncateText(ctx, inp.label, leftMaxW), n.x + 11, inp.y + 0.5);
    }

    // Right output socket labels
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    for (const out of n._outputs) {
      if (out.isPrimary) {
        ctx.font = "600 10.5px " + FONT_SANS;
        ctx.fillStyle = out.color;
        ctx.fillText(out.label, n.x + n.w - 11, out.y + 0.5);
      } else if (out.isComputed) {
        let rightOffset = 11;
        // Per-column persistence sigil ($= / *= / ~= / =)
        if (out.tier) {
          const cpm = persistenceMeta(out.tier);
          ctx.font = "700 9.5px " + FONT_MONO;
          ctx.fillStyle = cpm.fg;
          ctx.fillText(cpm.sigil, n.x + n.w - rightOffset, out.y + 0.5);
          rightOffset += ctx.measureText(cpm.sigil).width + 7;
        }
        // Op name (`ƒ op_name`)
        if (out.opName) {
          const opTxt = "ƒ " + out.opName;
          ctx.font = "500 10px " + FONT_MONO;
          const maxOpW = Math.max(48, rightMaxW * 0.52);
          const clippedOp = truncateText(ctx, opTxt, maxOpW);
          ctx.fillStyle = "#a5b4fc";
          ctx.fillText(clippedOp, n.x + n.w - rightOffset, out.y + 0.5);
          rightOffset += ctx.measureText(clippedOp).width + 8;
        }
        // Column name
        ctx.font = "600 11px " + FONT_MONO;
        ctx.fillStyle = PALETTE.fg;
        const maxColW = Math.max(28, rightMaxW - (rightOffset - 11));
        ctx.fillText(truncateText(ctx, out.label, maxColW), n.x + n.w - rightOffset, out.y + 0.5);
      } else {
        let typeW = 0;
        if (out.typeStr) {
          ctx.font = "500 9.5px " + FONT_MONO;
          ctx.fillStyle = PALETTE.fgDisabled;
          ctx.fillText(out.typeStr, n.x + n.w - 11, out.y + 0.5);
          typeW = ctx.measureText(out.typeStr).width + 6;
        }
        ctx.font = "500 11px " + FONT_MONO;
        ctx.fillStyle = PALETTE.fg;
        const maxColW = Math.max(24, rightMaxW - typeW);
        ctx.fillText(truncateText(ctx, out.label, maxColW), n.x + n.w - 11 - typeW, out.y + 0.5);
      }
    }

    // Expandable "+N more columns" footer
    if (n._hasMore && n._moreRect) {
      const mr = n._moreRect;
      const isHoverMore = hoveredMoreId === n.id;
      roundRectPath(ctx, mr.x, mr.y, mr.w, mr.h, 5, 5);
      ctx.fillStyle = isHoverMore ? "rgba(96, 158, 250, 0.16)" : "rgba(255, 255, 255, 0.04)";
      ctx.fill();
      ctx.font = "500 10.5px " + FONT_SANS;
      ctx.fillStyle = isHoverMore ? "#93c5fd" : PALETTE.fgMuted;
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      const footerTxt = n._expandedCols
        ? "▴ Show fewer columns"
        : "▾ +" + n._hiddenColCount + " more columns (" + n.columns.length + " total)";
      ctx.fillText(footerTxt, mr.x + mr.w / 2, mr.y + mr.h / 2 + 0.5);
    }
  }

  // 6. ComfyUI sockets (● ports on exact left & right edges)
  const drawSocket = (sx, sy, color, filled) => {
    ctx.beginPath();
    ctx.arc(sx, sy, SOCKET_R + 1.4, 0, Math.PI * 2);
    ctx.fillStyle = PALETTE.canvas;
    ctx.fill();

    ctx.beginPath();
    ctx.arc(sx, sy, SOCKET_R, 0, Math.PI * 2);
    ctx.fillStyle = filled ? color : PALETTE.nodeBg;
    ctx.fill();
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.6;
    ctx.stroke();
  };

  if (isCollapsed) {
    if (n._inputs.length > 0) drawSocket(n.x, n.y + HEADER_H / 2, n._inputs[0].color, true);
    if (n._outputs.length > 0) drawSocket(n.x + n.w, n.y + HEADER_H / 2, n._outputs[0].color, true);
  } else {
    for (const inp of n._inputs) drawSocket(inp.x, inp.y, inp.color, true);
    const hasOutWires = (outgoingByNode.get(n.id) || []).length > 0;
    for (const out of n._outputs) {
      drawSocket(out.x, out.y, out.color, out.isPrimary ? hasOutWires : true);
    }
  }

  ctx.restore();
}

function renderMinimap() {
  const mw = minimapWrap.clientWidth || 192;
  const mh = minimapWrap.clientHeight || 126;
  const targetW = Math.round(mw * dpr);
  const targetH = Math.round(mh * dpr);
  if (minimapCanvas.width !== targetW || minimapCanvas.height !== targetH) {
    minimapCanvas.width = targetW;
    minimapCanvas.height = targetH;
  }

  mctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  mctx.clearRect(0, 0, mw, mh);
  if (!nodes.length) return;

  const b = getGraphBounds();
  const pad = 40;
  const minX = b.minX - pad;
  const minY = b.minY - pad;
  const bw = Math.max(1, b.maxX - b.minX + pad * 2);
  const bh = Math.max(1, b.maxY - b.minY + pad * 2);

  const s = Math.min((mw - 12) / bw, (mh - 12) / bh);
  const ox = (mw - bw * s) / 2;
  const oy = (mh - bh * s) / 2;
  mmTransform = { minX, minY, s, ox, oy };

  // Table containers
  for (const g of containerById.values()) {
    if (!g.visible) continue;
    const pm = persistenceMeta(g.tier);
    const gx = ox + (g.x - minX) * s;
    const gy = oy + (g.y - minY) * s;
    const gw = Math.max(4, g.w * s);
    const gh = Math.max(3, g.h * s);
    mctx.fillStyle = pm.bg;
    mctx.strokeStyle = pm.border;
    mctx.lineWidth = 1;
    mctx.fillRect(gx, gy, gw, gh);
    mctx.strokeRect(gx, gy, gw, gh);
  }

  // Edges
  mctx.strokeStyle = "rgba(148, 163, 184, 0.28)";
  mctx.lineWidth = 1;
  mctx.beginPath();
  for (const e of edges) {
    if (!isEdgeVisible(e)) continue;
    const pt = findEdgeEndpoints(e);
    if (!pt) continue;
    mctx.moveTo(ox + (pt.sx - minX) * s, oy + (pt.sy - minY) * s);
    mctx.lineTo(ox + (pt.tx - minX) * s, oy + (pt.ty - minY) * s);
  }
  mctx.stroke();

  // Nodes
  for (const n of nodes) {
    if (isNodeHiddenByContainer(n)) continue;
    const hdr = classifyNodeHeader(n);
    const nx = ox + (n.x - minX) * s;
    const ny = oy + (n.y - minY) * s;
    const nw = Math.max(3, n.w * s);
    const nh = Math.max(2.5, n.h * s);
    mctx.fillStyle = n.id === selectedNodeId ? "#609efa" : hdr.accent;
    mctx.globalAlpha = n.id === selectedNodeId || n.id === hoveredNodeId ? 0.95 : 0.72;
    mctx.fillRect(nx, ny, nw, nh);
  }
  mctx.globalAlpha = 1;

  // Viewport rectangle
  const rx = ox + (-tx / scale - minX) * s;
  const ry = oy + (-ty / scale - minY) * s;
  const rw = (viewW / scale) * s;
  const rh = (viewH / scale) * s;

  mctx.fillStyle = "rgba(96, 158, 250, 0.14)";
  mctx.strokeStyle = "rgba(96, 158, 250, 0.85)";
  mctx.lineWidth = 1.2;
  mctx.fillRect(rx, ry, rw, rh);
  mctx.strokeRect(rx, ry, rw, rh);
}

function renderFrame() {
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  drawGrid();

  if (nodes.length > 0) {
    ctx.save();
    ctx.translate(tx, ty);
    ctx.scale(scale, scale);

    const lineage = getLineageSet(hoveredNodeId, hoveredContainerId);

    drawGroups(lineage);
    drawEdges(lineage);
    drawContainerRailSockets(lineage);

    // Draw nodes (hovered/selected last so they sit cleanly on top)
    for (const n of nodes) {
      if (n.id === hoveredNodeId || n.id === selectedNodeId) continue;
      drawNode(n, lineage);
    }
    if (selectedNodeId && selectedNodeId !== hoveredNodeId && nodeMap.has(selectedNodeId)) {
      drawNode(nodeMap.get(selectedNodeId), lineage);
    }
    if (hoveredNodeId && nodeMap.has(hoveredNodeId)) {
      drawNode(nodeMap.get(hoveredNodeId), lineage);
    }

    ctx.restore();
  }

  renderMinimap();
}
