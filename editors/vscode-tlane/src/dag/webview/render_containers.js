// -------------------------------------------------------------------------
// Persistence Pills & Two-Level Table Container Renderer (with LOD & Collapse)
// -------------------------------------------------------------------------
function drawPersistencePill(x, centerY, tier, opts) {
  const pm = persistenceMeta(tier);
  const compact = Boolean(opts && opts.compact);
  const fontSize = (opts && opts.fontSize) || (compact ? 9.5 : 10);
  const padX = (opts && opts.padX) || (compact ? 6 : 7);
  const pillH = (opts && opts.height) || (compact ? 17 : 19);
  const alignRight = Boolean(opts && opts.alignRight);
  const text = pm.icon + " " + (compact ? pm.shortLabel : pm.label) + " " + pm.sigil;

  ctx.save();
  ctx.font = "700 " + fontSize + "px " + FONT_MONO;
  const textW = ctx.measureText(text).width;
  const w = Math.ceil(textW + padX * 2);
  const px = alignRight ? x - w : x;
  const py = centerY - pillH / 2;

  roundRectPath(ctx, px, py, w, pillH, pillH / 2, pillH / 2);
  ctx.fillStyle = pm.bg;
  ctx.fill();
  ctx.strokeStyle = pm.border;
  ctx.lineWidth = pm.dashed ? 1 : 1.1;
  if (pm.dashed) ctx.setLineDash([3, 2]);
  ctx.stroke();
  ctx.setLineDash([]);

  ctx.fillStyle = pm.color;
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  ctx.fillText(text, px + padX, centerY + 0.5);
  ctx.restore();
  return w;
}

function drawRailSocket(sx, sy, color) {
  ctx.beginPath();
  ctx.arc(sx, sy, SOCKET_R + 1.8, 0, Math.PI * 2);
  ctx.fillStyle = PALETTE.canvas;
  ctx.fill();

  ctx.beginPath();
  ctx.arc(sx, sy, SOCKET_R + 0.4, 0, Math.PI * 2);
  ctx.fillStyle = color;
  ctx.fill();
  ctx.strokeStyle = "#ffffff";
  ctx.lineWidth = 1.2;
  ctx.stroke();
}

function drawCollapsedTableContainer(g, pm, isHovered, isSelected) {
  ctx.save();
  ctx.shadowColor = "rgba(0, 0, 0, 0.45)";
  ctx.shadowBlur = isHovered || isSelected ? 18 : 10;
  ctx.shadowOffsetY = isHovered ? 5 : 3;
  roundRectPath(ctx, g.x, g.y, g.w, g.h, 10, 10);
  ctx.fillStyle = "#1b1f27";
  ctx.fill();
  ctx.restore();

  // Top accent strip
  roundRectPath(ctx, g.x, g.y, g.w, 28, 10, 0);
  ctx.fillStyle = "rgba(30, 75, 122, 0.45)";
  ctx.fill();

  // Border
  roundRectPath(ctx, g.x, g.y, g.w, g.h, 10, 10);
  ctx.strokeStyle = isSelected ? PALETTE.nodeBorderSelected : isHovered ? "#93c5fd" : pm.border;
  ctx.lineWidth = isSelected || isHovered ? Math.max(2, pm.borderWidth) : pm.borderWidth;
  if (pm.dashed && !isSelected) ctx.setLineDash([6, 4]);
  ctx.stroke();
  ctx.setLineDash([]);

  // Row 1: status dot + table name + chevron
  const row1Y = g.y + 15;
  const statusCol = STATUS_COLORS[g.status] || STATUS_COLORS.unknown;
  ctx.beginPath();
  ctx.arc(g.x + 15, row1Y, 4.2, 0, Math.PI * 2);
  ctx.fillStyle = statusCol;
  ctx.fill();

  ctx.font = "700 12.5px " + FONT_MONO;
  ctx.fillStyle = "#f4f6f9";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  ctx.fillText(truncateText(ctx, g.label || g.tableId || g.id, g.w - 58), g.x + 26, row1Y + 0.5);

  ctx.font = "700 12px " + FONT_SANS;
  ctx.fillStyle = hoveredContainerChevId === g.id ? "#ffffff" : "rgba(229, 232, 236, 0.85)";
  ctx.textAlign = "center";
  ctx.fillText("▸", g.x + g.w - 17, row1Y + 0.5);

  // Row 2: persistence pill + col/op count
  const row2Y = g.y + 42;
  const pillW = drawPersistencePill(g.x + 11, row2Y, g.tier, { compact: true });
  const metaTxt = (g.colCount || 0) + " cols · " + (g.opCount || 0) + " ops";
  ctx.font = "500 10.5px " + FONT_MONO;
  ctx.fillStyle = PALETTE.fgMuted;
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  ctx.fillText(truncateText(ctx, metaTxt, g.w - pillW - 28), g.x + g.w - 12, row2Y + 0.5);
}

function drawMacroLodTableContainer(g, pm, isHovered, isSelected) {
  roundRectPath(ctx, g.x, g.y, g.w, g.h, 14, 14);
  ctx.fillStyle = "rgba(24, 29, 38, 0.9)";
  ctx.fill();
  ctx.strokeStyle = isSelected ? PALETTE.nodeBorderSelected : isHovered ? "#93c5fd" : pm.border;
  ctx.lineWidth = Math.max(2.2, pm.borderWidth / Math.max(0.25, scale));
  if (pm.dashed && !isSelected) ctx.setLineDash([10, 6]);
  ctx.stroke();
  ctx.setLineDash([]);

  const cx = g.x + g.w / 2;
  const cy = g.y + g.h / 2;
  const titleSize = Math.min(44, Math.max(22, Math.round(16 / Math.max(0.22, scale))));
  const subSize = Math.min(26, Math.max(14, Math.round(11 / Math.max(0.22, scale))));

  // Big readable TABLE label + title
  ctx.font = "700 " + titleSize + "px " + FONT_MONO;
  ctx.fillStyle = "#f4f6f9";
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillText(truncateText(ctx, g.label || g.tableId || g.id, g.w - 48), cx, cy - titleSize * 0.72);

  // Persistence pill centered
  const pillH = Math.round(subSize * 1.7);
  const pillText = pm.icon + " " + pm.label + " " + pm.sigil;
  ctx.font = "700 " + subSize + "px " + FONT_MONO;
  const tw = ctx.measureText(pillText).width;
  const pw = tw + subSize * 1.6;
  drawPersistencePill(cx - pw / 2, cy + subSize * 0.35, g.tier, {
    compact: false,
    fontSize: subSize,
    padX: Math.round(subSize * 0.8),
    height: pillH,
  });

  // Summary line + status dot
  const summary = "TABLE · " + (g.colCount || 0) + " cols · " + (g.opCount || 0) + " ops";
  ctx.font = "600 " + subSize + "px " + FONT_MONO;
  ctx.fillStyle = PALETTE.fgSecondary;
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillText(summary, cx, cy + subSize * 2.1);
}

function drawTableContainer(g, lineage) {
  const pm = persistenceMeta(g.tier);
  const isCollapsed = collapsedContainers.has(g.id);
  const isMacroLod = isContainerInMacroLod(g);
  const isHovered = hoveredContainerId === g.id;
  const isSelected = selectedNodeId === g.tableId;
  const hasSearch = searchQuery.trim().length > 0;
  const hasSearchMember =
    hasSearch && (g.memberIds || []).some((id) => searchMatches.has(id));

  let alpha = pm.opacity;
  if (lineage && !lineage.containers.has(g.id)) alpha = 0.22;
  else if (hasSearch && !hasSearchMember) alpha = 0.24;

  ctx.save();
  ctx.globalAlpha = alpha;

  if (isCollapsed) {
    drawCollapsedTableContainer(g, pm, isHovered, isSelected);
  } else if (isMacroLod) {
    drawMacroLodTableContainer(g, pm, isHovered, isSelected);
  } else {
    // Full expanded container frame
    ctx.save();
    ctx.shadowColor = "rgba(0, 0, 0, 0.38)";
    ctx.shadowBlur = isHovered ? 18 : 10;
    ctx.shadowOffsetY = 4;
    roundRectPath(ctx, g.x, g.y, g.w, g.h, 11, 11);
    ctx.fillStyle = "rgba(22, 26, 33, 0.78)";
    ctx.fill();
    ctx.restore();

    // 34px Header bar
    roundRectPath(ctx, g.x, g.y, g.w, CONTAINER_HEADER_H, 11, 0);
    ctx.fillStyle = isHovered ? "rgba(34, 72, 114, 0.55)" : "rgba(28, 56, 88, 0.44)";
    ctx.fill();

    // Header separator
    ctx.beginPath();
    ctx.moveTo(g.x + 1, g.y + CONTAINER_HEADER_H + 0.5);
    ctx.lineTo(g.x + g.w - 1, g.y + CONTAINER_HEADER_H + 0.5);
    ctx.strokeStyle = "rgba(255, 255, 255, 0.08)";
    ctx.lineWidth = 1;
    ctx.stroke();

    // Outer container border
    roundRectPath(ctx, g.x, g.y, g.w, g.h, 11, 11);
    ctx.strokeStyle = isSelected ? PALETTE.nodeBorderSelected : isHovered ? "#93c5fd" : pm.border;
    ctx.lineWidth = isSelected || isHovered ? Math.max(2, pm.borderWidth) : pm.borderWidth;
    if (pm.dashed && !isSelected) ctx.setLineDash([7, 4]);
    ctx.stroke();
    ctx.setLineDash([]);

    // Header contents: TABLE · name · [● SAVED $=] · 16 cols · 8 ops · [▾]
    const midY = g.y + CONTAINER_HEADER_H / 2;
    let curX = g.x + 12;

    // Status dot
    const statusCol = STATUS_COLORS[g.status] || STATUS_COLORS.unknown;
    ctx.beginPath();
    ctx.arc(curX + 4, midY, 4.2, 0, Math.PI * 2);
    ctx.fillStyle = statusCol;
    ctx.fill();
    curX += 15;

    // TABLE tag
    ctx.font = "700 10px " + FONT_MONO;
    ctx.fillStyle = "#93c5fd";
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText("TABLE ·", curX, midY + 0.5);
    curX += ctx.measureText("TABLE · ").width;

    // Table name
    ctx.font = "700 13px " + FONT_MONO;
    ctx.fillStyle = "#f4f6f9";
    const nameTxt = g.label || g.tableId || g.id;
    ctx.fillText(nameTxt, curX, midY + 0.5);
    curX += ctx.measureText(nameTxt).width + 10;

    // Persistence pill
    const pillW = drawPersistencePill(curX, midY, g.tier, { compact: false });
    curX += pillW + 10;

    // Col/op counts
    const countsTxt = "· " + (g.colCount || 0) + " cols · " + (g.opCount || 0) + " ops";
    const maxCountsW = g.x + g.w - 36 - curX;
    if (maxCountsW > 30) {
      ctx.font = "500 11px " + FONT_MONO;
      ctx.fillStyle = PALETTE.fgMuted;
      ctx.fillText(truncateText(ctx, countsTxt, maxCountsW), curX, midY + 0.5);
    }

    // Collapse chevron button on right
    const cr = g._chevronRect;
    if (cr) {
      if (hoveredContainerChevId === g.id) {
        roundRectPath(ctx, cr.x, cr.y, cr.w, cr.h, 5, 5);
        ctx.fillStyle = "rgba(255, 255, 255, 0.14)";
        ctx.fill();
      }
      ctx.font = "700 12px " + FONT_SANS;
      ctx.fillStyle = hoveredContainerChevId === g.id ? "#ffffff" : "rgba(229, 232, 236, 0.85)";
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText("▾", cr.x + cr.w / 2, cr.y + cr.h / 2 + 0.5);
    }
  }

  ctx.restore();
}

function drawContainerRailSockets(lineage) {
  for (const g of groups) {
    if (!g.visible || g.kind !== "table") continue;
    const pm = persistenceMeta(g.tier);
    let alpha = pm.opacity;
    if (lineage && !lineage.containers.has(g.id)) alpha = 0.22;
    ctx.save();
    ctx.globalAlpha = alpha;
    if (g._outPortList) {
      for (const p of g._outPortList) drawRailSocket(p.x, p.y, p.color);
    }
    if (g._inPortList) {
      for (const p of g._inPortList) drawRailSocket(p.x, p.y, p.color);
    }
    ctx.restore();
  }
}

function drawGroups(lineage) {
  for (const g of groups) {
    if (!g.visible) continue;
    if (g.kind === "table") {
      drawTableContainer(g, lineage);
      continue;
    }

    const isLoop = g.kind === "loop";
    const fill = isLoop ? "rgba(245, 158, 11, 0.055)" : "rgba(96, 158, 250, 0.05)";
    const headerFill = isLoop ? "rgba(245, 158, 11, 0.13)" : "rgba(96, 158, 250, 0.11)";
    const stroke = isLoop ? "rgba(245, 158, 11, 0.42)" : "rgba(96, 158, 250, 0.34)";
    const textCol = isLoop ? "#fbbf24" : "#93c5fd";

    ctx.save();
    roundRectPath(ctx, g.x, g.y, g.w, g.h, 10, 10);
    ctx.fillStyle = fill;
    ctx.fill();
    ctx.strokeStyle = stroke;
    ctx.lineWidth = 1.2;
    ctx.setLineDash([6, 4]);
    ctx.stroke();
    ctx.setLineDash([]);

    roundRectPath(ctx, g.x, g.y, g.w, 24, 10, 0);
    ctx.fillStyle = headerFill;
    ctx.fill();

    ctx.font = "600 11px " + FONT_MONO;
    ctx.fillStyle = textCol;
    ctx.textBaseline = "middle";
    ctx.textAlign = "left";
    ctx.fillText(g.label || g.id, g.x + 12, g.y + 12);
    ctx.restore();
  }
}
