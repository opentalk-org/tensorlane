// -------------------------------------------------------------------------
// Canvas Primitives, Persistence Pills, Dot-Grid, Groups & Glowing Wires
// -------------------------------------------------------------------------
function roundRectPath(c, x, y, w, h, rTop, rBot) {
  const rt = Math.min(rTop, w / 2, h / 2);
  const rb = Math.min(rBot != null ? rBot : rTop, w / 2, h / 2);
  c.beginPath();
  c.moveTo(x + rt, y);
  c.lineTo(x + w - rt, y);
  c.quadraticCurveTo(x + w, y, x + w, y + rt);
  c.lineTo(x + w, y + h - rb);
  c.quadraticCurveTo(x + w, y + h, x + w - rb, y + h);
  c.lineTo(x + rb, y + h);
  c.quadraticCurveTo(x, y + h, x, y + h - rb);
  c.lineTo(x, y + rt);
  c.quadraticCurveTo(x, y, x + rt, y);
  c.closePath();
}

function truncateText(c, text, maxW) {
  if (!text || maxW <= 0) return "";
  if (c.measureText(text).width <= maxW) return text;
  const ell = "…";
  const ellW = c.measureText(ell).width;
  let lo = 0;
  let hi = text.length;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (c.measureText(text.slice(0, mid)).width + ellW <= maxW) lo = mid;
    else hi = mid - 1;
  }
  return text.slice(0, lo) + ell;
}

function drawPersistencePill(x, centerY, tier, opts) {
  const pm = persistenceMeta(tier);
  const compact = Boolean(opts && opts.compact);
  const sigilOnly = Boolean(opts && opts.sigilOnly);
  const fontSize = (opts && opts.fontSize) || (compact ? 9 : 10);
  const padX = (opts && opts.padX) || (compact ? 5 : 7);
  const pillH = (opts && opts.height) || (compact ? 16 : 19);
  const alignRight = Boolean(opts && opts.alignRight);
  const text = sigilOnly
    ? pm.icon + " " + pm.sigil
    : pm.icon + " " + (compact ? pm.shortLabel : pm.label) + " " + pm.sigil;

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

function drawGrid() {
  ctx.fillStyle = PALETTE.canvas;
  ctx.fillRect(0, 0, viewW, viewH);

  const minorStep = 20 * scale;
  const majorStep = 100 * scale;

  if (majorStep >= 16) {
    const majorAlpha = Math.min(1, (majorStep - 16) / 36) * 0.055;
    ctx.strokeStyle = "rgba(185, 190, 196, " + majorAlpha.toFixed(4) + ")";
    ctx.lineWidth = 1;
    const startX = ((tx % majorStep) + majorStep) % majorStep;
    const startY = ((ty % majorStep) + majorStep) % majorStep;
    ctx.beginPath();
    for (let x = startX; x < viewW; x += majorStep) {
      const px = Math.round(x) + 0.5;
      ctx.moveTo(px, 0);
      ctx.lineTo(px, viewH);
    }
    for (let y = startY; y < viewH; y += majorStep) {
      const py = Math.round(y) + 0.5;
      ctx.moveTo(0, py);
      ctx.lineTo(viewW, py);
    }
    ctx.stroke();
  }

  if (minorStep >= 8) {
    const dotAlpha = Math.min(1, (minorStep - 8) / 14) * 0.16;
    ctx.fillStyle = "rgba(185, 190, 196, " + dotAlpha.toFixed(4) + ")";
    const startX = ((tx % minorStep) + minorStep) % minorStep;
    const startY = ((ty % minorStep) + minorStep) % minorStep;
    const dotSize = scale >= 1.2 ? 1.5 : 1.2;
    for (let x = startX; x < viewW; x += minorStep) {
      for (let y = startY; y < viewH; y += minorStep) {
        ctx.fillRect(Math.round(x), Math.round(y), dotSize, dotSize);
      }
    }
  }
}

function drawGroups(vb) {
  const ordered = groups
    .filter((g) => g && g.visible)
    .sort((a, b) => (a.kind === "file" ? 0 : 1) - (b.kind === "file" ? 0 : 1));

  for (const g of ordered) {
    if (vb && (g.x + g.w < vb.vx0 || g.x > vb.vx1 || g.y + g.h < vb.vy0 || g.y > vb.vy1)) {
      continue;
    }
    ctx.save();
    if (g.kind === "file") {
      const hdrH = 28;
      roundRectPath(ctx, g.x, g.y, g.w, g.h, 12, 12);
      ctx.fillStyle = "rgba(148, 163, 184, 0.035)";
      ctx.fill();
      ctx.strokeStyle = "rgba(148, 163, 184, 0.28)";
      ctx.lineWidth = 1.25;
      ctx.stroke();

      roundRectPath(ctx, g.x, g.y, g.w, hdrH, 12, 0);
      ctx.fillStyle = "rgba(148, 163, 184, 0.085)";
      ctx.fill();

      ctx.beginPath();
      ctx.moveTo(g.x, g.y + hdrH);
      ctx.lineTo(g.x + g.w, g.y + hdrH);
      ctx.strokeStyle = "rgba(148, 163, 184, 0.16)";
      ctx.lineWidth = 1;
      ctx.stroke();

      ctx.font = "600 11.5px " + FONT_MONO;
      ctx.fillStyle = "#cbd5e1";
      ctx.textBaseline = "middle";
      ctx.textAlign = "left";
      const fileLabel = truncateText(ctx, "📄 " + (g.label || g.id), g.w - 24);
      ctx.fillText(fileLabel, g.x + 12, g.y + hdrH / 2 + 0.5);
      ctx.restore();
      continue;
    }

    const isLoop = g.kind === "loop";
    const fill = isLoop ? "rgba(245, 158, 11, 0.055)" : "rgba(96, 158, 250, 0.05)";
    const headerFill = isLoop ? "rgba(245, 158, 11, 0.13)" : "rgba(96, 158, 250, 0.11)";
    const stroke = isLoop ? "rgba(245, 158, 11, 0.42)" : "rgba(96, 158, 250, 0.34)";
    const textCol = isLoop ? "#fbbf24" : "#93c5fd";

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
    const label = truncateText(ctx, g.label || g.id, g.w - 24);
    ctx.fillText(label, g.x + 12, g.y + 12);
    ctx.restore();
  }
}

function getLineageSet(focusNodeId) {
  if (!focusNodeId) return null;

  const activeNodes = new Set([focusNodeId]);
  const activeEdges = new Set();

  // Transitive upstream BFS
  const backQ = [focusNodeId];
  const backVis = new Set([focusNodeId]);
  while (backQ.length > 0) {
    const cur = backQ.shift();
    for (const e of incomingByNode.get(cur) || []) {
      activeEdges.add(e);
      if (!backVis.has(e.from)) {
        backVis.add(e.from);
        activeNodes.add(e.from);
        backQ.push(e.from);
      }
    }
  }

  // Transitive downstream BFS
  const fwdQ = [focusNodeId];
  const fwdVis = new Set([focusNodeId]);
  while (fwdQ.length > 0) {
    const cur = fwdQ.shift();
    for (const e of outgoingByNode.get(cur) || []) {
      activeEdges.add(e);
      if (!fwdVis.has(e.to)) {
        fwdVis.add(e.to);
        activeNodes.add(e.to);
        fwdQ.push(e.to);
      }
    }
  }

  return { nodes: activeNodes, edges: activeEdges };
}

function findEdgeEndpoints(e) {
  const src = nodeMap.get(e.from);
  const dst = nodeMap.get(e.to);
  if (!src || !dst) return null;

  const srcOut =
    (e.fromPort && src._outputs && src._outputs.find((o) => o.key === e.fromPort)) ||
    (src._outputs && src._outputs[0]);
  const sx = srcOut ? srcOut.x : src.x + src.w;
  const sy = srcOut ? srcOut.y : src.y + HEADER_H / 2;
  const color = e.isBackEdge ? PALETTE.backEdge : srcOut ? srcOut.color : TYPE_COLORS.table;

  let dstIn = null;
  if (dst._inputs) {
    for (const inp of dst._inputs) {
      if (inp.edge === e || (e.toPort && inp.key === e.toPort)) {
        dstIn = inp;
        break;
      }
    }
    if (!dstIn) dstIn = dst._inputs.find((inp) => inp.key === "__rows__") || dst._inputs[0] || null;
  }
  const txp = dstIn ? dstIn.x : dst.x;
  const typ = dstIn ? dstIn.y : dst.y + HEADER_H / 2;

  return { sx, sy, tx: txp, ty: typ, color };
}

function drawEdges(lineage, vb) {
  const hasSearch = searchQuery.trim().length > 0;
  const routes = getEdgeRoutes();

  const normalEdges = [];
  const activeEdges = [];

  for (const e of edges) {
    const route = routes.get(e);
    if (!route) continue;
    const bb = route.bbox;
    if (vb && bb && (bb.maxX < vb.vx0 || bb.minX > vb.vx1 || bb.maxY < vb.vy0 || bb.minY > vb.vy1)) {
      continue;
    }
    if (lineage && lineage.edges.has(e)) activeEdges.push([e, route]);
    else normalEdges.push([e, route]);
  }

  ctx.save();
  ctx.lineCap = "round";
  ctx.lineJoin = "round";
  let isDashed = false;

  for (let i = 0; i < normalEdges.length; i++) {
    const e = normalEdges[i][0];
    const route = normalEdges[i][1];
    let alpha = 0.66;
    if (lineage) alpha = 0.12;
    else if (hasSearch) {
      alpha = searchMatches.has(e.from) && searchMatches.has(e.to) ? 0.78 : 0.12;
    }

    const wantDash = Boolean(e.isBackEdge);
    if (wantDash !== isDashed) {
      ctx.setLineDash(wantDash ? [6, 4] : []);
      isDashed = wantDash;
    }
    ctx.globalAlpha = alpha;
    ctx.strokeStyle = route.pt.color;
    ctx.lineWidth = wantDash ? 2 : 1.9;
    traceEdgeRoute(route);
    ctx.stroke();
  }

  for (let i = 0; i < activeEdges.length; i++) {
    const e = activeEdges[i][0];
    const route = activeEdges[i][1];
    const wantDash = Boolean(e.isBackEdge);
    if (wantDash !== isDashed) {
      ctx.setLineDash(wantDash ? [6, 4] : []);
      isDashed = wantDash;
    }

    // Translucent neon aura stroke (0 shadowBlur for 60fps)
    ctx.globalAlpha = 0.24;
    ctx.strokeStyle = route.pt.color;
    ctx.lineWidth = 7;
    traceEdgeRoute(route);
    ctx.stroke();

    // Crisp core wire
    ctx.globalAlpha = 1;
    ctx.lineWidth = 2.5;
    ctx.stroke();

    // Bright inner filament
    ctx.strokeStyle = "#ffffff";
    ctx.globalAlpha = 0.55;
    ctx.lineWidth = 1;
    ctx.stroke();
  }

  ctx.restore();
}
