// -------------------------------------------------------------------------
// Canvas Drawing Primitives, Grid, Full-Chain Lineage & Routed Wire Renderer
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
  if (!text) return "";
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

function getLineageSet(focusNodeId, focusContainerId) {
  const seeds = [];
  if (focusNodeId) {
    seeds.push(focusNodeId);
  } else if (focusContainerId) {
    const g = containerById.get(focusContainerId);
    if (g && g.memberIds) {
      for (const id of g.memberIds) seeds.push(id);
    }
  }
  if (!seeds.length) return null;

  const activeNodes = new Set(seeds);
  const activeEdges = new Set();

  // BFS backward (transitive upstream)
  const backQ = seeds.slice();
  const backVis = new Set(seeds);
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

  // BFS forward (transitive downstream)
  const fwdQ = seeds.slice();
  const fwdVis = new Set(seeds);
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

  // Include all containers touched by activeNodes
  const activeContainers = new Set();
  if (focusContainerId) activeContainers.add(focusContainerId);
  for (const nid of activeNodes) {
    const cid = nodeToContainer.get(nid);
    if (cid) activeContainers.add(cid);
  }

  return { nodes: activeNodes, edges: activeEdges, containers: activeContainers };
}

function isEdgeVisible(e) {
  const srcCid = nodeToContainer.get(e.from);
  const dstCid = nodeToContainer.get(e.to);
  if (srcCid && srcCid === dstCid) {
    const g = containerById.get(srcCid);
    if (collapsedContainers.has(srcCid) || isContainerInMacroLod(g)) return false;
  }
  return true;
}

function findEdgeEndpoints(e) {
  const src = nodeMap.get(e.from);
  const dst = nodeMap.get(e.to);
  if (!src || !dst) return null;

  const srcCid = nodeToContainer.get(e.from);
  const dstCid = nodeToContainer.get(e.to);

  let sx;
  let sy;
  let color = TYPE_COLORS.table;

  // Outer wires leaving a table container anchor cleanly at its right-edge rail port
  if (srcCid && srcCid !== dstCid) {
    const srcGroup = containerById.get(srcCid);
    const railPort = srcGroup && srcGroup._outPorts && srcGroup._outPorts.get(e);
    if (railPort) {
      sx = railPort.x;
      sy = railPort.y;
      color = e.isBackEdge ? PALETTE.backEdge : railPort.color;
    } else if (srcGroup) {
      sx = srcGroup.x + srcGroup.w;
      sy = srcGroup.y + srcGroup.h / 2;
      color = e.isBackEdge ? PALETTE.backEdge : TYPE_COLORS.table;
    }
  }

  if (sx == null) {
    const srcOut =
      (e.fromPort && src._outputs && src._outputs.find((o) => o.key === e.fromPort)) ||
      (src._outputs && src._outputs[0]);
    sx = srcOut ? srcOut.x : src.x + src.w;
    sy = srcOut ? srcOut.y : src.y + HEADER_H / 2;
    color = e.isBackEdge ? PALETTE.backEdge : srcOut ? srcOut.color : TYPE_COLORS.table;
  }

  let txp;
  let typ;
  if (dstCid && dstCid !== srcCid) {
    const dstGroup = containerById.get(dstCid);
    if (dstGroup && (collapsedContainers.has(dstCid) || isContainerInMacroLod(dstGroup))) {
      const inPort = dstGroup._inPorts && dstGroup._inPorts.get(e);
      txp = inPort ? inPort.x : dstGroup.x;
      typ = inPort ? inPort.y : dstGroup.y + dstGroup.h / 2;
    }
  }

  if (txp == null) {
    let dstIn = null;
    if (dst._inputs) {
      for (const inp of dst._inputs) {
        if (inp.edge === e || inp.from === e.from) {
          dstIn = inp;
          break;
        }
      }
    }
    txp = dstIn ? dstIn.x : dst.x;
    typ = dstIn ? dstIn.y : dst.y + HEADER_H / 2;
  }

  return { sx, sy, tx: txp, ty: typ, color };
}

function drawEdges(lineage) {
  const hasSearch = searchQuery.trim().length > 0;
  const visibleEdges = edges.filter(isEdgeVisible);
  const routes = computeAllEdgeRoutes(visibleEdges);

  const normalEdges = [];
  const activeEdges = [];

  for (const e of visibleEdges) {
    if (lineage && lineage.edges.has(e)) activeEdges.push(e);
    else normalEdges.push(e);
  }

  for (const e of normalEdges) {
    const route = routes.get(e);
    if (!route) continue;
    let alpha = 0.66;
    if (lineage) alpha = 0.12;
    else if (hasSearch) {
      alpha = searchMatches.has(e.from) && searchMatches.has(e.to) ? 0.74 : 0.12;
    }

    ctx.save();
    ctx.globalAlpha = alpha;
    ctx.strokeStyle = route.pt.color;
    ctx.lineWidth = e.isBackEdge ? 2 : 2.1;
    ctx.lineCap = "round";
    ctx.lineJoin = "round";
    if (e.isBackEdge) ctx.setLineDash([6, 4]);
    traceEdgeRoute(route);
    ctx.stroke();
    ctx.restore();
  }

  for (const e of activeEdges) {
    const route = routes.get(e);
    if (!route) continue;

    ctx.save();
    ctx.lineCap = "round";
    ctx.lineJoin = "round";
    if (e.isBackEdge) ctx.setLineDash([6, 4]);

    // Soft outer glow
    ctx.shadowColor = route.pt.color;
    ctx.shadowBlur = 10;
    ctx.strokeStyle = route.pt.color;
    ctx.lineWidth = 3;
    traceEdgeRoute(route);
    ctx.stroke();

    // Bright inner core
    ctx.shadowBlur = 0;
    ctx.strokeStyle = "#ffffff";
    ctx.globalAlpha = 0.45;
    ctx.lineWidth = 1;
    traceEdgeRoute(route);
    ctx.stroke();
    ctx.restore();
  }
}
