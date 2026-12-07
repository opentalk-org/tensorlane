// -------------------------------------------------------------------------
// Camera Controls, HUD, Keyboard Controls, Resize & Entrypoint
// -------------------------------------------------------------------------
function updateHudCounts() {
  const c = { cached: 0, stale: 0, new: 0, error: 0 };
  for (const n of nodes) {
    if (n.status === "cached") c.cached++;
    else if (n.status === "stale") c.stale++;
    else if (n.status === "new") c.new++;
    else if (n.status === "error") c.error++;
  }
  const items = [];
  if (c.error > 0) {
    items.push('<span class="hud-count-item"><span class="status-dot" style="background:#f85149"></span>' + c.error + " err</span>");
  }
  if (c.stale > 0) {
    items.push('<span class="hud-count-item"><span class="status-dot" style="background:#d29922"></span>' + c.stale + " stale</span>");
  }
  items.push('<span class="hud-count-item"><span class="status-dot" style="background:#3fb950"></span>' + c.cached + " cached</span>");
  items.push('<span class="hud-count-item"><span class="status-dot" style="background:#58a6ff"></span>' + c.new + " new</span>");

  if (nodes.length === 0) {
    hudCounts.innerHTML = "";
    countsDiv.style.display = "none";
  } else {
    countsDiv.style.display = "";
    hudCounts.innerHTML = items.join("");
  }
}

function applySearchFilter() {
  const q = searchQuery.trim().toLowerCase();
  searchMatches.clear();
  if (!q) {
    scheduleRender();
    return;
  }
  for (const n of nodes) {
    const hay = [
      n.name,
      n.kind,
      n.table || "",
      n.moduleName || "",
      ...(n.ops || []),
      ...(n.tuningBadges || []),
      ...(n.columns || []).map((c) => c.name),
    ]
      .join(" ")
      .toLowerCase();
    if (hay.includes(q)) searchMatches.add(n.id);
  }
  scheduleRender();
}

function screenToWorld(sx, sy) {
  return { x: (sx - tx) / scale, y: (sy - ty) / scale };
}

function getGraphBounds() {
  if (!nodes.length) return { minX: 0, minY: 0, maxX: 600, maxY: 400 };
  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  for (const n of nodes) {
    minX = Math.min(minX, n.x);
    minY = Math.min(minY, n.y);
    maxX = Math.max(maxX, n.x + n.w);
    maxY = Math.max(maxY, n.y + n.h);
  }
  for (const g of groups) {
    if (!g.visible) continue;
    minX = Math.min(minX, g.x);
    minY = Math.min(minY, g.y);
    maxX = Math.max(maxX, g.x + g.w);
    maxY = Math.max(maxY, g.y + g.h);
  }
  return { minX, minY, maxX, maxY };
}

function fitToView() {
  if (!nodes.length) {
    tx = 40;
    ty = 40;
    scale = 1;
    updateZoomLabel();
    scheduleRender();
    return;
  }
  const b = getGraphBounds();
  const bw = Math.max(1, b.maxX - b.minX);
  const bh = Math.max(1, b.maxY - b.minY);
  const padX = 72;
  const padTop = 56;
  const padBot = 92;
  const availW = Math.max(120, viewW - padX * 2);
  const availH = Math.max(120, viewH - padTop - padBot);
  scale = Math.min(1.15, Math.max(0.2, Math.min(availW / bw, availH / bh)));
  tx = (viewW - bw * scale) / 2 - b.minX * scale;
  ty = padTop + (availH - bh * scale) / 2 - b.minY * scale;
  updateZoomLabel();
  scheduleRender();
}

function centerOnNode(n) {
  if (!n) return;
  scale = Math.max(scale, 0.85);
  tx = viewW / 2 - (n.x + n.w / 2) * scale;
  ty = viewH / 2 - (n.y + n.h / 2) * scale;
  updateZoomLabel();
  scheduleRender();
}

function zoomAt(factor, cx, cy) {
  const newScale = Math.min(2.5, Math.max(0.15, scale * factor));
  const ratio = newScale / scale;
  tx = cx - (cx - tx) * ratio;
  ty = cy - (cy - ty) * ratio;
  scale = newScale;
  updateZoomLabel();
  scheduleRender();
}

function updateZoomLabel() {
  zoomResetBtn.textContent = Math.round(scale * 100) + "%";
}

document.getElementById("fitBtn").onclick = () => fitToView();
document.getElementById("zoomInBtn").onclick = () => zoomAt(1.2, viewW / 2, viewH / 2);
document.getElementById("zoomOutBtn").onclick = () => zoomAt(1 / 1.2, viewW / 2, viewH / 2);
zoomResetBtn.onclick = () => {
  const factor = 1 / scale;
  zoomAt(factor, viewW / 2, viewH / 2);
};
document.getElementById("autoLayoutBtn").onclick = () => {
  runAutoLayout();
  fitToView();
};
document.getElementById("refreshBtn").onclick = () => {
  vscode.postMessage({ type: "refreshPlan" });
};

searchInput.addEventListener("input", () => {
  searchQuery = searchInput.value;
  applySearchFilter();
});
searchInput.addEventListener("keydown", (ev) => {
  if (ev.key === "Enter" && searchMatches.size > 0) {
    const firstId = searchMatches.values().next().value;
    const n = nodeMap.get(firstId);
    if (n) {
      selectedNodeId = n.id;
      invalidateMinimap();
      centerOnNode(n);
    }
  } else if (ev.key === "Escape") {
    searchInput.value = "";
    searchQuery = "";
    applySearchFilter();
    searchInput.blur();
  }
});

document.addEventListener("keydown", (ev) => {
  if (ev.key === "Escape") {
    hideContextMenu();
    if (selectedNodeId) {
      selectedNodeId = null;
      invalidateMinimap();
      scheduleRender();
    }
  }
  if (document.activeElement === searchInput) return;
  if (ev.key === "+" || ev.key === "=") zoomAt(1.2, viewW / 2, viewH / 2);
  else if (ev.key === "-") zoomAt(1 / 1.2, viewW / 2, viewH / 2);
  else if (ev.key === "0") fitToView();
  else if (ev.key === "/" || ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === "f")) {
    ev.preventDefault();
    searchInput.focus();
    searchInput.select();
  }
});

function resizeCanvas() {
  viewW = window.innerWidth;
  viewH = window.innerHeight;
  dpr = Math.max(1, window.devicePixelRatio || 1);
  canvas.width = Math.round(viewW * dpr);
  canvas.height = Math.round(viewH * dpr);
  canvas.style.width = viewW + "px";
  canvas.style.height = viewH + "px";
  invalidateMinimap();
  scheduleRender();
}

window.addEventListener("resize", resizeCanvas);

window.addEventListener("message", (event) => {
  const msg = event.data;
  if (msg && msg.type === "updateGraph" && msg.graph) {
    if (msg.resetPositions) {
      userPositions.clear();
      collapsedNodes.clear();
    }
    loadGraph(msg.graph, !msg.resetPositions);
    if (msg.resetPositions) fitToView();
  }
});

function rebuildMinimapOffscreen(mw, mh, targetW, targetH) {
  if (!mmOffscreen) {
    mmOffscreen = document.createElement("canvas");
    mmOffCtx = mmOffscreen.getContext("2d");
  }
  if (mmOffW !== targetW || mmOffH !== targetH) {
    mmOffscreen.width = targetW;
    mmOffscreen.height = targetH;
    mmOffW = targetW;
    mmOffH = targetH;
  }

  mmOffCtx.setTransform(dpr, 0, 0, dpr, 0, 0);
  mmOffCtx.clearRect(0, 0, mw, mh);
  if (!nodes.length) {
    minimapDirty = false;
    return;
  }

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

  mmOffCtx.strokeStyle = "rgba(148, 163, 184, 0.28)";
  mmOffCtx.lineWidth = 1;
  mmOffCtx.beginPath();
  for (const e of edges) {
    if (e.routePoints && e.routePoints.length >= 2 && canUseElkRoute(e)) {
      mmOffCtx.moveTo(ox + (e.routePoints[0].x - minX) * s, oy + (e.routePoints[0].y - minY) * s);
      for (let i = 1; i < e.routePoints.length; i++) {
        mmOffCtx.lineTo(ox + (e.routePoints[i].x - minX) * s, oy + (e.routePoints[i].y - minY) * s);
      }
    } else {
      const pt = findEdgeEndpoints(e);
      if (!pt) continue;
      mmOffCtx.moveTo(ox + (pt.sx - minX) * s, oy + (pt.sy - minY) * s);
      mmOffCtx.lineTo(ox + (pt.tx - minX) * s, oy + (pt.ty - minY) * s);
    }
  }
  mmOffCtx.stroke();

  for (const n of nodes) {
    const hdr = classifyNodeHeader(n);
    const nx = ox + (n.x - minX) * s;
    const ny = oy + (n.y - minY) * s;
    const nw = Math.max(3, n.w * s);
    const nh = Math.max(2.5, n.h * s);
    mmOffCtx.fillStyle = n.id === selectedNodeId ? "#609efa" : hdr.accent;
    mmOffCtx.globalAlpha = n.id === selectedNodeId || n.id === hoveredNodeId ? 0.95 : 0.72;
    mmOffCtx.fillRect(nx, ny, nw, nh);
  }
  mmOffCtx.globalAlpha = 1;
  minimapDirty = false;
}

function renderMinimap() {
  const mw = minimapWrap.clientWidth || 192;
  const mh = minimapWrap.clientHeight || 126;
  const targetW = Math.round(mw * dpr);
  const targetH = Math.round(mh * dpr);
  if (minimapCanvas.width !== targetW || minimapCanvas.height !== targetH) {
    minimapCanvas.width = targetW;
    minimapCanvas.height = targetH;
    minimapDirty = true;
  }

  if (minimapDirty || !mmOffscreen || mmOffW !== targetW || mmOffH !== targetH) {
    rebuildMinimapOffscreen(mw, mh, targetW, targetH);
  }

  mctx.setTransform(1, 0, 0, 1, 0, 0);
  mctx.clearRect(0, 0, targetW, targetH);
  if (!nodes.length) return;
  mctx.drawImage(mmOffscreen, 0, 0);

  mctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  const { minX, minY, s, ox, oy } = mmTransform;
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

function isNodeVisible(n, vb) {
  return !(n.x + n.w < vb.vx0 || n.x > vb.vx1 || n.y + n.h < vb.vy0 || n.y > vb.vy1);
}

function renderFrame() {
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  drawGrid();

  if (nodes.length > 0) {
    const margin = 80;
    const viewBounds = {
      vx0: -tx / scale - margin,
      vy0: -ty / scale - margin,
      vx1: (viewW - tx) / scale + margin,
      vy1: (viewH - ty) / scale + margin,
    };

    ctx.save();
    ctx.translate(tx, ty);
    ctx.scale(scale, scale);

    const lineage = getLineageSet(hoveredNodeId || selectedNodeId);
    drawGroups(viewBounds);
    drawEdges(lineage, viewBounds);

    for (const n of nodes) {
      if (n.id === hoveredNodeId || n.id === selectedNodeId) continue;
      if (!isNodeVisible(n, viewBounds)) continue;
      drawNode(n, lineage);
    }
    if (selectedNodeId && selectedNodeId !== hoveredNodeId && nodeMap.has(selectedNodeId)) {
      const sel = nodeMap.get(selectedNodeId);
      if (isNodeVisible(sel, viewBounds)) drawNode(sel, lineage);
    }
    if (hoveredNodeId && nodeMap.has(hoveredNodeId)) {
      const hov = nodeMap.get(hoveredNodeId);
      if (isNodeVisible(hov, viewBounds)) drawNode(hov, lineage);
    }

    ctx.restore();
  }

  renderMinimap();
}

// Init
resizeCanvas();
loadGraph(rawGraph, false);
fitToView();
