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
  if (c.error > 0) items.push('<span class="hud-count-item"><span class="status-dot" style="background:#f85149"></span>' + c.error + " err</span>");
  if (c.stale > 0) items.push('<span class="hud-count-item"><span class="status-dot" style="background:#d29922"></span>' + c.stale + " stale</span>");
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
    const hay = [n.name, n.kind, ...(n.ops || []), ...(n.columns || []).map((c) => c.name)]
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
    if (isNodeHiddenByContainer(n)) continue;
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
if (toggleTablesBtn) {
  toggleTablesBtn.onclick = () => toggleAllContainers();
}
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
  scheduleRender();
}

window.addEventListener("resize", resizeCanvas);

window.addEventListener("message", (event) => {
  const msg = event.data;
  if (msg && msg.type === "updateGraph" && msg.graph) {
    loadGraph(msg.graph, true);
  }
});

// Init
resizeCanvas();
loadGraph(rawGraph, false);
fitToView();
