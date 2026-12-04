// -------------------------------------------------------------------------
// Hit Testing, Container Dragging, Tooltips, Context Menu & Interaction
// -------------------------------------------------------------------------
function inRect(wx, wy, r) {
  return r && wx >= r.x && wx <= r.x + r.w && wy >= r.y && wy <= r.y + r.h;
}

function hitTestNode(wx, wy) {
  const check = (n) =>
    !shouldSkipNodeDraw(n) && wx >= n.x && wx <= n.x + n.w && wy >= n.y && wy <= n.y + n.h;
  if (hoveredNodeId && nodeMap.has(hoveredNodeId) && check(nodeMap.get(hoveredNodeId))) {
    return nodeMap.get(hoveredNodeId);
  }
  if (selectedNodeId && nodeMap.has(selectedNodeId) && check(nodeMap.get(selectedNodeId))) {
    return nodeMap.get(selectedNodeId);
  }
  for (let i = nodes.length - 1; i >= 0; i--) {
    if (check(nodes[i])) return nodes[i];
  }
  return null;
}

function hitTestContainerHeader(wx, wy) {
  for (let i = groups.length - 1; i >= 0; i--) {
    const g = groups[i];
    if (g.kind !== "table" || !g.visible) continue;
    if (collapsedContainers.has(g.id) || isContainerInMacroLod(g)) {
      if (wx >= g.x && wx <= g.x + g.w && wy >= g.y && wy <= g.y + g.h) return g;
    } else if (inRect(wx, wy, g._headerRect)) {
      return g;
    }
  }
  return null;
}

function hitTestContainerAny(wx, wy) {
  for (let i = groups.length - 1; i >= 0; i--) {
    const g = groups[i];
    if (g.kind !== "table" || !g.visible) continue;
    if (wx >= g.x && wx <= g.x + g.w && wy >= g.y && wy <= g.y + g.h) return g;
  }
  return null;
}

function toggleNodeCollapse(id) {
  if (collapsedNodes.has(id)) collapsedNodes.delete(id);
  else collapsedNodes.add(id);
  updateAllNodeGeometry();
  scheduleRender();
}

function updateCursor() {
  canvas.classList.remove("panning", "dragging-node", "pointer");
  if (pointerMode === "pan") canvas.classList.add("panning");
  else if (pointerMode === "dragNode" || pointerMode === "dragContainer") canvas.classList.add("dragging-node");
  else if (hoveredChevronId || hoveredMoreId || hoveredNodeId || hoveredContainerChevId || hoveredContainerId) {
    canvas.classList.add("pointer");
  }
}

canvas.addEventListener("mousedown", (ev) => {
  hideContextMenu();
  if (ev.button !== 0) return;

  const w = screenToWorld(ev.clientX, ev.clientY);
  const hit = hitTestNode(w.x, w.y);

  if (hit) {
    if (inRect(w.x, w.y, hit._chevronRect)) {
      toggleNodeCollapse(hit.id);
      return;
    }
    if (hit._moreRect && inRect(w.x, w.y, hit._moreRect)) {
      if (expandedColsNodes.has(hit.id)) expandedColsNodes.delete(hit.id);
      else expandedColsNodes.add(hit.id);
      updateAllNodeGeometry();
      scheduleRender();
      return;
    }

    pointerMode = "dragNode";
    dragNodeId = hit.id;
    dragStartScreenX = ev.clientX;
    dragStartScreenY = ev.clientY;
    dragStartWorldX = hit.x;
    dragStartWorldY = hit.y;
    dragMoved = false;
    selectedNodeId = hit.id;
    tooltipEl.classList.remove("visible");
    updateCursor();
    scheduleRender();
    return;
  }

  const hitCont = hitTestContainerHeader(w.x, w.y);
  if (hitCont) {
    if (!isContainerInMacroLod(hitCont) && inRect(w.x, w.y, hitCont._chevronRect)) {
      toggleContainerCollapse(hitCont.id);
      return;
    }
    pointerMode = "dragContainer";
    dragContainerId = hitCont.id;
    dragStartScreenX = ev.clientX;
    dragStartScreenY = ev.clientY;
    dragStartWorldX = hitCont.x;
    dragStartWorldY = hitCont.y;
    dragContainerMemberStarts = new Map();
    for (const mid of hitCont.memberIds || []) {
      const m = nodeMap.get(mid);
      if (m) dragContainerMemberStarts.set(mid, { x: m.x, y: m.y });
    }
    dragMoved = false;
    selectedNodeId = hitCont.tableId || null;
    tooltipEl.classList.remove("visible");
    updateCursor();
    scheduleRender();
    return;
  }

  pointerMode = "pan";
  dragStartScreenX = ev.clientX;
  dragStartScreenY = ev.clientY;
  panStartTx = tx;
  panStartTy = ty;
  dragMoved = false;
  updateCursor();
});

window.addEventListener("mousemove", (ev) => {
  if (pointerMode === "pan") {
    tx = panStartTx + (ev.clientX - dragStartScreenX);
    ty = panStartTy + (ev.clientY - dragStartScreenY);
    scheduleRender();
    return;
  }

  if (pointerMode === "dragNode" && dragNodeId) {
    const dxScreen = ev.clientX - dragStartScreenX;
    const dyScreen = ev.clientY - dragStartScreenY;
    if (!dragMoved && Math.hypot(dxScreen, dyScreen) > 4) dragMoved = true;
    if (dragMoved) {
      const n = nodeMap.get(dragNodeId);
      if (n) {
        n.x = dragStartWorldX + dxScreen / scale;
        n.y = dragStartWorldY + dyScreen / scale;
        userPositions.set(n.id, { x: n.x, y: n.y });
        updateAllNodeGeometry();
        scheduleRender();
      }
    }
    return;
  }

  if (pointerMode === "dragContainer" && dragContainerId) {
    const dxScreen = ev.clientX - dragStartScreenX;
    const dyScreen = ev.clientY - dragStartScreenY;
    if (!dragMoved && Math.hypot(dxScreen, dyScreen) > 4) dragMoved = true;
    if (dragMoved) {
      const g = containerById.get(dragContainerId);
      if (g) {
        const dxW = dxScreen / scale;
        const dyW = dyScreen / scale;
        g.x = dragStartWorldX + dxW;
        g.y = dragStartWorldY + dyW;
        for (const [mid, start] of dragContainerMemberStarts.entries()) {
          const m = nodeMap.get(mid);
          if (!m) continue;
          m.x = start.x + dxW;
          m.y = start.y + dyW;
          userPositions.set(m.id, { x: m.x, y: m.y });
        }
        updateAllNodeGeometry();
        scheduleRender();
      }
    }
    return;
  }

  if (pointerMode === "minimap") {
    panFromMinimapEvent(ev);
    return;
  }

  if (ev.target !== canvas) {
    if (hoveredNodeId || hoveredChevronId || hoveredMoreId || hoveredContainerId || hoveredContainerChevId) {
      hoveredNodeId = null;
      hoveredChevronId = null;
      hoveredMoreId = null;
      hoveredContainerId = null;
      hoveredContainerChevId = null;
      tooltipEl.classList.remove("visible");
      scheduleRender();
    }
    return;
  }

  const w = screenToWorld(ev.clientX, ev.clientY);
  const hit = hitTestNode(w.x, w.y);
  const hitContHdr = hit ? null : hitTestContainerHeader(w.x, w.y);
  const hitContAny = hit ? null : hitContHdr || hitTestContainerAny(w.x, w.y);

  const nextHover = hit ? hit.id : null;
  const nextChev = hit && inRect(w.x, w.y, hit._chevronRect) ? hit.id : null;
  const nextMore = hit && hit._moreRect && inRect(w.x, w.y, hit._moreRect) ? hit.id : null;
  const nextCont = hitContAny ? hitContAny.id : null;
  const nextContChev =
    hitContHdr && !isContainerInMacroLod(hitContHdr) && inRect(w.x, w.y, hitContHdr._chevronRect)
      ? hitContHdr.id
      : null;

  if (
    nextHover !== hoveredNodeId ||
    nextChev !== hoveredChevronId ||
    nextMore !== hoveredMoreId ||
    nextCont !== hoveredContainerId ||
    nextContChev !== hoveredContainerChevId
  ) {
    hoveredNodeId = nextHover;
    hoveredChevronId = nextChev;
    hoveredMoreId = nextMore;
    hoveredContainerId = nextCont;
    hoveredContainerChevId = nextContChev;
    updateCursor();
    scheduleRender();
  }
  updateTooltip(hit, hitContAny, ev.clientX, ev.clientY);
});

window.addEventListener("mouseup", () => {
  if (pointerMode === "dragNode" && dragNodeId) {
    const n = nodeMap.get(dragNodeId);
    if (n && !dragMoved) {
      const now = performance.now();
      if (lastClickNodeId === n.id && now - lastClickTime < 340) {
        lastClickNodeId = null;
        lastClickTime = 0;
        vscode.postMessage({ type: "openExplorer", name: n.parentTable || n.name });
      } else {
        lastClickNodeId = n.id;
        lastClickTime = now;
        vscode.postMessage({ type: "jumpToNode", name: n.name, line: n.line, col: n.col });
      }
    }
  } else if (pointerMode === "dragContainer" && dragContainerId) {
    const g = containerById.get(dragContainerId);
    if (g && !dragMoved) {
      const now = performance.now();
      if (lastClickNodeId === g.id && now - lastClickTime < 340) {
        lastClickNodeId = null;
        lastClickTime = 0;
        vscode.postMessage({ type: "openExplorer", name: g.tableId });
      } else {
        lastClickNodeId = g.id;
        lastClickTime = now;
        vscode.postMessage({ type: "jumpToNode", name: g.tableId, line: g.line, col: g.col });
      }
    }
  }
  if (pointerMode !== "none") {
    pointerMode = "none";
    dragNodeId = null;
    dragContainerId = null;
    updateCursor();
  }
});

canvas.addEventListener("contextmenu", (ev) => {
  ev.preventDefault();
  const w = screenToWorld(ev.clientX, ev.clientY);
  const hit = hitTestNode(w.x, w.y);
  if (hit) {
    selectedNodeId = hit.id;
    scheduleRender();
    showContextMenu(hit, null, ev.clientX, ev.clientY);
    return;
  }
  const hitCont = hitTestContainerHeader(w.x, w.y);
  if (hitCont) {
    selectedNodeId = hitCont.tableId || null;
    scheduleRender();
    showContextMenu(null, hitCont, ev.clientX, ev.clientY);
    return;
  }
  hideContextMenu();
});

canvas.addEventListener(
  "wheel",
  (ev) => {
    ev.preventDefault();
    hideContextMenu();
    const factor = ev.deltaY < 0 ? 1.12 : 1 / 1.12;
    zoomAt(factor, ev.clientX, ev.clientY);
  },
  { passive: false }
);

function panFromMinimapEvent(ev) {
  const rect = minimapWrap.getBoundingClientRect();
  const mx = ev.clientX - rect.left;
  const my = ev.clientY - rect.top;
  const worldX = mmTransform.minX + (mx - mmTransform.ox) / mmTransform.s;
  const worldY = mmTransform.minY + (my - mmTransform.oy) / mmTransform.s;
  tx = viewW / 2 - worldX * scale;
  ty = viewH / 2 - worldY * scale;
  scheduleRender();
}

minimapWrap.addEventListener("mousedown", (ev) => {
  if (ev.button !== 0) return;
  ev.stopPropagation();
  hideContextMenu();
  pointerMode = "minimap";
  panFromMinimapEvent(ev);
});
