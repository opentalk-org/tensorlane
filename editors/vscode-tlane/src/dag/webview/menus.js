// -------------------------------------------------------------------------
// Hover Tooltips & Context Menu Actions
// -------------------------------------------------------------------------
function esc(s) {
  return String(s == null ? "" : s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function updateTooltip(node, container, clientX, clientY) {
  if ((!node && !container) || pointerMode !== "none" || ctxMenuEl.classList.contains("visible")) {
    tooltipEl.classList.remove("visible");
    return;
  }

  let html = "";
  if (node) {
    const showForMore = hoveredMoreId === node.id && node.columns && node.columns.length > MAX_VISIBLE_COLS;
    const hasReason = Boolean(node.statusReason);
    if (!showForMore && !hasReason && !collapsedNodes.has(node.id)) {
      tooltipEl.classList.remove("visible");
      return;
    }
    const pm = persistenceMeta(node.tier);
    html +=
      '<div class="tooltip-title">' +
      esc(node.name) +
      ' <span style="color:' +
      pm.color +
      ';font-weight:600">' +
      esc(pm.icon + " " + pm.label + " " + pm.sigil) +
      "</span></div>";
    if (hasReason) html += '<div class="tooltip-sub">' + esc(node.statusReason) + "</div>";
    if (node.columns && node.columns.length > 0 && (showForMore || collapsedNodes.has(node.id))) {
      html += '<div class="tooltip-sub">' + node.columns.length + " columns:</div>";
      html += '<div class="tooltip-cols">';
      const limit = 28;
      for (let i = 0; i < Math.min(node.columns.length, limit); i++) {
        const c = node.columns[i];
        html += '<span class="tooltip-chip">' + esc(c.name) + (c.typeStr ? ":" + esc(c.typeStr) : "") + "</span>";
      }
      if (node.columns.length > limit) {
        html += '<span class="tooltip-chip">+' + (node.columns.length - limit) + " more</span>";
      }
      html += "</div>";
    }
  } else if (
    container &&
    (collapsedContainers.has(container.id) || isContainerInMacroLod(container) || container.statusReason)
  ) {
    const pm = persistenceMeta(container.tier);
    html +=
      '<div class="tooltip-title">TABLE · ' +
      esc(container.label || container.tableId) +
      ' <span style="color:' +
      pm.color +
      '">' +
      esc(pm.icon + " " + pm.label + " " + pm.sigil) +
      "</span></div>";
    html += '<div class="tooltip-sub">' + (container.colCount || 0) + " cols · " + (container.opCount || 0) + " ops</div>";
    if (container.statusReason) html += '<div class="tooltip-sub">' + esc(container.statusReason) + "</div>";
  } else {
    tooltipEl.classList.remove("visible");
    return;
  }

  tooltipEl.innerHTML = html;
  tooltipEl.classList.add("visible");
  const pad = 14;
  const tw = tooltipEl.offsetWidth || 220;
  const th = tooltipEl.offsetHeight || 80;
  let left = clientX + pad;
  let top = clientY + pad;
  if (left + tw > viewW - 12) left = clientX - tw - pad;
  if (top + th > viewH - 12) top = clientY - th - pad;
  tooltipEl.style.left = Math.max(8, left) + "px";
  tooltipEl.style.top = Math.max(8, top) + "px";
}

function hideContextMenu() {
  ctxMenuEl.classList.remove("visible");
  contextTargetId = null;
  contextTargetContainerId = null;
}

function showContextMenu(node, container, clientX, clientY) {
  contextTargetId = node ? node.id : null;
  contextTargetContainerId = container ? container.id : null;
  if (container && !node) {
    ctxHeaderEl.textContent = "table " + (container.label || container.tableId) + "  " + (container.tier || "");
    ctxCollapseLabel.textContent = collapsedContainers.has(container.id) ? "Expand Table" : "Collapse Table";
  } else if (node) {
    ctxHeaderEl.textContent = node.name + (node.tier ? "  " + node.tier : "");
    ctxCollapseLabel.textContent = collapsedNodes.has(node.id) ? "Expand Node" : "Collapse Node";
  }
  ctxMenuEl.classList.add("visible");
  tooltipEl.classList.remove("visible");

  const mw = ctxMenuEl.offsetWidth || 180;
  const mh = ctxMenuEl.offsetHeight || 160;
  ctxMenuEl.style.left = Math.min(viewW - mw - 8, Math.max(8, clientX)) + "px";
  ctxMenuEl.style.top = Math.min(viewH - mh - 8, Math.max(8, clientY)) + "px";
}

ctxMenuEl.addEventListener("click", (ev) => {
  const btn = ev.target.closest(".ctx-item");
  if (!btn) return;
  const act = btn.getAttribute("data-act");
  const node = contextTargetId ? nodeMap.get(contextTargetId) : null;
  const container = contextTargetContainerId ? containerById.get(contextTargetContainerId) : null;
  hideContextMenu();

  if (act === "resetLayout") {
    runAutoLayout();
    fitToView();
    return;
  }
  if (container && !node) {
    if (act === "inspect") vscode.postMessage({ type: "openExplorer", name: container.tableId });
    else if (act === "run") vscode.postMessage({ type: "runTarget", name: container.tableId });
    else if (act === "jump") {
      vscode.postMessage({ type: "jumpToNode", name: container.tableId, line: container.line, col: container.col });
    } else if (act === "toggleCollapse") toggleContainerCollapse(container.id);
    return;
  }
  if (!node) return;
  if (act === "inspect") vscode.postMessage({ type: "openExplorer", name: node.parentTable || node.name });
  else if (act === "run") vscode.postMessage({ type: "runTarget", name: node.id || node.name });
  else if (act === "jump") vscode.postMessage({ type: "jumpToNode", name: node.name, line: node.line, col: node.col });
  else if (act === "toggleCollapse") toggleNodeCollapse(node.id);
});
