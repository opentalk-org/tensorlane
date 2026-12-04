// -------------------------------------------------------------------------
// Hover Tooltips & Context Menu Actions
// -------------------------------------------------------------------------
function esc(s) {
  return String(s == null ? "" : s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function updateTooltip(node, clientX, clientY) {
  if (!node || pointerMode !== "none" || ctxMenuEl.classList.contains("visible")) {
    tooltipEl.classList.remove("visible");
    return;
  }

  const showForMore = hoveredMoreId === node.id && node.columns && node.columns.length > MAX_VISIBLE_COLS;
  const hasReason = Boolean(node.statusReason && node.statusReason !== "No plan data yet");
  const hasTuning = Boolean(node.tuningBadges && node.tuningBadges.length > 0);
  const hasModule = Boolean(node.moduleName);
  if (!showForMore && !hasReason && !collapsedNodes.has(node.id) && !hasTuning && !hasModule) {
    tooltipEl.classList.remove("visible");
    return;
  }

  const pm = persistenceMeta(node.tier);
  let html =
    '<div class="tooltip-title">' +
    esc(node.name) +
    ' <span style="color:' +
    pm.color +
    ';font-weight:600">' +
    esc(pm.icon + " " + pm.label + " " + pm.sigil) +
    "</span></div>";

  if (hasModule) {
    html += '<div class="tooltip-sub"><span class="tooltip-chip">' + esc(node.moduleName) + "</span></div>";
  }

  if (hasReason) html += '<div class="tooltip-sub">' + esc(node.statusReason) + "</div>";

  if (hasTuning) {
    html += '<div class="tooltip-cols">';
    for (const b of node.tuningBadges) {
      html += '<span class="tooltip-chip">' + esc(b) + "</span>";
    }
    html += "</div>";
  }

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
}

function showContextMenu(node, clientX, clientY) {
  contextTargetId = node ? node.id : null;
  if (!node) return;
  ctxHeaderEl.textContent = node.name + (node.tier ? "  " + node.tier : "");
  ctxCollapseLabel.textContent = collapsedNodes.has(node.id) ? "Expand Node" : "Collapse Node";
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
  hideContextMenu();

  if (act === "resetLayout") {
    runAutoLayout();
    fitToView();
    return;
  }
  if (!node) return;
  const targetTable = node.parentTable || node.table || node.name;
  if (act === "inspect") vscode.postMessage({ type: "openExplorer", name: targetTable });
  else if (act === "run") vscode.postMessage({ type: "runTarget", name: targetTable });
  else if (act === "jump") {
    vscode.postMessage({
      type: "jumpToNode",
      name: node.name,
      line: node.line,
      col: node.col,
      sourceFile: node.sourceFile || null,
    });
  } else if (act === "toggleCollapse") toggleNodeCollapse(node.id);
});
