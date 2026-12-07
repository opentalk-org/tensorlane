"use strict";

const path = require("path");
const { escapeHtml } = require("./fg_cli");

function formatPlanStatusBadge(status) {
  switch (status) {
    case "Cached":
      return { bucket: "cached", text: "✓ cached" };
    case "StaleOp":
      return { bucket: "stale", text: "⟳ stale (op changed)" };
    case "StaleRecipe":
      return { bucket: "stale", text: "⟳ stale (recipe changed)" };
    case "New":
      return { bucket: "fresh", text: "✦ new" };
    default:
      return null;
  }
}

function buildPlanDiffWebviewHtml(filePath, state) {
  const fileName = escapeHtml(path.basename(filePath));
  const entries = (state && state.report && state.report.entries) || [];
  const cached = (state && state.report && state.report.cached) || 0;
  const stale = (state && state.report && state.report.stale) || 0;
  const fresh = (state && state.report && state.report.new_nodes) || 0;

  let bodyHtml;
  if (!state) {
    bodyHtml = `<div class="empty">Running <code>fg plan</code>…</div>`;
  } else if (state.noStore) {
    bodyHtml = `<div class="empty">No store configured. Set <code>tlane.store</code> / <code>tlane.project</code> in settings or add <code>project(...)</code> in <code>${fileName}</code>.</div>`;
  } else if (state.error) {
    bodyHtml = `<div class="banner">${escapeHtml(state.error)}</div>`;
  } else if (entries.length === 0) {
    bodyHtml = `<div class="empty">No planned nodes in ${fileName}.</div>`;
  } else {
    const rowsHtml = entries
      .map((e) => {
        const b = formatPlanStatusBadge(e.status) || { bucket: "cached", text: e.status };
        const cls = b.bucket === "stale" ? "st-stale" : b.bucket === "fresh" ? "st-new" : "st-cached";
        return `<tr>
          <td class="mono">${escapeHtml(e.node)}</td>
          <td class="mono muted">${escapeHtml(e.op_name || "—")}</td>
          <td class="${cls}">${escapeHtml(b.text)}</td>
        </tr>`;
      })
      .join("");
    bodyHtml = `<div class="grid-wrap"><table>
      <thead><tr><th>Node</th><th>Op</th><th>Status</th></tr></thead>
      <tbody>${rowsHtml}</tbody>
    </table></div>`;
  }

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<style>
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: var(--vscode-font-family, -apple-system, BlinkMacSystemFont, sans-serif);
    font-size: 12px;
    color: var(--vscode-foreground);
    background: var(--vscode-editor-background);
    display: flex;
    flex-direction: column;
    height: 100vh;
  }
  .topbar {
    height: 38px;
    padding: 0 12px;
    display: flex;
    align-items: center;
    gap: 10px;
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.2));
    flex-shrink: 0;
  }
  .title { font-weight: 600; font-family: var(--vscode-editor-font-family, monospace); }
  .meta { opacity: 0.65; font-size: 11px; }
  .spacer { flex: 1; }
  button.icon-btn {
    height: 24px;
    padding: 0 8px;
    border: 1px solid transparent;
    border-radius: 3px;
    background: transparent;
    color: var(--vscode-foreground);
    cursor: pointer;
    font-size: 12px;
    opacity: 0.8;
  }
  button.icon-btn:hover { opacity: 1; background: rgba(128,128,128,0.14); }
  .grid-wrap { flex: 1; overflow: auto; }
  table { width: 100%; border-collapse: collapse; }
  thead th {
    position: sticky; top: 0; height: 28px; padding: 0 12px;
    text-align: left; font-size: 11px; text-transform: uppercase; letter-spacing: 0.04em;
    opacity: 0.7; font-weight: 500;
    background: var(--vscode-editor-background);
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.2));
  }
  tbody td {
    height: 26px; padding: 0 12px;
    border-bottom: 1px solid rgba(128,128,128,0.1);
  }
  tbody tr:hover td { background: rgba(255,255,255,0.04); }
  .mono { font-family: var(--vscode-editor-font-family, monospace); }
  .muted { opacity: 0.65; }
  .st-cached { color: #73c991; }
  .st-stale { color: #e5a04b; }
  .st-new { color: #569cd6; }
  .empty { padding: 24px 16px; opacity: 0.65; }
  .banner { padding: 8px 12px; color: var(--vscode-editorWarning-foreground, #e5a04b); border-bottom: 1px solid rgba(128,128,128,0.15); }
</style>
</head>
<body>
  <div class="topbar">
    <span class="title">Plan · ${fileName}</span>
    <span class="meta">${cached} cached · ${stale} stale · ${fresh} new</span>
    <span class="spacer"></span>
    <button class="icon-btn" id="refreshBtn" title="Refresh fg plan">↻ Refresh</button>
  </div>
  ${bodyHtml}
<script>
  const vscode = acquireVsCodeApi();
  document.getElementById("refreshBtn").addEventListener("click", () => {
    vscode.postMessage({ type: "refresh" });
  });
</script>
</body>
</html>`;
}

module.exports = {
  formatPlanStatusBadge,
  buildPlanDiffWebviewHtml,
};
