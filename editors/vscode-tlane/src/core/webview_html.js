"use strict";

const path = require("path");
const { escapeHtml } = require("./fg_cli");
const { buildPreviewWebviewScript } = require("./preview_script");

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

function buildPreviewWebviewHtml(tableName, initialColumns) {
  const safeTable = escapeHtml(tableName);
  const initialColsJson = JSON.stringify(initialColumns || []);

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>${safeTable}</title>
<style>
  :root { color-scheme: light dark; }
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
    overflow: hidden;
  }
  /* Compact 38px top bar */
  .topbar {
    min-height: 38px;
    padding: 4px 10px;
    display: flex;
    align-items: center;
    gap: 8px;
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.2));
    flex-shrink: 0;
  }
  .tbl-name {
    font-weight: 600;
    font-size: 12px;
    font-family: var(--vscode-editor-font-family, monospace);
    white-space: nowrap;
  }
  .meta {
    font-size: 11px;
    opacity: 0.58;
    white-space: nowrap;
  }
  .sql-input {
    flex: 1;
    height: 26px;
    min-height: 26px;
    max-height: 96px;
    resize: none;
    padding: 4px 8px;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
    line-height: 18px;
    color: var(--vscode-input-foreground);
    background: var(--vscode-input-background);
    border: 1px solid transparent;
    border-radius: 3px;
    outline: none;
    overflow-y: auto;
  }
  .sql-input:focus {
    border-color: var(--vscode-focusBorder, #007acc);
  }
  .actions {
    display: flex;
    align-items: center;
    gap: 2px;
    flex-shrink: 0;
  }
  button.icon-btn {
    height: 26px;
    min-width: 26px;
    padding: 0 7px;
    border: none;
    border-radius: 3px;
    background: transparent;
    color: var(--vscode-foreground);
    cursor: pointer;
    font-size: 12px;
    opacity: 0.78;
    display: inline-flex;
    align-items: center;
    justify-content: center;
  }
  button.icon-btn:hover {
    opacity: 1;
    background: rgba(128, 128, 128, 0.16);
  }
  /* Subtle inline banner */
  .banner {
    display: none;
    padding: 6px 12px;
    font-size: 11.5px;
    font-family: var(--vscode-editor-font-family, monospace);
    color: var(--vscode-editorWarning-foreground, #e5a04b);
    background: rgba(229, 160, 75, 0.08);
    border-bottom: 1px solid rgba(229, 160, 75, 0.2);
    white-space: pre-wrap;
    word-break: break-word;
    flex-shrink: 0;
  }
  /* Clean, border-minimal data table */
  .grid-wrap {
    flex: 1;
    overflow: auto;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
  }
  thead th {
    position: sticky;
    top: 0;
    z-index: 2;
    height: 28px;
    padding: 0 10px;
    text-align: left;
    font-family: var(--vscode-font-family, sans-serif);
    font-size: 11px;
    font-weight: 500;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--vscode-foreground);
    opacity: 0.72;
    background: var(--vscode-editor-background);
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.22));
    cursor: pointer;
    user-select: none;
    white-space: nowrap;
  }
  thead th:hover { opacity: 1; }
  thead th.num-col { text-align: right; }
  tbody td {
    height: 26px;
    padding: 0 10px;
    border-bottom: 1px solid rgba(128, 128, 128, 0.11);
    max-width: 320px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    cursor: pointer;
  }
  tbody tr:hover td {
    background: rgba(255, 255, 255, 0.04);
  }
  tbody td.selected {
    outline: 1px solid var(--vscode-focusBorder, #007acc);
    outline-offset: -1px;
  }
  .null-val { opacity: 0.42; font-style: italic; }
  .num-val {
    text-align: right;
    font-variant-numeric: tabular-nums;
    color: var(--vscode-debugTokenExpression-number, #b5cea8);
  }
  .bool-val { color: var(--vscode-debugTokenExpression-boolean, #569cd6); }
  .json-val { opacity: 0.9; }
  .empty-state {
    padding: 28px 16px;
    text-align: center;
    opacity: 0.55;
    font-size: 12px;
  }
  /* Slide-up cell inspector drawer */
  .drawer {
    display: none;
    flex-direction: column;
    max-height: 36vh;
    border-top: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.28));
    background: var(--vscode-sideBar-background, var(--vscode-editor-background));
    flex-shrink: 0;
  }
  .drawer.open { display: flex; }
  .drawer-bar {
    height: 28px;
    padding: 0 10px;
    display: flex;
    align-items: center;
    gap: 8px;
    border-bottom: 1px solid rgba(128,128,128,0.14);
    font-size: 11px;
  }
  .drawer-title {
    font-family: var(--vscode-editor-font-family, monospace);
    font-weight: 600;
    opacity: 0.85;
  }
  .drawer-spacer { flex: 1; }
  .drawer-body {
    margin: 0;
    padding: 8px 12px;
    overflow: auto;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
    line-height: 1.45;
    white-space: pre-wrap;
    word-break: break-word;
  }
</style>
</head>
<body>
  <div class="topbar">
    <span class="tbl-name">${safeTable}</span>
    <span class="meta" id="metaInfo">loading…</span>
    <textarea class="sql-input" id="sqlInput" rows="1" spellcheck="false" placeholder="WHERE ... or SELECT * FROM ${safeTable} LIMIT 100 (Enter to run)"></textarea>
    <div class="actions">
      <button class="icon-btn" id="runBtn" title="Run SQL (Enter)">▶</button>
      <button class="icon-btn" id="dryRunBtn" title="Dry-Run 5 rows (fg preview --limit 5)">⚡</button>
      <button class="icon-btn" id="copyCsvBtn" title="Copy results as CSV">📋</button>
    </div>
  </div>

  <div class="banner" id="banner"></div>

  <div class="grid-wrap" id="gridWrap">
    <div class="empty-state">Loading ${safeTable}…</div>
  </div>

  <div class="drawer" id="drawer">
    <div class="drawer-bar">
      <span class="drawer-title" id="drawerTitle"></span>
      <span class="drawer-spacer"></span>
      <button class="icon-btn" id="drawerCopyBtn" title="Copy value">Copy</button>
      <button class="icon-btn" id="drawerCloseBtn" title="Close">×</button>
    </div>
    <pre class="drawer-body" id="drawerBody"></pre>
  </div>

<script>
${buildPreviewWebviewScript(initialColsJson)}
</script>
</body>
</html>`;
}

module.exports = {
  formatPlanStatusBadge,
  buildPlanDiffWebviewHtml,
  buildPreviewWebviewHtml,
};
