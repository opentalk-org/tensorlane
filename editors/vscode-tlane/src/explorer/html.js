"use strict";

const fs = require("fs");
const path = require("path");
const { escapeHtmlFallback } = require("./helpers");

function readWebviewAsset(filename) {
  return fs.readFileSync(path.join(__dirname, "webview", filename), "utf8");
}

function buildExplorerHtml(webview, initData) {
  const safeTable = escapeHtmlFallback(initData.tableName);
  const safeTier = escapeHtmlFallback(initData.tier || "");
  const safeSyncLabel = escapeHtmlFallback(
    (initData.syncSummary && initData.syncSummary.label) || ""
  );
  const initJson = JSON.stringify(initData).replace(/<\//g, "<\\/");
  const csp = [
    "default-src 'none'",
    `img-src ${webview.cspSource} https: http: data: blob:`,
    `media-src ${webview.cspSource} https: http: data: blob:`,
    "style-src 'unsafe-inline'",
    "script-src 'unsafe-inline'",
  ].join("; ");

  const css = [readWebviewAsset("base.css"), readWebviewAsset("components.css")].join("\n");
  const clientJs = [
    readWebviewAsset("state.js"),
    readWebviewAsset("grid.js"),
    readWebviewAsset("details.js"),
    readWebviewAsset("app.js"),
  ].join("\n");

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta http-equiv="Content-Security-Policy" content="${csp}" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>${safeTable}</title>
<style>
${css}
</style>
</head>
<body>
  <!-- Clean Top Bar -->
  <div class="topbar">
    <span class="tbl-title">
      <span class="tbl-name">${safeTable}</span>
      ${safeTier ? `<span class="tier-badge">${safeTier}</span>` : ""}
    </span>
    <span class="meta-pill" id="metaInfo">loading…</span>
    ${safeSyncLabel ? `<span class="sync-badge">${safeSyncLabel}</span>` : ""}
    <span class="spacer"></span>
    <select class="ctrl-select" id="versionSelect" title="Time-travel version (FOR VERSION AS OF)">
      <option value="">Latest</option>
    </select>
    <div class="popover-wrap">
      <button class="tb-btn" id="colsBtn" title="Toggle visible columns">Columns</button>
      <div class="popover" id="colsPopover"></div>
    </div>
    <div class="popover-wrap">
      <button class="tb-btn" id="exportBtn" title="Export current rows">Export</button>
      <div class="popover" id="exportPopover" style="min-width: 130px;">
        <button class="menu-item" id="exportCsvBtn">Export CSV…</button>
        <button class="menu-item" id="exportJsonlBtn">Export JSONL…</button>
      </div>
    </div>
    <button class="tb-btn" id="dryRunBtn" title="Dry-run 5 rows in scratch store"${initData.isEditableRoot ? ' style="display:none"' : ""}>Dry-Run</button>
    <button class="tb-btn primary" id="runTargetBtn" title="Run target (fg run)"${initData.isEditableRoot ? ' style="display:none"' : ""}>Run</button>
    <button class="tb-btn" id="refreshBtn" title="Refresh">↻</button>
  </div>

  <!-- Full-width Filter / SQL Bar -->
  <div class="filterbar">
    <div class="mode-group">
      <button class="mode-btn active" id="modeWhereBtn" title="Quick WHERE filter">WHERE</button>
      <button class="mode-btn" id="modeSqlBtn" title="Full DataFusion SQL">SQL</button>
    </div>
    <input type="text" class="query-input" id="queryInput" spellcheck="false" placeholder="Filter rows (e.g. zone = 'eu' AND temp_offset > 0) — Enter to run" />
    <select class="ctrl-select" id="historySelect" title="Recent queries" style="max-width: 110px;">
      <option value="">Recent</option>
    </select>
  </div>

  <div class="banner" id="banner"></div>

  <div class="grid-wrap" id="gridWrap">
    <div class="empty-state">Loading ${safeTable}…</div>
  </div>

  <div class="pager" id="pager">
    <span class="pager-info" id="pagerInfo">—</span>
    <span class="spacer"></span>
    <label style="opacity:0.7;font-size:11px;">Rows:</label>
    <select class="ctrl-select" id="pageSizeSelect" style="width:62px;">
      <option value="50" selected>50</option>
      <option value="100">100</option>
      <option value="250">250</option>
    </select>
    <button class="tb-btn" id="prevPageBtn" disabled>&lt; Prev</button>
    <button class="tb-btn" id="nextPageBtn" disabled>Next &gt;</button>
  </div>

  <!-- 4-tab Bottom Row Inspector Drawer -->
  <div class="drawer" id="drawer">
    <div class="drawer-header">
      <span class="drawer-row-label" id="drawerRowLabel">Row</span>
      <div class="drawer-tabs">
        <button class="drawer-tab active" data-tab="fields">Fields</button>
        <button class="drawer-tab" data-tab="json">JSON</button>
        <button class="drawer-tab" data-tab="trace">Lineage / Trace</button>
        <button class="drawer-tab" data-tab="errors">Errors</button>
      </div>
      <span class="spacer"></span>
      <button class="tb-btn" id="drawerCloseBtn" title="Close Inspector">×</button>
    </div>
    <div class="drawer-content" id="drawerContent"></div>
  </div>

  <!-- Image Lightbox -->
  <div class="lightbox" id="lightbox">
    <img id="lightboxImg" src="" alt="Preview" />
    <div class="lightbox-caption" id="lightboxCaption"></div>
  </div>

<script>
const INIT = ${initJson};
${clientJs}
</script>
</body>
</html>`;
}

module.exports = { buildExplorerHtml };
