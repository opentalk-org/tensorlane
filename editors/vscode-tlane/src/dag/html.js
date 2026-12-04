"use strict";

const fs = require("fs");
const path = require("path");

const WEBVIEW_DIR = path.join(__dirname, "webview");
const WEBVIEW_SCRIPTS = [
  "palette.js",
  "geometry.js",
  "layout.js",
  "routing.js",
  "render_containers.js",
  "render_scene.js",
  "render_nodes.js",
  "menus.js",
  "interact.js",
  "main.js",
];

function escapeHtml(str) {
  return String(str == null ? "" : str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function readWebviewAsset(filename) {
  return fs.readFileSync(path.join(WEBVIEW_DIR, filename), "utf8");
}

function buildDagHtml(fileName, graphData) {
  const safeName = escapeHtml(fileName);
  const initJson = JSON.stringify(graphData).replace(/<\//g, "<\\/");
  const css = readWebviewAsset("dag.css");
  const scripts = WEBVIEW_SCRIPTS.map((name) => readWebviewAsset(name)).join("\n\n");

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Graph — ${safeName}</title>
<style>
${css}
</style>
</head>
<body>
<div id="stage">
  <canvas id="dagCanvas"></canvas>

  <div class="file-pill">
    <strong>${safeName}</strong>
    <span id="nodeCountBadge"></span>
  </div>

  <div class="empty-overlay" id="emptyOverlay">
    <div class="empty-card">
      <h3>No pipeline nodes found</h3>
      <p>Define <code>let</code> tables, views, actors, or values in ${safeName} to visualize the DAG.</p>
    </div>
  </div>

  <div class="hud-pill" id="hudPill">
    <div class="hud-search-wrap">
      <span class="hud-search-icon">⌕</span>
      <input id="searchInput" class="hud-search" type="text" placeholder="Filter nodes..." spellcheck="false" />
    </div>
    <div class="hud-div"></div>
    <button class="hud-btn" id="fitBtn" title="Fit graph to view (0)">Fit</button>
    <button class="hud-btn icon-only" id="zoomOutBtn" title="Zoom out (-)">−</button>
    <button class="hud-btn hud-zoom" id="zoomResetBtn" title="Reset zoom to 100%">100%</button>
    <button class="hud-btn icon-only" id="zoomInBtn" title="Zoom in (+)">+</button>
    <div class="hud-div"></div>
    <button class="hud-btn" id="toggleTablesBtn" title="Collapse or expand all table containers">Collapse Tables</button>
    <button class="hud-btn" id="autoLayoutBtn" title="Recompute layered layout">Auto-Layout</button>
    <button class="hud-btn" id="refreshBtn" title="Refresh fg plan status">Refresh Plan</button>
    <div class="hud-div" id="countsDiv"></div>
    <div class="hud-counts" id="hudCounts"></div>
  </div>

  <div class="legend-strip" id="legendStrip" title="Storage persistence tiers">
    <span class="legend-pill legend-saved-cache">● SAVED+CACHE <b>*=</b></span>
    <span class="legend-pill legend-saved">● SAVED <b>$=</b></span>
    <span class="legend-pill legend-cached">◐ CACHED <b>~=</b></span>
    <span class="legend-pill legend-ephemeral">○ EPHEMERAL <b>=</b></span>
  </div>

  <div class="minimap-wrap" id="minimapWrap" title="Click or drag to pan">
    <canvas id="minimapCanvas"></canvas>
  </div>

  <div class="tooltip" id="tooltip"></div>

  <div class="ctx-menu" id="ctxMenu">
    <div class="ctx-header" id="ctxHeader"></div>
    <button class="ctx-item" data-act="inspect"><span>Inspect Table</span><span class="ctx-hint">dbl-click</span></button>
    <button class="ctx-item" data-act="run"><span>Run Target</span><span class="ctx-hint">▶</span></button>
    <button class="ctx-item" data-act="jump"><span>Jump to Definition</span><span class="ctx-hint">click</span></button>
    <div class="ctx-sep"></div>
    <button class="ctx-item" data-act="toggleCollapse"><span id="ctxCollapseLabel">Collapse</span></button>
    <button class="ctx-item" data-act="resetLayout"><span>Reset Layout</span></button>
  </div>
</div>

<script>
(function () {
  "use strict";

  const vscode = acquireVsCodeApi();
  let rawGraph = ${initJson};

${scripts}
})();
</script>
</body>
</html>`;
}

module.exports = { buildDagHtml, escapeHtml };
