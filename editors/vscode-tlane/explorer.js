"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");

const explorerPanels = new Map();

const AUDIO_EXT_RE = /\.(wav|mp3|flac|ogg|m4a)(?:\?.*)?$/i;
const IMAGE_EXT_RE = /\.(png|jpg|jpeg|webp)(?:\?.*)?$/i;
const MAX_HISTORY = 20;

// ---------------------------------------------------------------------------
// Local fallback helpers (used if caller omits any helper)
// ---------------------------------------------------------------------------

function stripAnsi(str) {
  return String(str || "").replace(/\x1b\[[0-9;]*[a-zA-Z]/g, "");
}

function stripFgLogs(stderr, stdout, fallbackMsg) {
  const raw = stripAnsi(stderr || stdout || fallbackMsg || "");
  const lines = raw
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(
      (l) =>
        l.length > 0 &&
        !/^(?:INFO|DEBUG|TRACE)\b/.test(l) &&
        !/^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}[^\s]*\s+(?:INFO|DEBUG|TRACE)\b/.test(l)
    );
  return lines.join("\n") || String(fallbackMsg || "fg command failed");
}

function escapeHtmlFallback(str) {
  return String(str == null ? "" : str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function parseJsonRowsFallback(stdout) {
  const trimmed = (stdout || "").trim();
  if (!trimmed) return { columns: [], rows: [] };

  let rows = null;
  try {
    const parsed = JSON.parse(trimmed);
    if (Array.isArray(parsed)) {
      rows = parsed;
    } else if (parsed && Array.isArray(parsed.rows)) {
      rows = parsed.rows;
    } else if (parsed && typeof parsed === "object") {
      const arrayVal = Object.values(parsed).find((v) => Array.isArray(v));
      rows = arrayVal || [parsed];
    }
  } catch {
    const lines = trimmed.split(/\r?\n/).filter((l) => l.trim().length > 0);
    rows = lines.map((l) => JSON.parse(l));
  }

  if (!rows || rows.length === 0) return { columns: [], rows: [] };

  const colSet = new Set();
  const normalizedRows = rows.map((r) => {
    if (r && typeof r === "object" && !Array.isArray(r)) {
      for (const k of Object.keys(r)) colSet.add(k);
      return r;
    }
    colSet.add("value");
    return { value: r };
  });

  return { columns: Array.from(colSet), rows: normalizedRows };
}

function resolveFgBinaryFallback(docUri) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const configured = (cfg.get("fgPath") || "fg").trim();
  if (configured && configured !== "fg") return configured;
  const candidates = [
    path.join(os.homedir(), ".local", "bin", "fg"),
    path.join(os.homedir(), ".cargo", "bin", "fg"),
    "/usr/local/bin/fg",
    "/usr/bin/fg",
  ];
  for (const c of candidates) {
    try {
      fs.accessSync(c, fs.constants.X_OK);
      if (fs.statSync(c).isFile()) return c;
    } catch {
      // ignore
    }
  }
  return "fg";
}

function resolveLocationArgsFallback(docUri, parsedProject, includeFileFallback) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const cfgProject = (cfg.get("project") || "").trim();
  const cfgStore = (cfg.get("store") || "").trim();
  const cfgCluster = (cfg.get("cluster") || "").trim();

  const project = cfgProject || (includeFileFallback && parsedProject && parsedProject.name) || "";
  const cluster = cfgCluster || (includeFileFallback && parsedProject && parsedProject.cluster) || "";
  const store = cluster
    ? ""
    : cfgStore || (includeFileFallback && parsedProject && parsedProject.store) || "";

  const args = [];
  if (project) args.push("--project", project);
  if (cluster) args.push("--cluster", cluster);
  else if (store) args.push("--store", store);
  return { args, hasLocation: Boolean(project || store || cluster), project, store, cluster };
}

function quoteSqlIdent(ident) {
  const s = String(ident || "");
  if (/^[a-z_][a-z0-9_]*$/.test(s)) return s;
  return '"' + s.replace(/"/g, '""') + '"';
}

function quoteSqlStr(val) {
  return "'" + String(val == null ? "" : val).replace(/'/g, "''") + "'";
}

function execFgAsync(fgBin, args, opts) {
  return new Promise((resolve) => {
    cp.execFile(fgBin, args, opts, (err, stdout, stderr) => {
      resolve({ err, stdout: stdout || "", stderr: stderr || "" });
    });
  });
}

// ---------------------------------------------------------------------------
// Media path extraction & webview URI mapping
// ---------------------------------------------------------------------------

function extractMediaPath(val) {
  if (typeof val === "string") {
    const trimmed = val.trim();
    if (AUDIO_EXT_RE.test(trimmed) || IMAGE_EXT_RE.test(trimmed)) {
      return trimmed;
    }
    return null;
  }
  if (val && typeof val === "object" && !Array.isArray(val) && typeof val.path === "string") {
    const p = val.path.trim();
    if (AUDIO_EXT_RE.test(p) || IMAGE_EXT_RE.test(p)) {
      return p;
    }
  }
  return null;
}

function resolveLocalMediaPath(rawPath, searchDirs) {
  const clean = rawPath.split("?")[0];
  if (path.isAbsolute(clean)) return clean;
  for (const dir of searchDirs) {
    if (!dir) continue;
    const candidate = path.resolve(dir, clean);
    try {
      if (fs.existsSync(candidate)) return candidate;
    } catch {
      // ignore
    }
  }
  return path.resolve(searchDirs[0] || process.cwd(), clean);
}

function collectMediaUris(rows, webview, searchDirs) {
  const mediaUris = {};
  if (!Array.isArray(rows)) return mediaUris;
  for (const row of rows) {
    if (!row || typeof row !== "object") continue;
    for (const val of Object.values(row)) {
      const rawPath = extractMediaPath(val);
      if (!rawPath || mediaUris[rawPath]) continue;
      if (/^https?:\/\//i.test(rawPath) || /^data:/i.test(rawPath)) {
        mediaUris[rawPath] = rawPath;
        continue;
      }
      const absPath = resolveLocalMediaPath(rawPath, searchDirs);
      try {
        mediaUris[rawPath] = webview.asWebviewUri(vscode.Uri.file(absPath)).toString();
      } catch {
        // ignore invalid URI
      }
    }
  }
  return mediaUris;
}

function buildLocalResourceRoots(filePath) {
  const roots = [];
  if (process.platform !== "win32") {
    roots.push(vscode.Uri.file("/"));
  } else {
    if (filePath) roots.push(vscode.Uri.file(path.parse(filePath).root));
    roots.push(vscode.Uri.file(os.homedir()));
  }
  if (filePath) {
    roots.push(vscode.Uri.file(path.dirname(filePath)));
  }
  for (const wf of vscode.workspace.workspaceFolders || []) {
    roots.push(wf.uri);
  }
  return roots;
}

// ---------------------------------------------------------------------------
// Export formatting
// ---------------------------------------------------------------------------

function formatRowsAsCsv(columns, rows) {
  const esc = (v) => {
    if (v === null || v === undefined) return "";
    const s = typeof v === "object" ? JSON.stringify(v) : String(v);
    return /[",\r\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
  };
  const lines = [columns.map(esc).join(",")];
  for (const r of rows) {
    lines.push(columns.map((c) => esc(r ? r[c] : null)).join(","));
  }
  return lines.join("\n") + "\n";
}

function formatRowsAsJsonl(columns, rows) {
  return (
    rows
      .map((r) => {
        const obj = {};
        for (const c of columns) {
          obj[c] = r ? r[c] : null;
        }
        return JSON.stringify(obj);
      })
      .join("\n") + "\n"
  );
}

// ---------------------------------------------------------------------------
// Webview HTML builder
// ---------------------------------------------------------------------------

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

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta http-equiv="Content-Security-Policy" content="${csp}" />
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

  /* Top toolbar — minimal borderless VS Code native */
  .topbar {
    height: 36px;
    padding: 0 12px;
    display: flex;
    align-items: center;
    gap: 6px;
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.16));
    flex-shrink: 0;
  }
  .tbl-title {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    white-space: nowrap;
  }
  .tbl-name {
    font-weight: 600;
    font-size: 13px;
    letter-spacing: -0.01em;
    font-family: var(--vscode-editor-font-family, monospace);
  }
  .tier-badge {
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 11px;
    color: var(--vscode-descriptionForeground, rgba(160,160,160,0.8));
    opacity: 0.75;
  }
  .sync-badge {
    font-size: 11px;
    color: var(--vscode-descriptionForeground);
    opacity: 0.7;
    white-space: nowrap;
  }
  .meta-pill {
    font-size: 11px;
    color: var(--vscode-descriptionForeground);
    opacity: 0.75;
    white-space: nowrap;
    font-variant-numeric: tabular-nums;
  }
  .spacer { flex: 1; min-width: 8px; }
  select.ctrl-select {
    height: 24px;
    padding: 0 6px;
    font-size: 11px;
    color: var(--vscode-descriptionForeground, var(--vscode-foreground));
    background: transparent;
    border: 1px solid transparent;
    border-radius: 4px;
    outline: none;
    cursor: pointer;
    max-width: 150px;
  }
  select.ctrl-select:hover {
    background: var(--vscode-toolbar-hoverBackground, rgba(128,128,128,0.14));
    color: var(--vscode-foreground);
  }
  select.ctrl-select:focus {
    border-color: var(--vscode-focusBorder, #007acc);
    background: var(--vscode-dropdown-background, var(--vscode-input-background));
  }
  button.tb-btn {
    height: 24px;
    padding: 0 7px;
    border: none;
    border-radius: 4px;
    background: transparent;
    color: var(--vscode-descriptionForeground, var(--vscode-foreground));
    cursor: pointer;
    font-size: 11.5px;
    white-space: nowrap;
    display: inline-flex;
    align-items: center;
    gap: 4px;
  }
  button.tb-btn:hover {
    background: var(--vscode-toolbar-hoverBackground, rgba(128,128,128,0.16));
    color: var(--vscode-foreground);
  }
  button.tb-btn:disabled {
    opacity: 0.35;
    cursor: default;
  }
  button.tb-btn.primary {
    background: var(--vscode-button-background, #0e639c);
    color: var(--vscode-button-foreground, #fff);
    padding: 0 9px;
    font-weight: 500;
  }
  button.tb-btn.primary:hover {
    background: var(--vscode-button-hoverBackground, #1177bb);
    color: var(--vscode-button-foreground, #fff);
  }
  button.tb-btn.active {
    background: rgba(128,128,128,0.2);
    color: var(--vscode-foreground);
  }

  /* Filter / SQL bar — full-width, single-line, zero clipping */
  .filterbar {
    height: 34px;
    padding: 0 12px;
    display: flex;
    align-items: center;
    gap: 8px;
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.16));
    background: transparent;
    flex-shrink: 0;
  }
  .mode-group {
    display: inline-flex;
    background: rgba(128,128,128,0.1);
    border-radius: 4px;
    padding: 2px;
    gap: 2px;
    flex-shrink: 0;
  }
  .mode-btn {
    height: 20px;
    padding: 0 7px;
    border: none;
    border-radius: 3px;
    background: transparent;
    color: var(--vscode-descriptionForeground, var(--vscode-foreground));
    font-size: 10.5px;
    font-weight: 500;
    cursor: pointer;
  }
  .mode-btn.active {
    background: var(--vscode-editor-background);
    color: var(--vscode-foreground);
    box-shadow: 0 1px 2px rgba(0,0,0,0.2);
  }
  .query-input {
    flex: 1;
    height: 26px;
    padding: 0 6px;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
    line-height: 26px;
    color: var(--vscode-input-foreground, var(--vscode-foreground));
    background: transparent;
    border: none;
    outline: none;
    min-width: 120px;
  }
  .query-input::placeholder {
    color: var(--vscode-input-placeholderForeground, rgba(150,150,150,0.6));
  }

  /* Popovers (Cols / Export) */
  .popover-wrap {
    position: relative;
    flex-shrink: 0;
  }
  .popover {
    display: none;
    position: absolute;
    right: 0;
    top: 28px;
    z-index: 50;
    min-width: 190px;
    max-height: 280px;
    overflow-y: auto;
    padding: 6px;
    background: var(--vscode-menu-background, var(--vscode-editor-background));
    color: var(--vscode-menu-foreground, var(--vscode-foreground));
    border: 1px solid var(--vscode-menu-border, rgba(128,128,128,0.35));
    border-radius: 4px;
    box-shadow: 0 6px 20px rgba(0,0,0,0.35);
  }
  .popover.open { display: block; }
  .popover-actions {
    display: flex;
    gap: 6px;
    padding-bottom: 5px;
    margin-bottom: 5px;
    border-bottom: 1px solid rgba(128,128,128,0.2);
  }
  .popover-link {
    background: none;
    border: none;
    color: var(--vscode-textLink-foreground, #4daafc);
    cursor: pointer;
    font-size: 11px;
    padding: 0;
  }
  .popover-link:hover { text-decoration: underline; }
  .col-check {
    display: flex;
    align-items: center;
    gap: 6px;
    padding: 3px 4px;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 11.5px;
    cursor: pointer;
    border-radius: 2px;
  }
  .col-check:hover { background: rgba(128,128,128,0.14); }
  .menu-item {
    display: block;
    width: 100%;
    text-align: left;
    padding: 5px 8px;
    border: none;
    background: transparent;
    color: inherit;
    font-size: 12px;
    cursor: pointer;
    border-radius: 3px;
  }
  .menu-item:hover {
    background: var(--vscode-list-hoverBackground, rgba(128,128,128,0.18));
  }

  /* Error banner */
  .banner {
    display: none;
    padding: 6px 12px;
    font-size: 11.5px;
    font-family: var(--vscode-editor-font-family, monospace);
    color: var(--vscode-editorError-foreground, #f48771);
    background: rgba(244, 135, 113, 0.1);
    border-bottom: 1px solid rgba(244, 135, 113, 0.25);
    white-space: pre-wrap;
    word-break: break-word;
    flex-shrink: 0;
  }

  /* Data grid */
  .grid-wrap {
    flex: 1;
    overflow: auto;
    position: relative;
  }
  table.data-grid {
    width: 100%;
    border-collapse: collapse;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
  }
  table.data-grid thead th {
    position: sticky;
    top: 0;
    z-index: 3;
    height: 28px;
    padding: 0 10px;
    text-align: left;
    font-family: var(--vscode-font-family, sans-serif);
    font-size: 11px;
    font-weight: 600;
    letter-spacing: 0.02em;
    color: var(--vscode-foreground);
    opacity: 0.8;
    background: var(--vscode-editor-background);
    border-bottom: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.25));
    cursor: pointer;
    user-select: none;
    white-space: nowrap;
  }
  table.data-grid thead th:hover { opacity: 1; background: rgba(128,128,128,0.08); }
  table.data-grid thead th.num-col { text-align: right; }
  table.data-grid thead th.row-num-col { width: 38px; text-align: right; opacity: 0.45; cursor: default; }
  table.data-grid tbody tr { cursor: pointer; }
  table.data-grid tbody tr:hover td { background: rgba(128,128,128,0.07); }
  table.data-grid tbody tr.selected-row td { background: rgba(0, 122, 204, 0.14); }
  table.data-grid tbody td {
    height: 30px;
    padding: 2px 10px;
    border-bottom: 1px solid rgba(128,128,128,0.12);
    max-width: 300px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    vertical-align: middle;
  }
  table.data-grid tbody td.row-num {
    text-align: right;
    opacity: 0.42;
    font-size: 11px;
    font-variant-numeric: tabular-nums;
    user-select: none;
  }
  .null-val { opacity: 0.42; font-style: italic; }
  .num-val {
    text-align: right;
    font-variant-numeric: tabular-nums;
    color: var(--vscode-debugTokenExpression-number, #b5cea8);
  }
  .bool-val { color: var(--vscode-debugTokenExpression-boolean, #569cd6); }
  .struct-pill {
    display: inline-block;
    padding: 1px 6px;
    border-radius: 3px;
    background: rgba(128,128,128,0.14);
    font-size: 11px;
    max-width: 260px;
    overflow: hidden;
    text-overflow: ellipsis;
    vertical-align: middle;
  }

  /* Multimodal cell widgets */
  .audio-cell {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    max-width: 260px;
  }
  .audio-play-btn {
    width: 22px;
    height: 22px;
    border-radius: 50%;
    border: 1px solid rgba(128,128,128,0.35);
    background: var(--vscode-button-background, #0e639c);
    color: var(--vscode-button-foreground, #fff);
    cursor: pointer;
    font-size: 10px;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
    padding: 0;
  }
  .audio-play-btn:hover { filter: brightness(1.12); }
  .audio-label {
    font-size: 11px;
    opacity: 0.85;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .img-cell {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
  .img-thumb {
    height: 32px;
    max-width: 56px;
    object-fit: cover;
    border-radius: 3px;
    border: 1px solid rgba(128,128,128,0.28);
    cursor: zoom-in;
    vertical-align: middle;
  }
  .tensor-cell {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: 11px;
    font-variant-numeric: tabular-nums;
  }
  .tensor-dim {
    padding: 0 4px;
    border-radius: 2px;
    background: rgba(88, 166, 255, 0.16);
    color: var(--vscode-textLink-foreground, #58a6ff);
    font-weight: 600;
  }
  .tensor-range { opacity: 0.72; }
  .sparkline {
    display: inline-block;
    vertical-align: middle;
    flex-shrink: 0;
  }

  .empty-state {
    padding: 32px 16px;
    text-align: center;
    opacity: 0.55;
    font-size: 12px;
  }

  /* Pagination footer */
  .pager {
    height: 30px;
    padding: 0 10px;
    display: flex;
    align-items: center;
    gap: 8px;
    border-top: 1px solid var(--vscode-panel-border, rgba(128,128,128,0.22));
    background: var(--vscode-sideBar-background, rgba(128,128,128,0.03));
    font-size: 11.5px;
    flex-shrink: 0;
  }
  .pager-info { opacity: 0.72; font-variant-numeric: tabular-nums; }

  /* Bottom Row Inspector Drawer */
  .drawer {
    display: none;
    flex-direction: column;
    height: 38vh;
    min-height: 160px;
    max-height: 62vh;
    border-top: 2px solid var(--vscode-panel-border, rgba(128,128,128,0.35));
    background: var(--vscode-sideBar-background, var(--vscode-editor-background));
    flex-shrink: 0;
  }
  .drawer.open { display: flex; }
  .drawer-header {
    height: 32px;
    padding: 0 10px;
    display: flex;
    align-items: center;
    gap: 10px;
    border-bottom: 1px solid rgba(128,128,128,0.18);
    flex-shrink: 0;
  }
  .drawer-row-label {
    font-family: var(--vscode-editor-font-family, monospace);
    font-weight: 600;
    font-size: 11.5px;
    opacity: 0.85;
    white-space: nowrap;
  }
  .drawer-tabs {
    display: flex;
    gap: 2px;
    height: 100%;
  }
  .drawer-tab {
    border: none;
    border-bottom: 2px solid transparent;
    background: transparent;
    color: var(--vscode-foreground);
    opacity: 0.65;
    padding: 0 10px;
    font-size: 11.5px;
    cursor: pointer;
    height: 100%;
  }
  .drawer-tab:hover { opacity: 0.95; }
  .drawer-tab.active {
    opacity: 1;
    font-weight: 600;
    border-bottom-color: var(--vscode-focusBorder, #007acc);
  }
  .drawer-content {
    flex: 1;
    overflow: auto;
    padding: 8px 12px;
  }
  .kv-table {
    width: 100%;
    border-collapse: collapse;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 11.5px;
  }
  .kv-table td {
    padding: 4px 8px;
    border-bottom: 1px solid rgba(128,128,128,0.12);
    vertical-align: top;
  }
  .kv-key {
    width: 180px;
    font-weight: 600;
    opacity: 0.85;
    white-space: nowrap;
  }
  .kv-val {
    word-break: break-word;
    white-space: pre-wrap;
  }
  .code-block {
    margin: 0;
    padding: 8px 10px;
    background: var(--vscode-editor-background);
    border: 1px solid rgba(128,128,128,0.2);
    border-radius: 4px;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 11.5px;
    line-height: 1.45;
    white-space: pre-wrap;
    word-break: break-word;
    overflow-x: auto;
  }
  .lineage-pills {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    margin-bottom: 10px;
  }
  .lineage-pill {
    padding: 3px 8px;
    border-radius: 3px;
    background: rgba(128,128,128,0.14);
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 11.5px;
  }
  .lineage-pill b { opacity: 0.7; margin-right: 4px; }
  .err-card {
    border: 1px solid rgba(244, 135, 113, 0.35);
    background: rgba(244, 135, 113, 0.06);
    border-radius: 4px;
    padding: 8px 10px;
    margin-bottom: 10px;
  }
  .err-head {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-bottom: 6px;
    font-weight: 600;
    color: var(--vscode-editorError-foreground, #f48771);
  }
  .tab-toolbar {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-bottom: 8px;
  }
  details.nested-struct summary {
    cursor: pointer;
    color: var(--vscode-textLink-foreground, #4daafc);
    outline: none;
  }

  /* Image lightbox */
  .lightbox {
    display: none;
    position: fixed;
    inset: 0;
    z-index: 100;
    background: rgba(0, 0, 0, 0.82);
    align-items: center;
    justify-content: center;
    flex-direction: column;
    gap: 10px;
    padding: 24px;
  }
  .lightbox.open { display: flex; }
  .lightbox img {
    max-width: 90vw;
    max-height: 80vh;
    border-radius: 4px;
    box-shadow: 0 8px 32px rgba(0,0,0,0.6);
  }
  .lightbox-caption {
    color: #eee;
    font-family: var(--vscode-editor-font-family, monospace);
    font-size: 12px;
    max-width: 90vw;
    word-break: break-all;
  }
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
  const vscode = acquireVsCodeApi();
  const INIT = ${initJson};

  const AUDIO_RE = /\\.(wav|mp3|flac|ogg|m4a)(?:\\?.*)?$/i;
  const IMAGE_RE = /\\.(png|jpg|jpeg|webp)(?:\\?.*)?$/i;

  const metaInfo = document.getElementById("metaInfo");
  const versionSelect = document.getElementById("versionSelect");
  const runTargetBtn = document.getElementById("runTargetBtn");
  const dryRunBtn = document.getElementById("dryRunBtn");
  const refreshBtn = document.getElementById("refreshBtn");
  const modeWhereBtn = document.getElementById("modeWhereBtn");
  const modeSqlBtn = document.getElementById("modeSqlBtn");
  const queryInput = document.getElementById("queryInput");
  const historySelect = document.getElementById("historySelect");
  const colsBtn = document.getElementById("colsBtn");
  const colsPopover = document.getElementById("colsPopover");
  const exportBtn = document.getElementById("exportBtn");
  const exportPopover = document.getElementById("exportPopover");
  const exportCsvBtn = document.getElementById("exportCsvBtn");
  const exportJsonlBtn = document.getElementById("exportJsonlBtn");
  const banner = document.getElementById("banner");
  const gridWrap = document.getElementById("gridWrap");
  const pagerInfo = document.getElementById("pagerInfo");
  const pageSizeSelect = document.getElementById("pageSizeSelect");
  const prevPageBtn = document.getElementById("prevPageBtn");
  const nextPageBtn = document.getElementById("nextPageBtn");
  const drawer = document.getElementById("drawer");
  const drawerRowLabel = document.getElementById("drawerRowLabel");
  const drawerContent = document.getElementById("drawerContent");
  const drawerCloseBtn = document.getElementById("drawerCloseBtn");
  const lightbox = document.getElementById("lightbox");
  const lightboxImg = document.getElementById("lightboxImg");
  const lightboxCaption = document.getElementById("lightboxCaption");

  let mode = "where"; // "where" | "sql"
  let pageSize = 50;
  let offset = 0;
  let totalRows = null;
  let sortCol = null;
  let sortDir = "ASC";
  let selectedVersion = "";
  let allColumns = Array.isArray(INIT.initialColumns) ? [...INIT.initialColumns] : [];
  let hiddenColumns = new Set();
  let currentRows = [];
  let mediaUris = {};
  let queryHistory = Array.isArray(INIT.history) ? [...INIT.history] : [];
  let selectedRowIdx = -1;
  let activeTab = "fields";
  let traceCache = new Map();
  let errorsCache = new Map();
  let activeAudioEl = null;
  let activeAudioBtn = null;

  function escHtml(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function visibleColumns() {
    return allColumns.filter((c) => !hiddenColumns.has(c));
  }

  function renderHistory() {
    historySelect.innerHTML = '<option value="">History…</option>';
    for (const q of queryHistory) {
      const opt = document.createElement("option");
      opt.value = q;
      opt.textContent = q.length > 42 ? q.slice(0, 42) + "…" : q;
      historySelect.appendChild(opt);
    }
  }

  function renderColsPopover() {
    colsPopover.innerHTML = "";
    const actions = document.createElement("div");
    actions.className = "popover-actions";
    const showAll = document.createElement("button");
    showAll.className = "popover-link";
    showAll.textContent = "Show all";
    showAll.onclick = () => {
      hiddenColumns.clear();
      renderColsPopover();
      renderGrid();
    };
    const hideSys = document.createElement("button");
    hideSys.className = "popover-link";
    hideSys.textContent = "Hide _sys";
    hideSys.onclick = () => {
      for (const c of allColumns) {
        if (c.startsWith("_")) hiddenColumns.add(c);
      }
      renderColsPopover();
      renderGrid();
    };
    actions.appendChild(showAll);
    actions.appendChild(hideSys);
    colsPopover.appendChild(actions);

    for (const col of allColumns) {
      const lbl = document.createElement("label");
      lbl.className = "col-check";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.checked = !hiddenColumns.has(col);
      cb.onchange = () => {
        if (cb.checked) hiddenColumns.delete(col);
        else hiddenColumns.add(col);
        renderGrid();
      };
      lbl.appendChild(cb);
      lbl.appendChild(document.createTextNode(col));
      colsPopover.appendChild(lbl);
    }
  }

  function setMode(nextMode) {
    mode = nextMode;
    modeWhereBtn.classList.toggle("active", mode === "where");
    modeSqlBtn.classList.toggle("active", mode === "sql");
    queryInput.placeholder =
      mode === "where"
        ? "Filter rows (e.g. score > 0.8) — Enter to run"
        : "SELECT * FROM " + INIT.tableName + " LIMIT 100 — Enter to run";
  }

  // Multimodal helpers
  function getBlobPath(val) {
    if (typeof val === "string") return val.trim();
    if (val && typeof val === "object" && !Array.isArray(val) && typeof val.path === "string") {
      return val.path.trim();
    }
    return null;
  }

  function getTensorNumbers(val) {
    if (Array.isArray(val) && val.length >= 8 && val.every((x) => typeof x === "number" && Number.isFinite(x))) {
      return { nums: val, shape: [val.length] };
    }
    if (
      val &&
      typeof val === "object" &&
      !Array.isArray(val) &&
      Array.isArray(val.data) &&
      val.data.length >= 8 &&
      val.data.every((x) => typeof x === "number" && Number.isFinite(x))
    ) {
      return { nums: val.data, shape: Array.isArray(val.shape) ? val.shape : [val.data.length] };
    }
    return null;
  }

  function buildSparklineSvg(nums) {
    const W = 64;
    const H = 18;
    const step = Math.max(1, Math.floor(nums.length / 32));
    const sampled = [];
    for (let i = 0; i < nums.length; i += step) sampled.push(nums[i]);
    let min = Infinity;
    let max = -Infinity;
    for (const n of sampled) {
      if (n < min) min = n;
      if (n > max) max = n;
    }
    const span = max - min || 1;
    const pts = sampled
      .map((n, i) => {
        const x = sampled.length > 1 ? (i / (sampled.length - 1)) * (W - 2) + 1 : W / 2;
        const y = H - 2 - ((n - min) / span) * (H - 4);
        return x.toFixed(1) + "," + y.toFixed(1);
      })
      .join(" ");
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("class", "sparkline");
    svg.setAttribute("width", String(W));
    svg.setAttribute("height", String(H));
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);
    const poly = document.createElementNS("http://www.w3.org/2000/svg", "polyline");
    poly.setAttribute("fill", "none");
    poly.setAttribute("stroke", "var(--vscode-textLink-foreground, #58a6ff)");
    poly.setAttribute("stroke-width", "1.3");
    poly.setAttribute("points", pts);
    svg.appendChild(poly);
    return svg;
  }

  function fmtNumShort(n) {
    if (Math.abs(n) >= 1000 || (n !== 0 && Math.abs(n) < 0.01)) return n.toExponential(1);
    return Number(n.toFixed(2)).toString();
  }

  function baseName(p) {
    const clean = p.split("?")[0];
    const parts = clean.split(/[\\\\/]/);
    return parts[parts.length - 1] || clean;
  }

  function renderCellContent(td, val) {
    if (val === null || val === undefined) {
      td.className = "null-val";
      td.textContent = "null";
      return;
    }

    const blobPath = getBlobPath(val);
    if (blobPath && AUDIO_RE.test(blobPath)) {
      const uri = mediaUris[blobPath] || blobPath;
      const wrap = document.createElement("span");
      wrap.className = "audio-cell";
      const btn = document.createElement("button");
      btn.className = "audio-play-btn";
      btn.textContent = "▶";
      btn.title = "Play / Pause " + blobPath;
      const audio = document.createElement("audio");
      audio.preload = "none";
      audio.src = uri;
      audio.onended = () => {
        btn.textContent = "▶";
        if (activeAudioEl === audio) {
          activeAudioEl = null;
          activeAudioBtn = null;
        }
      };
      btn.onclick = (e) => {
        e.stopPropagation();
        if (audio.paused) {
          if (activeAudioEl && activeAudioEl !== audio) {
            activeAudioEl.pause();
            if (activeAudioBtn) activeAudioBtn.textContent = "▶";
          }
          audio.play().catch(() => {});
          btn.textContent = "⏸";
          activeAudioEl = audio;
          activeAudioBtn = btn;
        } else {
          audio.pause();
          btn.textContent = "▶";
        }
      };
      const lbl = document.createElement("span");
      lbl.className = "audio-label";
      lbl.textContent = baseName(blobPath);
      lbl.title = blobPath;
      wrap.appendChild(btn);
      wrap.appendChild(lbl);
      wrap.appendChild(audio);
      td.appendChild(wrap);
      return;
    }

    if (blobPath && IMAGE_RE.test(blobPath)) {
      const uri = mediaUris[blobPath] || blobPath;
      const wrap = document.createElement("span");
      wrap.className = "img-cell";
      const img = document.createElement("img");
      img.className = "img-thumb";
      img.src = uri;
      img.alt = baseName(blobPath);
      img.title = "Click to zoom: " + blobPath;
      img.onclick = (e) => {
        e.stopPropagation();
        lightboxImg.src = uri;
        const hashSuffix =
          val && typeof val === "object" && val.hash ? " · hash: " + String(val.hash).slice(0, 12) : "";
        lightboxCaption.textContent = blobPath + hashSuffix;
        lightbox.classList.add("open");
      };
      const lbl = document.createElement("span");
      lbl.className = "audio-label";
      lbl.textContent = baseName(blobPath);
      wrap.appendChild(img);
      wrap.appendChild(lbl);
      td.appendChild(wrap);
      return;
    }

    const tensor = getTensorNumbers(val);
    if (tensor) {
      let min = Infinity;
      let max = -Infinity;
      for (const n of tensor.nums) {
        if (n < min) min = n;
        if (n > max) max = n;
      }
      const wrap = document.createElement("span");
      wrap.className = "tensor-cell";
      const dim = document.createElement("span");
      dim.className = "tensor-dim";
      dim.textContent = "[" + tensor.shape.join("×") + "]";
      const rng = document.createElement("span");
      rng.className = "tensor-range";
      rng.textContent = fmtNumShort(min) + ".." + fmtNumShort(max);
      wrap.appendChild(dim);
      wrap.appendChild(rng);
      wrap.appendChild(buildSparklineSvg(tensor.nums));
      td.appendChild(wrap);
      return;
    }

    if (typeof val === "number") {
      td.className = "num-val";
      td.textContent = String(val);
      return;
    }
    if (typeof val === "boolean") {
      td.className = "bool-val";
      td.textContent = String(val);
      return;
    }
    if (typeof val === "object") {
      const s = JSON.stringify(val);
      const pill = document.createElement("span");
      pill.className = "struct-pill";
      pill.textContent = s.length > 64 ? s.slice(0, 64) + "…" : s;
      pill.title = "Click row to expand in Inspector";
      td.appendChild(pill);
      return;
    }
    td.textContent = String(val);
    td.title = String(val);
  }

  function isNumericColumn(col) {
    let seen = false;
    for (let i = 0; i < Math.min(currentRows.length, 30); i++) {
      const v = currentRows[i] && currentRows[i][col];
      if (v === null || v === undefined) continue;
      if (typeof v !== "number") return false;
      seen = true;
    }
    return seen;
  }

  function renderGrid() {
    const cols = visibleColumns();
    if (!currentRows.length) {
      gridWrap.innerHTML = '<div class="empty-state">No rows returned.</div>';
      updatePager();
      return;
    }

    const numericCols = new Set(cols.filter((c) => isNumericColumn(c)));
    const table = document.createElement("table");
    table.className = "data-grid";

    const thead = document.createElement("thead");
    const hr = document.createElement("tr");
    const numTh = document.createElement("th");
    numTh.className = "row-num-col";
    numTh.textContent = "#";
    hr.appendChild(numTh);

    for (const col of cols) {
      const th = document.createElement("th");
      if (numericCols.has(col)) th.className = "num-col";
      const arrow = sortCol === col ? (sortDir === "ASC" ? " ↑" : " ↓") : "";
      th.textContent = col + arrow;
      th.title = "Click to sort by " + col;
      th.onclick = () => {
        if (sortCol === col) {
          if (sortDir === "ASC") sortDir = "DESC";
          else sortCol = null;
        } else {
          sortCol = col;
          sortDir = "ASC";
        }
        offset = 0;
        if (mode === "sql") {
          clientSortCurrentRows();
          renderGrid();
        } else {
          runQuery(false);
        }
      };
      hr.appendChild(th);
    }
    thead.appendChild(hr);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    currentRows.forEach((row, idx) => {
      const tr = document.createElement("tr");
      if (idx === selectedRowIdx) tr.className = "selected-row";
      const numTd = document.createElement("td");
      numTd.className = "row-num";
      numTd.textContent = String(offset + idx + 1);
      tr.appendChild(numTd);

      for (const col of cols) {
        const td = document.createElement("td");
        renderCellContent(td, row ? row[col] : null);
        tr.appendChild(td);
      }
      tr.onclick = () => selectRow(idx);
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);

    gridWrap.innerHTML = "";
    gridWrap.appendChild(table);
    updatePager();
  }

  function clientSortCurrentRows() {
    if (!sortCol) return;
    const asc = sortDir === "ASC";
    currentRows.sort((a, b) => {
      const av = a[sortCol];
      const bv = b[sortCol];
      if (av === bv) return 0;
      if (av === null || av === undefined) return 1;
      if (bv === null || bv === undefined) return -1;
      if (typeof av === "number" && typeof bv === "number") return asc ? av - bv : bv - av;
      const sa = typeof av === "object" ? JSON.stringify(av) : String(av);
      const sb = typeof bv === "object" ? JSON.stringify(bv) : String(bv);
      return asc ? sa.localeCompare(sb) : sb.localeCompare(sa);
    });
  }

  function updatePager() {
    if (mode === "sql") {
      pagerInfo.textContent = "SQL mode · " + currentRows.length + " rows";
      prevPageBtn.disabled = true;
      nextPageBtn.disabled = true;
      return;
    }
    const start = currentRows.length ? offset + 1 : 0;
    const end = offset + currentRows.length;
    const totalTxt = totalRows !== null ? " of " + totalRows.toLocaleString() : "";
    pagerInfo.textContent = "Showing " + start.toLocaleString() + "–" + end.toLocaleString() + totalTxt;
    prevPageBtn.disabled = offset <= 0;
    nextPageBtn.disabled =
      totalRows !== null ? offset + currentRows.length >= totalRows : currentRows.length < pageSize;
  }

  // -------------------------------------------------------------------------
  // Row Inspector Drawer (4 tabs)
  // -------------------------------------------------------------------------

  function selectRow(idx) {
    selectedRowIdx = idx;
    const rows = gridWrap.querySelectorAll("tbody tr");
    rows.forEach((tr, i) => tr.classList.toggle("selected-row", i === idx));
    const row = currentRows[idx];
    if (!row) return;
    const idPart = row._id != null ? " · _id: " + row._id : "";
    drawerRowLabel.textContent = "Row #" + (offset + idx + 1) + idPart;
    drawer.classList.add("open");
    renderDrawerTab();
  }

  function renderNestedValue(val) {
    if (val === null || val === undefined) {
      const span = document.createElement("span");
      span.className = "null-val";
      span.textContent = "null";
      return span;
    }
    const blobPath = getBlobPath(val);
    if (blobPath && AUDIO_RE.test(blobPath)) {
      const wrap = document.createElement("div");
      const audio = document.createElement("audio");
      audio.controls = true;
      audio.src = mediaUris[blobPath] || blobPath;
      audio.style.height = "28px";
      wrap.appendChild(audio);
      const cap = document.createElement("div");
      cap.style.opacity = "0.7";
      cap.style.fontSize = "11px";
      cap.textContent = blobPath;
      wrap.appendChild(cap);
      return wrap;
    }
    if (blobPath && IMAGE_RE.test(blobPath)) {
      const wrap = document.createElement("div");
      const img = document.createElement("img");
      img.src = mediaUris[blobPath] || blobPath;
      img.style.maxHeight = "96px";
      img.style.borderRadius = "3px";
      img.style.cursor = "zoom-in";
      img.onclick = () => {
        lightboxImg.src = img.src;
        lightboxCaption.textContent = blobPath;
        lightbox.classList.add("open");
      };
      wrap.appendChild(img);
      const cap = document.createElement("div");
      cap.style.opacity = "0.7";
      cap.style.fontSize = "11px";
      cap.textContent = blobPath;
      wrap.appendChild(cap);
      return wrap;
    }
    const tensor = getTensorNumbers(val);
    if (tensor) {
      const wrap = document.createElement("div");
      wrap.className = "tensor-cell";
      const dim = document.createElement("span");
      dim.className = "tensor-dim";
      dim.textContent = "[" + tensor.shape.join("×") + "]";
      wrap.appendChild(dim);
      wrap.appendChild(buildSparklineSvg(tensor.nums));
      const preview = document.createElement("span");
      preview.style.opacity = "0.7";
      preview.textContent =
        " [" + tensor.nums.slice(0, 6).map(fmtNumShort).join(", ") + ", …]";
      wrap.appendChild(preview);
      return wrap;
    }
    if (typeof val === "object") {
      const det = document.createElement("details");
      det.className = "nested-struct";
      const sum = document.createElement("summary");
      const keys = Array.isArray(val) ? "Array(" + val.length + ")" : "Object{" + Object.keys(val).length + "}";
      sum.textContent = keys;
      det.appendChild(sum);
      const pre = document.createElement("pre");
      pre.className = "code-block";
      pre.style.marginTop = "4px";
      pre.textContent = JSON.stringify(val, null, 2);
      det.appendChild(pre);
      return det;
    }
    return document.createTextNode(String(val));
  }

  function renderDrawerTab() {
    const row = currentRows[selectedRowIdx];
    if (!row) return;

    document.querySelectorAll(".drawer-tab").forEach((b) => {
      b.classList.toggle("active", b.dataset.tab === activeTab);
    });

    drawerContent.innerHTML = "";

    if (activeTab === "fields") {
      const tbl = document.createElement("table");
      tbl.className = "kv-table";
      for (const col of allColumns) {
        if (!(col in row)) continue;
        const tr = document.createElement("tr");
        const ktd = document.createElement("td");
        ktd.className = "kv-key";
        ktd.textContent = col;
        const vtd = document.createElement("td");
        vtd.className = "kv-val";
        vtd.appendChild(renderNestedValue(row[col]));
        tr.appendChild(ktd);
        tr.appendChild(vtd);
        tbl.appendChild(tr);
      }
      drawerContent.appendChild(tbl);
      return;
    }

    if (activeTab === "json") {
      const bar = document.createElement("div");
      bar.className = "tab-toolbar";
      const copyBtn = document.createElement("button");
      copyBtn.className = "tb-btn";
      copyBtn.textContent = "Copy JSON";
      const pretty = JSON.stringify(row, null, 2);
      copyBtn.onclick = () => vscode.postMessage({ type: "copy", text: pretty, label: "Row JSON" });
      bar.appendChild(copyBtn);
      drawerContent.appendChild(bar);
      const pre = document.createElement("pre");
      pre.className = "code-block";
      pre.textContent = pretty;
      drawerContent.appendChild(pre);
      return;
    }

    if (activeTab === "trace") {
      const pills = document.createElement("div");
      pills.className = "lineage-pills";
      for (const field of ["_id", "_parent", "_job", "_call", "_source"]) {
        if (row[field] !== undefined && row[field] !== null) {
          const p = document.createElement("span");
          p.className = "lineage-pill";
          p.innerHTML = "<b>" + escHtml(field) + "</b>" + escHtml(String(row[field]));
          pills.appendChild(p);
        }
      }
      drawerContent.appendChild(pills);

      if (row._id === undefined || row._id === null) {
        const msg = document.createElement("div");
        msg.style.opacity = "0.65";
        msg.textContent = "This row does not include an _id column to trace.";
        drawerContent.appendChild(msg);
        return;
      }

      const rowId = String(row._id);
      const cached = traceCache.get(rowId);
      if (!cached) {
        const loading = document.createElement("div");
        loading.style.opacity = "0.65";
        loading.textContent = "Running fg trace " + INIT.tableName + " --id " + rowId + "…";
        drawerContent.appendChild(loading);
        vscode.postMessage({ type: "traceRow", rowId });
      } else {
        const pre = document.createElement("pre");
        pre.className = "code-block";
        pre.textContent = cached.output || cached.error || "(no trace output)";
        drawerContent.appendChild(pre);
      }
      return;
    }

    if (activeTab === "errors") {
      const rowId = row._id != null ? String(row._id) : "";
      const rowCall = row._call != null ? String(row._call) : "";
      const rowJob = row._job != null ? String(row._job) : "";
      const cacheKey = rowId + "|" + rowCall + "|" + rowJob;

      const bar = document.createElement("div");
      bar.className = "tab-toolbar";
      const copySnippetBtn = document.createElement("button");
      copySnippetBtn.className = "tb-btn primary";
      copySnippetBtn.textContent = "Copy p.inputs(...) Python debug snippet";
      copySnippetBtn.onclick = () => {
        vscode.postMessage({
          type: "copyDebugSnippet",
          rowId,
          rowCall,
          rowJob,
        });
      };
      bar.appendChild(copySnippetBtn);
      drawerContent.appendChild(bar);

      const cached = errorsCache.get(cacheKey);
      if (!cached) {
        const loading = document.createElement("div");
        loading.style.opacity = "0.65";
        loading.textContent = "Querying fg.errors and fg.logs…";
        drawerContent.appendChild(loading);
        vscode.postMessage({ type: "fetchErrors", cacheKey, rowId, rowCall, rowJob });
        return;
      }

      if (cached.error) {
        const pre = document.createElement("pre");
        pre.className = "code-block";
        pre.textContent = cached.error;
        drawerContent.appendChild(pre);
        return;
      }

      if (!cached.errors.length) {
        const none = document.createElement("div");
        none.style.opacity = "0.68";
        none.style.marginBottom = "10px";
        none.textContent = "No matching records in fg.errors for this row.";
        drawerContent.appendChild(none);
      } else {
        for (const e of cached.errors) {
          const card = document.createElement("div");
          card.className = "err-card";
          const head = document.createElement("div");
          head.className = "err-head";
          head.textContent =
            (e.error_type || "Error") +
            (e.op ? " in " + e.op : "") +
            (e.attempts ? " (" + e.attempts + " attempts)" : "");
          card.appendChild(head);
          if (e.message) {
            const msgEl = document.createElement("div");
            msgEl.style.marginBottom = "6px";
            msgEl.textContent = String(e.message);
            card.appendChild(msgEl);
          }
          if (e.traceback) {
            const tb = document.createElement("pre");
            tb.className = "code-block";
            tb.textContent = String(e.traceback);
            card.appendChild(tb);
          }
          drawerContent.appendChild(card);
        }
      }

      if (cached.logs && cached.logs.length) {
        const logTitle = document.createElement("div");
        logTitle.style.fontWeight = "600";
        logTitle.style.margin = "8px 0 4px";
        logTitle.textContent = "Matching fg.logs (" + cached.logs.length + ")";
        drawerContent.appendChild(logTitle);
        const pre = document.createElement("pre");
        pre.className = "code-block";
        pre.textContent = cached.logs
          .map((l) => "[" + (l.stream || "log") + "] " + (l.line || ""))
          .join("\\n");
        drawerContent.appendChild(pre);
      }
    }
  }

  // -------------------------------------------------------------------------
  // Query execution & events
  // -------------------------------------------------------------------------

  function runQuery(saveToHistory) {
    banner.style.display = "none";
    metaInfo.textContent = "running…";
    const raw = queryInput.value.trim();
    if (mode === "where" && /^(SELECT|WITH|EXPLAIN|SHOW)\\b/i.test(raw)) {
      setMode("sql");
    }
    vscode.postMessage({
      type: "query",
      mode,
      query: raw,
      version: selectedVersion,
      sortCol,
      sortDir,
      pageSize,
      offset,
      saveHistory: Boolean(saveToHistory && raw),
    });
  }

  modeWhereBtn.onclick = () => setMode("where");
  modeSqlBtn.onclick = () => setMode("sql");

  queryInput.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      offset = 0;
      runQuery(true);
    }
  });
  queryInput.addEventListener("input", () => {
    queryInput.style.height = "26px";
    queryInput.style.height = Math.min(88, Math.max(26, queryInput.scrollHeight)) + "px";
  });

  historySelect.onchange = () => {
    if (!historySelect.value) return;
    queryInput.value = historySelect.value;
    historySelect.value = "";
    offset = 0;
    runQuery(false);
  };

  versionSelect.onchange = () => {
    selectedVersion = versionSelect.value;
    offset = 0;
    traceCache.clear();
    runQuery(false);
  };

  pageSizeSelect.onchange = () => {
    pageSize = Number(pageSizeSelect.value) || 50;
    offset = 0;
    runQuery(false);
  };

  prevPageBtn.onclick = () => {
    offset = Math.max(0, offset - pageSize);
    runQuery(false);
  };

  nextPageBtn.onclick = () => {
    offset += pageSize;
    runQuery(false);
  };

  runTargetBtn.onclick = () => vscode.postMessage({ type: "runTarget" });
  dryRunBtn.onclick = () => {
    banner.style.display = "none";
    metaInfo.textContent = "dry-run 5…";
    vscode.postMessage({ type: "dryRun", limit: 5 });
  };
  refreshBtn.onclick = () => {
    traceCache.clear();
    errorsCache.clear();
    vscode.postMessage({ type: "fetchVersions" });
    runQuery(false);
  };

  colsBtn.onclick = (e) => {
    e.stopPropagation();
    exportPopover.classList.remove("open");
    colsPopover.classList.toggle("open");
  };
  exportBtn.onclick = (e) => {
    e.stopPropagation();
    colsPopover.classList.remove("open");
    exportPopover.classList.toggle("open");
  };
  document.addEventListener("click", (e) => {
    if (!colsPopover.contains(e.target) && e.target !== colsBtn) colsPopover.classList.remove("open");
    if (!exportPopover.contains(e.target) && e.target !== exportBtn) exportPopover.classList.remove("open");
  });

  exportCsvBtn.onclick = () => {
    exportPopover.classList.remove("open");
    vscode.postMessage({ type: "export", format: "csv", columns: visibleColumns(), rows: currentRows });
  };
  exportJsonlBtn.onclick = () => {
    exportPopover.classList.remove("open");
    vscode.postMessage({ type: "export", format: "jsonl", columns: visibleColumns(), rows: currentRows });
  };

  document.querySelectorAll(".drawer-tab").forEach((btn) => {
    btn.onclick = () => {
      activeTab = btn.dataset.tab;
      renderDrawerTab();
    };
  });
  drawerCloseBtn.onclick = () => {
    drawer.classList.remove("open");
    selectedRowIdx = -1;
    gridWrap.querySelectorAll("tbody tr.selected-row").forEach((tr) => tr.classList.remove("selected-row"));
  };

  lightbox.onclick = () => lightbox.classList.remove("open");
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") lightbox.classList.remove("open");
  });

  window.addEventListener("message", (event) => {
    const msg = event.data;
    if (msg.type === "result") {
      banner.style.display = "none";
      if (Array.isArray(msg.columns) && msg.columns.length > 0) {
        allColumns = msg.columns;
        renderColsPopover();
      }
      currentRows = Array.isArray(msg.rows) ? msg.rows : [];
      mediaUris = msg.mediaUris || {};
      totalRows = typeof msg.totalRows === "number" ? msg.totalRows : null;
      selectedRowIdx = -1;
      const countText =
        totalRows !== null
          ? totalRows.toLocaleString() + " rows"
          : currentRows.length.toLocaleString() + " rows";
      const verText = selectedVersion ? " · v" + selectedVersion : "";
      metaInfo.textContent = countText + verText + " · " + msg.elapsedMs + " ms";
      renderGrid();
    } else if (msg.type === "error") {
      banner.textContent = msg.message;
      banner.style.display = "block";
      metaInfo.textContent = "error";
    } else if (msg.type === "versions") {
      const prev = versionSelect.value;
      versionSelect.innerHTML = '<option value="">Latest</option>';
      for (const v of msg.versions || []) {
        const opt = document.createElement("option");
        opt.value = String(v.version);
        const rowsPart = v.rows != null ? " · " + v.rows + " rows" : "";
        const jobPart = v.job ? " · " + String(v.job).slice(0, 14) : "";
        opt.textContent = "v" + v.version + rowsPart + jobPart;
        versionSelect.appendChild(opt);
      }
      versionSelect.value = prev;
    } else if (msg.type === "history") {
      queryHistory = msg.history || [];
      renderHistory();
    } else if (msg.type === "traceResult") {
      traceCache.set(msg.rowId, msg);
      if (activeTab === "trace") renderDrawerTab();
    } else if (msg.type === "errorsResult") {
      errorsCache.set(msg.cacheKey, msg);
      if (activeTab === "errors") renderDrawerTab();
    }
  });

  renderHistory();
  renderColsPopover();
  vscode.postMessage({ type: "fetchVersions" });
  runQuery(false);
</script>
</body>
</html>`;
}

// ---------------------------------------------------------------------------
// Public entry point
// ---------------------------------------------------------------------------

async function openTableExplorer(context, opts) {
  const { uri, tableName, parsed, syncSummary, helpers = {} } = opts || {};
  const filePath = uri && uri.fsPath ? uri.fsPath : parsed && parsed.filePath;
  if (!filePath || !tableName) {
    vscode.window.showWarningMessage("Open a .tlane file and select a table to inspect.");
    return;
  }

  const docUri = uri || vscode.Uri.file(filePath);
  const key = `${filePath}::${tableName}`;
  const existing = explorerPanels.get(key);
  if (existing) {
    existing.reveal(vscode.ViewColumn.Beside);
    return existing;
  }

  const resolveFgBinary = helpers.resolveFgBinary || resolveFgBinaryFallback;
  const resolveLocationArgs = helpers.resolveLocationArgs || resolveLocationArgsFallback;
  const parseJsonRowsOutput = helpers.parseJsonRowsOutput || parseJsonRowsFallback;

  const entry = parsed && parsed.lets && parsed.lets.get(tableName);
  const initialColumns = entry && Array.isArray(entry.columns) ? entry.columns.map((c) => c.name) : [];
  const tier = entry ? entry.tier : "";

  const historyKey = `tlane.explorer.history.${tableName}`;
  const savedHistory =
    context && context.workspaceState ? context.workspaceState.get(historyKey, []) : [];

  const panel = vscode.window.createWebviewPanel(
    "tlaneTableExplorer",
    `${tableName} — Explorer`,
    vscode.ViewColumn.Beside,
    {
      enableScripts: true,
      retainContextWhenHidden: true,
      localResourceRoots: buildLocalResourceRoots(filePath),
    }
  );
  explorerPanels.set(key, panel);
  panel.onDidDispose(() => explorerPanels.delete(key));

  panel.webview.html = buildExplorerHtml(panel.webview, {
    tableName,
    tier,
    isEditableRoot: Boolean(letEntry && letEntry.isEditableRoot),
    syncSummary: syncSummary || null,
    initialColumns,
    history: savedHistory,
  });

  const cwd = path.dirname(filePath);

  function getLatestParsed() {
    if (helpers.readTextCached && helpers.parseTlaneDocument) {
      const latestText = helpers.readTextCached(filePath);
      if (latestText != null) return helpers.parseTlaneDocument(latestText, filePath);
    }
    return parsed || { project: null };
  }

  function getSearchDirs(loc) {
    const dirs = [cwd];
    if (loc && loc.store) {
      dirs.push(path.isAbsolute(loc.store) ? loc.store : path.resolve(cwd, loc.store));
    }
    const wf = vscode.workspace.getWorkspaceFolder(docUri);
    if (wf) dirs.push(wf.uri.fsPath);
    return dirs;
  }

  panel.webview.onDidReceiveMessage(async (msg) => {
    const latestParsed = getLatestParsed();
    const fgBin = resolveFgBinary(docUri);

    if (msg.type === "copy") {
      await vscode.env.clipboard.writeText(msg.text || "");
      vscode.window.setStatusBarMessage(`Copied ${msg.label || "text"} to clipboard`, 2000);
      return;
    }

    if (msg.type === "runTarget") {
      if (helpers.executeFgRunTask) {
        helpers.executeFgRunTask({ filePath, target: tableName });
      } else {
        const loc = resolveLocationArgs(docUri, latestParsed.project, false);
        const scope = vscode.workspace.getWorkspaceFolder(docUri) || vscode.TaskScope.Workspace;
        const task = new vscode.Task(
          { type: "tlane", target: tableName },
          scope,
          `run ${tableName}`,
          "Fieldgraph",
          new vscode.ProcessExecution(fgBin, ["run", `${filePath}::${tableName}`, ...loc.args], { cwd })
        );
        vscode.tasks.executeTask(task);
      }
      return;
    }

    if (msg.type === "copyDebugSnippet") {
      const loc = resolveLocationArgs(docUri, latestParsed.project, true);
      const projArgs = [];
      if (loc.project) projArgs.push(JSON.stringify(loc.project));
      if (loc.cluster) projArgs.push(`cluster=${JSON.stringify(loc.cluster)}`);
      else if (loc.store) projArgs.push(`store=${JSON.stringify(loc.store)}`);
      const idArg = msg.rowId ? `, id=${JSON.stringify(msg.rowId)}` : "";
      const callComment = msg.rowCall ? `# call: ${msg.rowCall}\n` : "";
      const snippet = [
        "import fieldgraph as fg",
        "",
        `${callComment}p = fg.project(${projArgs.join(", ")})`,
        `inputs = p.inputs(${JSON.stringify(tableName)}${idArg})`,
        "print(inputs)",
      ].join("\n");
      await vscode.env.clipboard.writeText(snippet);
      vscode.window.setStatusBarMessage("Copied p.inputs(...) debug snippet to clipboard", 2500);
      return;
    }

    if (msg.type === "export") {
      const ext = msg.format === "jsonl" ? "jsonl" : "csv";
      const filters = ext === "jsonl" ? { "JSON Lines": ["jsonl"] } : { CSV: ["csv"] };
      const defaultUri = vscode.Uri.file(path.join(cwd, `${tableName}.${ext}`));
      const saveUri = await vscode.window.showSaveDialog({ defaultUri, filters });
      if (!saveUri) return;
      const cols = Array.isArray(msg.columns) ? msg.columns : [];
      const rows = Array.isArray(msg.rows) ? msg.rows : [];
      const content = ext === "jsonl" ? formatRowsAsJsonl(cols, rows) : formatRowsAsCsv(cols, rows);
      try {
        await fs.promises.writeFile(saveUri.fsPath, content, "utf8");
        vscode.window.showInformationMessage(`Exported ${rows.length} rows to ${path.basename(saveUri.fsPath)}`);
      } catch (writeErr) {
        vscode.window.showErrorMessage(`Export failed: ${writeErr.message}`);
      }
      return;
    }

    if (msg.type === "fetchVersions") {
      const loc = resolveLocationArgs(docUri, latestParsed.project, true);
      const sql = `SELECT version, job, committed, rows FROM fg.versions WHERE table_name = ${quoteSqlStr(tableName)} ORDER BY version DESC LIMIT 20`;
      const res = await execFgAsync(fgBin, ["sql", sql, ...loc.args], {
        cwd,
        timeout: 15000,
        maxBuffer: 4 * 1024 * 1024,
        env: { ...process.env, FG_SQL_FORMAT: "json" },
      });
      if (!res.err) {
        try {
          const data = parseJsonRowsOutput(res.stdout);
          panel.webview.postMessage({ type: "versions", versions: data.rows || [] });
        } catch {
          panel.webview.postMessage({ type: "versions", versions: [] });
        }
      }
      return;
    }

    if (msg.type === "query") {
      if (msg.saveHistory && msg.query && context && context.workspaceState) {
        const cur = context.workspaceState.get(historyKey, []);
        const next = [msg.query, ...cur.filter((q) => q !== msg.query)].slice(0, MAX_HISTORY);
        await context.workspaceState.update(historyKey, next);
        panel.webview.postMessage({ type: "history", history: next });
      }

      const loc = resolveLocationArgs(docUri, latestParsed.project, true);
      const execOpts = {
        cwd,
        timeout: 30000,
        maxBuffer: 16 * 1024 * 1024,
        env: { ...process.env, FG_SQL_FORMAT: "json" },
      };
      const startMs = Date.now();

      if (msg.mode === "sql") {
        const sql = (msg.query || "").trim() || `SELECT * FROM ${quoteSqlIdent(tableName)} LIMIT 100`;
        const res = await execFgAsync(fgBin, ["sql", sql, ...loc.args], execOpts);
        const elapsedMs = Date.now() - startMs;
        if (res.err) {
          panel.webview.postMessage({
            type: "error",
            message: stripFgLogs(res.stderr, res.stdout, res.err.message),
          });
          return;
        }
        try {
          const data = parseJsonRowsOutput(res.stdout);
          const mediaUris = collectMediaUris(data.rows, panel.webview, getSearchDirs(loc));
          panel.webview.postMessage({
            type: "result",
            columns: data.columns,
            rows: data.rows,
            totalRows: null,
            mediaUris,
            elapsedMs,
          });
        } catch (parseErr) {
          panel.webview.postMessage({ type: "error", message: `Failed to parse JSON: ${parseErr.message}` });
        }
        return;
      }

      // Server-side paginated WHERE mode
      const verNum = msg.version ? Number(msg.version) : null;
      const tableRef =
        verNum !== null && Number.isFinite(verNum)
          ? `${quoteSqlIdent(tableName)} FOR VERSION AS OF ${verNum}`
          : quoteSqlIdent(tableName);

      const rawFilter = (msg.query || "").trim().replace(/^WHERE\s+/i, "");
      const whereClause = rawFilter ? ` WHERE ${rawFilter}` : "";
      const sortDir = msg.sortDir === "DESC" ? "DESC" : "ASC";
      const orderClause = msg.sortCol ? ` ORDER BY ${quoteSqlIdent(msg.sortCol)} ${sortDir}` : "";
      const limit = Math.max(1, Math.min(500, Number(msg.pageSize) || 50));
      const offset = Math.max(0, Number(msg.offset) || 0);

      const countSql = `SELECT COUNT(*) AS n FROM ${tableRef}${whereClause}`;
      const dataSql = `SELECT * FROM ${tableRef}${whereClause}${orderClause} LIMIT ${limit} OFFSET ${offset}`;

      const [countRes, dataRes] = await Promise.all([
        execFgAsync(fgBin, ["sql", countSql, ...loc.args], execOpts),
        execFgAsync(fgBin, ["sql", dataSql, ...loc.args], execOpts),
      ]);
      const elapsedMs = Date.now() - startMs;

      if (dataRes.err) {
        const detail = stripFgLogs(dataRes.stderr, dataRes.stdout, dataRes.err.message);
        panel.webview.postMessage({
          type: "error",
          message: `${detail} — click ⚡ Dry-Run 5 to preview without materializing.`,
        });
        return;
      }

      let totalRows = null;
      if (!countRes.err) {
        try {
          const parsedCount = parseJsonRowsOutput(countRes.stdout);
          if (parsedCount.rows.length > 0) {
            const val = Object.values(parsedCount.rows[0])[0];
            if (typeof val === "number") totalRows = val;
            else if (val != null && !Number.isNaN(Number(val))) totalRows = Number(val);
          }
        } catch {
          // ignore count parse failure
        }
      }

      try {
        const data = parseJsonRowsOutput(dataRes.stdout);
        const mediaUris = collectMediaUris(data.rows, panel.webview, getSearchDirs(loc));
        panel.webview.postMessage({
          type: "result",
          columns: data.columns,
          rows: data.rows,
          totalRows,
          mediaUris,
          elapsedMs,
        });
      } catch (parseErr) {
        panel.webview.postMessage({ type: "error", message: `Failed to parse JSON: ${parseErr.message}` });
      }
      return;
    }

    if (msg.type === "dryRun") {
      const limit = msg.limit || 5;
      const loc = resolveLocationArgs(docUri, latestParsed.project, false);
      const args = ["preview", `${filePath}::${tableName}`, "--limit", String(limit), ...loc.args];
      const startMs = Date.now();
      const res = await execFgAsync(fgBin, args, {
        cwd,
        timeout: 60000,
        maxBuffer: 16 * 1024 * 1024,
      });
      const elapsedMs = Date.now() - startMs;
      if (res.err) {
        panel.webview.postMessage({
          type: "error",
          message: stripFgLogs(res.stderr, res.stdout, res.err.message),
        });
        return;
      }
      try {
        const data = parseJsonRowsOutput(res.stdout);
        const mediaUris = collectMediaUris(data.rows, panel.webview, getSearchDirs(loc));
        panel.webview.postMessage({
          type: "result",
          columns: data.columns,
          rows: data.rows,
          totalRows: data.rows.length,
          mediaUris,
          elapsedMs,
        });
      } catch (parseErr) {
        panel.webview.postMessage({
          type: "error",
          message: `Failed to parse preview JSON: ${parseErr.message}`,
        });
      }
      return;
    }

    if (msg.type === "traceRow") {
      const loc = resolveLocationArgs(docUri, latestParsed.project, true);
      const args = ["trace", tableName, "--id", String(msg.rowId), ...loc.args];
      const res = await execFgAsync(fgBin, args, {
        cwd,
        timeout: 20000,
        maxBuffer: 4 * 1024 * 1024,
      });
      if (res.err) {
        panel.webview.postMessage({
          type: "traceResult",
          rowId: msg.rowId,
          error: stripFgLogs(res.stderr, res.stdout, res.err.message),
        });
      } else {
        panel.webview.postMessage({
          type: "traceResult",
          rowId: msg.rowId,
          output: stripAnsi(res.stdout).trim() || "(empty trace)",
        });
      }
      return;
    }

    if (msg.type === "fetchErrors") {
      const loc = resolveLocationArgs(docUri, latestParsed.project, true);
      const execOpts = {
        cwd,
        timeout: 20000,
        maxBuffer: 8 * 1024 * 1024,
        env: { ...process.env, FG_SQL_FORMAT: "json" },
      };

      const errPreds = [];
      if (msg.rowId) errPreds.push(`_id = ${quoteSqlStr(msg.rowId)}`);
      if (msg.rowCall) errPreds.push(`call = ${quoteSqlStr(msg.rowCall)}`);
      const errWhere = errPreds.length ? ` WHERE ${errPreds.join(" OR ")}` : "";
      const errSql = `SELECT job, op, call, attempts, error_type, message, traceback, time, _id FROM fg.errors${errWhere} LIMIT 20`;

      const logPreds = [];
      if (msg.rowId) logPreds.push(`_id = ${quoteSqlStr(msg.rowId)}`);
      if (msg.rowJob) logPreds.push(`job = ${quoteSqlStr(msg.rowJob)}`);
      const logWhere = logPreds.length ? ` WHERE ${logPreds.join(" OR ")}` : "";
      const logSql = `SELECT job, op, stream, line, time FROM fg.logs${logWhere} LIMIT 50`;

      const [errRes, logRes] = await Promise.all([
        execFgAsync(fgBin, ["sql", errSql, ...loc.args], execOpts),
        execFgAsync(fgBin, ["sql", logSql, ...loc.args], execOpts),
      ]);

      let errors = [];
      let logs = [];
      let errMsg = null;

      if (errRes.err) {
        errMsg = stripFgLogs(errRes.stderr, errRes.stdout, errRes.err.message);
      } else {
        try {
          errors = parseJsonRowsOutput(errRes.stdout).rows || [];
        } catch {
          errors = [];
        }
      }
      if (!logRes.err) {
        try {
          logs = parseJsonRowsOutput(logRes.stdout).rows || [];
        } catch {
          logs = [];
        }
      }

      panel.webview.postMessage({
        type: "errorsResult",
        cacheKey: msg.cacheKey,
        errors,
        logs,
        error: errMsg,
      });
    }
  });

  return panel;
}

module.exports = { openTableExplorer };
