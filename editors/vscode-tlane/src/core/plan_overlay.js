"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const path = require("path");
const { LANGUAGE_ID } = require("./constants");
const { resolveFgBinary, resolveLocationArgs, resolveGlobalTableName } = require("./fg_cli");
const { parseTlaneDocument } = require("./parser");
const { formatPlanStatusBadge, buildPlanDiffWebviewHtml } = require("./webview_html");
const { getActiveRunContext } = require("../sidebar/trun_resolver");
const { invalidateStatusCache, refreshStatusForActive } = require("./status_cache");

/**
 * Per-file cached `fg plan --json` state.
 * @type {Map<string, { report: any | null, byNode: Map<string, any>, noStore: boolean, error: string | null }>}
 */
const planCache = new Map();

/** @type {Map<string, vscode.WebviewPanel>} */
const planDiffPanels = new Map();

/** @type {vscode.EventEmitter<void>} */
const codeLensEmitter = new vscode.EventEmitter();

/** @type {vscode.StatusBarItem | undefined} */
let statusBarItem;

/** @type {{ cached: vscode.TextEditorDecorationType, stale: vscode.TextEditorDecorationType, fresh: vscode.TextEditorDecorationType } | undefined} */
let planDecos;

/** @type {{ refreshTables?: () => void } | null} */
let sidebarHandle = null;

function createPlanDecorations() {
  return {
    cached: vscode.window.createTextEditorDecorationType({
      after: {
        margin: "0 0 0 1.5em",
        color: "#73c991",
        fontStyle: "italic",
      },
      isWholeLine: true,
    }),
    stale: vscode.window.createTextEditorDecorationType({
      after: {
        margin: "0 0 0 1.5em",
        color: "#e5a04b",
        fontStyle: "italic",
      },
      isWholeLine: true,
    }),
    fresh: vscode.window.createTextEditorDecorationType({
      after: {
        margin: "0 0 0 1.5em",
        color: "#569cd6",
        fontStyle: "italic",
      },
      isWholeLine: true,
    }),
  };
}

function initPlanUi() {
  planDecos = createPlanDecorations();
  statusBarItem = vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Left, 100);
  statusBarItem.command = "tlane.showPlanDiff";
  return { planDecos, statusBarItem };
}

function setSidebarHandle(handle) {
  sidebarHandle = handle;
}

function summarizeTablePlan(filePath, tableName, globalName) {
  const state = planCache.get(filePath);
  if (!state || !state.report || !Array.isArray(state.report.entries)) {
    return null;
  }
  let cached = 0;
  let stale = 0;
  let fresh = 0;
  const names = [globalName, tableName].filter(Boolean);
  for (const entry of state.report.entries) {
    if (names.some((n) => entry.node === n || entry.node.startsWith(n + "."))) {
      if (entry.status === "Cached") cached++;
      else if (entry.status === "StaleOp" || entry.status === "StaleRecipe") stale++;
      else if (entry.status === "New") fresh++;
    }
  }
  const total = cached + stale + fresh;
  if (total === 0) return null;

  const parts = [];
  if (stale > 0) parts.push(`⟳ ${stale} stale`);
  if (fresh > 0) parts.push(`✦ ${fresh} new`);
  if (cached > 0) parts.push(`✓ ${cached} cached`);
  return { cached, stale, fresh, total, label: parts.join(" · ") };
}

function applyPlanDecorationsToEditor(editor) {
  if (!editor || !planDecos || editor.document.languageId !== LANGUAGE_ID) {
    return;
  }
  const filePath = editor.document.uri.fsPath;
  const state = planCache.get(filePath);
  if (!state || !state.byNode || state.byNode.size === 0) {
    editor.setDecorations(planDecos.cached, []);
    editor.setDecorations(planDecos.stale, []);
    editor.setDecorations(planDecos.fresh, []);
    return;
  }

  const parsed = parseTlaneDocument(editor.document.getText(), filePath);
  const buckets = { cached: [], stale: [], fresh: [] };
  const decoratedLines = new Set();

  function addBadgeAtLine(lineNum, entry) {
    if (lineNum < 0 || lineNum >= editor.document.lineCount || decoratedLines.has(lineNum)) {
      return;
    }
    const badge = formatPlanStatusBadge(entry.status);
    if (!badge) return;
    decoratedLines.add(lineNum);
    const lineEnd = editor.document.lineAt(lineNum).range.end;
    buckets[badge.bucket].push({
      range: new vscode.Range(lineEnd, lineEnd),
      renderOptions: {
        after: {
          contentText: badge.text,
        },
      },
    });
  }

  for (const item of parsed.letList) {
    const gName = resolveGlobalTableName(editor.document.uri, parsed, item.name);
    const tblEntry = state.byNode.get(gName) || state.byNode.get(item.name);
    if (tblEntry) {
      addBadgeAtLine(item.nameRange.start.line, tblEntry);
    }
    if (item.columns) {
      for (const col of item.columns) {
        const colEntry =
          state.byNode.get(`${gName}.${col.name}`) || state.byNode.get(`${item.name}.${col.name}`);
        if (colEntry) {
          addBadgeAtLine(col.nameRange.start.line, colEntry);
        }
      }
    }
  }

  editor.setDecorations(planDecos.cached, buckets.cached);
  editor.setDecorations(planDecos.stale, buckets.stale);
  editor.setDecorations(planDecos.fresh, buckets.fresh);
}

function updateStatusBarForActiveEditor() {
  if (!statusBarItem) return;
  const editor = vscode.window.activeTextEditor;
  if (!editor || editor.document.languageId !== LANGUAGE_ID || editor.document.uri.scheme !== "file") {
    statusBarItem.hide();
    return;
  }

  const filePath = editor.document.uri.fsPath;
  const state = planCache.get(filePath);
  if (!state) {
    statusBarItem.text = "$(sync) Fieldgraph: plan";
    statusBarItem.tooltip = "Click to inspect plan diff";
    statusBarItem.show();
    return;
  }
  if (state.noStore) {
    statusBarItem.text = "$(database) Fieldgraph: no store";
    statusBarItem.tooltip = "Configure tlane.store / tlane.project or add project(...) in the .tlane file. Click to view details.";
    statusBarItem.show();
    return;
  }
  if (state.report) {
    const r = state.report;
    const cached = r.cached || 0;
    const stale = r.stale || 0;
    const fresh = r.new_nodes || 0;
    statusBarItem.text = `$(pulse) Fieldgraph: ${cached} cached · ${stale} stale · ${fresh} new`;
    statusBarItem.tooltip = "Click to open Plan Diff";
    statusBarItem.show();
    return;
  }
  statusBarItem.text = "$(warning) Fieldgraph: plan unavailable";
  statusBarItem.tooltip = state.error || "Click to inspect plan status";
  statusBarItem.show();
}

function parsePlanJson(stdout) {
  const trimmed = (stdout || "").trim();
  if (!trimmed) return null;
  const parsed = JSON.parse(trimmed);
  if (!parsed || !Array.isArray(parsed.entries)) return null;
  const byNode = new Map();
  for (const entry of parsed.entries) {
    if (entry && typeof entry.node === "string") {
      byNode.set(entry.node, entry);
    }
  }
  return { report: parsed, byNode };
}

/** @type {(() => any) | null} */
let lspClientGetter = null;

function setPlanLspClient(getter) {
  lspClientGetter = typeof getter === "function" ? getter : null;
}

function runFgPlan(doc, onDone) {
  if (!doc || doc.languageId !== LANGUAGE_ID || doc.uri.scheme !== "file") {
    if (onDone) onDone(null);
    return;
  }

  const filePath = doc.uri.fsPath;
  const parsed = parseTlaneDocument(doc.getText(), filePath);
  const loc = resolveLocationArgs(doc.uri, parsed.project, false);
  const ctx = getActiveRunContext(filePath);
  const useTrun = Boolean(ctx && ctx.trunPath && (!parsed.project || ctx.mode === "pinned"));
  const planFile = useTrun ? ctx.trunPath : filePath;
  const cwd = useTrun ? ctx.trunDir || path.dirname(ctx.trunPath) : path.dirname(filePath);

  const fgBin = resolveFgBinary(doc.uri);
  const args = ["plan", planFile, "--json", ...loc.args];

  if (statusBarItem && vscode.window.activeTextEditor && vscode.window.activeTextEditor.document === doc) {
    statusBarItem.text = "$(sync~spin) Fieldgraph: planning…";
    statusBarItem.show();
  }

  const finishPlan = (state) => {
    planCache.set(filePath, state);
    if (planFile && planFile !== filePath) {
      planCache.set(planFile, state);
    }
    for (const editor of vscode.window.visibleTextEditors) {
      const edPath = editor.document.uri.fsPath;
      if (edPath === filePath || (planFile && edPath === planFile)) {
        applyPlanDecorationsToEditor(editor);
      }
    }
    updateStatusBarForActiveEditor();
    codeLensEmitter.fire();
    if (sidebarHandle && typeof sidebarHandle.refreshTables === "function") {
      sidebarHandle.refreshTables();
    }
    const diffPanel = planDiffPanels.get(filePath);
    if (diffPanel) {
      diffPanel.webview.html = buildPlanDiffWebviewHtml(filePath, state);
    }
    if (planFile && planFile !== filePath) {
      const trunPanel = planDiffPanels.get(planFile);
      if (trunPanel) {
        trunPanel.webview.html = buildPlanDiffWebviewHtml(planFile, state);
      }
    }
    if (onDone) onDone(state);
  };

  const lsp = lspClientGetter ? lspClientGetter() : null;
  if (lsp && lsp.isReady() && !loc.args.includes("--cluster")) {
    lsp
      .request("fg/plan", {
        filePath: planFile,
        store: loc.store || undefined,
        project: loc.project || undefined,
      })
      .then((report) => {
        if (report && Array.isArray(report.entries)) {
          const byNode = new Map();
          for (const e of report.entries) {
            if (e && typeof e.node === "string") byNode.set(e.node, e);
          }
          finishPlan({ report, byNode, noStore: false, error: null });
          return;
        }
        finishPlan({ report: null, byNode: new Map(), noStore: false, error: "Empty plan output" });
      })
      .catch((err) => {
        const msg = String((err && err.message) || err || "fg plan failed");
        finishPlan({
          report: null,
          byNode: new Map(),
          noStore: /no store|project|not found|connect|store/i.test(msg),
          error: msg.split("\n")[0],
        });
      });
    return;
  }

  cp.execFile(fgBin, args, { cwd, timeout: 20000 }, (err, stdout, stderr) => {
    let state;
    if (!err) {
      try {
        const result = parsePlanJson(stdout);
        state = result
          ? { report: result.report, byNode: result.byNode, noStore: false, error: null }
          : { report: null, byNode: new Map(), noStore: false, error: "Empty plan output" };
      } catch (parseErr) {
        state = { report: null, byNode: new Map(), noStore: false, error: String(parseErr) };
      }
    } else {
      const msg = (stderr || stdout || err.message || "").trim();
      const missingStore =
        err.code === "ENOENT" ||
        (!loc.hasLocation && !parsed.project && !useTrun) ||
        /no store|project|not found|connect|store/i.test(msg);
      state = {
        report: null,
        byNode: new Map(),
        noStore: missingStore,
        error: msg.split("\n")[0] || "fg plan failed",
      };
    }

    finishPlan(state);
  });
}

function refreshPlansForOpenTlaneDocs() {
  for (const doc of vscode.workspace.textDocuments) {
    if (doc.languageId === LANGUAGE_ID && doc.uri.scheme === "file") {
      runFgPlan(doc);
    }
  }
}

function refreshPlanForVisibleEditors() {
  planCache.clear();
  invalidateStatusCache();
  const refreshed = new Set();
  let firstPath = null;
  for (const editor of vscode.window.visibleTextEditors) {
    const doc = editor.document;
    if (doc && doc.languageId === LANGUAGE_ID && doc.uri.scheme === "file") {
      const p = doc.uri.fsPath;
      if (!firstPath) firstPath = p;
      if (!refreshed.has(p)) {
        refreshed.add(p);
        runFgPlan(doc);
      }
    }
  }
  if (refreshed.size === 0) {
    refreshPlansForOpenTlaneDocs();
  }
  refreshStatusForActive(firstPath).then(() => {
    codeLensEmitter.fire();
    if (sidebarHandle) {
      if (typeof sidebarHandle.refreshConnections === "function") sidebarHandle.refreshConnections();
      if (typeof sidebarHandle.refreshTables === "function") sidebarHandle.refreshTables();
    }
  });
}

function openPlanDiffPanel(payload) {
  const editor = vscode.window.activeTextEditor;
  const filePath = (payload && payload.filePath) || (editor && editor.document.uri.fsPath);
  if (!filePath) return;

  const doc = vscode.workspace.textDocuments.find((d) => d.uri.fsPath === filePath);
  const existing = planDiffPanels.get(filePath);
  if (existing) {
    existing.reveal(vscode.ViewColumn.Beside);
    if (doc) runFgPlan(doc);
    return;
  }

  const panel = vscode.window.createWebviewPanel(
    "tlanePlanDiff",
    `Plan: ${path.basename(filePath)}`,
    vscode.ViewColumn.Beside,
    { enableScripts: true }
  );
  planDiffPanels.set(filePath, panel);
  panel.onDidDispose(() => planDiffPanels.delete(filePath));

  panel.webview.html = buildPlanDiffWebviewHtml(filePath, planCache.get(filePath));
  panel.webview.onDidReceiveMessage((msg) => {
    if (msg.type === "refresh" && doc) {
      runFgPlan(doc);
    }
  });

  if (doc) runFgPlan(doc);
}

function clearPlanState() {
  sidebarHandle = null;
  planCache.clear();
  planDiffPanels.clear();
}

module.exports = {
  planCache,
  planDiffPanels,
  codeLensEmitter,
  createPlanDecorations,
  initPlanUi,
  setSidebarHandle,
  setPlanLspClient,
  summarizeTablePlan,
  applyPlanDecorationsToEditor,
  updateStatusBarForActiveEditor,
  parsePlanJson,
  runFgPlan,
  refreshPlansForOpenTlaneDocs,
  refreshPlanForVisibleEditors,
  openPlanDiffPanel,
  clearPlanState,
};
