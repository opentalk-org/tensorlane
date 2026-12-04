"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const path = require("path");

const {
  LANGUAGE_ID,
  fallbackParseJsonRows,
  fallbackResolveFgBinary,
  extractFirstErrorLine,
} = require("./helpers");
const { getActiveRunContext, invalidateCache } = require("./trun_resolver");
const { invalidateStatusCache } = require("../core/status_cache");
const { ConnectionsProvider } = require("./connections_provider");
const { TablesProvider } = require("./tables_provider");
const { JobsProvider } = require("./jobs_provider");
const { WorkersProvider } = require("./workers_provider");
const { registerSidebarCommands } = require("./commands");

function runContextKey(ctx) {
  if (!ctx) return "none";
  return `${ctx.mode || ""}|${ctx.trunPath || ""}|${ctx.project || ""}|${ctx.store || ""}|${ctx.cluster || ""}`;
}

/**
 * Registers the 4 Fieldgraph Activity Bar TreeDataProviders and associated commands.
 *
 * @param {vscode.ExtensionContext} context
 * @param {object} [helpers]
 */
function registerSidebar(context, helpers = {}) {
  const resolveFgBinBase = helpers.resolveFgBinary || fallbackResolveFgBinary;
  const parseTlaneDoc = helpers.parseTlaneDocument || null;
  const parseJsonRows = helpers.parseJsonRowsOutput || fallbackParseJsonRows;

  /** @type {vscode.TextDocument | null} */
  let lastTlaneDoc = null;
  /** @type {{ bin: string, version: string, ok: boolean, checkedAt: number }} */
  let binaryInfo = { bin: "", version: "checking…", ok: true, checkedAt: 0 };
  let lastContextKey = runContextKey(getActiveRunContext());
  let tabSwitchTimer = null;

  function getActiveTlaneDoc() {
    const active = vscode.window.activeTextEditor && vscode.window.activeTextEditor.document;
    if (active && active.languageId === LANGUAGE_ID && active.uri.scheme === "file") {
      lastTlaneDoc = active;
      return active;
    }
    if (lastTlaneDoc && !lastTlaneDoc.isClosed) {
      return lastTlaneDoc;
    }
    const found = vscode.workspace.textDocuments.find(
      (d) => d.languageId === LANGUAGE_ID && d.uri.scheme === "file"
    );
    if (found) {
      lastTlaneDoc = found;
      return found;
    }
    return null;
  }

  function getParsedActiveDoc() {
    const doc = getActiveTlaneDoc();
    if (!doc) return { doc: null, parsed: null };
    if (!parseTlaneDoc) return { doc, parsed: null };
    try {
      return { doc, parsed: parseTlaneDoc(doc.getText(), doc.uri.fsPath) };
    } catch {
      return { doc, parsed: null };
    }
  }

  function getActiveConnection(docUri, parsedProject) {
    const uri = docUri || (getActiveTlaneDoc() && getActiveTlaneDoc().uri) || undefined;
    const runCtx = getActiveRunContext(uri && uri.fsPath);
    const cfg = vscode.workspace.getConfiguration("tlane", uri);
    const cfgProject = (cfg.get("project") || "").trim();
    const cfgStore = (cfg.get("store") || "").trim();
    const cfgCluster = (cfg.get("cluster") || "").trim();

    const fgBin = resolveFgBinBase(uri);

    let project = "";
    let cluster = "";
    let store = "";

    if (runCtx && runCtx.mode === "manual") {
      project = runCtx.project || "";
      cluster = runCtx.cluster || "";
      store = cluster ? "" : runCtx.store || "";
    } else if (runCtx && runCtx.mode === "pinned") {
      project = runCtx.project || cfgProject || (parsedProject && parsedProject.name) || "";
      cluster = runCtx.cluster || cfgCluster || (parsedProject && parsedProject.cluster) || "";
      store = cluster ? "" : runCtx.store || cfgStore || (parsedProject && parsedProject.store) || "";
    } else {
      const trunProject = (runCtx && runCtx.project) || "";
      const trunCluster = (runCtx && runCtx.cluster) || "";
      const trunStore = (runCtx && runCtx.store) || "";
      project = cfgProject || trunProject || (parsedProject && parsedProject.name) || "";
      cluster = cfgCluster || trunCluster || (parsedProject && parsedProject.cluster) || "";
      store = cluster ? "" : cfgStore || trunStore || (parsedProject && parsedProject.store) || "";
    }

    const args = [];
    if (project) args.push("--project", project);
    if (cluster) args.push("--cluster", cluster);
    else if (store) args.push("--store", store);

    const cwd =
      (runCtx && runCtx.trunDir) ||
      (uri && uri.fsPath ? path.dirname(uri.fsPath) : null) ||
      (vscode.workspace.workspaceFolders &&
        vscode.workspace.workspaceFolders[0] &&
        vscode.workspace.workspaceFolders[0].uri.fsPath) ||
      process.cwd();

    return {
      runCtx,
      fgBin,
      project,
      store,
      cluster,
      args,
      cwd,
      hasLocation: Boolean(project || store || cluster),
    };
  }

  function execFg(args, opts = {}) {
    const { doc, parsed } = getParsedActiveDoc();
    const conn = getActiveConnection(doc && doc.uri, parsed && parsed.project);
    const fullArgs = opts.includeLocation === false ? args : [...args, ...conn.args];
    return new Promise((resolve) => {
      cp.execFile(
        conn.fgBin,
        fullArgs,
        {
          cwd: conn.cwd,
          timeout: opts.timeout || 15000,
          maxBuffer: 8 * 1024 * 1024,
          env: {
            ...process.env,
            ...(opts.jsonSql ? { FG_SQL_FORMAT: "json" } : {}),
          },
        },
        (err, stdout, stderr) => {
          resolve({ err, stdout: stdout || "", stderr: stderr || "", conn });
        }
      );
    });
  }

  async function querySqlRows(sql) {
    const res = await execFg(["sql", sql], { jsonSql: true });
    if (res.err) {
      return { ok: false, error: extractFirstErrorLine(res.err, res.stdout, res.stderr), rows: [] };
    }
    try {
      const parsed = parseJsonRows(res.stdout);
      return { ok: true, error: null, rows: parsed.rows || [], columns: parsed.columns || [] };
    } catch (e) {
      return { ok: false, error: `Invalid JSON: ${e.message}`, rows: [] };
    }
  }

  async function refreshBinaryVersion() {
    const { doc, parsed } = getParsedActiveDoc();
    const conn = getActiveConnection(doc && doc.uri, parsed && parsed.project);
    const res = await execFg(["--version"], { includeLocation: false, timeout: 4000 });
    if (res.err) {
      binaryInfo = {
        bin: conn.fgBin,
        version: res.err.code === "ENOENT" ? "not found" : extractFirstErrorLine(res.err, res.stdout, res.stderr),
        ok: false,
        checkedAt: Date.now(),
      };
    } else {
      binaryInfo = {
        bin: conn.fgBin,
        version: (res.stdout || res.stderr || "ok").trim().split(/\r?\n/)[0],
        ok: true,
        checkedAt: Date.now(),
      };
    }
    return binaryInfo;
  }

  const runtime = {
    helpers,
    getParsedActiveDoc,
    getActiveConnection,
    getActiveRunContext,
    querySqlRows,
    getBinaryInfo: () => binaryInfo,
    refreshBinaryVersion,
  };

  // Instantiate & Register Views
  const connectionsProvider = new ConnectionsProvider(runtime);
  const tablesProvider = new TablesProvider(runtime);
  const jobsProvider = new JobsProvider(runtime);
  const workersProvider = new WorkersProvider(runtime);

  function refreshConnections() {
    binaryInfo.checkedAt = 0;
    connectionsProvider.refresh();
  }
  function refreshTables() {
    tablesProvider.refresh();
  }
  function refreshJobs() {
    jobsProvider.refresh();
  }
  function refreshWorkers() {
    workersProvider.refresh();
  }
  function refreshAll(opts = {}) {
    invalidateCache();
    invalidateStatusCache();
    lastContextKey = runContextKey(getActiveRunContext());
    refreshConnections();
    refreshTables();
    refreshJobs();
    refreshWorkers();
    if (!opts || !opts.skipPlan) {
      if (typeof helpers.refreshPlanForVisibleEditors === "function") {
        helpers.refreshPlanForVisibleEditors();
      } else {
        const doc = getActiveTlaneDoc();
        if (doc && typeof helpers.runFgPlan === "function") {
          helpers.runFgPlan(doc);
        }
      }
    }
  }

  context.subscriptions.push(
    vscode.window.registerTreeDataProvider("tlane.connectionsView", connectionsProvider),
    vscode.window.registerTreeDataProvider("tlane.tablesView", tablesProvider),
    vscode.window.registerTreeDataProvider("tlane.jobsView", jobsProvider),
    vscode.window.registerTreeDataProvider("tlane.workersView", workersProvider)
  );

  registerSidebarCommands(context, {
    jobsProvider,
    execFg,
    refreshAll,
    refreshConnections,
    refreshTables,
    refreshJobs,
    refreshWorkers,
  });

  // Auto-refresh on editor tab switches (debounced 150ms, full refresh only when resolved .trun changes)
  context.subscriptions.push(
    vscode.window.onDidChangeActiveTextEditor((editor) => {
      if (!editor || editor.document.uri.scheme !== "file") return;
      const fsPath = editor.document.uri.fsPath;
      const isTlaneFamily =
        editor.document.languageId === LANGUAGE_ID || /\.(tlane|lane|trun|tvar)$/i.test(fsPath);
      if (!isTlaneFamily) return;

      lastTlaneDoc = editor.document;
      if (tabSwitchTimer) clearTimeout(tabSwitchTimer);
      tabSwitchTimer = setTimeout(() => {
        tabSwitchTimer = null;
        const nextKey = runContextKey(getActiveRunContext(fsPath));
        if (nextKey !== lastContextKey) {
          lastContextKey = nextKey;
          refreshConnections();
          refreshTables();
          refreshJobs();
          refreshWorkers();
        } else {
          refreshTables();
        }
      }, 150);
    }),
    vscode.workspace.onDidSaveTextDocument((doc) => {
      if (doc.uri.scheme !== "file") return;
      const fsPath = doc.uri.fsPath;
      if (/\.(trun|tvar)$/i.test(fsPath)) {
        invalidateCache();
        refreshAll();
      } else if (doc.languageId === LANGUAGE_ID) {
        refreshTables();
      }
    }),
    vscode.workspace.onDidChangeConfiguration((e) => {
      if (e.affectsConfiguration("tlane")) {
        refreshAll();
      }
    }),
    {
      dispose() {
        if (tabSwitchTimer) clearTimeout(tabSwitchTimer);
      },
    }
  );

  return {
    refreshAll,
    refreshConnections,
    refreshTables,
    refreshJobs,
    refreshWorkers,
    getActiveConnection,
    getActiveRunContext,
    providers: {
      connectionsProvider,
      tablesProvider,
      jobsProvider,
      workersProvider,
    },
  };
}

module.exports = {
  registerSidebar,
};
