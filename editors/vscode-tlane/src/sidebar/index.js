"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const path = require("path");

const {
  LANGUAGE_ID,
  ACTIVE_PROFILE_KEY,
  fallbackParseJsonRows,
  fallbackResolveFgBinary,
  extractFirstErrorLine,
  readConfiguredProfiles,
} = require("./helpers");
const { ConnectionsProvider } = require("./connections_provider");
const { TablesProvider } = require("./tables_provider");
const { JobsProvider } = require("./jobs_provider");
const { WorkersProvider } = require("./workers_provider");
const { registerSidebarCommands } = require("./commands");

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
  const errorChannel = vscode.window.createOutputChannel("Fieldgraph Errors");
  context.subscriptions.push(errorChannel);

  /** @type {vscode.TextDocument | null} */
  let lastTlaneDoc = null;
  /** @type {{ bin: string, version: string, ok: boolean, checkedAt: number }} */
  let binaryInfo = { bin: "", version: "checking…", ok: true, checkedAt: 0 };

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

  function getActiveProfileName() {
    return context.workspaceState.get(ACTIVE_PROFILE_KEY, "local") || "local";
  }

  function getActiveConnection(docUri, parsedProject) {
    const uri = docUri || (getActiveTlaneDoc() && getActiveTlaneDoc().uri) || undefined;
    const profiles = readConfiguredProfiles(uri);
    const activeName = getActiveProfileName();
    const profile = profiles.find((p) => p.name === activeName) || profiles[0];

    const fgBin =
      (profile && profile.fgPath && profile.fgPath !== "fg" ? profile.fgPath : null) ||
      resolveFgBinBase(uri);

    const project =
      (profile && profile.project) || (parsedProject && parsedProject.name) || "";
    const cluster =
      (profile && profile.cluster) || (parsedProject && parsedProject.cluster) || "";
    const store = cluster
      ? ""
      : (profile && profile.store) || (parsedProject && parsedProject.store) || "";

    const args = [];
    if (project) args.push("--project", project);
    if (cluster) args.push("--cluster", cluster);
    else if (store) args.push("--store", store);

    const cwd =
      (uri && uri.fsPath ? path.dirname(uri.fsPath) : null) ||
      (vscode.workspace.workspaceFolders &&
        vscode.workspace.workspaceFolders[0] &&
        vscode.workspace.workspaceFolders[0].uri.fsPath) ||
      process.cwd();

    return {
      profileName: profile.name,
      profile,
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
  function refreshAll() {
    refreshConnections();
    refreshTables();
    refreshJobs();
    refreshWorkers();
    const doc = getActiveTlaneDoc();
    if (doc && typeof helpers.runFgPlan === "function") {
      helpers.runFgPlan(doc);
    }
  }

  context.subscriptions.push(
    vscode.window.registerTreeDataProvider("tlane.connectionsView", connectionsProvider),
    vscode.window.registerTreeDataProvider("tlane.tablesView", tablesProvider),
    vscode.window.registerTreeDataProvider("tlane.jobsView", jobsProvider),
    vscode.window.registerTreeDataProvider("tlane.workersView", workersProvider)
  );

  registerSidebarCommands(context, {
    errorChannel,
    jobsProvider,
    getParsedActiveDoc,
    getActiveProfileName,
    execFg,
    querySqlRows,
    refreshAll,
    refreshConnections,
    refreshTables,
    refreshJobs,
    refreshWorkers,
  });

  // Auto-refresh Tables view when active .tlane editor or configuration changes
  context.subscriptions.push(
    vscode.window.onDidChangeActiveTextEditor((editor) => {
      if (editor && editor.document.languageId === LANGUAGE_ID) {
        lastTlaneDoc = editor.document;
        refreshTables();
        refreshConnections();
      }
    }),
    vscode.workspace.onDidSaveTextDocument((doc) => {
      if (doc.languageId === LANGUAGE_ID) {
        refreshTables();
      }
    }),
    vscode.workspace.onDidChangeConfiguration((e) => {
      if (e.affectsConfiguration("tlane")) {
        refreshAll();
      }
    })
  );

  return {
    refreshAll,
    refreshConnections,
    refreshTables,
    refreshJobs,
    refreshWorkers,
    getActiveConnection,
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
