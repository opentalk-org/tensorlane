"use strict";

const vscode = require("vscode");
const fs = require("fs");
const path = require("path");
const {
  parseJsonRowsFallback,
  resolveFgBinaryFallback,
  resolveLocationArgsFallback,
  buildLocalResourceRoots,
  formatRowsAsCsv,
  formatRowsAsJsonl,
} = require("./helpers");
const { buildExplorerHtml } = require("./html");
const {
  handleFetchVersions,
  handleQuery,
  handleDryRun,
  handleTraceRow,
  handleFetchErrors,
} = require("./sql_runner");

const explorerPanels = new Map();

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
    isEditableRoot: Boolean(entry && entry.isEditableRoot),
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
        vscode.commands.executeCommand("tlane.runTarget", { filePath, target: tableName });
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

    const runnerCtx = {
      context,
      historyKey,
      panel,
      fgBin,
      docUri,
      latestParsed,
      filePath,
      tableName,
      cwd,
      resolveLocationArgs,
      parseJsonRowsOutput,
      getSearchDirs,
    };

    if (msg.type === "fetchVersions") return handleFetchVersions(runnerCtx);
    if (msg.type === "query") return handleQuery(runnerCtx, msg);
    if (msg.type === "dryRun") return handleDryRun(runnerCtx, msg);
    if (msg.type === "traceRow") return handleTraceRow(runnerCtx, msg);
    if (msg.type === "fetchErrors") return handleFetchErrors(runnerCtx, msg);
  });

  return panel;
}

module.exports = { openTableExplorer };
