"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const path = require("path");
const { LANGUAGE_ID } = require("../core/constants");
const {
  readTextCached,
  resolveFgBinary,
  resolveLocationArgs,
  resolveGlobalTableName,
} = require("../core/fg_cli");
const { parseTlaneDocument } = require("../core/parser");
const {
  planCache,
  summarizeTablePlan,
  refreshPlanForVisibleEditors,
} = require("../core/plan_overlay");
const { invalidateStatusCache } = require("../core/status_cache");
const { getActiveRunContext, getOverrideState } = require("../sidebar/trun_resolver");
const { executeFgExplainCommand, formatExplainReport } = require("./explain");

/** @type {Map<string, vscode.WebviewPanel>} */
const previewPanels = new Map();

function clearPreviewPanels() {
  previewPanels.clear();
}

let runOutputChannel = null;
function getRunOutputChannel() {
  if (!runOutputChannel) {
    runOutputChannel = vscode.window.createOutputChannel("Fieldgraph Run");
  }
  return runOutputChannel;
}

function cleanFgStderr(raw) {
  return String(raw || "")
    .split(/\r?\n/)
    .filter((l) => l.trim() && !/^(INFO|DEBUG|TRACE)\b/.test(l.trim()))
    .join("\n")
    .trim();
}

function executeFgRunTask(payload) {
  const editor = vscode.window.activeTextEditor;
  const filePath = (payload && payload.filePath) || (editor && editor.document.uri.fsPath);
  if (!filePath) {
    vscode.window.showWarningMessage("No active .tlane file.");
    return;
  }

  const uri = vscode.Uri.file(filePath);
  const absFgPath = resolveFgBinary(uri);
  if (absFgPath === "fg") {
    vscode.window.showErrorMessage(
      'Could not locate the Fieldgraph `fg` binary. Set "tlane.fgPath" to its absolute path.'
    );
    return;
  }

  const override = getOverrideState();
  const runCtx = getActiveRunContext(filePath);
  const isTrun = filePath.endsWith(".trun");
  const fileText = !isTrun ? readTextCached(filePath) || "" : "";
  const parsedDoc = fileText ? parseTlaneDocument(fileText, filePath) : null;
  const useTrun = Boolean(!isTrun && (!parsedDoc || !parsedDoc.project) && runCtx && runCtx.trunPath);
  const runFile = useTrun ? runCtx.trunPath : filePath;
  const runIsTrun = runFile.endsWith(".trun");
  const loc = !runIsTrun || (override && override.mode === "manual")
    ? resolveLocationArgs(uri, null, false)
    : { args: [] };
  const target = payload && payload.target;
  const spec = target ? `${runFile}::${target}` : runFile;
  const args = ["run", spec, ...loc.args];
  const cwd = runCtx && runCtx.trunPath && (runIsTrun || useTrun)
    ? path.dirname(runCtx.trunPath)
    : path.dirname(runFile);
  const label = target ? `fg run ${target}` : `fg run ${path.basename(runFile)}`;
  const out = getRunOutputChannel();
  out.appendLine(`\n$ ${absFgPath} ${args.join(" ")}`);

  vscode.window.withProgress(
    {
      location: vscode.ProgressLocation.Notification,
      title: `Fieldgraph: ${label}`,
      cancellable: true,
    },
    (progress, token) =>
      new Promise((resolve) => {
        const child = cp.spawn(absFgPath, args, { cwd });
        let stderrBuf = "";
        let cancelled = false;

        token.onCancellationRequested(() => {
          cancelled = true;
          try {
            child.kill("SIGTERM");
          } catch {}
        });

        child.stdout.on("data", (chunk) => {
          const text = chunk.toString();
          out.append(text);
          const lastLine = text.trim().split(/\r?\n/).pop();
          if (lastLine) progress.report({ message: lastLine.slice(0, 80) });
        });

        child.stderr.on("data", (chunk) => {
          const text = chunk.toString();
          stderrBuf += text;
          out.append(text);
        });

        child.on("error", (err) => {
          resolve();
          vscode.window.showErrorMessage(`${label} failed: ${err.message}`);
        });

        child.on("close", (code) => {
          resolve();
          if (cancelled) {
            vscode.window.showInformationMessage(`Cancelled ${label}.`);
            return;
          }
          if (code === 0) {
            planCache.clear();
            invalidateStatusCache();
            refreshPlanForVisibleEditors();
            vscode.commands.executeCommand("tlane.refreshSidebar", { skipPlan: true });
            vscode.window.showInformationMessage(`Completed ${label}.`);
          } else {
            const summary = cleanFgStderr(stderrBuf) || `exited with code ${code}`;
            vscode.window
              .showErrorMessage(`${label}: ${summary.split("\n")[0]}`, "Show Logs")
              .then((choice) => {
                if (choice === "Show Logs") out.show(true);
              });
          }
        });
      })
  );
}

async function openTableExplorerCommand(context, payload, helpers, openTableExplorer) {
  const editor = vscode.window.activeTextEditor;
  const runCtx = getActiveRunContext(
    (payload && payload.filePath) || (editor && editor.document.uri.fsPath) || null
  );
  let filePath =
    (payload && payload.filePath) ||
    (editor && editor.document.languageId === LANGUAGE_ID && editor.document.uri.fsPath) ||
    (runCtx && runCtx.trunPath) ||
    null;
  let target = payload && payload.target;
  let initialSql = payload && payload.initialSql;
  let title = payload && payload.title;
  const panelKey = payload && payload.panelKey;

  if (!filePath) {
    const openTlane = vscode.workspace.textDocuments.find(
      (d) => d.languageId === LANGUAGE_ID && d.uri.scheme === "file"
    );
    if (openTlane) {
      filePath = openTlane.uri.fsPath;
    } else if (runCtx && runCtx.trunDir) {
      filePath = path.join(runCtx.trunDir, "__store__.tlane");
    } else if (vscode.workspace.workspaceFolders && vscode.workspace.workspaceFolders.length > 0) {
      filePath = path.join(vscode.workspace.workspaceFolders[0].uri.fsPath, "__store__.tlane");
    }
  }

  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane/.trun file or workspace to open Data Explorer.");
    return;
  }

  const text =
    readTextCached(filePath) ||
    (editor && editor.document.uri.fsPath === filePath ? editor.document.getText() : "") ||
    "";
  const parsed = parseTlaneDocument(text, filePath);

  if (!target && !initialSql) {
    const candidates = parsed.letList.filter((l) => l.kind === "table" || l.kind === "view");
    if (candidates.length === 0) {
      target = "fg.tables";
      initialSql = "SELECT name, kind, rows, bytes FROM fg.tables";
      title = "SQL Explorer";
    } else {
      const picks = [
        { label: "$(terminal) SQL Query (fg.tables)", description: "Open full SQL Explorer", sqlMode: true },
        ...candidates.map((c) => ({ label: c.name, description: `${c.kind} (${c.tierLabel})`, item: c })),
      ];
      const picked = await vscode.window.showQuickPick(picks, {
        placeHolder: "Select a table, view, or SQL Explorer",
      });
      if (!picked) return;
      if (picked.sqlMode) {
        target = "fg.tables";
        initialSql = "SELECT name, kind, rows, bytes FROM fg.tables";
        title = "SQL Explorer";
      } else {
        target = resolveGlobalTableName(vscode.Uri.file(filePath), parsed, picked.item.name);
      }
    }
  } else if (target && !initialSql && !target.startsWith("fg.") && target.split(".").length < 3) {
    target = resolveGlobalTableName(vscode.Uri.file(filePath), parsed, target);
  }

  const localTail = target ? target.split(".").pop() : null;
  const syncSummary = target && !initialSql ? summarizeTablePlan(filePath, localTail, target) : null;
  return openTableExplorer(context, {
    uri: vscode.Uri.file(filePath),
    tableName: target || "SQL",
    parsed,
    syncSummary,
    helpers,
    initialSql,
    title,
    panelKey,
  });
}

function openDagViewCommand(context, payload, helpers, openDagView) {
  const editor = vscode.window.activeTextEditor;
  const runCtx = getActiveRunContext(
    (payload && payload.filePath) || (editor && editor.document.uri.fsPath) || null
  );
  let filePath =
    (payload && payload.filePath) ||
    (editor && editor.document.languageId === LANGUAGE_ID && editor.document.uri.fsPath) ||
    null;

  if (!filePath) {
    const openTlane = vscode.workspace.textDocuments.find(
      (d) => d.languageId === LANGUAGE_ID && d.uri.scheme === "file"
    );
    if (openTlane) filePath = openTlane.uri.fsPath;
    else if (runCtx && runCtx.trunPath) filePath = runCtx.trunPath;
  }

  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane or .trun file to view its Pipeline DAG.");
    return;
  }

  const uri = vscode.Uri.file(filePath);
  const text =
    (editor && editor.document.uri.fsPath === filePath ? editor.document.getText() : null) ||
    readTextCached(filePath) ||
    "";
  const parsed = parseTlaneDocument(text, filePath);
  const planState = planCache.get(filePath) || null;

  return openDagView(context, {
    uri,
    parsed,
    planState,
    helpers,
  });
}

module.exports = {
  previewPanels,
  clearPreviewPanels,
  executeFgRunTask,
  executeFgExplainCommand,
  formatExplainReport,
  openTableExplorerCommand,
  openDagViewCommand,
};
