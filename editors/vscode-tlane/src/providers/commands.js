"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const path = require("path");
const { LANGUAGE_ID } = require("../core/constants");
const {
  readTextCached,
  resolveFgBinary,
  resolveLocationArgs,
  expandSqlShorthand,
  parseJsonRowsOutput,
} = require("../core/fg_cli");
const { parseTlaneDocument } = require("../core/parser");
const { buildPreviewWebviewHtml } = require("../core/webview_html");
const { planCache, summarizeTablePlan } = require("../core/plan_overlay");

/** @type {Map<string, vscode.WebviewPanel>} */
const previewPanels = new Map();

function clearPreviewPanels() {
  previewPanels.clear();
}

async function openTablePreviewPanel(payload) {
  const editor = vscode.window.activeTextEditor;
  let filePath = (payload && payload.filePath) || (editor && editor.document.uri.fsPath);
  let target = payload && payload.target;
  let columns = (payload && payload.columns) || [];

  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane file to inspect a table.");
    return;
  }

  const text = readTextCached(filePath) || (editor && editor.document.getText()) || "";
  const parsed = parseTlaneDocument(text, filePath);

  if (!target) {
    const candidates = parsed.letList.filter((l) => l.kind === "table" || l.kind === "view");
    if (candidates.length === 0) {
      vscode.window.showInformationMessage("No tables or views found in this .tlane file.");
      return;
    }
    const picked = await vscode.window.showQuickPick(
      candidates.map((c) => ({ label: c.name, description: `${c.kind} (${c.tierLabel})`, item: c })),
      { placeHolder: "Select a table or view to inspect" }
    );
    if (!picked) return;
    target = picked.item.name;
    columns = (picked.item.columns || []).map((c) => c.name);
  } else if (columns.length === 0) {
    const found = parsed.lets.get(target);
    if (found && found.columns) {
      columns = found.columns.map((c) => c.name);
    }
  }

  const key = `${filePath}::${target}`;
  const existing = previewPanels.get(key);
  if (existing) {
    existing.reveal(vscode.ViewColumn.Beside);
    return;
  }

  const panel = vscode.window.createWebviewPanel(
    "tlaneTablePreview",
    target,
    vscode.ViewColumn.Beside,
    { enableScripts: true, retainContextWhenHidden: true }
  );
  previewPanels.set(key, panel);
  panel.onDidDispose(() => previewPanels.delete(key));

  panel.webview.html = buildPreviewWebviewHtml(target, columns);

  const uri = vscode.Uri.file(filePath);
  const cwd = path.dirname(filePath);

  panel.webview.onDidReceiveMessage(async (msg) => {
    if (msg.type === "copy") {
      await vscode.env.clipboard.writeText(msg.text || "");
      vscode.window.setStatusBarMessage(`Copied ${msg.label || "text"} to clipboard`, 2000);
      return;
    }

    const latestText = readTextCached(filePath) || text;
    const latestParsed = parseTlaneDocument(latestText, filePath);
    const fgBin = resolveFgBinary(uri);

    if (msg.type === "runSql") {
      const expanded = expandSqlShorthand(msg.query, target);
      const loc = resolveLocationArgs(uri, latestParsed.project, true);
      const args = ["sql", expanded, ...loc.args];
      const startMs = Date.now();

      cp.execFile(
        fgBin,
        args,
        {
          cwd,
          timeout: 30000,
          maxBuffer: 16 * 1024 * 1024,
          env: { ...process.env, FG_SQL_FORMAT: "json" },
        },
        (err, stdout, stderr) => {
          const elapsedMs = Date.now() - startMs;
          if (err) {
            const lines = (stderr || stdout || err.message || "fg sql failed")
              .split("\n")
              .map((l) => l.trim())
              .filter((l) => l && !/^(INFO|DEBUG|TRACE)\b/.test(l));
            const detail = lines[0] || err.message || "fg sql failed";
            panel.webview.postMessage({
              type: "error",
              message: `${detail} — click ⚡ for a 5-row scratch dry-run.`,
            });
            return;
          }
          try {
            const data = parseJsonRowsOutput(stdout);
            panel.webview.postMessage({
              type: "result",
              columns: data.columns,
              rows: data.rows,
              elapsedMs,
            });
          } catch (parseErr) {
            panel.webview.postMessage({
              type: "error",
              message: `Failed to parse JSON output: ${parseErr.message}`,
            });
          }
        }
      );
    } else if (msg.type === "dryRun") {
      const limit = msg.limit || 5;
      const loc = resolveLocationArgs(uri, latestParsed.project, false);
      const args = ["preview", `${filePath}::${target}`, "--limit", String(limit), ...loc.args];
      const startMs = Date.now();

      cp.execFile(
        fgBin,
        args,
        { cwd, timeout: 60000, maxBuffer: 16 * 1024 * 1024 },
        (err, stdout, stderr) => {
          const elapsedMs = Date.now() - startMs;
          if (err) {
            const lines = (stderr || stdout || err.message || "fg preview failed")
              .split("\n")
              .map((l) => l.trim())
              .filter((l) => l && !/^(INFO|DEBUG|TRACE)\b/.test(l));
            const detail = lines[0] || err.message || "fg preview failed";
            panel.webview.postMessage({ type: "error", message: detail });
            return;
          }
          try {
            const data = parseJsonRowsOutput(stdout);
            panel.webview.postMessage({
              type: "result",
              columns: data.columns,
              rows: data.rows,
              elapsedMs,
            });
          } catch (parseErr) {
            panel.webview.postMessage({
              type: "error",
              message: `Failed to parse preview JSON: ${parseErr.message}`,
            });
          }
        }
      );
    }
  });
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

  const loc = resolveLocationArgs(uri, null, false);
  const target = payload && payload.target;
  const spec = target ? `${filePath}::${target}` : filePath;
  const args = ["run", spec, ...loc.args];
  const cwd = path.dirname(filePath);
  const label = target ? `fg run ${target}` : `fg run ${path.basename(filePath)}`;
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
            vscode.commands.executeCommand("tlane.refreshPlan");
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
  let filePath =
    (payload && payload.filePath) ||
    (editor && editor.document.languageId === LANGUAGE_ID && editor.document.uri.fsPath) ||
    null;
  let target = payload && payload.target;

  if (!filePath) {
    const openTlane = vscode.workspace.textDocuments.find(
      (d) => d.languageId === LANGUAGE_ID && d.uri.scheme === "file"
    );
    if (openTlane) {
      filePath = openTlane.uri.fsPath;
    } else if (target && vscode.workspace.workspaceFolders && vscode.workspace.workspaceFolders.length > 0) {
      filePath = path.join(vscode.workspace.workspaceFolders[0].uri.fsPath, "__store__.tlane");
    }
  }

  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane file to inspect a table.");
    return;
  }

  const text =
    readTextCached(filePath) ||
    (editor && editor.document.uri.fsPath === filePath ? editor.document.getText() : "") ||
    "";
  const parsed = parseTlaneDocument(text, filePath);

  if (!target) {
    const candidates = parsed.letList.filter((l) => l.kind === "table" || l.kind === "view");
    if (candidates.length === 0) {
      vscode.window.showInformationMessage("No tables or views found in this .tlane file.");
      return;
    }
    const picked = await vscode.window.showQuickPick(
      candidates.map((c) => ({ label: c.name, description: `${c.kind} (${c.tierLabel})`, item: c })),
      { placeHolder: "Select a table or view to inspect" }
    );
    if (!picked) return;
    target = picked.item.name;
  }

  const syncSummary = summarizeTablePlan(filePath, target);
  return openTableExplorer(context, {
    uri: vscode.Uri.file(filePath),
    tableName: target,
    parsed,
    syncSummary,
    helpers,
  });
}

function openDagViewCommand(context, payload, helpers, openDagView) {
  const editor = vscode.window.activeTextEditor;
  let filePath =
    (payload && payload.filePath) ||
    (editor && editor.document.languageId === LANGUAGE_ID && editor.document.uri.fsPath) ||
    null;

  if (!filePath) {
    const openTlane = vscode.workspace.textDocuments.find(
      (d) => d.languageId === LANGUAGE_ID && d.uri.scheme === "file"
    );
    if (openTlane) filePath = openTlane.uri.fsPath;
  }

  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane file to view its Pipeline DAG.");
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
  openTablePreviewPanel,
  executeFgRunTask,
  openTableExplorerCommand,
  openDagViewCommand,
};
