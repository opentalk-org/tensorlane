"use strict";

const vscode = require("vscode");
const fs = require("fs");
const path = require("path");
const { extractPipelineGraph } = require("./graph_extract");
const { buildDagHtml } = require("./html");

const dagPanels = new Map();

function readDocumentText(filePath, helpers) {
  for (const doc of vscode.workspace.textDocuments) {
    if (doc.uri.scheme === "file" && doc.uri.fsPath === filePath) {
      return doc.getText();
    }
  }
  if (helpers && typeof helpers.readTextCached === "function") {
    const cached = helpers.readTextCached(filePath);
    if (cached != null) return cached;
  }
  try {
    return fs.readFileSync(filePath, "utf8");
  } catch {
    return "";
  }
}

function resolveOpenTableExplorer(helpers) {
  if (helpers && typeof helpers.openTableExplorer === "function") {
    return helpers.openTableExplorer;
  }
  try {
    return require("../explorer").openTableExplorer;
  } catch {
    return require("../../explorer").openTableExplorer;
  }
}

async function openDagView(context, opts) {
  const { uri, parsed, planState, helpers = {} } = opts || {};
  const filePath = uri && uri.fsPath ? uri.fsPath : parsed && parsed.filePath;
  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane file to view its Pipeline DAG.");
    return;
  }

  const docUri = uri || vscode.Uri.file(filePath);
  const rawText = readDocumentText(filePath, helpers);
  const effectiveParsed =
    parsed || (helpers.parseTlaneDocument ? helpers.parseTlaneDocument(rawText, filePath) : null);

  const extractOpts = {
    filePath,
    parseTlaneDocument: helpers.parseTlaneDocument,
    readText: (p) => readDocumentText(p, helpers),
  };
  const graphData = await extractPipelineGraph(effectiveParsed, rawText, planState, extractOpts);

  const existing = dagPanels.get(filePath);
  if (existing) {
    existing.reveal(vscode.ViewColumn.Beside);
    existing.webview.postMessage({ type: "updateGraph", graph: graphData });
    return existing;
  }

  const fileName = path.basename(filePath);
  const panel = vscode.window.createWebviewPanel(
    "tlanePipelineDag",
    `Graph — ${fileName}`,
    vscode.ViewColumn.Beside,
    { enableScripts: true, retainContextWhenHidden: true }
  );
  dagPanels.set(filePath, panel);
  panel.onDidDispose(() => dagPanels.delete(filePath));

  panel.webview.html = buildDagHtml(fileName, graphData);

  panel.webview.onDidReceiveMessage(async (msg) => {
    if (msg.type === "jumpToNode") {
      try {
        const targetPath = msg.sourceFile || filePath;
        const targetUri = targetPath === filePath ? docUri : vscode.Uri.file(targetPath);
        const doc = await vscode.workspace.openTextDocument(targetUri);
        const line = Math.max(0, Math.min(Number(msg.line) || 0, doc.lineCount - 1));
        const col = Math.max(0, Number(msg.col) || 0);
        const pos = new vscode.Position(line, col);
        const range = new vscode.Range(pos, pos);
        const editor = await vscode.window.showTextDocument(doc, {
          viewColumn: vscode.ViewColumn.One,
          selection: range,
          preserveFocus: false,
        });
        editor.revealRange(range, vscode.TextEditorRevealType.InCenter);
      } catch (err) {
        vscode.window.showErrorMessage(`Could not jump to ${msg.name}: ${err.message}`);
      }
      return;
    }

    if (msg.type === "openExplorer") {
      const targetFile = msg.sourceFile || filePath;
      const targetUri = targetFile === filePath ? docUri : vscode.Uri.file(targetFile);
      const latestText = readDocumentText(targetFile, helpers);
      const latestParsed = helpers.parseTlaneDocument
        ? helpers.parseTlaneDocument(latestText, targetFile)
        : effectiveParsed;
      const localName = String(msg.name || "").split(".").pop();
      const resolvedTable = helpers.resolveGlobalTableName
        ? helpers.resolveGlobalTableName(targetUri, latestParsed, localName)
        : msg.name;
      const syncSummary = helpers.summarizeTablePlan
        ? helpers.summarizeTablePlan(filePath, localName, resolvedTable)
        : null;
      const openExplorerFn = resolveOpenTableExplorer(helpers);
      openExplorerFn(context, {
        uri: targetUri,
        tableName: resolvedTable,
        parsed: latestParsed,
        syncSummary,
        helpers,
      });
      return;
    }

    if (msg.type === "runTarget") {
      await vscode.commands.executeCommand("tlane.runTarget", {
        filePath,
        target: msg.name,
      });
      return;
    }

    if (msg.type === "autoLayout") {
      const latestText = readDocumentText(filePath, helpers);
      const latestParsed = helpers.parseTlaneDocument
        ? helpers.parseTlaneDocument(latestText, filePath)
        : effectiveParsed;
      const updated = await extractPipelineGraph(latestParsed, latestText, planState, extractOpts);
      panel.webview.postMessage({ type: "updateGraph", graph: updated, resetPositions: true });
      return;
    }

    if (msg.type === "refreshPlan") {
      const doc = vscode.workspace.textDocuments.find(
        (d) => d.uri.scheme === "file" && d.uri.fsPath === filePath
      );
      if (helpers.runFgPlan && doc) {
        helpers.runFgPlan(doc, async (newState) => {
          const latestText = readDocumentText(filePath, helpers);
          const latestParsed = helpers.parseTlaneDocument
            ? helpers.parseTlaneDocument(latestText, filePath)
            : effectiveParsed;
          const updated = await extractPipelineGraph(latestParsed, latestText, newState, extractOpts);
          panel.webview.postMessage({ type: "updateGraph", graph: updated });
        });
      } else {
        await vscode.commands.executeCommand("tlane.refreshPlan");
      }
    }
  });

  return panel;
}

module.exports = { openDagView, readDocumentText };
