"use strict";

const vscode = require("vscode");

const { createLspClient } = require("./lsp");
const { registerSidebar } = require("./sidebar");
const { openTableExplorer } = require("./explorer");
const { openDagView } = require("./dag");

const { LANGUAGE_ID, SEMANTIC_LEGEND } = require("./core/constants");
const {
  fileCache,
  readTextCached,
  resolveFgBinary,
  resolveLocationArgs,
  resolveGlobalTableName,
  expandSqlShorthand,
  parseJsonRowsOutput,
} = require("./core/fg_cli");
const { parseTlaneDocument } = require("./core/parser");
const {
  lintSeq,
  parseFgCheckDiagnostics,
  getLintTempPath,
  removeFileQuietly,
  runFgCheck,
  scheduleLiveLint,
  cancelLiveLint,
  clearLintState,
} = require("./core/diagnostics");
const {
  planCache,
  codeLensEmitter,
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
} = require("./core/plan_overlay");
const { parseStatusJson, invalidateStatusCache, setStatusLspClient } = require("./core/status_cache");
const { buildPlanDiffWebviewHtml } = require("./core/webview_html");

const { collectSemanticTokens, TlaneSemanticTokensProvider } = require("./providers/semantic_tokens");
const {
  TlaneInlayHintsProvider,
  TlaneCodeActionProvider,
  TlaneDocumentFormattingEditProvider,
} = require("./providers/lsp_features");
const { TlaneDefinitionProvider, TlaneDocumentSymbolProvider } = require("./providers/navigation");
const {
  clearHoverPreviewCache,
  setHoverLspClient,
  formatHoverMarkdownTable,
  TlaneHoverProvider,
} = require("./providers/hover");
const { TlaneCodeLensProvider } = require("./providers/codelens");
const { TlaneCompletionProvider } = require("./providers/completion");
const {
  clearPreviewPanels,
  executeFgRunTask,
  executeFgExplainCommand,
  formatExplainReport,
  openTableExplorerCommand,
  openDagViewCommand,
} = require("./providers/commands");

/** @type {ReturnType<typeof createLspClient> | null} */
let lspClient = null;

/** @type {vscode.OutputChannel | undefined} */
let outputChannel;

function activate(context) {
  const selector = { language: LANGUAGE_ID, scheme: "file" };
  const diagnosticCollection = vscode.languages.createDiagnosticCollection(LANGUAGE_ID);
  outputChannel = vscode.window.createOutputChannel("Fieldgraph");
  const { planDecos, statusBarItem } = initPlanUi();

  context.subscriptions.push(
    diagnosticCollection,
    outputChannel,
    planDecos.cached,
    planDecos.stale,
    planDecos.fresh,
    statusBarItem,
    codeLensEmitter
  );

  // Start `fg lsp` client (shares the exact same Rust checker/parser/resolver as `fg check`).
  const initCfg = vscode.workspace.getConfiguration("tlane");
  if (initCfg.get("enableLsp", true)) {
    const lspArgs = initCfg.get("strictCheck", true) ? [] : ["--no-strict"];
    lspClient = createLspClient(() => resolveFgBinary(), outputChannel, {
      args: lspArgs,
    });
    lspClient.attachToWorkspace(context, LANGUAGE_ID);
    lspClient.start();
  }

  const getLspClient = () => lspClient;
  setPlanLspClient(getLspClient);
  setStatusLspClient(getLspClient);
  setHoverLspClient(getLspClient);
  const lspOwnsDiagnostics = () => Boolean(lspClient && lspClient.isReady());

  // When fg-lsp becomes ready, clear ONLY the fallback CLI diagnosticCollection (never lspClient's).
  if (lspClient && typeof lspClient.onDidChangeStatus === "function") {
    lspClient.onDidChangeStatus((status) => {
      if (status === "ready") {
        diagnosticCollection.clear();
      }
    });
  }

  const sharedHelpers = {
    resolveFgBinary,
    resolveLocationArgs,
    resolveGlobalTableName,
    parseTlaneDocument,
    parseJsonRowsOutput,
    readTextCached,
    summarizeTablePlan,
    executeFgRunTask,
    runFgPlan,
    refreshPlanForVisibleEditors,
    planCache,
    getPlanState: (filePath) => planCache.get(filePath) || null,
    getLspClient,
    openTableExplorer,
  };

  // Register Activity Bar Sidebar (4 TreeViews + profile/store/job/revealRange commands)
  setSidebarHandle(registerSidebar(context, sharedHelpers));

  context.subscriptions.push(
    vscode.workspace.onDidOpenTextDocument((doc) => {
      if (doc.languageId === LANGUAGE_ID) {
        if (!lspOwnsDiagnostics()) {
          runFgCheck(doc, diagnosticCollection, false);
        }
        runFgPlan(doc);
      }
    }),
    vscode.workspace.onDidChangeTextDocument((event) => {
      if (event.document.languageId === LANGUAGE_ID && event.contentChanges.length > 0) {
        if (!lspOwnsDiagnostics()) {
          scheduleLiveLint(event.document, diagnosticCollection);
        }
      }
    }),
    vscode.workspace.onDidSaveTextDocument((doc) => {
      if (doc.languageId === LANGUAGE_ID) {
        cancelLiveLint(doc.uri.fsPath);
        clearHoverPreviewCache();
        invalidateStatusCache();
        if (!lspOwnsDiagnostics()) {
          runFgCheck(doc, diagnosticCollection, false);
        }
        runFgPlan(doc);
      } else if (doc.uri.scheme === "file" && doc.uri.fsPath.endsWith(".py")) {
        fileCache.delete(doc.uri.fsPath);
        clearHoverPreviewCache();
        invalidateStatusCache();
        for (const openDoc of vscode.workspace.textDocuments) {
          if (openDoc.languageId === LANGUAGE_ID && openDoc.uri.scheme === "file") {
            if (lspOwnsDiagnostics()) {
              lspClient.notify("textDocument/didSave", {
                textDocument: { uri: openDoc.uri.toString() },
                text: openDoc.getText(),
              });
            } else {
              runFgCheck(openDoc, diagnosticCollection, openDoc.isDirty);
            }
          }
        }
        refreshPlansForOpenTlaneDocs();
      }
    }),
    vscode.workspace.onDidCloseTextDocument((doc) => {
      cancelLiveLint(doc.uri.fsPath);
      removeFileQuietly(getLintTempPath(doc.uri.fsPath));
      diagnosticCollection.delete(doc.uri);
      planCache.delete(doc.uri.fsPath);
      lintSeq.delete(doc.uri.fsPath);
    }),
    vscode.window.onDidChangeActiveTextEditor((editor) => {
      if (editor && editor.document.languageId === LANGUAGE_ID) {
        applyPlanDecorationsToEditor(editor);
        if (!planCache.has(editor.document.uri.fsPath)) {
          runFgPlan(editor.document);
        }
      }
      updateStatusBarForActiveEditor();
    })
  );

  for (const doc of vscode.workspace.textDocuments) {
    if (doc.languageId === LANGUAGE_ID) {
      runFgCheck(doc, diagnosticCollection);
      runFgPlan(doc);
    }
  }
  updateStatusBarForActiveEditor();

  // Language providers
  context.subscriptions.push(
    vscode.languages.registerDocumentSemanticTokensProvider(
      selector,
      new TlaneSemanticTokensProvider(getLspClient),
      SEMANTIC_LEGEND
    ),
    vscode.languages.registerInlayHintsProvider(selector, new TlaneInlayHintsProvider(getLspClient)),
    vscode.languages.registerCodeActionsProvider(selector, new TlaneCodeActionProvider(getLspClient)),
    vscode.languages.registerDocumentFormattingEditProvider(
      selector,
      new TlaneDocumentFormattingEditProvider(getLspClient)
    ),
    vscode.languages.registerDefinitionProvider(selector, new TlaneDefinitionProvider(getLspClient)),
    vscode.languages.registerHoverProvider(selector, new TlaneHoverProvider()),
    vscode.languages.registerCodeLensProvider(selector, new TlaneCodeLensProvider()),
    vscode.languages.registerCompletionItemProvider(selector, new TlaneCompletionProvider(getLspClient), ".", "("),
    vscode.languages.registerDocumentSymbolProvider(selector, new TlaneDocumentSymbolProvider())
  );

  // Commands
  context.subscriptions.push(
    vscode.commands.registerCommand("tlane.runTarget", (payload) => executeFgRunTask(payload)),
    vscode.commands.registerCommand("tlane.explainTarget", (payload) => executeFgExplainCommand(payload)),
    vscode.commands.registerCommand("tlane.previewTable", (payload) =>
      openTableExplorerCommand(context, payload, sharedHelpers, openTableExplorer)
    ),
    vscode.commands.registerCommand("fieldgraph.openDataExplorer", (payload) =>
      openTableExplorerCommand(context, payload, sharedHelpers, openTableExplorer)
    ),
    vscode.commands.registerCommand("tlane.openDag", (payload) =>
      openDagViewCommand(context, payload, sharedHelpers, openDagView)
    ),
    vscode.commands.registerCommand("tlane.showPlanDiff", (payload) => openPlanDiffPanel(payload)),
    vscode.commands.registerCommand("tlane.refreshPlan", (payload) => {
      if (payload && payload.filePath) {
        const doc = vscode.workspace.textDocuments.find((d) => d.uri.fsPath === payload.filePath);
        if (doc) {
          planCache.delete(doc.uri.fsPath);
          runFgPlan(doc);
          return;
        }
      }
      refreshPlanForVisibleEditors();
    }),
    vscode.commands.registerCommand("tlane.checkFile", () => {
      const editor = vscode.window.activeTextEditor;
      if (editor && editor.document.languageId === LANGUAGE_ID) {
        runFgCheck(editor.document, diagnosticCollection);
      } else {
        vscode.window.showInformationMessage("Open a .tlane file to run fg check.");
      }
    })
  );
}

function deactivate() {
  if (lspClient) {
    lspClient.dispose();
    lspClient = null;
  }
  clearLintState();
  fileCache.clear();
  clearPlanState();
  invalidateStatusCache();
  clearHoverPreviewCache();
  clearPreviewPanels();
}

module.exports = {
  activate,
  deactivate,
  _internals: {
    resolveFgBinary,
    parseTlaneDocument,
    collectSemanticTokens,
    parseFgCheckDiagnostics,
    getLintTempPath,
    parsePlanJson,
    parseStatusJson,
    formatExplainReport,
    expandSqlShorthand,
    parseJsonRowsOutput,
    formatHoverMarkdownTable,
    buildPlanDiffWebviewHtml,
  },
};
