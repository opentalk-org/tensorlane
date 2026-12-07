"use strict";

const vscode = require("vscode");

/**
 * Tracks open text documents and synchronizes lifecycle notifications with the LSP server.
 *
 * @param {{
 *   getState: () => string,
 *   start: () => Promise<boolean>,
 *   sendNotification: (method: string, params: any) => boolean,
 *   getDiagCollection: () => vscode.DiagnosticCollection | null,
 *   onDispose: () => void,
 * }} hooks
 */
function createDocumentSync(hooks) {
  const { getState, start, sendNotification, getDiagCollection, onDispose } = hooks;

  /** @type {Map<string, { uri: string, languageId: string, version: number, text: string }>} */
  const openDocs = new Map();
  /** @type {Map<string, NodeJS.Timeout>} */
  const changeTimers = new Map();
  const CHANGE_DEBOUNCE_MS = 120;

  function flushChange(uri) {
    const t = changeTimers.get(uri);
    if (t) {
      clearTimeout(t);
      changeTimers.delete(uri);
    }
  }

  function replayOpenDocuments() {
    for (const doc of openDocs.values()) {
      sendNotification("textDocument/didOpen", {
        textDocument: {
          uri: doc.uri,
          languageId: doc.languageId,
          version: doc.version,
          text: doc.text,
        },
      });
    }
  }

  function didOpen(doc) {
    if (!doc || !doc.uri) return;
    const uri = doc.uri.toString();
    const record = {
      uri,
      languageId: doc.languageId || "tlane",
      version: doc.version || 1,
      text: doc.getText(),
    };
    openDocs.set(uri, record);
    const state = getState();
    if (state === "ready") {
      sendNotification("textDocument/didOpen", { textDocument: record });
    } else if (state === "stopped") {
      start();
    }
  }

  function didChange(doc) {
    if (!doc || !doc.uri) return;
    const uri = doc.uri.toString();
    const text = doc.getText();
    const prev = openDocs.get(uri);
    const version = doc.version || (prev ? prev.version + 1 : 1);
    openDocs.set(uri, {
      uri,
      languageId: doc.languageId || "tlane",
      version,
      text,
    });
    if (getState() === "ready") {
      flushChange(uri);
      changeTimers.set(
        uri,
        setTimeout(() => {
          changeTimers.delete(uri);
          const cur = openDocs.get(uri);
          if (cur && getState() === "ready") {
            sendNotification("textDocument/didChange", {
              textDocument: { uri, version: cur.version },
              contentChanges: [{ text: cur.text }],
            });
          }
        }, CHANGE_DEBOUNCE_MS)
      );
    }
  }

  function didSave(doc) {
    if (!doc || !doc.uri) return;
    const uri = doc.uri.toString();
    flushChange(uri);
    const text = doc.getText();
    const prev = openDocs.get(uri);
    if (prev) prev.text = text;
    if (getState() === "ready") {
      sendNotification("textDocument/didSave", {
        textDocument: { uri },
        text,
      });
    }
  }

  function didClose(doc) {
    if (!doc || !doc.uri) return;
    const uri = doc.uri.toString();
    flushChange(uri);
    openDocs.delete(uri);
    const diagCollection = getDiagCollection();
    if (diagCollection) {
      diagCollection.delete(doc.uri);
    }
    if (getState() === "ready") {
      sendNotification("textDocument/didClose", {
        textDocument: { uri },
      });
    }
  }

  function attachToWorkspace(context, languageId = "tlane") {
    const subs = [
      vscode.workspace.onDidOpenTextDocument((doc) => {
        if (doc.languageId === languageId) didOpen(doc);
      }),
      vscode.workspace.onDidChangeTextDocument((e) => {
        if (e.document.languageId === languageId && e.contentChanges.length > 0) {
          didChange(e.document);
        }
      }),
      vscode.workspace.onDidSaveTextDocument((doc) => {
        if (doc.languageId === languageId) didSave(doc);
      }),
      vscode.workspace.onDidCloseTextDocument((doc) => {
        if (doc.languageId === languageId) didClose(doc);
      }),
    ];
    for (const doc of vscode.workspace.textDocuments) {
      if (doc.languageId === languageId) didOpen(doc);
    }
    if (context && Array.isArray(context.subscriptions)) {
      context.subscriptions.push(...subs, { dispose: onDispose });
    }
    return new vscode.Disposable(() => {
      for (const s of subs) s.dispose();
    });
  }

  function clear() {
    openDocs.clear();
  }

  return {
    replayOpenDocuments,
    didOpen,
    didChange,
    didSave,
    didClose,
    attachToWorkspace,
    clear,
  };
}

module.exports = {
  createDocumentSync,
};
