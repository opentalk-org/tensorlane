"use strict";

const vscode = require("vscode");

const DEFAULT_REQUEST_TIMEOUT_MS = 10000;
const MAX_RESTARTS_IN_WINDOW = 4;
const RESTART_WINDOW_MS = 60000;

const TEXT_DOC_SHORTHANDS = new Set([
  "semanticTokens/full",
  "semanticTokens/range",
  "inlayHint",
  "completion",
  "codeAction",
  "formatting",
  "hover",
  "definition",
  "documentSymbol",
  "references",
  "rename",
]);

function normalizeLspMethod(method) {
  if (typeof method !== "string") return "";
  if (TEXT_DOC_SHORTHANDS.has(method)) {
    return `textDocument/${method}`;
  }
  return method;
}

function mapLspSeverity(sev) {
  switch (sev) {
    case 1:
      return vscode.DiagnosticSeverity.Error;
    case 2:
      return vscode.DiagnosticSeverity.Warning;
    case 3:
      return vscode.DiagnosticSeverity.Information;
    case 4:
      return vscode.DiagnosticSeverity.Hint;
    default:
      return vscode.DiagnosticSeverity.Error;
  }
}

function mapLspRange(range) {
  if (!range || !range.start || !range.end) {
    return new vscode.Range(0, 0, 0, 0);
  }
  const sLine = Math.max(0, Number(range.start.line) || 0);
  const sChar = Math.max(0, Number(range.start.character) || 0);
  const eLine = Math.max(0, Number(range.end.line) || 0);
  const eChar = Math.max(0, Number(range.end.character) || 0);
  return new vscode.Range(sLine, sChar, eLine, eChar);
}

function convertLspDiagnostic(raw) {
  const diag = new vscode.Diagnostic(
    mapLspRange(raw.range),
    String(raw.message || ""),
    mapLspSeverity(raw.severity)
  );
  diag.source = raw.source || "fg lsp";
  if (raw.code !== undefined && raw.code !== null) {
    if (typeof raw.code === "object" && raw.code.value !== undefined) {
      diag.code = raw.code.value;
    } else {
      diag.code = raw.code;
    }
  }
  if (Array.isArray(raw.tags)) {
    const tags = [];
    for (const t of raw.tags) {
      if (t === 1) tags.push(vscode.DiagnosticTag.Unnecessary);
      else if (t === 2) tags.push(vscode.DiagnosticTag.Deprecated);
    }
    if (tags.length > 0) diag.tags = tags;
  }
  if (Array.isArray(raw.relatedInformation) && raw.relatedInformation.length > 0) {
    diag.relatedInformation = raw.relatedInformation
      .filter((ri) => ri && ri.location && ri.location.uri)
      .map(
        (ri) =>
          new vscode.DiagnosticRelatedInformation(
            new vscode.Location(vscode.Uri.parse(ri.location.uri), mapLspRange(ri.location.range)),
            String(ri.message || "")
          )
      );
  }
  return diag;
}

function buildInitializeParams(folders) {
  const list = Array.isArray(folders) ? folders : [];
  const rootUri = list.length > 0 ? list[0].uri.toString() : null;
  const workspaceFolders = list.map((f) => ({
    uri: f.uri.toString(),
    name: f.name,
  }));

  return {
    processId: process.pid,
    clientInfo: { name: "vscode-tlane", version: "0.5.0" },
    rootUri,
    workspaceFolders,
    capabilities: {
      textDocument: {
        synchronization: {
          didSave: true,
          willSave: false,
          willSaveWaitUntil: false,
        },
        publishDiagnostics: {
          relatedInformation: true,
          tagSupport: { valueSet: [1, 2] },
        },
        semanticTokens: {
          requests: { full: true },
          tokenTypes: [
            "function",
            "class",
            "property",
            "variable",
            "type",
            "operator",
            "keyword",
            "parameter",
            "namespace",
          ],
          tokenModifiers: ["declaration", "readonly"],
          formats: ["relative"],
        },
        inlayHint: { dynamicRegistration: false },
        completion: {
          completionItem: {
            snippetSupport: true,
            documentationFormat: ["markdown", "plaintext"],
          },
        },
        codeAction: {
          codeActionLiteralSupport: {
            codeActionKind: {
              valueSet: ["quickfix", "refactor", "source"],
            },
          },
        },
        formatting: { dynamicRegistration: false },
      },
    },
  };
}

module.exports = {
  DEFAULT_REQUEST_TIMEOUT_MS,
  MAX_RESTARTS_IN_WINDOW,
  RESTART_WINDOW_MS,
  normalizeLspMethod,
  mapLspSeverity,
  mapLspRange,
  convertLspDiagnostic,
  buildInitializeParams,
};
