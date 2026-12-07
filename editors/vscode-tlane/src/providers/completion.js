"use strict";

const vscode = require("vscode");
const { TLANE_KEYWORDS, TLANE_BUILTINS } = require("../core/constants");

const LSP_COMPLETION_KIND_MAP = {
  1: vscode.CompletionItemKind.Text,
  2: vscode.CompletionItemKind.Method,
  3: vscode.CompletionItemKind.Function,
  4: vscode.CompletionItemKind.Constructor,
  5: vscode.CompletionItemKind.Field,
  6: vscode.CompletionItemKind.Variable,
  7: vscode.CompletionItemKind.Class,
  8: vscode.CompletionItemKind.Interface,
  9: vscode.CompletionItemKind.Module,
  10: vscode.CompletionItemKind.Property,
  11: vscode.CompletionItemKind.Unit,
  12: vscode.CompletionItemKind.Value,
  13: vscode.CompletionItemKind.Enum,
  14: vscode.CompletionItemKind.Keyword,
  15: vscode.CompletionItemKind.Snippet,
  22: vscode.CompletionItemKind.Struct,
};

function mapLspCompletionItem(raw) {
  if (!raw || typeof raw.label !== "string") return null;
  const kind = LSP_COMPLETION_KIND_MAP[raw.kind];
  const item = new vscode.CompletionItem(raw.label, kind);
  if (typeof raw.detail === "string") item.detail = raw.detail;
  if (raw.documentation) {
    item.documentation =
      typeof raw.documentation === "string"
        ? raw.documentation
        : new vscode.MarkdownString(String(raw.documentation.value || ""));
  }
  if (typeof raw.insertText === "string") {
    item.insertText =
      raw.insertTextFormat === 2 ? new vscode.SnippetString(raw.insertText) : raw.insertText;
  }
  if (typeof raw.sortText === "string") item.sortText = raw.sortText;
  if (typeof raw.filterText === "string") item.filterText = raw.filterText;
  return item;
}

class TlaneCompletionProvider {
  constructor(getLspClient) {
    this.getLspClient = getLspClient;
  }

  async provideCompletionItems(doc, position) {
    const lsp = this.getLspClient ? this.getLspClient() : null;
    if (lsp && lsp.isReady()) {
      try {
        const res = await lsp.request("textDocument/completion", {
          textDocument: { uri: doc.uri.toString() },
          position: { line: position.line, character: position.character },
        });
        const rawItems = Array.isArray(res) ? res : res && Array.isArray(res.items) ? res.items : null;
        if (rawItems) {
          return rawItems.map(mapLspCompletionItem).filter(Boolean);
        }
      } catch {
        // fall through to minimal keyword fallback
      }
    }

    const items = [];
    for (const kw of TLANE_KEYWORDS) {
      items.push(new vscode.CompletionItem(kw, vscode.CompletionItemKind.Keyword));
    }
    for (const bi of TLANE_BUILTINS) {
      items.push(new vscode.CompletionItem(bi, vscode.CompletionItemKind.Function));
    }
    return items;
  }
}

module.exports = {
  TlaneCompletionProvider,
};
