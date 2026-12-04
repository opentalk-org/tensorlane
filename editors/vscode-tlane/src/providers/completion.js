"use strict";

const vscode = require("vscode");
const { TLANE_KEYWORDS, TLANE_BUILTINS } = require("../core/constants");
const { parseTlaneDocument, loadImportedModules } = require("../core/parser");

class TlaneCompletionProvider {
  provideCompletionItems(doc, position) {
    const linePrefix = doc.lineAt(position.line).text.slice(0, position.character);
    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);
    const importedMods = loadImportedModules(parsed);
    const allModules = [parsed, ...importedMods];

    const dotMatch = /([A-Za-z_][A-Za-z0-9_]*)\.[A-Za-z0-9_]*$/.exec(linePrefix);
    if (dotMatch) {
      const ownerName = dotMatch[1];
      const items = [];
      const seen = new Set();

      for (const mod of allModules) {
        const binding = mod.lets.get(ownerName);
        if (!binding) continue;

        if (binding.columns) {
          for (const col of binding.columns) {
            if (seen.has(col.name)) continue;
            seen.add(col.name);
            const item = new vscode.CompletionItem(col.name, vscode.CompletionItemKind.Field);
            item.detail = col.tierLabel;
            item.documentation = new vscode.MarkdownString().appendCodeblock(col.sourceLine, "tlane");
            items.push(item);
          }
        }

        if (binding.isStreamSplit && !seen.has("return")) {
          seen.add("return");
          const retItem = new vscode.CompletionItem("return", vscode.CompletionItemKind.Property);
          retItem.detail = "stream split return value";
          items.push(retItem);
        }
      }

      return items;
    }

    const items = [];
    for (const kw of TLANE_KEYWORDS) {
      items.push(new vscode.CompletionItem(kw, vscode.CompletionItemKind.Keyword));
    }
    for (const bi of TLANE_BUILTINS) {
      items.push(new vscode.CompletionItem(bi, vscode.CompletionItemKind.Function));
    }
    for (const entry of parsed.letList) {
      const item = new vscode.CompletionItem(
        entry.name,
        entry.kind === "table" ? vscode.CompletionItemKind.Struct : vscode.CompletionItemKind.Variable
      );
      item.detail = `${entry.kind} (${entry.tierLabel})`;
      items.push(item);
    }
    for (const fnDef of parsed.fns) {
      const item = new vscode.CompletionItem(fnDef.name, vscode.CompletionItemKind.Function);
      item.detail = "fn";
      items.push(item);
    }
    for (const pyImp of parsed.pyImports.values()) {
      const item = new vscode.CompletionItem(pyImp.localName, vscode.CompletionItemKind.Function);
      item.detail = `python(${pyImp.sourceRaw})`;
      items.push(item);
    }

    return items;
  }
}

module.exports = {
  TlaneCompletionProvider,
};
