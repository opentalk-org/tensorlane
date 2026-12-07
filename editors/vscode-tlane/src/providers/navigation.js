"use strict";

const vscode = require("vscode");
const fs = require("fs");
const { getIdentifierContext } = require("../core/text_utils");
const { parseTlaneDocument, loadImportedModules } = require("../core/parser");
const { inspectPythonSymbol } = require("../core/python_inspector");
const { lspRangeToVs } = require("./lsp_features");

function mapLspLocation(loc) {
  if (!loc || typeof loc.uri !== "string" || !loc.range) return null;
  return new vscode.Location(vscode.Uri.parse(loc.uri), lspRangeToVs(loc.range));
}

function mapLspDefinitionResult(res) {
  if (!res) return null;
  if (Array.isArray(res)) {
    const locs = res.map(mapLspLocation).filter(Boolean);
    return locs.length > 0 ? locs : null;
  }
  return mapLspLocation(res);
}

class TlaneDefinitionProvider {
  constructor(getLspClient) {
    this.getLspClient = getLspClient;
  }

  async provideDefinition(doc, position) {
    const lsp = this.getLspClient ? this.getLspClient() : null;
    if (lsp && lsp.isReady()) {
      try {
        const res = await lsp.request("textDocument/definition", {
          textDocument: { uri: doc.uri.toString() },
          position: { line: position.line, character: position.character },
        });
        const mapped = mapLspDefinitionResult(res);
        if (mapped) return mapped;
      } catch {
        // fall back to local logic below
      }
    }

    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);

    for (const mod of parsed.modImports) {
      if (mod.range.contains(position) && mod.resolvedPath) {
        return new vscode.Location(vscode.Uri.file(mod.resolvedPath), new vscode.Position(0, 0));
      }
    }

    for (const ps of parsed.pySourceRanges) {
      if (ps.range.contains(position) && fs.existsSync(ps.resolvedPath)) {
        return new vscode.Location(vscode.Uri.file(ps.resolvedPath), new vscode.Position(0, 0));
      }
    }

    const ctx = getIdentifierContext(doc, position);
    if (!ctx) return null;

    const importedMods = loadImportedModules(parsed);
    const allModules = [parsed, ...importedMods];

    if (ctx.owner) {
      for (const mod of allModules) {
        const tbl = mod.lets.get(ctx.owner);
        if (tbl && tbl.columns) {
          const colDef = tbl.columns.find((c) => c.name === ctx.word);
          if (colDef) {
            return new vscode.Location(vscode.Uri.file(mod.filePath), colDef.nameRange);
          }
        }
      }
    }

    const pyImp = parsed.pyImports.get(ctx.word);
    if (pyImp && fs.existsSync(pyImp.resolvedPath)) {
      const info = inspectPythonSymbol(pyImp.resolvedPath, pyImp.pyName);
      const pos = info ? new vscode.Position(info.line, info.col) : new vscode.Position(0, 0);
      return new vscode.Location(vscode.Uri.file(pyImp.resolvedPath), pos);
    }

    for (const mod of allModules) {
      const binding = mod.lets.get(ctx.word);
      if (binding) {
        return new vscode.Location(vscode.Uri.file(mod.filePath), binding.nameRange);
      }
    }

    for (const mod of allModules) {
      const typeDef = mod.types && mod.types.get(ctx.word);
      if (typeDef) {
        return new vscode.Location(vscode.Uri.file(mod.filePath), typeDef.nameRange);
      }
    }

    for (const mod of allModules) {
      const fnDef = mod.fns.find((f) => f.name === ctx.word);
      if (fnDef) {
        return new vscode.Location(vscode.Uri.file(mod.filePath), fnDef.nameRange);
      }
    }

    // Fallback: search imported Python source files (e.g. `@dataclass class FetchedPage` return/column types)
    const seenPyFiles = new Set();
    for (const mod of allModules) {
      for (const ps of mod.pySourceRanges || []) {
        if (!ps.resolvedPath || seenPyFiles.has(ps.resolvedPath) || !fs.existsSync(ps.resolvedPath)) {
          continue;
        }
        seenPyFiles.add(ps.resolvedPath);
        const info = inspectPythonSymbol(ps.resolvedPath, ctx.word);
        if (info) {
          return new vscode.Location(
            vscode.Uri.file(ps.resolvedPath),
            new vscode.Position(info.line, info.col)
          );
        }
      }
    }

    return null;
  }
}

class TlaneDocumentSymbolProvider {
  provideDocumentSymbols(doc) {
    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);
    const symbols = [];

    for (const entry of parsed.letList) {
      const kind =
        entry.kind === "table"
          ? vscode.SymbolKind.Struct
          : entry.kind === "view"
            ? vscode.SymbolKind.Interface
            : entry.kind === "actor"
              ? vscode.SymbolKind.Class
              : vscode.SymbolKind.Variable;
      const sym = new vscode.DocumentSymbol(
        entry.name,
        `${entry.kind} (${entry.tier})`,
        kind,
        entry.fullRange,
        entry.nameRange
      );
      if (entry.columns && entry.columns.length > 0) {
        sym.children = entry.columns.map(
          (col) =>
            new vscode.DocumentSymbol(
              col.name,
              col.tier || col.typeStr || "",
              col.kind === "field" ? vscode.SymbolKind.Field : vscode.SymbolKind.Property,
              col.fullRange,
              col.nameRange
            )
        );
      }
      symbols.push(sym);
    }

    for (const t of (parsed.types && parsed.types.values()) || []) {
      const sym = new vscode.DocumentSymbol(
        t.name,
        t.kind === "union" ? "type (union)" : "type",
        t.kind === "union" ? vscode.SymbolKind.Enum : vscode.SymbolKind.Interface,
        t.fullRange,
        t.nameRange
      );
      if (t.columns && t.columns.length > 0) {
        sym.children = t.columns.map(
          (col) =>
            new vscode.DocumentSymbol(
              col.name,
              col.typeStr || "",
              vscode.SymbolKind.Field,
              col.fullRange,
              col.nameRange
            )
        );
      }
      symbols.push(sym);
    }

    for (const fnDef of parsed.fns) {
      symbols.push(
        new vscode.DocumentSymbol(fnDef.name, "fn", vscode.SymbolKind.Function, fnDef.fullRange, fnDef.nameRange)
      );
    }
    for (const w of parsed.workers) {
      symbols.push(
        new vscode.DocumentSymbol(w.name, "worker", vscode.SymbolKind.Namespace, w.fullRange, w.nameRange)
      );
    }
    for (const t of parsed.tunes) {
      symbols.push(
        new vscode.DocumentSymbol(t.name, "tune", vscode.SymbolKind.Property, t.fullRange, t.nameRange)
      );
    }
    for (const s of parsed.storages) {
      symbols.push(
        new vscode.DocumentSymbol(s.name, "storage", vscode.SymbolKind.Key, s.fullRange, s.nameRange)
      );
    }
    for (const r of parsed.runs) {
      symbols.push(
        new vscode.DocumentSymbol(r.name, "run", vscode.SymbolKind.Method, r.fullRange, r.nameRange)
      );
    }

    symbols.sort((a, b) => a.range.start.compareTo(b.range.start));
    return symbols;
  }
}

module.exports = {
  TlaneDefinitionProvider,
  TlaneDocumentSymbolProvider,
};
