"use strict";

const vscode = require("vscode");
const { SEMANTIC_LEGEND, TOK, MOD_DECL, MOD_READONLY } = require("../core/constants");
const { offsetToPosition } = require("../core/text_utils");
const { parseTlaneDocument } = require("../core/parser");

function collectSemanticTokens(text, filePath) {
  const parsed = parseTlaneDocument(text, filePath);
  const { lineStarts, masked } = parsed;
  const tokens = [];

  function pushOffset(start, length, typeIdx, modBits = 0) {
    if (length <= 0) return;
    const pos = offsetToPosition(lineStarts, start);
    tokens.push({ line: pos.line, char: pos.character, length, typeIdx, modBits });
  }

  function pushRange(range, typeIdx, modBits = 0) {
    if (range.start.line !== range.end.line) return;
    const length = range.end.character - range.start.character;
    if (length <= 0) return;
    tokens.push({
      line: range.start.line,
      char: range.start.character,
      length,
      typeIdx,
      modBits,
    });
  }

  const pyOpNames = new Set(parsed.pyImports.keys());
  const fnNames = new Set(parsed.fns.map((f) => f.name));
  const modAliases = new Set(parsed.modImports.map((m) => m.alias).filter(Boolean));
  const tableNames = new Set();
  const valueNames = new Set();
  for (const item of parsed.letList) {
    if (item.kind === "table" || item.kind === "view" || item.kind === "actor" || item.kind === "loop") {
      tableNames.add(item.name);
    } else {
      valueNames.add(item.name);
    }
  }

  // A. Imported Python op names inside `from python(...) import (...)`
  for (const t of parsed.pyImportTokens) {
    pushOffset(t.start, t.length, t.isClassLike ? TOK.class : TOK.function, MOD_DECL);
  }

  // B. Declarations: let tables/views/values, columns, schema & computed types, fns, workers, runs
  for (const item of parsed.letList) {
    const isTableLike = tableNames.has(item.name);
    pushRange(item.nameRange, isTableLike ? TOK.class : TOK.variable, isTableLike ? MOD_DECL : MOD_DECL | MOD_READONLY);
    if (item.columns) {
      for (const col of item.columns) {
        pushRange(col.nameRange, TOK.property, MOD_DECL);
        if (col.typeRawText) {
          const typeIdentRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
          let tm;
          while ((tm = typeIdentRe.exec(col.typeRawText)) !== null) {
            pushOffset(col.typeStartOffset + tm.index, tm[1].length, TOK.type, 0);
          }
        }
      }
    }
  }

  for (const f of parsed.fns) pushRange(f.nameRange, TOK.function, MOD_DECL);
  for (const w of parsed.workers) pushRange(w.nameRange, TOK.namespace, MOD_DECL);
  for (const r of parsed.runs) pushRange(r.nameRange, TOK.function, MOD_DECL);
  if (parsed.namespaceDecl && parsed.namespaceDecl.nameRange) {
    pushRange(parsed.namespaceDecl.nameRange, TOK.namespace, MOD_DECL);
  }

  // C. Storage sigils (`$~=`, `$=`, `~=`)
  const sigilRe = /(\$~=|\$=|~=)/g;
  let m;
  while ((m = sigilRe.exec(masked)) !== null) {
    pushOffset(m.index, m[0].length, TOK.keyword, 0);
  }

  // D. Named kwargs inside `(...)` or `[...]`: `key =`, `by =`, `max_items =`
  const kwargOffsets = new Set();
  const kwargRe = /[(,\[]\s*([a-z_][a-zA-Z0-9_]*)\s*=(?!=)/g;
  while ((m = kwargRe.exec(masked)) !== null) {
    const nameOffset = m.index + m[0].indexOf(m[1]);
    kwargOffsets.add(nameOffset);
    pushOffset(nameOffset, m[1].length, TOK.parameter, 0);
  }

  // E. Member access `owner.prop` (table -> class, mod -> namespace, value -> readonly var, prop -> property)
  const memberRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = memberRe.exec(masked)) !== null) {
    const owner = m[1];
    const prop = m[2];
    const ownerStart = m.index;
    const propStart = m.index + owner.length + 1;
    if (modAliases.has(owner)) {
      pushOffset(ownerStart, owner.length, TOK.namespace, 0);
      pushOffset(propStart, prop.length, TOK.class, 0);
    } else if (tableNames.has(owner)) {
      pushOffset(ownerStart, owner.length, TOK.class, 0);
      pushOffset(propStart, prop.length, TOK.property, 0);
    } else if (valueNames.has(owner)) {
      pushOffset(ownerStart, owner.length, TOK.variable, MOD_READONLY);
      pushOffset(propStart, prop.length, TOK.property, 0);
    } else {
      pushOffset(propStart, prop.length, TOK.property, 0);
    }
  }

  // F. Identifier usages across code (ops, fns, tables, values, module aliases)
  const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = identRe.exec(masked)) !== null) {
    const name = m[1];
    const start = m.index;
    const prevCh = start > 0 ? masked[start - 1] : "";
    if (prevCh === "." || kwargOffsets.has(start)) continue;

    if (pyOpNames.has(name)) {
      pushOffset(start, name.length, /^[A-Z]/.test(name) ? TOK.class : TOK.function, 0);
    } else if (fnNames.has(name)) {
      pushOffset(start, name.length, TOK.function, 0);
    } else if (tableNames.has(name)) {
      pushOffset(start, name.length, TOK.class, 0);
    } else if (valueNames.has(name)) {
      pushOffset(start, name.length, TOK.variable, MOD_READONLY);
    } else if (modAliases.has(name)) {
      pushOffset(start, name.length, TOK.namespace, 0);
    }
  }

  // G. Interpolated refs inside `` sql`... ${table} / ${mod.table} / ${table@"tag"} ...` ``
  const sqlInterpRe = /\$\{\s*([A-Za-z_][A-Za-z0-9_]*)(?:\.([A-Za-z_][A-Za-z0-9_]*))?/g;
  while ((m = sqlInterpRe.exec(text)) !== null) {
    const first = m[1];
    const second = m[2];
    const firstStart = m.index + m[0].indexOf(first);
    if (second) {
      pushOffset(firstStart, first.length, modAliases.has(first) ? TOK.namespace : TOK.class, 0);
      pushOffset(firstStart + first.length + 1, second.length, TOK.class, 0);
    } else if (tableNames.has(first)) {
      pushOffset(firstStart, first.length, TOK.class, 0);
    } else if (valueNames.has(first)) {
      pushOffset(firstStart, first.length, TOK.variable, MOD_READONLY);
    }
  }

  // Sort by (line, char) and drop overlapping duplicates (declarations win)
  tokens.sort((a, b) => a.line - b.line || a.char - b.char || b.modBits - a.modBits);
  const deduped = [];
  let lastLine = -1;
  let lastEnd = -1;
  for (const tok of tokens) {
    if (tok.line === lastLine && tok.char < lastEnd) {
      continue;
    }
    deduped.push(tok);
    lastLine = tok.line;
    lastEnd = tok.char + tok.length;
  }

  return deduped;
}

class TlaneSemanticTokensProvider {
  constructor(getLspClient) {
    this.getLspClient = getLspClient;
  }

  async provideDocumentSemanticTokens(doc) {
    const lspClient = this.getLspClient ? this.getLspClient() : null;
    if (lspClient && lspClient.isReady()) {
      const res = await lspClient.request("semanticTokens/full", {
        textDocument: { uri: doc.uri.toString() },
      });
      if (res && Array.isArray(res.data) && res.data.length > 0) {
        return new vscode.SemanticTokens(new Uint32Array(res.data), res.resultId);
      }
    }
    const builder = new vscode.SemanticTokensBuilder(SEMANTIC_LEGEND);
    const tokens = collectSemanticTokens(doc.getText(), doc.uri.fsPath);
    for (const t of tokens) {
      builder.push(t.line, t.char, t.length, t.typeIdx, t.modBits);
    }
    return builder.build();
  }
}

module.exports = {
  collectSemanticTokens,
  TlaneSemanticTokensProvider,
};
