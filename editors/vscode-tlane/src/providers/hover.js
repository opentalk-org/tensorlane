"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const path = require("path");
const { makeDocHover, getSpecialSyntaxHover } = require("../core/constants");
const { SYNTAX_HOVER_DOCS } = require("../core/syntax_docs");
const {
  resolveFgBinary,
  resolveLocationArgs,
  resolveGlobalTableName,
  quoteSqlIdent,
  parseJsonRowsOutput,
} = require("../core/fg_cli");
const { getIdentifierContext } = require("../core/text_utils");
const { parseTlaneDocument, loadImportedModules } = require("../core/parser");
const { inspectPythonSymbol } = require("../core/python_inspector");
const { getStatusForFile, inferStoreKind, formatStatusBytes } = require("../core/status_cache");

/**
 * Short-lived cache for inline hover 5-row previews (10s TTL).
 * @type {Map<string, { ts: number, data: { columns: string[], rows: any[] } | null }>}
 */
const hoverPreviewCache = new Map();
const HOVER_PREVIEW_TTL_MS = 10000;

function clearHoverPreviewCache() {
  hoverPreviewCache.clear();
}

function fetchHoverTablePreview(docUri, filePath, parsedProject, tableName) {
  const key = `${filePath}::${tableName}`;
  const now = Date.now();
  const cached = hoverPreviewCache.get(key);
  if (cached && now - cached.ts < HOVER_PREVIEW_TTL_MS) {
    return Promise.resolve(cached.data);
  }

  const fgBin = resolveFgBinary(docUri);
  const loc = resolveLocationArgs(docUri, parsedProject, true);
  const args = ["sql", `SELECT * FROM ${quoteSqlIdent(tableName)} LIMIT 5`, ...loc.args];
  const cwd = path.dirname(filePath);

  return new Promise((resolve) => {
    cp.execFile(
      fgBin,
      args,
      {
        cwd,
        timeout: 2500,
        maxBuffer: 2 * 1024 * 1024,
        env: { ...process.env, FG_SQL_FORMAT: "json" },
      },
      (err, stdout) => {
        if (err || !stdout || !stdout.trim()) {
          hoverPreviewCache.set(key, { ts: Date.now(), data: null });
          resolve(null);
          return;
        }
        try {
          const data = parseJsonRowsOutput(stdout);
          const result = data.rows.length > 0 ? data : null;
          hoverPreviewCache.set(key, { ts: Date.now(), data: result });
          resolve(result);
        } catch {
          hoverPreviewCache.set(key, { ts: Date.now(), data: null });
          resolve(null);
        }
      }
    );
  });
}

function formatHoverMarkdownTable(data) {
  if (!data || !data.columns.length || !data.rows.length) return "";
  const maxCols = 6;
  const cols = data.columns.slice(0, maxCols);
  const extraCols = data.columns.length > maxCols;

  function escCell(val) {
    if (val === null || val === undefined) return "*null*";
    let s = typeof val === "object" ? JSON.stringify(val) : String(val);
    if (s.length > 22) s = s.slice(0, 21) + "…";
    return s.replace(/\|/g, "\\|").replace(/\r?\n/g, " ");
  }

  const header = `| ${cols.join(" | ")}${extraCols ? " | …" : ""} |`;
  const sep = `| ${cols.map(() => "---").join(" | ")}${extraCols ? " | ---" : ""} |`;
  const body = data.rows
    .slice(0, 5)
    .map((r) => `| ${cols.map((c) => escCell(r[c])).join(" | ")}${extraCols ? " | …" : ""} |`)
    .join("\n");

  return `${header}\n${sep}\n${body}`;
}

function formatStoreStatusCard(status, bindingName, globalName, filePath) {
  if (!status || !status.ok || !status.report) return "";
  const entry = (globalName && status.byName.get(globalName)) || status.byName.get(bindingName);
  if (!entry) return "";
  const displayName = entry.name || globalName || bindingName;

  const storeKind = String(
    status.report.store_kind || inferStoreKind(status.report.store)
  ).toUpperCase();
  const storeUri = status.report.store ? ` \`${status.report.store}\`` : "";
  const header = `**\`[${storeKind}]\`**${storeUri} · **\`${displayName}\`**`;

  const metaParts = [];
  if (entry.rows !== null && entry.rows !== undefined) {
    metaParts.push(`${entry.rows} row${entry.rows === 1 ? "" : "s"}`);
  }
  if (entry.bytes !== null && entry.bytes !== undefined) {
    const b = formatStatusBytes(entry.bytes);
    if (b) metaParts.push(b);
  }
  if (entry.job) metaParts.push(String(entry.job));
  const metaSuffix = metaParts.length > 0 ? ` (${metaParts.join(" · ")})` : "";

  const explainArg = encodeURIComponent(JSON.stringify([{ filePath, target: bindingName }]));
  let stateLine;
  if (entry.bucket === "InSync") {
    stateLine = `**✓ IN SYNC**${metaSuffix}`;
  } else if (entry.bucket === "Stale") {
    const reasonText = entry.reason ? `\n\n> ${entry.reason}` : "";
    stateLine = `**⚠ STALE**${metaSuffix} · [Explain](command:tlane.explainTarget?${explainArg})${reasonText}`;
  } else if (entry.bucket === "NotRun") {
    stateLine = `**✦ NOT RUN** — *in code only, not in store yet* · [Explain](command:tlane.explainTarget?${explainArg})`;
  } else {
    stateLine = `**${entry.bucket || "UNKNOWN"}**${metaSuffix}`;
  }

  return `${header}\n\n${stateLine}\n\n---\n\n`;
}

class TlaneHoverProvider {
  async provideHover(doc, position) {
    // Check character-level special syntax (`*=`, `$=`, `~=`, `=`, `@"tag"`) first
    const specialHover = getSpecialSyntaxHover(doc, position);
    if (specialHover) return specialHover;

    const ctx = getIdentifierContext(doc, position);
    if (!ctx) return null;

    // Special syntax: `.return` on stream splits / generator return Value
    if (ctx.owner && ctx.word === "return") {
      return makeDocHover(
        {
          title: "Stream Split `.return`",
          desc: "Accesses the final `return` value emitted by a generator op as a `Value` binding.",
          example: "let summary $= raw_stream.return",
        },
        ctx.range
      );
    }

    // Special syntax: `from[key = ...]`
    if (ctx.word === "key") {
      const lineText = doc.lineAt(position.line).text;
      if (/\bfrom\s*\[[^\]]*\bkey\b/.test(lineText)) {
        return makeDocHover(
          {
            title: "`from[key = ...]`",
            desc: "Sets the row identity key expression for a `from` writer clause (e.g., `key = none` for auto-IDs or a deterministic column key).",
            example: "from[key = docs.id] parse_doc(docs.text)",
          },
          ctx.range
        );
      }
    }

    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);
    const importedMods = loadImportedModules(parsed);
    const allModules = [parsed, ...importedMods];

    if (ctx.owner) {
      for (const mod of allModules) {
        const tbl = mod.lets.get(ctx.owner);
        if (tbl && tbl.columns) {
          const colDef = tbl.columns.find((c) => c.name === ctx.word);
          if (colDef) {
            const md = new vscode.MarkdownString();
            md.appendMarkdown(`**Column** \`${ctx.owner}.${colDef.name}\` — \`${colDef.tierLabel}\`\n\n`);
            md.appendCodeblock(colDef.sourceLine, "tlane");
            return new vscode.Hover(md, ctx.range);
          }
        }
      }
    }

    const pyImp = parsed.pyImports.get(ctx.word);
    if (pyImp) {
      const info = inspectPythonSymbol(pyImp.resolvedPath, pyImp.pyName);
      const md = new vscode.MarkdownString();
      const aliasNote = pyImp.localName !== pyImp.pyName ? ` *(alias of \`${pyImp.pyName}\`)*` : "";
      if (info) {
        md.appendMarkdown(`**Python op** \`${pyImp.localName}\`${aliasNote} — **${info.shape}**\n\n`);
        md.appendCodeblock(info.signature, "python");
        if (info.docstring) {
          md.appendMarkdown(`\n${info.docstring}\n`);
        }
        md.appendMarkdown(`\n*Source:* \`${pyImp.sourceRaw}:${info.line + 1}\``);
      } else {
        md.appendMarkdown(`**Python import** \`${pyImp.localName}\`${aliasNote}\n\n*Source:* \`${pyImp.sourceRaw}\``);
      }
      return new vscode.Hover(md, ctx.range);
    }

    for (const mod of allModules) {
      const binding = mod.lets.get(ctx.word);
      if (binding) {
        const md = new vscode.MarkdownString();
        md.isTrusted = true;
        const globalName =
          binding.kind === "table" || binding.kind === "view"
            ? resolveGlobalTableName(doc.uri, mod, binding.name)
            : binding.name;
        const status = await getStatusForFile(doc.uri.fsPath, { timeout: 3000 });
        const statusCard = formatStoreStatusCard(status, binding.name, globalName, mod.filePath);
        if (statusCard) {
          md.appendMarkdown(statusCard);
        }
        const gLabel = globalName !== binding.name ? ` (\`${globalName}\`)` : "";
        md.appendMarkdown(`**${binding.kind}** \`${binding.name}\`${gLabel} — \`${binding.tierLabel}\`\n\n`);
        md.appendCodeblock(binding.sourceLine, "tlane");

        if (binding.kind === "table" || binding.kind === "view") {
          const preview = await fetchHoverTablePreview(
            doc.uri,
            mod.filePath,
            mod.project || parsed.project,
            globalName
          );
          if (preview) {
            md.appendMarkdown(`\n${formatHoverMarkdownTable(preview)}\n`);
          } else if (binding.columns && binding.columns.length > 0) {
            const allCols = binding.columns
              .map((c) => (c.typeRawText ? `\`${c.name}: ${c.typeRawText}\`` : `\`${c.name}\``))
              .join(", ");
            md.appendMarkdown(`\n**Columns (${binding.columns.length}):** ${allCols}\n`);
          }

          const cmdArg = encodeURIComponent(
            JSON.stringify([
              {
                filePath: mod.filePath,
                target: globalName,
                columns: (binding.columns || []).map((c) => c.name),
              },
            ])
          );
          md.appendMarkdown(`\n[Open Table Explorer](command:tlane.previewTable?${cmdArg})`);
        }
        return new vscode.Hover(md, ctx.range);
      }
    }

    // Check `.tlane` type declarations across this file and imported modules
    for (const mod of allModules) {
      const typeDef = mod.types && mod.types.get(ctx.word);
      if (typeDef) {
        const md = new vscode.MarkdownString();
        md.appendMarkdown(`**Type** \`${typeDef.name}\` (${typeDef.kind})\n\n`);
        md.appendCodeblock(typeDef.sourceLine, "tlane");
        if (typeDef.columns && typeDef.columns.length > 0) {
          const fields = typeDef.columns.map((c) => `\`${c.name}: ${c.typeStr || "any"}\``).join(", ");
          md.appendMarkdown(`\n**Fields:** ${fields}\n`);
        }
        return new vscode.Hover(md, ctx.range);
      }
    }

    // Check Python classes/dataclasses in imported Python source files (e.g. `FetchedPage`)
    const seenPyFiles = new Set();
    for (const mod of allModules) {
      for (const ps of mod.pySourceRanges || []) {
        if (!ps.resolvedPath || seenPyFiles.has(ps.resolvedPath)) continue;
        seenPyFiles.add(ps.resolvedPath);
        const info = inspectPythonSymbol(ps.resolvedPath, ctx.word);
        if (info) {
          const md = new vscode.MarkdownString();
          md.isTrusted = true;
          md.appendMarkdown(`**Python ${info.shape}** \`${ctx.word}\`\n\n`);
          md.appendCodeblock(info.signature, "python");
          if (info.docstring) md.appendMarkdown(`\n${info.docstring}\n`);
          const uri = vscode.Uri.file(ps.resolvedPath).toString();
          md.appendMarkdown(`\n*Source:* [\`${ps.rawPath}:${info.line + 1}\`](${uri}#L${info.line + 1})`);
          return new vscode.Hover(md, ctx.range);
        }
      }
    }

    // Fallback: `.tlane` keywords, built-ins, and types
    if (!ctx.owner && Object.prototype.hasOwnProperty.call(SYNTAX_HOVER_DOCS, ctx.word)) {
      return makeDocHover(SYNTAX_HOVER_DOCS[ctx.word], ctx.range);
    }

    return null;
  }
}

module.exports = {
  hoverPreviewCache,
  clearHoverPreviewCache,
  fetchHoverTablePreview,
  formatHoverMarkdownTable,
  TlaneHoverProvider,
};
