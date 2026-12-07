"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const fs = require("fs");
const path = require("path");
const { makeDocHover, getSpecialSyntaxHover } = require("../core/constants");
const { SYNTAX_HOVER_DOCS } = require("../core/syntax_docs");
const {
  resolveFgBinary,
  resolveLocationArgs,
  resolveGlobalTableName,
  quoteSqlIdent,
  parseJsonRowsOutput,
  readTextCached,
} = require("../core/fg_cli");
const { getIdentifierContext } = require("../core/text_utils");
const { parseTlaneDocument, loadImportedModules } = require("../core/parser");
const { inspectPythonSymbol } = require("../core/python_inspector");
const {
  getStatusForFile,
  getStatusCachedForFile,
  inferStoreKind,
  formatStatusBytes,
} = require("../core/status_cache");

/**
 * Short-lived cache for inline hover 5-row previews (10s TTL).
 * @type {Map<string, { ts: number, data: { columns: string[], rows: any[] } | null }>}
 */
const hoverPreviewCache = new Map();
const HOVER_PREVIEW_TTL_MS = 10000;
/** @type {(() => any) | null} */
let hoverLspGetter = null;

function setHoverLspClient(getter) {
  hoverLspGetter = typeof getter === "function" ? getter : null;
}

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
  const query = `SELECT * FROM ${quoteSqlIdent(tableName)} LIMIT 5`;
  const lsp = hoverLspGetter ? hoverLspGetter() : null;
  if (lsp && lsp.isReady() && !loc.args.includes("--cluster")) {
    return lsp
      .request("fg/sql", {
        filePath,
        query,
        store: loc.store || undefined,
        project: loc.project || undefined,
      })
      .then((res) => {
        const rows = res && Array.isArray(res.rows) ? res.rows : [];
        const columns = rows.length > 0 ? Object.keys(rows[0]) : [];
        const result = rows.length > 0 ? { columns, rows } : null;
        hoverPreviewCache.set(key, { ts: Date.now(), data: result });
        return result;
      })
      .catch(() => {
        hoverPreviewCache.set(key, { ts: Date.now(), data: null });
        return null;
      });
  }
  const args = ["sql", query, ...loc.args];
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

const recordFieldCache = new Map();

function lookupStructFieldType(typeName, fieldName, allModules) {
  if (!typeName || !fieldName) return null;
  const cleanType = typeName.replace(/\?$/, "").replace(/\s*\|\s*None\b/, "").trim();
  // 1. Check .tlane `type Name { ... }`
  for (const mod of allModules) {
    const td = mod.types && mod.types.get(cleanType);
    if (td && td.columns) {
      const f = td.columns.find((c) => c.name === fieldName);
      if (f && f.typeStr) return f.typeStr;
    }
  }
  // 2. Check Python dataclass / TypedDict fields across imported .py files (and their sibling types.py)
  const seen = new Set();
  for (const mod of allModules) {
    for (const ps of mod.pySourceRanges || []) {
      if (!ps.resolvedPath) continue;
      const candidates = [ps.resolvedPath, path.join(path.dirname(ps.resolvedPath), "types.py")];
      for (const pyPath of candidates) {
        if (seen.has(pyPath)) continue;
        seen.add(pyPath);
        const cacheKey = `${pyPath}::${cleanType}`;
        let fieldMap = recordFieldCache.get(cacheKey);
        if (fieldMap === undefined) {
          fieldMap = null;
          const info = inspectPythonSymbol(pyPath, cleanType);
          if (info && info.line !== undefined) {
            const src = readTextCached(pyPath) || "";
            const lines = src.split(/\r?\n/).slice(info.line + 1, info.line + 150);
            fieldMap = new Map();
            for (const l of lines) {
              if (/^\S/.test(l) && l.trim() !== "") break;
              const fm = /^\s+([A-Za-z_][A-Za-z0-9_]*)\s*:\s*([^=#\n]+)/.exec(l);
              if (fm) fieldMap.set(fm[1], fm[2].trim());
            }
          }
          recordFieldCache.set(cacheKey, fieldMap);
        }
        if (fieldMap && fieldMap.has(fieldName)) return fieldMap.get(fieldName);
      }
    }
  }
  return null;
}

function buildUpstreamColTypes(allModules) {
  const tableCols = new Map();
  const blockTexts = new Map();

  for (const mod of allModules) {
    const fullText = mod.filePath ? readTextCached(mod.filePath) : "";
    const lines = fullText ? fullText.split(/\r?\n/) : [];
    for (const b of mod.letList || []) {
      const m = tableCols.get(b.name) || new Map();
      m.set("_id", "str");
      for (const c of b.columns || []) {
        const ty = c.typeRawText || inferOpReturnType(c.sourceLine, allModules).type;
        if (ty) m.set(c.name, ty);
      }
      if (b.sourceLine) {
        const inlineRe = /\b([A-Za-z_][A-Za-z0-9_]*)\s*=\s*("[^"]*"|'[^']*'|-?\d+\.\d+|-?\d+|true|false)/g;
        let im;
        while ((im = inlineRe.exec(b.sourceLine)) !== null) {
          if (!m.has(im[1])) {
            const v = im[2];
            const t = v.startsWith('"') || v.startsWith("'") ? "str" : v === "true" || v === "false" ? "bool" : v.includes(".") ? "float" : "int";
            m.set(im[1], t);
          }
        }
      }
      tableCols.set(b.name, m);
      if (lines.length && b.fullRange) {
        blockTexts.set(b.name, lines.slice(b.fullRange.start.line, b.fullRange.end.line + 1).join("\n"));
      }
    }
  }

  // Multi-pass propagation across `from <src>`, `from [...a, ...b]`, and `sql\`SELECT ...\``
  for (let pass = 0; pass < 4; pass++) {
    let changed = false;
    for (const [name, bt] of blockTexts.entries()) {
      const m = tableCols.get(name);
      // 1. Inherit columns from `from ident` / `from [...a, ...b]`
      const fromLine = /^\s*from\s+([^\n]+)/m.exec(bt);
      if (fromLine && !/^\s*sql\b/i.test(fromLine[1])) {
        const refs = fromLine[1].match(/[A-Za-z_][A-Za-z0-9_.]*/g) || [];
        for (const r of refs) {
          const srcName = r.split(".").pop();
          const srcCols = tableCols.get(srcName);
          if (srcCols) {
            for (const [k, v] of srcCols.entries()) {
              if (!m.has(k) || (m.get(k) === "any" && v !== "any")) {
                m.set(k, v);
                changed = true;
              }
            }
          }
        }
      }
      // 2. Propagate SQL SELECT columns using current tableCols
      for (const sc of extractSqlSelectColsWithMap(bt, tableCols, allModules)) {
        if (!m.has(sc.name) || (m.get(sc.name) === "any" && sc.type !== "any")) {
          m.set(sc.name, sc.type);
          changed = true;
        }
      }
    }
    if (!changed) break;
  }
  return tableCols;
}

function inferSqlExprType(expr, aliasMap, tableCols, allModules) {
  const e = expr.replace(/\bAS\s+"?[A-Za-z_][A-Za-z0-9_]*"?\s*$/i, "").trim();
  // Nested struct field access: alias.col.field (e.g. clip.voice.embedding)
  const nested = /^([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)$/.exec(e);
  if (nested) {
    const tbl = aliasMap.get(nested[1]) || nested[1];
    const cols = tableCols.get(tbl);
    const parentTy = cols && cols.get(nested[2]);
    if (parentTy) {
      const fieldTy = lookupStructFieldType(parentTy, nested[3], allModules);
      if (fieldTy) return fieldTy;
    }
  }
  // Direct alias.col or bare col lookup
  const ref = /^([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)$/.exec(e);
  if (ref) {
    const tbl = aliasMap.get(ref[1]) || ref[1];
    const cols = tableCols.get(tbl);
    if (cols && cols.has(ref[2])) return cols.get(ref[2]);
  }
  if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(e)) {
    for (const tbl of aliasMap.values()) {
      const cols = tableCols.get(tbl);
      if (cols && cols.has(e)) return cols.get(e);
    }
  }
  // CASE WHEN ... THEN <expr> [ELSE ...] END
  const caseM = /^CASE\b[\s\S]*?\bTHEN\s+([\s\S]+?)(?:\s+ELSE\b|\s+END\b)/i.exec(e);
  if (caseM) {
    const t = inferSqlExprType(caseM[1].trim(), aliasMap, tableCols, allModules);
    if (t !== "any") return t;
  }
  // array_agg(x ...) / make_array(x)
  const arrM = /^(?:array_agg|make_array)\s*\(\s*([^,\s)]+)/i.exec(e);
  if (arrM) {
    const inner = inferSqlExprType(arrM[1], aliasMap, tableCols, allModules);
    return inner !== "any" ? `list[${inner}]` : "list[any]";
  }
  // Common SQL expressions
  if (/^(?:concat|concat_ws)\s*\(/i.test(e) || /^'[^']*'$/.test(e)) return "str";
  if (/^count\s*\(/i.test(e)) return "int";
  if (/^(?:avg|sum)\s*\(/i.test(e)) return "float";
  if (/^CAST\s*\([\s\S]+\bAS\s+DOUBLE\s*\)$/i.test(e)) return "float";
  if (/^CAST\s*\([\s\S]+\bAS\s+(?:STRING|VARCHAR|TEXT)\s*\)$/i.test(e)) return "str";
  if (/^CAST\s*\([\s\S]+\bAS\s+(?:BIGINT|INT|INTEGER)\s*\)$/i.test(e)) return "int";
  if (/^coalesce\s*\(\s*([^,]+),/i.test(e)) {
    const cm = /^coalesce\s*\(\s*([^,]+),/i.exec(e);
    const t = inferSqlExprType(cm[1].trim(), aliasMap, tableCols, allModules);
    if (t !== "any") return t.replace(/\?$/, "");
  }
  if (/^:[A-Za-z_][A-Za-z0-9_]*\s*[+-]\s*/.test(e)) return "int";
  if (/^[A-Za-z_][A-Za-z0-9_]*\[\d+\]$/.test(e)) {
    const base = e.slice(0, e.indexOf("["));
    const bt = inferSqlExprType(base, aliasMap, tableCols, allModules);
    const lm = /^list\[(.+)\]$/.exec(bt);
    if (lm) return lm[1];
  }
  return "any";
}

function extractSqlSelectColsWithMap(blockText, tableCols, allModules) {
  const m = /\bsql(?:\([^)]*\))?`([\s\S]*?)`/i.exec(blockText || "");
  if (!m) return [];
  const sql = m[1];
  const selMatch = /\bSELECT\s+([\s\S]*?)\bFROM\b/i.exec(sql);
  if (!selMatch) return [];
  const aliasMap = new Map();
  const fromRe = /\b(?:FROM|JOIN)\s+\$\{([A-Za-z_][A-Za-z0-9_.]*)\}(?:\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*))?/gi;
  let fm;
  while ((fm = fromRe.exec(sql)) !== null) {
    const tbl = fm[1].split(".").pop();
    const alias = fm[2] && !/^(?:ON|WHERE|JOIN|LEFT|RIGHT|INNER|CROSS|GROUP|ORDER|HAVING|LIMIT)$/i.test(fm[2]) ? fm[2] : tbl;
    aliasMap.set(alias, tbl);
  }
  const raw = selMatch[1];
  const parts = [];
  let depth = 0;
  let cur = "";
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i];
    if (ch === "(" || ch === "[" || ch === "{") depth++;
    else if (ch === ")" || ch === "]" || ch === "}") depth = Math.max(0, depth - 1);
    if (ch === "," && depth === 0) {
      parts.push(cur.trim());
      cur = "";
    } else {
      cur += ch;
    }
  }
  if (cur.trim()) parts.push(cur.trim());
  const cols = [];
  for (const p of parts) {
    if (!p || p === "*" || /^\$\{[^}]+\}$/.test(p)) continue;
    const asMatch = /\bAS\s+"?([A-Za-z_][A-Za-z0-9_]*)"?\s*$/i.exec(p);
    const name = asMatch ? asMatch[1] : ((/(?:^|\.)"?([A-Za-z_][A-Za-z0-9_]*)"?\s*$/.exec(p) || [])[1] || null);
    if (!name) continue;
    const inferred = name === "_id" ? "str" : inferSqlExprType(p, aliasMap, tableCols, allModules);
    cols.push({ name, type: inferred, computed: null });
  }
  return cols;
}

function extractSqlSelectCols(blockText, allModules) {
  return extractSqlSelectColsWithMap(blockText, buildUpstreamColTypes(allModules), allModules);
}

function inferOpReturnType(colSourceLine, allModules) {
  const m = /(\$~=|\$=|~=|==|=)\s*([A-Za-z_][A-Za-z0-9_.]*)\s*\(/.exec(colSourceLine || "");
  if (!m) return { type: null, computed: null };
  const tier = m[1];
  const callee = m[2].split(".").pop();
  const computed = `${tier} ${callee}(...)`;
  for (const mod of allModules) {
    let pyImp = mod.pyImports && mod.pyImports.get(callee);
    let symName = callee;
    if (!pyImp && mod.lets && mod.lets.has(callee)) {
      const decl = mod.lets.get(callee);
      const dm = /=\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(/.exec(decl.sourceLine || "");
      if (dm && mod.pyImports && mod.pyImports.has(dm[1])) {
        pyImp = mod.pyImports.get(dm[1]);
        symName = dm[1];
      }
    }
    if (pyImp && pyImp.resolvedPath) {
      symName = pyImp.origName || pyImp.originalName || pyImp.pyName || symName;
      const info = inspectPythonSymbol(pyImp.resolvedPath, symName);
      let ret = null;
      if (info && info.signature) {
        const rm = /->\s*([^\n:]+)/.exec(info.signature);
        if (rm) ret = rm[1].trim();
      }
      if (!ret && info && info.line !== undefined) {
        const src = readTextCached(pyImp.resolvedPath) || "";
        const classLines = src.split(/\r?\n/).slice(info.line + 1, info.line + 80);
        const body = [];
        for (const l of classLines) {
          if (/^\S/.test(l) && l.trim() !== "") break;
          body.push(l);
        }
        const callM = /\bdef\s+__call__\s*\([\s\S]*?\)\s*->\s*([^\n:]+)/.exec(body.join("\n"));
        if (callM) ret = callM[1].trim();
      }
      if (ret) {
        ret = ret.replace(/^["']|["']$/g, "");
        const lm = /^list\[(.+)\]$/.exec(ret);
        if (lm) ret = lm[1].trim();
        return { type: ret, computed };
      }
    }
  }
  return { type: null, computed };
}

function buildPydanticModelBlock(binding, mod, allModules) {
  const fields = [];
  const seen = new Set();
  const ownColNames = new Set((binding.columns || []).map((c) => c.name));
  const tableCols = buildUpstreamColTypes(allModules);
  const fullText = mod.filePath ? readTextCached(mod.filePath) : "";
  if (fullText && binding.fullRange) {
    const lines = fullText.split(/\r?\n/);
    const blockText = lines.slice(binding.fullRange.start.line, binding.fullRange.end.line + 1).join("\n");
    for (const sc of extractSqlSelectColsWithMap(blockText, tableCols, allModules)) {
      if (!seen.has(sc.name)) {
        seen.add(sc.name);
        fields.push(sc);
      }
    }
  }
  // Include inherited columns from `from <src>` / `from [...a, ...b]`
  const inherited = tableCols.get(binding.name);
  if (inherited) {
    for (const [name, ty] of inherited.entries()) {
      if (!seen.has(name) && !ownColNames.has(name)) {
        seen.add(name);
        fields.push({ name, type: ty, computed: null });
      }
    }
  }
  for (const c of binding.columns || []) {
    if (seen.has(c.name)) continue;
    seen.add(c.name);
    const inferred = inferOpReturnType(c.sourceLine, allModules);
    const ty = c.typeRawText || inferred.type || "any";
    fields.push({ name: c.name, type: ty, computed: inferred.computed });
  }
  if (fields.length === 0) return null;
  const maxDecl = Math.min(36, Math.max(...fields.map((f) => `${f.name}: ${f.type}`.length)));
  const body = fields
    .map((f) => {
      const decl = `${f.name}: ${f.type}`;
      if (!f.computed) return `  ${decl};`;
      const pad = " ".repeat(Math.max(2, maxDecl - decl.length + 2));
      return `  ${decl};${pad}// ${f.computed}`;
    })
    .join("\n");
  return `interface ${binding.name} {\n${body}\n}`;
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

function buildLspHover(doc, ctx, val) {
  const md = new vscode.MarkdownString();
  md.isTrusted = true;
  const tableMatch = /^\*\*(table|view)\*\*\s+`([^`]+)`/.exec(val.trim());
  if (tableMatch) {
    const tableName = tableMatch[2];
    const filePath = doc.uri.fsPath;
    const globalName = resolveGlobalTableName(doc.uri, null, tableName);
    const status = getStatusCachedForFile(filePath);
    if (!status) {
      getStatusForFile(filePath, { timeout: 3000 }).catch(() => {});
    }
    const statusCard = formatStoreStatusCard(status, tableName, globalName, filePath);
    if (statusCard) {
      md.appendMarkdown(statusCard);
    }
    md.appendMarkdown(val + "\n");

    const prevKey = `${filePath}::${globalName}`;
    const prevEntry = hoverPreviewCache.get(prevKey);
    const preview =
      prevEntry && Date.now() - prevEntry.ts < HOVER_PREVIEW_TTL_MS ? prevEntry.data : null;
    if (!prevEntry || Date.now() - prevEntry.ts >= HOVER_PREVIEW_TTL_MS) {
      fetchHoverTablePreview(doc.uri, filePath, null, globalName).catch(() => {});
    }
    if (preview) {
      md.appendMarkdown(`\n${formatHoverMarkdownTable(preview)}\n`);
    }

    const cmdArg = encodeURIComponent(
      JSON.stringify([
        {
          filePath,
          target: globalName,
          columns: [],
        },
      ])
    );
    md.appendMarkdown(`\n[Open Table Explorer](command:tlane.previewTable?${cmdArg})`);
    return new vscode.Hover(md, ctx.range);
  }

  md.appendMarkdown(val);
  return new vscode.Hover(md, ctx.range);
}

class TlaneHoverProvider {
  async provideHover(doc, position) {
    // Check character-level special syntax (`$~=`, `$=`, `~=`, `=`, `@"tag"`) first
    const specialHover = getSpecialSyntaxHover(doc, position);
    if (specialHover) return specialHover;

    const ctx = getIdentifierContext(doc, position);
    if (!ctx) return null;

    // Prefer `fg lsp` `textDocument/hover` first for all symbol kinds before any regex parsing.
    const lsp = hoverLspGetter ? hoverLspGetter() : null;
    if (lsp && lsp.isReady()) {
      try {
        const res = await lsp.request("textDocument/hover", {
          textDocument: { uri: doc.uri.toString() },
          position: { line: position.line, character: position.character },
        });
        const val =
          res && res.contents && (typeof res.contents === "string" ? res.contents : res.contents.value);
        if (typeof val === "string" && val.trim()) {
          return buildLspHover(doc, ctx, val);
        }
      } catch {
        // fall back to local hover below
      }
    }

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
        // Never block hover on CLI subprocesses — use cached status/preview instantaneously
        // and warm caches in the background for subsequent hovers.
        const status = getStatusCachedForFile(doc.uri.fsPath);
        if (!status) {
          getStatusForFile(doc.uri.fsPath, { timeout: 3000 }).catch(() => {});
        }
        const statusCard = formatStoreStatusCard(status, binding.name, globalName, mod.filePath);
        if (statusCard) {
          md.appendMarkdown(statusCard);
        }
        const gLabel = globalName !== binding.name ? ` (\`${globalName}\`)` : "";
        md.appendMarkdown(`**${binding.kind}** \`${binding.name}\`${gLabel} — \`${binding.tierLabel}\`\n\n`);
        const modelBlock =
          binding.kind === "table" || binding.kind === "view"
            ? buildPydanticModelBlock(binding, mod, allModules)
            : null;
        if (modelBlock) {
          md.appendCodeblock(modelBlock, "typescript");
        } else {
          md.appendCodeblock(binding.sourceLine, "tlane");
        }

        if (binding.kind === "table" || binding.kind === "view") {
          const prevKey = `${mod.filePath}::${globalName}`;
          const prevEntry = hoverPreviewCache.get(prevKey);
          const preview =
            prevEntry && Date.now() - prevEntry.ts < HOVER_PREVIEW_TTL_MS ? prevEntry.data : null;
          if (!prevEntry || Date.now() - prevEntry.ts >= HOVER_PREVIEW_TTL_MS) {
            fetchHoverTablePreview(doc.uri, mod.filePath, mod.project || parsed.project, globalName).catch(
              () => {}
            );
          }
          if (preview) {
            md.appendMarkdown(`\n${formatHoverMarkdownTable(preview)}\n`);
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
        if (typeDef.columns && typeDef.columns.length > 0) {
          const body = typeDef.columns.map((c) => `  ${c.name}: ${c.typeStr || "any"};`).join("\n");
          md.appendCodeblock(`interface ${typeDef.name} {\n${body}\n}`, "typescript");
        } else {
          md.appendCodeblock(typeDef.sourceLine, "tlane");
        }
        return new vscode.Hover(md, ctx.range);
      }
    }

    // Check glob module imports (`import ./adapters/* as adapters`)
    for (const mi of parsed.modImports || []) {
      if (mi.alias === ctx.word && mi.isGlob && mi.resolvedDir) {
        let files = [];
        try {
          files = fs
            .readdirSync(mi.resolvedDir)
            .filter((f) => /\.(tlane|lane)$/i.test(f))
            .sort();
        } catch {
          files = [];
        }
        const md = new vscode.MarkdownString();
        md.isTrusted = true;
        md.appendMarkdown(`**glob import** \`${mi.alias}\` — \`${mi.rawPath}\` (${files.length} modules)\n\n`);
        for (const f of files) {
          const abs = path.join(mi.resolvedDir, f);
          const subText = readTextCached(abs) || "";
          const subParsed = parseTlaneDocument(subText, abs);
          const exports = (subParsed.letList || [])
            .filter((l) => l.kind === "table" || l.kind === "view")
            .map((l) => `\`${l.name}\``)
            .join(", ");
          const uri = vscode.Uri.file(abs).toString();
          md.appendMarkdown(`- [\`${f}\`](${uri})${exports ? ` — ${exports}` : ""}\n`);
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
  setHoverLspClient,
  clearHoverPreviewCache,
  fetchHoverTablePreview,
  formatHoverMarkdownTable,
  TlaneHoverProvider,
};
