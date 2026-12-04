"use strict";

const fs = require("fs");
const path = require("path");
const { buildLineStarts } = require("./parse_helpers");

function canonicalizePath(filePath) {
  try {
    return fs.realpathSync(filePath);
  } catch {
    return path.resolve(filePath);
  }
}

function defaultReadText(filePath) {
  try {
    return fs.readFileSync(filePath, "utf8");
  } catch {
    return null;
  }
}

function resolveParser(opts) {
  if (opts && typeof opts.parseTlaneDocument === "function") {
    return opts.parseTlaneDocument;
  }
  try {
    return require("../core/parser").parseTlaneDocument;
  } catch {
    return null;
  }
}

function resolveTlaneFile(baseDir, rawPath) {
  const candidate = path.resolve(baseDir, rawPath);
  if (fs.existsSync(candidate) && fs.statSync(candidate).isFile()) {
    return candidate;
  }
  for (const ext of [".tlane", ".lane", ".trun", ".tvar"]) {
    if (!candidate.endsWith(ext)) {
      const withExt = candidate + ext;
      if (fs.existsSync(withExt) && fs.statSync(withExt).isFile()) {
        return withExt;
      }
    }
  }
  return null;
}

/**
 * Extract relative `.tlane` / `.trun` / `.tvar` imports (`import`, `from`, `vars`,
 * including `dir/* [as alias]` globs), skipping commented-out lines via `masked`.
 */
function extractModuleImports(rawText, masked, baseDir) {
  const results = [];
  const mask = masked || rawText;
  const re =
    /(?:^|\n)[ \t]*(import|from|vars)\s+(["']?)(\.\.?\/[^\s"'(;]+)\2(?:\s+as\s+([A-Za-z_][A-Za-z0-9_]*))?/g;
  let m;
  while ((m = re.exec(rawText)) !== null) {
    const rawPath = m[3];
    const pathStart = m.index + m[0].lastIndexOf(rawPath);
    if (mask[pathStart] === " ") continue;
    const alias = m[4] || null;

    if (/\/\*(\.tlane)?$/.test(rawPath)) {
      const dirRel = rawPath.replace(/\/\*(\.tlane)?$/, "");
      const dirAbs = path.resolve(baseDir, dirRel);
      const globAlias = alias || path.basename(dirAbs);
      let entries = [];
      try {
        entries = fs.readdirSync(dirAbs, { withFileTypes: true });
      } catch {
        entries = [];
      }
      const files = entries
        .filter((ent) => ent.isFile() && ent.name.endsWith(".tlane"))
        .map((ent) => ent.name)
        .sort();
      for (const fname of files) {
        results.push({
          filePath: path.join(dirAbs, fname),
          globAlias,
          fileStem: path.basename(fname, ".tlane"),
        });
      }
    } else {
      const resolved = resolveTlaneFile(baseDir, rawPath);
      if (resolved) {
        results.push({ filePath: resolved, globAlias: null, fileStem: null });
      }
    }
  }
  return results;
}

function makeModuleRecord(filePath, canonicalPath, isEntry, entryDir, globAlias, fileStem, parsed, rawText) {
  const moduleName =
    isEntry || !entryDir || !filePath
      ? null
      : path.relative(entryDir, filePath).replace(/\\/g, "/");
  return {
    filePath: filePath || null,
    canonicalPath,
    isEntry,
    moduleName,
    globAlias: globAlias || null,
    fileStem: fileStem || null,
    parsed,
    rawText,
    rawLines: rawText.split(/\r?\n/),
    lineStarts: (parsed && parsed.lineStarts) || buildLineStarts(rawText),
    masked: (parsed && parsed.masked) || rawText,
    localNameMap: new Map(),
  };
}

/**
 * Recursively load the entry `.tlane` document and all imported `.tlane` files
 * (including directory `*` globs), cycle-safe by canonical path.
 * Returns modules in dependency-first order (imported dependencies before entry).
 */
/**
 * `maskNonCode` treats `/*` as a block-comment opener, which swallows the rest
 * of a file containing `import ./adapters/* as adapters`. Replace `/*` with `/_`
 * on import lines only (same length, preserving all line/column offsets).
 */
const GLOB_IMPORT_LINE_RE = /^([ \t]*(?:import|from)\s+[^\n]*?)\/\*/gm;

function sanitizeGlobForParser(text) {
  return text.replace(GLOB_IMPORT_LINE_RE, "$1/_");
}

function loadPipelineModules(entryParsed, entryRawText, opts = {}) {
  const entryPath = (entryParsed && entryParsed.filePath) || opts.filePath || null;
  const entryDir = entryPath ? path.dirname(entryPath) : null;
  const parseFn = resolveParser(opts);
  const readText = (opts && typeof opts.readText === "function" && opts.readText) || defaultReadText;

  const entryCanonical = entryPath ? canonicalizePath(entryPath) : "__entry__";
  const visited = new Set();
  const ordered = [];

  function visit(filePath, canonicalPath, isEntry, globAlias, fileStem, preParsed, preText) {
    const visitKey = globAlias ? `${canonicalPath}::${globAlias}` : canonicalPath;
    if (visited.has(visitKey)) return;
    visited.add(visitKey);

    const text = preText != null ? preText : filePath ? readText(filePath) : null;
    if (text == null) return;
    const sanitized = sanitizeGlobForParser(text);
    const needsReparse = sanitized !== text && Boolean(parseFn);
    const parsed =
      !needsReparse && preParsed ? preParsed : parseFn ? parseFn(sanitized, filePath) : preParsed;
    if (!parsed) return;

    const baseDir = filePath ? path.dirname(filePath) : null;
    if (baseDir && parseFn) {
      const imports = extractModuleImports(text, parsed.masked, baseDir);
      for (const imp of imports) {
        const impCanon = canonicalizePath(imp.filePath);
        visit(imp.filePath, impCanon, false, imp.globAlias, imp.fileStem, null, null);
      }
    }

    ordered.push(
      makeModuleRecord(filePath, canonicalPath, isEntry, entryDir, globAlias, fileStem, parsed, text)
    );
  }

  visit(entryPath, entryCanonical, true, null, null, entryParsed, entryRawText || "");
  return ordered;
}

module.exports = {
  canonicalizePath,
  extractModuleImports,
  loadPipelineModules,
};
