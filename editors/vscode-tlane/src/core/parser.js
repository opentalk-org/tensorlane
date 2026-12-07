"use strict";

const path = require("path");
const { TIER_LABELS } = require("./constants");
const { readTextCached, resolveRelativeTlane } = require("./fg_cli");
const {
  buildLineStarts,
  rangeFromOffsets,
  maskNonCode,
  findMatchingBrace,
  findMatchingParen,
  findMatchingBracket,
  extractInlineTableColumns,
  parseNamespaceHeader,
  parseProjectHeader,
  parseTableBlock,
  parseTypeFields,
} = require("./text_utils");

function parseTlaneDocument(text, filePath) {
  const baseDir = filePath ? path.dirname(filePath) : process.cwd();
  const lineStarts = buildLineStarts(text);
  const masked = maskNonCode(text);

  const project = parseProjectHeader(text, masked);
  const namespaceDecl = parseNamespaceHeader(text, masked, lineStarts);
  const fileStem = filePath ? path.basename(filePath, path.extname(filePath)) : "";
  const namespace = (namespaceDecl && namespaceDecl.name) || (fileStem && !fileStem.startsWith("<") ? fileStem : "main");
  const pyImports = new Map();
  const pyImportTokens = [];
  const pySourceRanges = [];
  const modImports = [];
  const types = new Map();
  const lets = new Map();
  const letList = [];
  const fns = [];
  const workers = [];
  const tunes = [];
  const storages = [];
  const runs = [];

  // 1. Parse `from python("...") import ...`
  const pyImportRe = /from\s+python\s*\(\s*(["'])([^"']+)\1\s*\)\s*import\s*/g;
  let m;
  while ((m = pyImportRe.exec(text)) !== null) {
    if (masked[m.index] === " ") continue;
    const sourceRaw = m[2];
    const sourceStart = m.index + m[0].indexOf(m[1] + sourceRaw + m[1]) + 1;
    const sourceEnd = sourceStart + sourceRaw.length;
    const sourceRange = rangeFromOffsets(lineStarts, sourceStart, sourceEnd);
    const resolvedPath = path.resolve(baseDir, sourceRaw);
    pySourceRanges.push({ rawPath: sourceRaw, resolvedPath, range: sourceRange });

    let bodyStart = m.index + m[0].length;
    let bodyEnd;
    if (text[bodyStart] === "(") {
      const closeParen = findMatchingParen(masked, bodyStart);
      bodyStart += 1;
      bodyEnd = closeParen;
    } else {
      const nl = text.indexOf("\n", bodyStart);
      bodyEnd = nl === -1 ? text.length : nl;
    }

    const bodyText = text.slice(bodyStart, bodyEnd);
    const itemRe = /\b([A-Za-z_][A-Za-z0-9_]*)(?:\s+as\s+([A-Za-z_][A-Za-z0-9_]*))?\b/g;
    let im;
    while ((im = itemRe.exec(bodyText)) !== null) {
      const absIdx = bodyStart + im.index;
      if (masked[absIdx] === " ") continue;
      const pyName = im[1];
      const localName = im[2] || pyName;
      pyImportTokens.push({
        start: absIdx,
        length: pyName.length,
        isClassLike: /^[A-Z]/.test(pyName),
      });
      let nameOffset = absIdx;
      if (im[2]) {
        nameOffset = absIdx + im[0].lastIndexOf(im[2]);
        pyImportTokens.push({
          start: nameOffset,
          length: localName.length,
          isClassLike: /^[A-Z]/.test(localName),
        });
      }
      const nameRange = rangeFromOffsets(lineStarts, nameOffset, nameOffset + localName.length);
      pyImports.set(localName, {
        localName,
        pyName,
        sourceRaw,
        resolvedPath,
        nameRange,
        sourceRange,
      });
    }
  }

  // 2. Parse relative module & `vars` imports
  const modImportRe =
    /(?:^|\n)[ \t]*(import|from|vars)\s+(["']?)(\.\.?\/[^\s"'(;]+)\2(?:\s+as\s+([A-Za-z_][A-Za-z0-9_]*))?/g;
  while ((m = modImportRe.exec(text)) !== null) {
    const rawPath = m[3];
    const pathStart = m.index + m[0].lastIndexOf(rawPath);
    if (masked[pathStart] === " ") continue;
    const resolvedPath = resolveRelativeTlane(baseDir, rawPath);
    modImports.push({
      kind: m[1],
      rawPath,
      alias: m[4] || null,
      resolvedPath,
      range: rangeFromOffsets(lineStarts, pathStart, pathStart + rawPath.length),
    });
  }

  // 2b. Parse `type Name { ... }` record schemas & `type Alias = A | B` union aliases
  const typeRe = /(?:^|\n)([ \t]*)type\s+([A-Za-z_][A-Za-z0-9_]*)\s*(\{|=)/g;
  while ((m = typeRe.exec(text)) !== null) {
    const kwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
    if (masked[kwStart] === " ") continue;
    const name = m[2];
    const nameStart = text.indexOf(name, kwStart + 4);
    const delimIdx = m.index + m[0].length - 1;
    const isRecord = m[3] === "{";
    const nl = text.indexOf("\n", kwStart);
    const endIdx = isRecord ? findMatchingBrace(masked, delimIdx) + 1 : nl === -1 ? text.length : nl;
    const columns = isRecord ? parseTypeFields(text, masked, delimIdx, endIdx - 1, lineStarts) : [];
    types.set(name, {
      name, kind: isRecord ? "record" : "union", columns,
      sourceLine: text.slice(kwStart, nl === -1 ? text.length : nl).trim(),
      nameRange: rangeFromOffsets(lineStarts, nameStart, nameStart + name.length),
      fullRange: rangeFromOffsets(lineStarts, kwStart, endIdx), filePath,
    });
  }

  // 3. Parse `let` bindings
  const letRe = /(?:^|\n)([ \t]*)let\s+(?:(\([^)]+\))|([A-Za-z_][A-Za-z0-9_]*))\s*(\$~=|\$=|~=|=)\s*/g;
  while ((m = letRe.exec(text)) !== null) {
    const letKwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
    if (masked[letKwStart] === " ") continue;

    const tuplePat = m[2];
    const singleName = m[3];
    const tier = m[4];
    const rhsStart = m.index + m[0].length;
    const lineEndIdx = text.indexOf("\n", letKwStart);
    const firstLineEnd = lineEndIdx === -1 ? text.length : lineEndIdx;
    const sourceLine = text.slice(letKwStart, firstLineEnd).trim();

    let kind = "value";
    let blockEnd = firstLineEnd;
    let columns = [];
    let typeName = null;
    let hasFrom = false;
    let hasComputedCols = false;
    let isStreamSplit = false;

    const rhsSlice = text.slice(rhsStart, Math.min(text.length, rhsStart + 120));
    const rhsMasked = masked.slice(rhsStart, Math.min(masked.length, rhsStart + 120));
    const typeBlockM = /^(?:[a-z_][A-Za-z0-9_]*\.)?([A-Z][A-Za-z0-9_]*)\s*\{/.exec(rhsMasked);
    const typeRefM = !typeBlockM && /^(?:[a-z_][A-Za-z0-9_]*\.)?([A-Z][A-Za-z0-9_]*)[ \t]*(?:\r?\n|$)/.exec(rhsMasked);
    if (rhsSlice.startsWith("{") || typeBlockM) {
      kind = "table";
      if (typeBlockM) typeName = typeBlockM[1];
      const openBrace = typeBlockM ? masked.indexOf("{", rhsStart) : rhsStart;
      const closeBrace = findMatchingBrace(masked, openBrace);
      blockEnd = closeBrace + 1;
      const tblInfo = parseTableBlock(text, masked, openBrace, closeBrace, lineStarts);
      columns = tblInfo.columns;
      hasFrom = tblInfo.hasFrom;
      hasComputedCols = tblInfo.hasComputedCols;
      const afterBrace = /^\s*=\s*\[/.exec(masked.slice(blockEnd, blockEnd + 32));
      if (afterBrace) {
        const bracketIdx = blockEnd + afterBrace[0].length - 1;
        blockEnd = findMatchingBracket(masked, bracketIdx) + 1;
      }
    } else if (typeRefM) {
      typeName = typeRefM[1];
      if (tier !== "=" || types.has(typeName)) kind = "table";
    } else if (rhsSlice.startsWith("[")) {
      const closeBracket = findMatchingBracket(masked, rhsStart);
      blockEnd = closeBracket + 1;
      const innerMasked = masked.slice(rhsStart + 1, closeBracket);
      if (/\.\.\./.test(innerMasked)) {
        kind = "table";
        hasFrom = true;
      } else if (innerMasked.includes("{")) {
        kind = "table";
        columns = extractInlineTableColumns(text, masked, rhsStart, closeBracket, lineStarts);
      } else if (tier !== "=") {
        kind = "table";
      }
    } else if (/^sql(?:\s*\([^)]*\))?\s*`/.test(rhsSlice)) {
      kind = "view";
      const tickStart = text.indexOf("`", rhsStart);
      if (tickStart !== -1) {
        const tickEnd = text.indexOf("`", tickStart + 1);
        blockEnd = tickEnd === -1 ? text.length : tickEnd + 1;
      }
    } else if (/^actor\b/.test(rhsSlice)) {
      kind = "actor";
      const openBrace = masked.indexOf("{", rhsStart);
      const nextNl = text.indexOf("\n", rhsStart);
      if (openBrace !== -1 && (nextNl === -1 || openBrace < nextNl)) {
        blockEnd = findMatchingBrace(masked, openBrace) + 1;
      }
    } else if (/^loop\b/.test(rhsSlice)) {
      kind = "loop";
      const openBrace = masked.indexOf("{", rhsStart);
      if (openBrace !== -1) {
        blockEnd = findMatchingBrace(masked, openBrace) + 1;
      }
    } else if (/^[A-Za-z_][A-Za-z0-9_]*\s*\[/.test(rhsSlice)) {
      kind = "table";
      hasFrom = true;
      const openBracket = masked.indexOf("[", rhsStart);
      if (openBracket !== -1 && openBracket < firstLineEnd) {
        blockEnd = findMatchingBracket(masked, openBracket) + 1;
      }
    } else {
      const openParen = masked.indexOf("(", rhsStart);
      if (openParen !== -1 && openParen < firstLineEnd) {
        blockEnd = findMatchingParen(masked, openParen) + 1;
      }
      const fullRhs = text.slice(rhsStart, blockEnd);
      if (/\bstream\s*\(/.test(fullRhs)) {
        isStreamSplit = true;
      }
    }

    if (typeName && types.has(typeName)) {
      const seen = new Set(columns.map((c) => c.name));
      columns = [...types.get(typeName).columns.filter((c) => !seen.has(c.name)), ...columns];
    }

    const fullRange = rangeFromOffsets(lineStarts, letKwStart, blockEnd);
    const tierLabel = TIER_LABELS[tier] || tier;
    const isEditableRoot = kind === "table" && !hasFrom && !hasComputedCols;

    if (singleName) {
      const nameStart = text.indexOf(singleName, letKwStart + 3);
      const nameRange = rangeFromOffsets(lineStarts, nameStart, nameStart + singleName.length);
      const entry = {
        name: singleName, tier, tierLabel, kind, typeName,
        isEditableRoot, hasFrom, hasComputedCols, isStreamSplit,
        sourceLine, columns, nameRange, fullRange, filePath,
      };
      lets.set(singleName, entry);
      letList.push(entry);
    } else if (tuplePat) {
      const tupleStart = text.indexOf(tuplePat, letKwStart + 3);
      const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
      let tm;
      while ((tm = identRe.exec(tuplePat)) !== null) {
        const nameStart = tupleStart + tm.index;
        const nameRange = rangeFromOffsets(lineStarts, nameStart, nameStart + tm[1].length);
        const entry = {
          name: tm[1],
          tier,
          tierLabel,
          kind,
          isEditableRoot: false,
          hasFrom: false,
          hasComputedCols: false,
          isStreamSplit,
          sourceLine,
          columns: [],
          nameRange,
          fullRange,
          filePath,
        };
        lets.set(tm[1], entry);
        letList.push(entry);
      }
    }
  }

  // 3b. Parse top-level `op name = Expr` and `actor name = Expr` declarations
  const opActorRe = /(?:^|\n)([ \t]*)(op|actor)\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*/g;
  while ((m = opActorRe.exec(text)) !== null) {
    const kwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
    if (masked[kwStart] === " ") continue;
    const kw = m[2];
    const declName = m[3];
    const rhsStart = m.index + m[0].length;
    const lineEndIdx = text.indexOf("\n", kwStart);
    const firstLineEnd = lineEndIdx === -1 ? text.length : lineEndIdx;
    let blockEnd = firstLineEnd;
    const openParen = masked.indexOf("(", rhsStart);
    if (openParen !== -1 && openParen < firstLineEnd) {
      blockEnd = findMatchingParen(masked, openParen) + 1;
    }
    const nameStart = text.indexOf(declName, kwStart + kw.length);
    const entry = {
      name: declName,
      tier: "=",
      tierLabel: kw,
      kind: kw,
      isEditableRoot: false,
      hasFrom: false,
      hasComputedCols: false,
      isStreamSplit: false,
      sourceLine: text.slice(kwStart, firstLineEnd).trim(),
      columns: [],
      nameRange: rangeFromOffsets(lineStarts, nameStart, nameStart + declName.length),
      fullRange: rangeFromOffsets(lineStarts, kwStart, blockEnd),
      filePath,
    };
    lets.set(declName, entry);
    letList.push(entry);
  }

  const splitUseRe = /(?:\bfrom\s+|\.\.\.\s*|(?:[*$~]?=)\s*)([A-Za-z_][A-Za-z0-9_]*)\s*\[/g;
  while ((m = splitUseRe.exec(text)) !== null) {
    if (masked[m.index] === " ") continue;
    const target = lets.get(m[1]);
    if (target) target.isStreamSplit = true;
  }

  // 4. Parse `fn`
  const fnRe = /(?:^|\n)([ \t]*)fn\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(/g;
  while ((m = fnRe.exec(text)) !== null) {
    const kwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
    if (masked[kwStart] === " ") continue;
    const name = m[2];
    const nameStart = text.indexOf(name, kwStart + 2);
    const openBrace = masked.indexOf("{", nameStart);
    const endIdx = openBrace !== -1 ? findMatchingBrace(masked, openBrace) + 1 : text.indexOf("\n", kwStart);
    const finalEnd = endIdx === -1 ? text.length : endIdx;
    const firstNl = text.indexOf("\n", kwStart);
    fns.push({
      name,
      sourceLine: text.slice(kwStart, firstNl === -1 ? text.length : firstNl).trim(),
      nameRange: rangeFromOffsets(lineStarts, nameStart, nameStart + name.length),
      fullRange: rangeFromOffsets(lineStarts, kwStart, finalEnd),
      filePath,
    });
  }

  // 5. Parse `worker`, `tune`, `storage`, `run`
  const directiveSpecs = [
    { kw: "worker", list: workers },
    { kw: "tune", list: tunes },
    { kw: "storage", list: storages },
    { kw: "run", list: runs },
  ];
  for (const spec of directiveSpecs) {
    const re = new RegExp(`(?:^|\\n)([ \\t]*)${spec.kw}\\s+([A-Za-z_][A-Za-z0-9_.]*)\\s*\\(`, "g");
    while ((m = re.exec(text)) !== null) {
      const kwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
      if (masked[kwStart] === " ") continue;
      const name = m[2];
      const nameStart = text.indexOf(name, kwStart + spec.kw.length);
      const openParen = m.index + m[0].length - 1;
      const closeParen = findMatchingParen(masked, openParen);
      const firstNl = text.indexOf("\n", kwStart);
      spec.list.push({
        name,
        sourceLine: text.slice(kwStart, firstNl === -1 ? text.length : firstNl).trim(),
        nameRange: rangeFromOffsets(lineStarts, nameStart, nameStart + name.length),
        fullRange: rangeFromOffsets(lineStarts, kwStart, closeParen + 1),
        filePath,
      });
    }
  }

  return {
    filePath,
    lineStarts,
    masked,
    project,
    namespace,
    namespaceDecl,
    pyImports,
    pyImportTokens,
    pySourceRanges,
    modImports,
    types,
    lets,
    letList,
    fns,
    workers,
    tunes,
    storages,
    runs,
  };
}

function loadImportedModules(parsed) {
  const modules = [];
  for (const mod of parsed.modImports) {
    if (!mod.resolvedPath) continue;
    const text = readTextCached(mod.resolvedPath);
    if (text !== null) {
      modules.push(parseTlaneDocument(text, mod.resolvedPath));
    }
  }
  return modules;
}

module.exports = {
  parseTlaneDocument,
  loadImportedModules,
};
