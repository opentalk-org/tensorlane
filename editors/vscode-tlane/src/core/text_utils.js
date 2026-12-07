"use strict";

const vscode = require("vscode");
const { TIER_LABELS } = require("./constants");

function buildLineStarts(text) {
  const starts = [0];
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) === 10) {
      starts.push(i + 1);
    }
  }
  return starts;
}

function offsetToPosition(lineStarts, offset) {
  const clamped = Math.max(0, offset);
  let lo = 0;
  let hi = lineStarts.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    if (lineStarts[mid] <= clamped) {
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  const line = Math.max(0, hi);
  const col = clamped - lineStarts[line];
  return new vscode.Position(line, col);
}

function rangeFromOffsets(lineStarts, start, end) {
  return new vscode.Range(
    offsetToPosition(lineStarts, start),
    offsetToPosition(lineStarts, Math.max(start, end))
  );
}

function utf8ByteOffsetToCharOffset(text, byteOffset) {
  if (byteOffset <= 0) return 0;
  const buf = Buffer.from(text, "utf8");
  const clamped = Math.min(byteOffset, buf.length);
  return buf.subarray(0, clamped).toString("utf8").length;
}

function maskNonCode(text) {
  const chars = text.split("");
  const n = chars.length;
  let i = 0;
  while (i < n) {
    const ch = chars[i];
    const next = i + 1 < n ? chars[i + 1] : "";
    if ((ch === "/" && next === "/") || ch === "#") {
      chars[i] = " ";
      i++;
      while (i < n && chars[i] !== "\n") {
        chars[i] = " ";
        i++;
      }
      continue;
    }
    const prev = i > 0 ? chars[i - 1] : "";
    if (ch === "/" && next === "*" && !/[A-Za-z0-9_.\-]/.test(prev)) {
      chars[i] = " ";
      chars[i + 1] = " ";
      i += 2;
      while (i < n) {
        if (chars[i] === "*" && i + 1 < n && chars[i + 1] === "/") {
          chars[i] = " ";
          chars[i + 1] = " ";
          i += 2;
          break;
        }
        if (chars[i] !== "\n") chars[i] = " ";
        i++;
      }
      continue;
    }
    if (ch === '"' || ch === "'" || ch === "`") {
      const quote = ch;
      i++;
      while (i < n) {
        if (chars[i] === "\\" && quote !== "`") {
          if (chars[i] !== "\n") chars[i] = " ";
          i++;
          if (i < n && chars[i] !== "\n") chars[i] = " ";
          i++;
          continue;
        }
        if (chars[i] === quote) {
          i++;
          break;
        }
        if (chars[i] !== "\n") chars[i] = " ";
        i++;
      }
      continue;
    }
    i++;
  }
  return chars.join("");
}

function findMatchingDelim(masked, openIdx, openCh, closeCh) {
  let depth = 0;
  for (let i = openIdx; i < masked.length; i++) {
    if (masked[i] === openCh) depth++;
    else if (masked[i] === closeCh && --depth === 0) return i;
  }
  return masked.length - 1;
}

const findMatchingBrace = (masked, openIdx) => findMatchingDelim(masked, openIdx, "{", "}");
const findMatchingParen = (masked, openIdx) => findMatchingDelim(masked, openIdx, "(", ")");
const findMatchingBracket = (masked, openIdx) => findMatchingDelim(masked, openIdx, "[", "]");

function parseTypeFields(text, masked, openBrace, closeBrace, lineStarts) {
  const columns = [];
  let depth = 0;
  let segStart = openBrace + 1;
  for (let i = openBrace + 1; i <= closeBrace; i++) {
    const ch = i < closeBrace ? masked[i] : "\n";
    if (ch === "(" || ch === "[" || ch === "{") { depth++; continue; }
    if (ch === ")" || ch === "]" || ch === "}") { depth = Math.max(0, depth - 1); continue; }
    if (depth === 0 && (ch === "," || ch === "\n")) {
      const mSeg = masked.slice(segStart, i);
      const fm = /^(\s*)([A-Za-z_][A-Za-z0-9_]*)\s*:\s*(.+?)\s*$/.exec(mSeg);
      if (fm) {
        const ns = segStart + fm[1].length;
        const endOff = segStart + mSeg.trimEnd().length;
        const typeOff = segStart + mSeg.indexOf(":", fm[1].length + fm[2].length) + 1;
        const typeRaw = text.slice(typeOff, endOff);
        const typeStr = typeRaw.trim();
        columns.push({
          name: fm[2], kind: "field", tier: null, tierLabel: `schema field (${typeStr})`,
          typeStr, typeStartOffset: typeOff, typeRawText: typeRaw,
          sourceLine: `${fm[2]}: ${typeStr}`,
          nameRange: rangeFromOffsets(lineStarts, ns, ns + fm[2].length),
          fullRange: rangeFromOffsets(lineStarts, ns, endOff),
        });
      }
      segStart = i + 1;
    }
  }
  return columns;
}

function extractInlineTableColumns(text, masked, bracketStart, bracketEnd, lineStarts) {
  const openBrace = masked.indexOf("{", bracketStart + 1);
  if (openBrace === -1 || openBrace >= bracketEnd) return [];
  const closeBrace = findMatchingBrace(masked, openBrace);
  if (closeBrace >= bracketEnd) return [];

  const columns = [];
  const seen = new Set();
  let depth = 0;
  let expectingKey = true;
  let i = openBrace + 1;

  while (i < closeBrace) {
    const ch = masked[i];
    if (ch === "{" || ch === "[" || ch === "(") {
      depth++;
      expectingKey = false;
      i++;
      continue;
    }
    if (ch === "}" || ch === "]" || ch === ")") {
      depth = Math.max(0, depth - 1);
      i++;
      continue;
    }
    if (depth === 0 && ch === ",") {
      expectingKey = true;
      i++;
      continue;
    }
    if (depth === 0 && expectingKey && /[A-Za-z_]/.test(ch)) {
      let end = i + 1;
      while (end < closeBrace && /[A-Za-z0-9_]/.test(masked[end])) end++;
      const key = text.slice(i, end);
      let j = end;
      while (j < closeBrace && /\s/.test(masked[j])) j++;
      if ((masked[j] === ":" || (masked[j] === "=" && masked[j + 1] !== "=")) && !seen.has(key)) {
        seen.add(key);
        const nameRange = rangeFromOffsets(lineStarts, i, end);
        columns.push({
          name: key,
          kind: "field",
          tier: null,
          tierLabel: "inline field",
          typeStr: null,
          sourceLine: key,
          nameRange,
          fullRange: nameRange,
        });
        expectingKey = false;
        i = j + 1;
        continue;
      }
      i = end;
      continue;
    }
    i++;
  }
  return columns;
}

function parseNamespaceHeader(text, masked, lineStarts) {
  const re = /(?:^|\n)([ \t]*)namespace[ \t]+([A-Za-z_][A-Za-z0-9_]*)\b/g;
  let m;
  while ((m = re.exec(text)) !== null) {
    const kwStart = m.index + (m[0].startsWith("\n") ? 1 : 0) + m[1].length;
    if (masked[kwStart] === " ") continue;
    const name = m[2];
    const nameStart = text.indexOf(name, kwStart + 9);
    return { name, nameRange: rangeFromOffsets(lineStarts, nameStart, nameStart + name.length) };
  }
  return null;
}

function parseProjectHeader(text, masked) {
  const re = /(?:^|\n)[ \t]*project\s*\(/g;
  const m = re.exec(text);
  if (!m) return null;
  const kwIdx = m.index + (m[0].startsWith("\n") ? 1 : 0);
  if (masked[kwIdx] === " ") return null;
  const openParen = m.index + m[0].length - 1;
  const closeParen = findMatchingParen(masked, openParen);
  const inner = text.slice(openParen + 1, closeParen);

  const info = { name: "", store: "", cluster: "" };
  const nameKw = /\bname\s*=\s*(["'])([^"']+)\1/.exec(inner);
  if (nameKw) {
    info.name = nameKw[2];
  } else {
    const posStr = /^\s*(["'])([^"']+)\1/.exec(inner);
    if (posStr) info.name = posStr[2];
  }
  const storeKw = /\bstore\s*=\s*(["'])([^"']+)\1/.exec(inner);
  if (storeKw) info.store = storeKw[2];
  const clusterKw = /\bcluster\s*=\s*(["'])([^"']+)\1/.exec(inner);
  if (clusterKw) info.cluster = clusterKw[2];
  return info;
}

function parseTableBlock(text, masked, blockStart, blockEnd, lineStarts) {
  const columns = [];
  let hasFrom = false;
  let hasComputedCols = false;
  const innerText = text.slice(blockStart + 1, blockEnd);
  const innerLines = innerText.split("\n");
  let cursor = blockStart + 1;
  let parenDepth = 0;

  for (let idx = 0; idx < innerLines.length; idx++) {
    const rawLine = innerLines[idx];
    const lineStartOffset = cursor;
    cursor += rawLine.length + 1;

    const startDepth = parenDepth;
    for (let i = lineStartOffset; i < lineStartOffset + rawLine.length; i++) {
      const ch = masked[i];
      if (ch === "(" || ch === "[") parenDepth++;
      else if (ch === ")" || ch === "]") parenDepth = Math.max(0, parenDepth - 1);
    }

    if (startDepth > 0) {
      continue;
    }

    const trimmed = rawLine.trim();
    if (!trimmed || trimmed.startsWith("//") || trimmed.startsWith("/*") || trimmed.startsWith("*")) {
      continue;
    }
    if (trimmed.startsWith("from ") || trimmed.startsWith("from[") || trimmed === "from") {
      hasFrom = true;
      continue;
    }
    if (trimmed === "}") {
      continue;
    }

    const tupleMatch = /^(\s*)\(([^)]+)\)\s*(\$~=|\$=|~=|=)\s*(.*)$/.exec(rawLine);
    if (tupleMatch) {
      hasComputedCols = true;
      const indent = tupleMatch[1].length;
      const namesPart = tupleMatch[2];
      const tier = tupleMatch[3];
      const namesOffset = lineStartOffset + indent + 1;
      const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
      let m;
      while ((m = identRe.exec(namesPart)) !== null) {
        const nameStart = namesOffset + m.index;
        const nameEnd = nameStart + m[1].length;
        columns.push({
          name: m[1],
          kind: "column",
          tier,
          tierLabel: TIER_LABELS[tier] || tier,
          sourceLine: trimmed,
          nameRange: rangeFromOffsets(lineStarts, nameStart, nameEnd),
          fullRange: rangeFromOffsets(lineStarts, lineStartOffset + indent, lineStartOffset + rawLine.length),
        });
      }
      continue;
    }

    const colMatch = /^(\s*)([A-Za-z_][A-Za-z0-9_]*)(?:\s*:\s*([^=*$~]+?))?\s*(\$~=|\$=|~=|=)\s*(.*)$/.exec(rawLine);
    if (colMatch) {
      hasComputedCols = true;
      const indent = colMatch[1].length;
      const colName = colMatch[2];
      const typeStr = colMatch[3] ? colMatch[3].trim() : null;
      const tier = colMatch[4];
      const nameStart = lineStartOffset + indent;
      const nameEnd = nameStart + colName.length;
      columns.push({
        name: colName,
        kind: "column",
        tier,
        tierLabel: TIER_LABELS[tier] || tier,
        typeStr,
        sourceLine: trimmed,
        nameRange: rangeFromOffsets(lineStarts, nameStart, nameEnd),
        fullRange: rangeFromOffsets(lineStarts, nameStart, lineStartOffset + rawLine.length),
      });
      continue;
    }

    const fieldMatch = /^(\s*)([A-Za-z_][A-Za-z0-9_]*)\s*:\s*([^/]+?)(?:\s*\/\/.*)?$/.exec(rawLine);
    if (fieldMatch) {
      const indent = fieldMatch[1].length;
      const fieldName = fieldMatch[2];
      const typeStr = fieldMatch[3].trim();
      const nameStart = lineStartOffset + indent;
      const nameEnd = nameStart + fieldName.length;
      const colonIdx = rawLine.indexOf(":", indent + fieldName.length);
      const typeStartOffset = lineStartOffset + colonIdx + 1;
      columns.push({
        name: fieldName,
        kind: "field",
        tier: null,
        tierLabel: `schema field (${typeStr})`,
        typeStr,
        typeStartOffset,
        typeRawText: rawLine.slice(colonIdx + 1).replace(/\/\/.*$/, ""),
        sourceLine: trimmed,
        nameRange: rangeFromOffsets(lineStarts, nameStart, nameEnd),
        fullRange: rangeFromOffsets(lineStarts, nameStart, lineStartOffset + rawLine.length),
      });
    }
  }

  return { columns, hasFrom, hasComputedCols };
}

function getIdentifierContext(doc, position) {
  const line = doc.lineAt(position.line).text;
  const col = position.character;

  let start = col;
  while (start > 0 && /[A-Za-z0-9_]/.test(line[start - 1])) start--;
  let end = col;
  while (end < line.length && /[A-Za-z0-9_]/.test(line[end])) end++;

  const word = line.slice(start, end);
  if (!word) return null;

  let owner = null;
  if (start > 0 && line[start - 1] === ".") {
    let oEnd = start - 1;
    let oStart = oEnd;
    while (oStart > 0 && /[A-Za-z0-9_]/.test(line[oStart - 1])) oStart--;
    if (oStart < oEnd) {
      owner = line.slice(oStart, oEnd);
    }
  }

  return {
    word,
    owner,
    range: new vscode.Range(position.line, start, position.line, end),
  };
}

module.exports = {
  buildLineStarts,
  offsetToPosition,
  rangeFromOffsets,
  utf8ByteOffsetToCharOffset,
  maskNonCode,
  findMatchingBrace,
  findMatchingParen,
  findMatchingBracket,
  extractInlineTableColumns,
  parseNamespaceHeader,
  parseProjectHeader,
  parseTableBlock,
  parseTypeFields,
  getIdentifierContext,
};
