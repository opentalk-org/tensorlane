"use strict";

const { readTextCached } = require("./fg_cli");

function inspectPythonSymbol(pyFilePath, symbolName) {
  if (!pyFilePath || !symbolName) return null;
  const text = readTextCached(pyFilePath);
  if (text === null) return null;

  const lines = text.split(/\r?\n/);
  const escaped = symbolName.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const defRe = new RegExp(`^([ \\t]*)(async\\s+def|def|class)\\s+(${escaped})\\b`);

  let matchLine = -1;
  let indentLen = 0;
  let kindKw = "";
  let nameCol = 0;

  for (let i = 0; i < lines.length; i++) {
    const m = defRe.exec(lines[i]);
    if (m) {
      if (m[1].length === 0) {
        matchLine = i;
        indentLen = 0;
        kindKw = m[2];
        nameCol = lines[i].indexOf(symbolName, m[1].length + m[2].length);
        break;
      }
      if (matchLine === -1) {
        matchLine = i;
        indentLen = m[1].length;
        kindKw = m[2];
        nameCol = lines[i].indexOf(symbolName, m[1].length + m[2].length);
      }
    }
  }

  if (matchLine === -1) return null;

  const sigLines = [];
  let parenDepth = 0;
  let sigEndLine = matchLine;
  for (let i = matchLine; i < Math.min(lines.length, matchLine + 30); i++) {
    const line = lines[i];
    sigLines.push(line);
    sigEndLine = i;
    let inStr = null;
    for (let c = 0; c < line.length; c++) {
      const ch = line[c];
      if (inStr) {
        if (ch === "\\" && c + 1 < line.length) {
          c++;
          continue;
        }
        if (ch === inStr) inStr = null;
        continue;
      }
      if (ch === "#") break;
      if (ch === '"' || ch === "'") {
        inStr = ch;
        continue;
      }
      if (ch === "(" || ch === "[" || ch === "{") parenDepth++;
      else if (ch === ")" || ch === "]" || ch === "}") parenDepth = Math.max(0, parenDepth - 1);
    }
    const withoutComment = line.replace(/#.*$/, "").trimEnd();
    if (parenDepth === 0 && withoutComment.endsWith(":")) {
      break;
    }
  }

  const signature = sigLines.join("\n").trim();
  let docstring = "";
  let hasYield = false;
  let docChecked = false;

  for (let i = sigEndLine + 1; i < lines.length; i++) {
    const line = lines[i];
    const trimmed = line.trim();
    if (!trimmed) continue;

    const curIndent = line.length - line.trimStart().length;
    if (curIndent <= indentLen) break;

    if (!docChecked) {
      docChecked = true;
      const docStart = /^(?:[rRuUfFbB]{0,2})("""|''')/.exec(trimmed);
      if (docStart) {
        const quote = docStart[1];
        const afterOpen = trimmed.slice(docStart[0].length);
        const closeInSame = afterOpen.indexOf(quote);
        if (closeInSame !== -1) {
          docstring = afterOpen.slice(0, closeInSame).trim();
        } else {
          const docParts = [afterOpen];
          for (let j = i + 1; j < lines.length; j++) {
            const dl = lines[j];
            const closeIdx = dl.indexOf(quote);
            if (closeIdx !== -1) {
              docParts.push(dl.slice(0, closeIdx));
              i = j;
              break;
            }
            docParts.push(dl);
          }
          docstring = docParts
            .map((l) => l.trim())
            .join("\n")
            .trim();
        }
        continue;
      }
    }

    if (!trimmed.startsWith("#")) {
      const codePart = trimmed.replace(/#.*$/, "");
      if (/\byield\b/.test(codePart)) hasYield = true;
    }
  }

  let shape;
  if (kindKw === "class") {
    shape = "stateful class";
  } else if (kindKw.startsWith("async")) {
    shape = hasYield ? "async def / 1->N generator (yield)" : "async def";
  } else if (hasYield) {
    shape = "1->N generator (yield)";
  } else {
    shape = "1->1 function";
  }

  return {
    line: matchLine,
    col: Math.max(0, nameCol),
    signature,
    docstring,
    shape,
  };
}

module.exports = {
  inspectPythonSymbol,
};
