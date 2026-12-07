"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const fs = require("fs");
const path = require("path");
const { LANGUAGE_ID } = require("./constants");
const { resolveFgBinary } = require("./fg_cli");
const { utf8ByteOffsetToCharOffset } = require("./text_utils");

/** @type {Map<string, NodeJS.Timeout>} */
const lintTimers = new Map();

/** @type {Map<string, number>} */
const lintSeq = new Map();

const LINT_DEBOUNCE_MS = 350;

function severityFromWord(word) {
  const w = (word || "").toLowerCase();
  if (w === "warning" || w === "warn") return vscode.DiagnosticSeverity.Warning;
  if (w === "info" || w === "note" || w === "hint") return vscode.DiagnosticSeverity.Information;
  return vscode.DiagnosticSeverity.Error;
}

function parseFgCheckDiagnostics(output, doc, checkFilePath) {
  const diagnostics = [];
  const text = doc.getText();
  const lines = output.split(/\r?\n/);
  const docBase = path.basename(doc.uri.fsPath);
  const checkBase = checkFilePath ? path.basename(checkFilePath) : docBase;

  function makeLineColRange(line1, col1) {
    const clampedLine = Math.min(Math.max(0, line1 - 1), Math.max(0, doc.lineCount - 1));
    const lineLen = doc.lineAt(clampedLine).text.length;
    const startCol = Math.min(Math.max(0, col1 - 1), lineLen);
    const endCol = Math.min(lineLen, Math.max(startCol + 1, lineLen));
    return new vscode.Range(clampedLine, startCol, clampedLine, endCol);
  }

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line) continue;

    // Format A: `parse error at line:col: msg` or `lex error at line:col: msg`
    const atMatch = /(?:^|:\s*)(parse|lex)\s+error\s+at\s+(\d+):(\d+):\s*(.+)$/i.exec(line);
    if (atMatch) {
      const kind = atMatch[1].toLowerCase();
      const lineNum = parseInt(atMatch[2], 10);
      const colNum = parseInt(atMatch[3], 10);
      const msg = `${kind} error: ${atMatch[4].trim()}`;
      const diag = new vscode.Diagnostic(
        makeLineColRange(lineNum, colNum),
        msg,
        vscode.DiagnosticSeverity.Error
      );
      diag.source = "fg check";
      diagnostics.push(diag);
      continue;
    }

    // Format B: byte-span checker diagnostics `start..end: [severity:] msg`
    const spanMatch = /^(?:.*?\b)?(\d+)\.\.(\d+):\s*(?:(error|warning|info|note)(?:\[([^\]]+)\])?:\s*)?(.+)$/i.exec(line);
    if (spanMatch) {
      const startByte = parseInt(spanMatch[1], 10);
      const endByte = parseInt(spanMatch[2], 10);
      const sev = severityFromWord(spanMatch[3]);
      const code = spanMatch[4];
      const msg = spanMatch[5].trim();

      const startChar = utf8ByteOffsetToCharOffset(text, startByte);
      let endChar = utf8ByteOffsetToCharOffset(text, endByte);
      if (endChar <= startChar && startChar < text.length) {
        endChar = startChar + 1;
      }
      const range = new vscode.Range(doc.positionAt(startChar), doc.positionAt(endChar));
      const diag = new vscode.Diagnostic(range, msg, sev);
      diag.source = "fg check";
      if (code) diag.code = code;
      diagnostics.push(diag);
      continue;
    }

    // Format C: `[file:]line:col: [severity[code]:] msg`
    const lcMatch = /^(?:(.+?):)?(\d+):(\d+):\s*(?:(error|warning|info|note)(?:\[([^\]]+)\])?:\s*)?(.+)$/i.exec(line);
    if (lcMatch) {
      const diagFile = lcMatch[1];
      if (diagFile) {
        const base = path.basename(diagFile.trim());
        if (
          base !== docBase &&
          base !== checkBase &&
          (diagFile.includes("/") || diagFile.includes("\\") || diagFile.endsWith(".tlane") || diagFile.endsWith(".lane"))
        ) {
          continue;
        }
      }
      const lineNum = parseInt(lcMatch[2], 10);
      const colNum = parseInt(lcMatch[3], 10);
      const sev = severityFromWord(lcMatch[4]);
      const code = lcMatch[5];
      const msg = lcMatch[6].trim();

      const diag = new vscode.Diagnostic(makeLineColRange(lineNum, colNum), msg, sev);
      diag.source = "fg check";
      if (code) diag.code = code;
      diagnostics.push(diag);
    }
  }

  return diagnostics;
}

function getLintTempPath(filePath) {
  return path.join(path.dirname(filePath), `.${path.basename(filePath)}.tlane-lint.tmp`);
}

function removeFileQuietly(p) {
  if (!p) return;
  try {
    fs.unlinkSync(p);
  } catch {
    // ignore
  }
}

function runFgCheck(doc, diagnosticCollection, useTempBuffer) {
  if (!doc || doc.languageId !== LANGUAGE_ID || doc.uri.scheme !== "file") {
    return;
  }

  const filePath = doc.uri.fsPath;
  const seq = (lintSeq.get(filePath) || 0) + 1;
  lintSeq.set(filePath, seq);

  const fgBin = resolveFgBinary(doc.uri);
  const cfg = vscode.workspace.getConfiguration("tlane", doc.uri);
  const strict = Boolean(cfg.get("strictCheck", true));

  const useTemp = Boolean(useTempBuffer || doc.isDirty);
  let targetFile = filePath;
  let tmpFile = null;

  if (useTemp) {
    tmpFile = getLintTempPath(filePath);
    try {
      fs.writeFileSync(tmpFile, doc.getText(), "utf8");
      targetFile = tmpFile;
    } catch {
      tmpFile = null;
      targetFile = filePath;
    }
  }

  const args = ["check", targetFile];
  if (!strict) args.push("--no-strict");
  const cwd = path.dirname(filePath);

  let launched = false;
  try {
    cp.execFile(fgBin, args, { cwd, timeout: 15000 }, (err, stdout, stderr) => {
      try {
        if (lintSeq.get(filePath) !== seq) {
          return;
        }

        const combined = [stderr, stdout].filter(Boolean).join("\n");
        if (!err) {
          diagnosticCollection.set(doc.uri, []);
          return;
        }

        if (err.code === "ENOENT") {
          diagnosticCollection.delete(doc.uri);
          return;
        }

        const parsed = parseFgCheckDiagnostics(combined, doc, targetFile);
        if (parsed.length > 0) {
          diagnosticCollection.set(doc.uri, parsed);
        } else {
          const fallbackMsg = (combined || err.message || "fg check failed").trim().split("\n")[0];
          const firstLineLen = doc.lineCount > 0 ? doc.lineAt(0).text.length : 0;
          const diag = new vscode.Diagnostic(
            new vscode.Range(0, 0, 0, firstLineLen),
            fallbackMsg,
            vscode.DiagnosticSeverity.Error
          );
          diag.source = "fg check";
          diagnosticCollection.set(doc.uri, [diag]);
        }
      } finally {
        removeFileQuietly(tmpFile);
      }
    });
    launched = true;
  } finally {
    if (!launched) {
      removeFileQuietly(tmpFile);
    }
  }
}

function scheduleLiveLint(doc, diagnosticCollection) {
  if (!doc || doc.languageId !== LANGUAGE_ID || doc.uri.scheme !== "file") {
    return;
  }
  const key = doc.uri.fsPath;
  const existing = lintTimers.get(key);
  if (existing) clearTimeout(existing);
  const handle = setTimeout(() => {
    lintTimers.delete(key);
    runFgCheck(doc, diagnosticCollection, true);
  }, LINT_DEBOUNCE_MS);
  lintTimers.set(key, handle);
}

function cancelLiveLint(filePath) {
  const existing = lintTimers.get(filePath);
  if (existing) {
    clearTimeout(existing);
    lintTimers.delete(filePath);
  }
}

function clearLintState() {
  for (const timer of lintTimers.values()) clearTimeout(timer);
  lintTimers.clear();
  lintSeq.clear();
}

module.exports = {
  lintTimers,
  lintSeq,
  severityFromWord,
  parseFgCheckDiagnostics,
  getLintTempPath,
  removeFileQuietly,
  runFgCheck,
  scheduleLiveLint,
  cancelLiveLint,
  clearLintState,
};
