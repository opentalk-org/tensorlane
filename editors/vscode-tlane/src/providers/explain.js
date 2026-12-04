"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const path = require("path");
const { readTextCached, resolveFgBinary, resolveLocationArgs } = require("../core/fg_cli");
const { parseTlaneDocument } = require("../core/parser");
const { getActiveRunContext, getOverrideState } = require("../sidebar/trun_resolver");

let explainOutputChannel = null;
function getExplainOutputChannel() {
  if (!explainOutputChannel) {
    explainOutputChannel = vscode.window.createOutputChannel("Fieldgraph Explain");
  }
  return explainOutputChannel;
}

function cleanStderr(raw) {
  return String(raw || "")
    .split(/\r?\n/)
    .filter((l) => l.trim() && !/^(INFO|DEBUG|TRACE)\b/.test(l.trim()))
    .join("\n")
    .trim();
}

function formatExplainReport(data) {
  const bucketIcon =
    data.bucket === "InSync" ? "✓" : data.bucket === "Stale" ? "⚠" : data.bucket === "NotRun" ? "✦" : "•";
  const meta = [];
  if (data.rows !== null && data.rows !== undefined) meta.push(`${data.rows} rows`);
  if (data.job) meta.push(String(data.job));
  const metaStr = meta.length > 0 ? ` (${meta.join(" · ")})` : "";
  const lines = [
    "═".repeat(64),
    `Fieldgraph Explain: ${data.target || "(target)"}`,
    "═".repeat(64),
  ];
  if (data.project) lines.push(`Project:  ${data.project}`);
  if (data.store) lines.push(`Store:    ${data.store}`);
  lines.push(`Status:   ${bucketIcon} ${data.bucket || "Unknown"}${metaStr}`);
  if (data.source_file) {
    lines.push(`Source:   ${data.source_file}${data.line ? `:${data.line}` : ""}`);
  }
  if (data.total_upstream !== undefined && data.total_upstream !== null) {
    lines.push(`Upstream: ${data.cached_upstream ?? 0}/${data.total_upstream} cached`);
  }
  lines.push("");

  const causes = Array.isArray(data.root_causes) ? data.root_causes : [];
  if (causes.length === 0) {
    lines.push(
      data.bucket === "InSync"
        ? "  ✓ All upstream nodes are in sync — no recomputation needed."
        : "  (No upstream root causes reported.)"
    );
  } else {
    lines.push(`Root Causes (${causes.length}):`);
    causes.forEach((c, idx) => {
      const branch = idx === causes.length - 1 ? "└─" : "├─";
      const pad = idx === causes.length - 1 ? "   " : "│  ";
      const opPart = c.op_name ? ` (op: ${c.op_name})` : "";
      lines.push(`  ${branch} ${c.node || "?"} [${c.status || "Changed"}]${opPart}`);
      if (c.reason) lines.push(`  ${pad}reason: ${c.reason}`);
    });
  }
  lines.push("");
  return lines.join("\n");
}

async function executeFgExplainCommand(payload) {
  const editor = vscode.window.activeTextEditor;
  const runCtx = getActiveRunContext(
    (payload && payload.filePath) || (editor && editor.document.uri.fsPath) || null
  );
  const filePath =
    (payload && payload.filePath) ||
    (editor && editor.document.uri.scheme === "file" && editor.document.uri.fsPath) ||
    (runCtx && runCtx.trunPath) ||
    null;
  if (!filePath) {
    vscode.window.showWarningMessage("Open a .tlane or .trun file to explain a target.");
    return;
  }

  let target = payload && payload.target;
  if (!target) {
    const text =
      (editor && editor.document.uri.fsPath === filePath ? editor.document.getText() : null) ||
      readTextCached(filePath) ||
      "";
    const parsed = parseTlaneDocument(text, filePath);
    const candidates = parsed.letList.filter((l) => l.kind === "table" || l.kind === "view");
    if (candidates.length > 0) {
      const picked = await vscode.window.showQuickPick(
        candidates.map((c) => ({ label: c.name, description: `${c.kind} (${c.tierLabel})` })),
        { placeHolder: "Select a table or view to explain" }
      );
      if (!picked) return;
      target = picked.label;
    } else {
      target = await vscode.window.showInputBox({
        prompt: "Target table or view name to explain",
        placeHolder: "e.g. metrics",
      });
      if (!target || !target.trim()) return;
      target = target.trim();
    }
  }

  const uri = vscode.Uri.file(filePath);
  const absFgPath = resolveFgBinary(uri);
  if (absFgPath === "fg") {
    vscode.window.showErrorMessage(
      'Could not locate the Fieldgraph `fg` binary. Set "tlane.fgPath" to its absolute path.'
    );
    return;
  }

  const override = getOverrideState();
  const isTrun = filePath.endsWith(".trun");
  const fileText = !isTrun ? readTextCached(filePath) || "" : "";
  const parsedDoc = fileText ? parseTlaneDocument(fileText, filePath) : null;
  const useTrun = Boolean(!isTrun && (!parsedDoc || !parsedDoc.project) && runCtx && runCtx.trunPath);
  const explainFile = useTrun ? runCtx.trunPath : filePath;
  const explainIsTrun = explainFile.endsWith(".trun");
  const loc =
    !explainIsTrun || (override && override.mode === "manual")
      ? resolveLocationArgs(uri, null, false)
      : { args: [] };
  const spec = `${explainFile}::${target}`;
  const args = ["explain", spec, "--json", ...loc.args];
  const cwd =
    runCtx && runCtx.trunPath && (explainIsTrun || useTrun)
      ? path.dirname(runCtx.trunPath)
      : path.dirname(explainFile);

  const out = getExplainOutputChannel();
  cp.execFile(absFgPath, args, { cwd, timeout: 20000, maxBuffer: 4 * 1024 * 1024 }, (err, stdout, stderr) => {
    out.clear();
    if (!err && stdout && stdout.trim()) {
      try {
        const trimmed = stdout.trim();
        const s = trimmed.indexOf("{");
        const e = trimmed.lastIndexOf("}");
        const data = JSON.parse(s >= 0 && e >= s ? trimmed.slice(s, e + 1) : trimmed);
        const bNorm = String(data.bucket || "").toLowerCase().replace(/[^a-z]/g, "");
        data.bucket =
          bNorm === "insync" ? "InSync" : bNorm === "stale" ? "Stale" : bNorm === "orphan" ? "Orphan" : "NotRun";
        out.appendLine(formatExplainReport(data));
        out.show(true);

        const causes = Array.isArray(data.root_causes) ? data.root_causes : [];
        const upstream =
          data.total_upstream !== undefined && data.total_upstream !== null
            ? `${data.cached_upstream ?? 0}/${data.total_upstream} upstream cached`
            : "";
        if (data.bucket === "InSync") {
          vscode.window.showInformationMessage(
            `Explain ${target}: ✓ In Sync${upstream ? ` (${upstream})` : ""}`
          );
        } else if (data.bucket === "Stale") {
          const first = causes[0] ? `${causes[0].node}: ${causes[0].reason || causes[0].status}` : "stale";
          vscode.window.showWarningMessage(
            `Explain ${target}: ⚠ Stale (${causes.length} root cause${causes.length === 1 ? "" : "s"}) — ${first}`
          );
        } else {
          vscode.window.showInformationMessage(
            `Explain ${target}: ✦ ${data.bucket || "NotRun"}${upstream ? ` (${upstream})` : ""}`
          );
        }
        return;
      } catch {
        out.appendLine(stdout);
        out.show(true);
        vscode.window.showInformationMessage(`Fieldgraph Explain output ready for ${target}.`);
        return;
      }
    }

    const summary = cleanStderr(stderr || stdout) || (err ? err.message : "fg explain failed");
    out.appendLine(`$ ${absFgPath} ${args.join(" ")}\n`);
    out.appendLine(summary);
    out.show(true);
    vscode.window.showErrorMessage(`fg explain ${target}: ${summary.split("\n")[0]}`);
  });
}

module.exports = {
  formatExplainReport,
  executeFgExplainCommand,
};
