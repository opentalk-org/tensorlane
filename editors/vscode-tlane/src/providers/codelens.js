"use strict";

const vscode = require("vscode");
const { parseTlaneDocument } = require("../core/parser");
const { resolveGlobalTableName } = require("../core/fg_cli");
const { codeLensEmitter, summarizeTablePlan } = require("../core/plan_overlay");
const { getStatusCachedForFile } = require("../core/status_cache");

function isTargetStaleOrNew(summary, statusState, targetName, globalName) {
  if (summary && (summary.stale > 0 || summary.fresh > 0)) return true;
  if (statusState && statusState.ok && statusState.byName) {
    const entry =
      (globalName && statusState.byName.get(globalName)) || statusState.byName.get(targetName);
    if (entry && (entry.bucket === "Stale" || entry.bucket === "NotRun")) return true;
  }
  return false;
}

class TlaneCodeLensProvider {
  constructor() {
    this.onDidChangeCodeLenses = codeLensEmitter.event;
  }

  provideCodeLenses(doc) {
    const parsed = parseTlaneDocument(doc.getText(), doc.uri.fsPath);
    const lenses = [];
    const filePath = doc.uri.fsPath;
    const statusState = getStatusCachedForFile(filePath);

    // `run <name>(...)`: `▶ Run <name>` only
    for (const r of parsed.runs) {
      const range = new vscode.Range(r.fullRange.start.line, 0, r.fullRange.start.line, 0);
      lenses.push(
        new vscode.CodeLens(range, {
          title: `▶ Run ${r.name}`,
          command: "tlane.runTarget",
          arguments: [{ filePath, target: r.name }],
        })
      );
    }

    for (const item of parsed.letList) {
      const globalName =
        item.kind === "table" || item.kind === "view"
          ? resolveGlobalTableName(doc.uri, parsed, item.name)
          : item.name;
      if (item.kind === "table" && (item.tier === "$=" || item.tier === "$~=")) {
        const range = new vscode.Range(item.fullRange.start.line, 0, item.fullRange.start.line, 0);
        const colNames = (item.columns || []).map((c) => c.name);

        if (item.isEditableRoot) {
          // Schema-only editable root table (no `from`, no computed columns): ONLY `👁 Inspect`
          lenses.push(
            new vscode.CodeLens(range, {
              title: "👁 Inspect",
              command: "tlane.previewTable",
              arguments: [{ filePath, target: globalName, columns: colNames }],
            })
          );
        } else {
          // Computed table: optional sync summary + `▶ Run` + `👁 Inspect`
          const summary = summarizeTablePlan(filePath, item.name, globalName);
          if (summary) {
            lenses.push(
              new vscode.CodeLens(range, {
                title: summary.label,
                command: "tlane.showPlanDiff",
                arguments: [{ filePath }],
              })
            );
          }
          lenses.push(
            new vscode.CodeLens(range, {
              title: "▶ Run",
              command: "tlane.runTarget",
              arguments: [{ filePath, target: item.name }],
            }),
            new vscode.CodeLens(range, {
              title: "👁 Inspect",
              command: "tlane.previewTable",
              arguments: [{ filePath, target: globalName, columns: colNames }],
            })
          );
          if (isTargetStaleOrNew(summary, statusState, item.name, globalName)) {
            lenses.push(
              new vscode.CodeLens(range, {
                title: "❓ Explain",
                command: "tlane.explainTarget",
                arguments: [{ filePath, target: globalName }],
              })
            );
          }
        }
      } else if (item.kind === "view") {
        const range = new vscode.Range(item.fullRange.start.line, 0, item.fullRange.start.line, 0);
        const summary = summarizeTablePlan(filePath, item.name, globalName);
        if (summary) {
          lenses.push(
            new vscode.CodeLens(range, {
              title: summary.label,
              command: "tlane.showPlanDiff",
              arguments: [{ filePath }],
            })
          );
        }
        lenses.push(
          new vscode.CodeLens(range, {
            title: "▶ Run",
            command: "tlane.runTarget",
            arguments: [{ filePath, target: item.name }],
          }),
          new vscode.CodeLens(range, {
            title: "👁 Inspect",
            command: "tlane.previewTable",
            arguments: [{ filePath, target: globalName, columns: [] }],
          })
        );
        if (isTargetStaleOrNew(summary, statusState, item.name, globalName)) {
          lenses.push(
            new vscode.CodeLens(range, {
              title: "❓ Explain",
              command: "tlane.explainTarget",
              arguments: [{ filePath, target: globalName }],
            })
          );
        }
      }
    }

    return lenses;
  }
}

module.exports = {
  TlaneCodeLensProvider,
};
