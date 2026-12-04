"use strict";

const vscode = require("vscode");

function lspPosToVs(pos) {
  return new vscode.Position(
    Math.max(0, Number(pos && pos.line) || 0),
    Math.max(0, Number(pos && pos.character) || 0)
  );
}

function lspRangeToVs(range) {
  if (!range || !range.start || !range.end) {
    return new vscode.Range(0, 0, 0, 0);
  }
  return new vscode.Range(lspPosToVs(range.start), lspPosToVs(range.end));
}

function vsRangeToLsp(range) {
  return {
    start: { line: range.start.line, character: range.start.character },
    end: { line: range.end.line, character: range.end.character },
  };
}

function lspWorkspaceEditToVs(rawEdit) {
  if (!rawEdit || typeof rawEdit !== "object") return undefined;
  const edit = new vscode.WorkspaceEdit();
  let hasEdits = false;
  if (rawEdit.changes && typeof rawEdit.changes === "object") {
    for (const [uriStr, edits] of Object.entries(rawEdit.changes)) {
      if (!Array.isArray(edits)) continue;
      const uri = vscode.Uri.parse(uriStr);
      for (const e of edits) {
        if (!e || !e.range) continue;
        edit.replace(uri, lspRangeToVs(e.range), String(e.newText ?? ""));
        hasEdits = true;
      }
    }
  }
  if (Array.isArray(rawEdit.documentChanges)) {
    for (const change of rawEdit.documentChanges) {
      if (change && change.textDocument && change.textDocument.uri && Array.isArray(change.edits)) {
        const uri = vscode.Uri.parse(change.textDocument.uri);
        for (const e of change.edits) {
          if (!e || !e.range) continue;
          edit.replace(uri, lspRangeToVs(e.range), String(e.newText ?? ""));
          hasEdits = true;
        }
      }
    }
  }
  return hasEdits ? edit : undefined;
}

class TlaneInlayHintsProvider {
  constructor(getLspClient) {
    this.getLspClient = getLspClient;
  }

  async provideInlayHints(doc, range) {
    const cfg = vscode.workspace.getConfiguration("tlane", doc.uri);
    if (!cfg.get("inlayHints", true)) return [];
    const lspClient = this.getLspClient ? this.getLspClient() : null;
    if (!lspClient || !lspClient.isReady()) return [];

    const res = await lspClient.request("inlayHint", {
      textDocument: { uri: doc.uri.toString() },
      range: vsRangeToLsp(range),
    });
    if (!Array.isArray(res)) return [];

    const hints = [];
    for (const h of res) {
      if (!h || !h.position || h.label === undefined) continue;
      const label = Array.isArray(h.label)
        ? h.label.map((p) => (typeof p === "string" ? p : p && p.value ? String(p.value) : "")).join("")
        : String(h.label);
      const kind =
        h.kind === 1
          ? vscode.InlayHintKind.Type
          : h.kind === 2
            ? vscode.InlayHintKind.Parameter
            : undefined;
      const hint = new vscode.InlayHint(lspPosToVs(h.position), label, kind);
      if (h.paddingLeft) hint.paddingLeft = true;
      if (h.paddingRight) hint.paddingRight = true;
      if (h.tooltip) {
        hint.tooltip =
          typeof h.tooltip === "string"
            ? h.tooltip
            : new vscode.MarkdownString(String(h.tooltip.value || ""));
      }
      hints.push(hint);
    }
    return hints;
  }
}

class TlaneCodeActionProvider {
  constructor(getLspClient) {
    this.getLspClient = getLspClient;
  }

  async provideCodeActions(doc, range, ctx) {
    const lspClient = this.getLspClient ? this.getLspClient() : null;
    if (!lspClient || !lspClient.isReady()) return [];

    const diagnostics = (ctx && Array.isArray(ctx.diagnostics) ? ctx.diagnostics : []).map((d) => ({
      range: vsRangeToLsp(d.range),
      severity:
        d.severity === vscode.DiagnosticSeverity.Error
          ? 1
          : d.severity === vscode.DiagnosticSeverity.Warning
            ? 2
            : d.severity === vscode.DiagnosticSeverity.Information
              ? 3
              : 4,
      code: d.code,
      source: d.source,
      message: d.message,
    }));

    const res = await lspClient.request("codeAction", {
      textDocument: { uri: doc.uri.toString() },
      range: vsRangeToLsp(range),
      context: { diagnostics },
    });
    if (!Array.isArray(res)) return [];

    const actions = [];
    for (const item of res) {
      if (!item || typeof item.title !== "string") continue;
      const kind =
        typeof item.kind === "string" ? new vscode.CodeActionKind(item.kind) : vscode.CodeActionKind.QuickFix;
      const action = new vscode.CodeAction(item.title, kind);
      if (item.isPreferred) action.isPreferred = true;
      if (item.edit) {
        action.edit = lspWorkspaceEditToVs(item.edit);
      }
      if (item.command && typeof item.command === "string") {
        action.command = {
          command: item.command,
          title: item.title,
          arguments: Array.isArray(item.arguments) ? item.arguments : undefined,
        };
      } else if (item.command && typeof item.command === "object" && item.command.command) {
        action.command = {
          command: item.command.command,
          title: item.command.title || item.title,
          arguments: Array.isArray(item.command.arguments) ? item.command.arguments : undefined,
        };
      }
      actions.push(action);
    }
    return actions;
  }
}

class TlaneDocumentFormattingEditProvider {
  constructor(getLspClient) {
    this.getLspClient = getLspClient;
  }

  async provideDocumentFormattingEdits(doc, options) {
    const lspClient = this.getLspClient ? this.getLspClient() : null;
    if (!lspClient || !lspClient.isReady()) return [];

    const res = await lspClient.request("formatting", {
      textDocument: { uri: doc.uri.toString() },
      options: {
        tabSize: (options && options.tabSize) || 2,
        insertSpaces: options ? Boolean(options.insertSpaces) : true,
      },
    });
    if (!Array.isArray(res)) return [];

    return res
      .filter((e) => e && e.range)
      .map((e) => vscode.TextEdit.replace(lspRangeToVs(e.range), String(e.newText ?? "")));
  }
}

module.exports = {
  lspPosToVs,
  lspRangeToVs,
  vsRangeToLsp,
  lspWorkspaceEditToVs,
  TlaneInlayHintsProvider,
  TlaneCodeActionProvider,
  TlaneDocumentFormattingEditProvider,
};
