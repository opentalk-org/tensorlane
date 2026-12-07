"use strict";

const vscode = require("vscode");
const path = require("path");
const { shortId, extractFirstErrorLine } = require("./helpers");
const {
  discoverTrunFiles,
  parseTrunFile,
  getActiveRunContext,
  getOverrideState,
  setPinnedTrun,
  setManualOverride,
  resetToAuto,
} = require("./trun_resolver");

function relLabel(filePath) {
  const wf = vscode.workspace.workspaceFolders && vscode.workspace.workspaceFolders[0];
  if (wf) {
    const rel = path.relative(wf.uri.fsPath, filePath);
    if (rel && !rel.startsWith("..")) return rel;
  }
  return path.basename(filePath);
}

function registerSidebarCommands(context, deps) {
  const {
    jobsProvider,
    execFg,
    refreshAll,
    refreshConnections,
    refreshTables,
    refreshJobs,
    refreshWorkers,
  } = deps;

  async function pickJobId(arg) {
    if (arg && arg.data && arg.data.jobId) return String(arg.data.jobId);
    if (arg && arg.jobId) return String(arg.jobId);
    if (typeof arg === "string" && arg.trim()) return arg.trim();

    const jobs = jobsProvider.getLastJobs();
    if (jobs.length === 0) {
      return await vscode.window.showInputBox({
        prompt: "Enter Fieldgraph job ID",
        placeHolder: "job-id",
      });
    }
    const picked = await vscode.window.showQuickPick(
      jobs.map((j) => ({
        label: j.name ? `${j.name} (${shortId(j.id)})` : String(j.id),
        description: String(j.status || ""),
        jobId: String(j.id),
      })),
      { placeHolder: "Select a Fieldgraph job" }
    );
    return picked ? picked.jobId : null;
  }

  async function runSwitchManifestPicker() {
    const roots = (vscode.workspace.workspaceFolders || []).map((f) => f.uri.fsPath);
    const trunFiles = discoverTrunFiles(roots);
    const current = getActiveRunContext();
    const override = getOverrideState();
    const isAuto = !override;

    const picks = [
      {
        label: isAuto ? "$(check) Auto-follow active .trun" : "$(sync) Auto-follow active .trun",
        description:
          isAuto && current && current.trunName
            ? `currently ${current.trunName}`
            : "Bind automatically to active editor",
        action: "auto",
      },
    ];

    for (const tp of trunFiles) {
      const parsed = parseTrunFile(tp);
      const isPinned = override && override.mode === "pinned" && override.trunPath === tp;
      const storeShort =
        parsed && parsed.store
          ? /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(parsed.store)
            ? parsed.store
            : path.basename(parsed.store)
          : "";
      const desc = parsed ? [parsed.project, parsed.cluster || storeShort].filter(Boolean).join(" · ") : "";
      picks.push({
        label: isPinned ? `$(check) ${relLabel(tp)}` : `$(file-code) ${relLabel(tp)}`,
        description: desc,
        detail: parsed && parsed.runs.length > 0 ? `runs: ${parsed.runs.join(", ")}` : undefined,
        action: "pin",
        trunPath: tp,
      });
    }

    picks.push(
      {
        label: "$(cloud) Connect Remote Cluster URL…",
        description: "Override with --cluster",
        action: "cluster",
      },
      {
        label: "$(database) Connect Local / Object Store…",
        description: "Override with --store",
        action: "store",
      }
    );

    const picked = await vscode.window.showQuickPick(picks, {
      placeHolder: "Select a .trun manifest or connect a cluster/store",
    });
    if (!picked) return;

    if (picked.action === "auto") {
      resetToAuto();
      const cfg = vscode.workspace.getConfiguration("tlane");
      const target =
        vscode.workspace.workspaceFolders && vscode.workspace.workspaceFolders.length > 0
          ? vscode.ConfigurationTarget.Workspace
          : vscode.ConfigurationTarget.Global;
      if (cfg.get("store")) await cfg.update("store", "", target);
      if (cfg.get("cluster")) await cfg.update("cluster", "", target);
      if (cfg.get("project")) await cfg.update("project", "", target);
      vscode.window.setStatusBarMessage("Fieldgraph: Auto-following active .trun", 3000);
      refreshAll();
      return;
    }

    if (picked.action === "pin") {
      setPinnedTrun(picked.trunPath);
      vscode.window.setStatusBarMessage(`Fieldgraph: Pinned ${path.basename(picked.trunPath)}`, 3000);
      refreshAll();
      return;
    }

    if (picked.action === "cluster") {
      const cluster = await vscode.window.showInputBox({
        prompt: "Remote Fieldgraph cluster URL (--cluster)",
        value: (override && override.mode === "manual" && override.cluster) || "",
        placeHolder: "http://gpu-cluster:7700",
        validateInput: (v) => (!v || !v.trim() ? "Cluster URL is required" : null),
      });
      if (!cluster) return;
      const project = await vscode.window.showInputBox({
        prompt: "Project name (optional)",
        value: (current && current.project) || "",
        placeHolder: "my_project",
      });
      if (project === undefined) return;
      setManualOverride({ cluster: cluster.trim(), project: project.trim(), label: "Remote Cluster" });
      vscode.window.setStatusBarMessage(`Fieldgraph: Connected to ${cluster.trim()}`, 3000);
      refreshAll();
      return;
    }

    if (picked.action === "store") {
      const store = await vscode.window.showInputBox({
        prompt: "Fieldgraph store path or URI (--store)",
        value: (override && override.mode === "manual" && override.store) || "",
        placeHolder: "./.fg or s3://bucket/prefix",
        validateInput: (v) => (!v || !v.trim() ? "Store path or URI is required" : null),
      });
      if (!store) return;
      const project = await vscode.window.showInputBox({
        prompt: "Project name (optional)",
        value: (current && current.project) || "",
        placeHolder: "my_project",
      });
      if (project === undefined) return;
      setManualOverride({ store: store.trim(), project: project.trim(), label: "Manual Store" });
      vscode.window.setStatusBarMessage(`Fieldgraph: Connected to ${store.trim()}`, 3000);
      refreshAll();
    }
  }

  context.subscriptions.push(
    vscode.commands.registerCommand("tlane.refreshSidebar", (opts) => refreshAll(opts)),
    vscode.commands.registerCommand("tlane.refreshConnections", () => refreshConnections()),
    vscode.commands.registerCommand("tlane.refreshTables", () => refreshTables()),
    vscode.commands.registerCommand("tlane.refreshJobs", () => refreshJobs()),
    vscode.commands.registerCommand("tlane.refreshWorkers", () => refreshWorkers()),

    vscode.commands.registerCommand("tlane.openSettings", () => {
      vscode.commands.executeCommand("workbench.action.openSettings", "tlane.");
    }),

    vscode.commands.registerCommand("tlane.switchManifest", runSwitchManifestPicker),
    vscode.commands.registerCommand("tlane.switchProfile", runSwitchManifestPicker),
    vscode.commands.registerCommand("tlane.connectStore", runSwitchManifestPicker),

    vscode.commands.registerCommand("tlane.revealRange", async (payload) => {
      if (!payload || !payload.filePath) return;
      try {
        const doc = await vscode.workspace.openTextDocument(vscode.Uri.file(payload.filePath));
        const editor = await vscode.window.showTextDocument(doc, { preview: false });
        if (payload.range) {
          const r = payload.range;
          const range =
            r instanceof vscode.Range
              ? r
              : new vscode.Range(r.start.line, r.start.character, r.end.line, r.end.character);
          editor.selection = new vscode.Selection(range.start, range.end);
          editor.revealRange(range, vscode.TextEditorRevealType.InCenter);
        }
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to open ${payload.filePath}: ${err.message}`);
      }
    }),

    vscode.commands.registerCommand("tlane.cancelJob", async (arg) => {
      const jobId = await pickJobId(arg);
      if (!jobId) return;
      const confirm = await vscode.window.showWarningMessage(
        `Cancel Fieldgraph job ${shortId(jobId)}?`,
        { modal: false },
        "Cancel Job"
      );
      if (confirm !== "Cancel Job") return;

      const res = await execFg(["job", "cancel", jobId]);
      if (res.err) {
        vscode.window.showErrorMessage(
          `Failed to cancel job ${shortId(jobId)}: ${extractFirstErrorLine(res.err, res.stdout, res.stderr)}`
        );
      } else {
        vscode.window.showInformationMessage(`Cancelled job ${shortId(jobId)}.`);
        refreshJobs();
      }
    }),

    vscode.commands.registerCommand("tlane.tagJob", async (arg) => {
      const jobId = await pickJobId(arg);
      if (!jobId) return;
      const tagName = await vscode.window.showInputBox({
        prompt: `Pin & tag job ${shortId(jobId)}`,
        placeHolder: "e.g. v1.0-baseline",
        validateInput: (v) => (!v || !v.trim() ? "Tag name is required" : null),
      });
      if (!tagName) return;

      const res = await execFg(["job", "tag", jobId, tagName.trim()]);
      if (res.err) {
        vscode.window.showErrorMessage(
          `Failed to tag job ${shortId(jobId)}: ${extractFirstErrorLine(res.err, res.stdout, res.stderr)}`
        );
      } else {
        vscode.window.showInformationMessage(`Pinned job ${shortId(jobId)} as @"${tagName.trim()}".`);
        refreshJobs();
      }
    }),

    vscode.commands.registerCommand("tlane.showJobErrors", async (arg) => {
      const jobId =
        arg && arg.data && arg.data.jobId !== undefined
          ? arg.data.jobId
          : arg && arg.jobId !== undefined
            ? arg.jobId
            : null;

      const safeJob = jobId ? String(jobId).replace(/'/g, "''") : null;
      const sql = safeJob
        ? `SELECT op, error_type, message, traceback FROM fg.errors WHERE job = '${safeJob}' ORDER BY time DESC LIMIT 50`
        : "SELECT job, op, error_type, message, traceback, time FROM fg.errors ORDER BY time DESC LIMIT 50";

      await vscode.commands.executeCommand("fieldgraph.openDataExplorer", {
        target: "fg.errors",
        title: safeJob ? `Errors (${shortId(safeJob)}) — Explorer` : "Recent Errors — Explorer",
        panelKey: safeJob ? `fg.errors::${safeJob}` : "fg.errors::all",
        initialSql: sql,
      });
    }),

    vscode.commands.registerCommand("tlane.renameTable", async (arg) => {
      const oldName =
        (arg && arg.data && arg.data.tableName) ||
        (arg && arg.tableName) ||
        (typeof arg === "string" ? arg : "") ||
        (await vscode.window.showInputBox({
          prompt: "Current global table name (<project>.<namespace>.<table>)",
          placeHolder: "demo.hf.clips",
        }));
      if (!oldName || !oldName.trim()) return;
      const newName = await vscode.window.showInputBox({
        prompt: `Rename '${oldName.trim()}' (zero-copy fg table mv)`,
        value: oldName.trim(),
        validateInput: (v) =>
          !v || !v.trim()
            ? "New table name is required"
            : v.trim() === oldName.trim()
              ? "New name must differ from current name"
              : null,
      });
      if (!newName || !newName.trim()) return;
      const res = await execFg(["table", "mv", oldName.trim(), newName.trim()]);
      if (res.err) {
        vscode.window.showErrorMessage(
          `fg table mv failed: ${extractFirstErrorLine(res.err, res.stdout, res.stderr)}`
        );
      } else {
        vscode.window.showInformationMessage(`Renamed ${oldName.trim()} → ${newName.trim()}.`);
        refreshTables();
      }
    })
  );
}

module.exports = {
  registerSidebarCommands,
};
