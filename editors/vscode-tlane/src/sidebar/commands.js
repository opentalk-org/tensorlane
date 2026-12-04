"use strict";

const vscode = require("vscode");
const {
  ACTIVE_PROFILE_KEY,
  shortId,
  extractFirstErrorLine,
  readConfiguredProfiles,
} = require("./helpers");

function registerSidebarCommands(context, deps) {
  const {
    errorChannel,
    jobsProvider,
    getParsedActiveDoc,
    getActiveProfileName,
    execFg,
    querySqlRows,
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

  context.subscriptions.push(
    vscode.commands.registerCommand("tlane.refreshSidebar", () => refreshAll()),
    vscode.commands.registerCommand("tlane.refreshConnections", () => refreshConnections()),
    vscode.commands.registerCommand("tlane.refreshTables", () => refreshTables()),
    vscode.commands.registerCommand("tlane.refreshJobs", () => refreshJobs()),
    vscode.commands.registerCommand("tlane.refreshWorkers", () => refreshWorkers()),

    vscode.commands.registerCommand("tlane.openSettings", () => {
      vscode.commands.executeCommand("workbench.action.openSettings", "tlane.");
    }),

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
              : new vscode.Range(
                  r.start.line,
                  r.start.character,
                  r.end.line,
                  r.end.character
                );
          editor.selection = new vscode.Selection(range.start, range.end);
          editor.revealRange(range, vscode.TextEditorRevealType.InCenter);
        }
      } catch (err) {
        vscode.window.showErrorMessage(`Failed to open ${payload.filePath}: ${err.message}`);
      }
    }),

    vscode.commands.registerCommand("tlane.switchProfile", async () => {
      const { doc } = getParsedActiveDoc();
      const profiles = readConfiguredProfiles(doc && doc.uri);
      const active = getActiveProfileName();

      const picks = profiles.map((p) => ({
        label: p.name === active ? `$(check) ${p.name}` : p.name,
        description: p.cluster || p.store || (p.builtin ? "workspace settings" : "custom profile"),
        detail: p.project ? `project: ${p.project}` : undefined,
        profileName: p.name,
      }));
      picks.push({
        label: "$(add) Create New Profile…",
        description: "Save a new named store/cluster profile in tlane.profiles",
        profileName: "__new__",
      });

      const picked = await vscode.window.showQuickPick(picks, {
        placeHolder: `Active profile: ${active}`,
      });
      if (!picked) return;

      if (picked.profileName === "__new__") {
        const name = await vscode.window.showInputBox({
          prompt: "Profile name",
          placeHolder: "e.g. prod-gpu, staging",
          validateInput: (v) => (!v || !v.trim() ? "Profile name is required" : null),
        });
        if (!name) return;

        const targetKind = await vscode.window.showQuickPick(
          [
            { label: "Remote Cluster URL (--cluster)", kind: "cluster" },
            { label: "Local / Object Store URI (--store)", kind: "store" },
          ],
          { placeHolder: "Select connection target type" }
        );
        if (!targetKind) return;

        const targetVal = await vscode.window.showInputBox({
          prompt: targetKind.kind === "cluster" ? "Cluster URL" : "Store path or URI",
          placeHolder: targetKind.kind === "cluster" ? "http://gpu-cluster:7700" : "./.fg or s3://bucket/prefix",
        });
        if (targetVal === undefined) return;

        const project = await vscode.window.showInputBox({
          prompt: "Default project name (optional)",
          placeHolder: "rag_pipeline",
        });
        if (project === undefined) return;

        const cfg = vscode.workspace.getConfiguration("tlane");
        const existing = cfg.get("profiles");
        const nextList = Array.isArray(existing)
          ? [...existing.filter((p) => p && p.name !== name.trim())]
          : [];
        nextList.push({
          name: name.trim(),
          project: project.trim(),
          store: targetKind.kind === "store" ? targetVal.trim() : "",
          cluster: targetKind.kind === "cluster" ? targetVal.trim() : "",
        });
        await cfg.update("profiles", nextList, vscode.ConfigurationTarget.Global);
        await context.workspaceState.update(ACTIVE_PROFILE_KEY, name.trim());
        vscode.window.setStatusBarMessage(`Fieldgraph profile switched to "${name.trim()}"`, 3000);
        refreshAll();
        return;
      }

      await context.workspaceState.update(ACTIVE_PROFILE_KEY, picked.profileName);
      vscode.window.setStatusBarMessage(`Fieldgraph profile: ${picked.profileName}`, 3000);
      refreshAll();
    }),

    vscode.commands.registerCommand("tlane.connectStore", async () => {
      const choice = await vscode.window.showQuickPick(
        [
          { label: "$(database) Set Store Path / URI", action: "store" },
          { label: "$(cloud) Set Cluster URL", action: "cluster" },
          { label: "$(folder) Set Project Name", action: "project" },
          { label: "$(clear-all) Clear Store / Cluster Overrides", action: "clear" },
        ],
        { placeHolder: "Configure Fieldgraph connection (workspace settings)" }
      );
      if (!choice) return;

      const cfg = vscode.workspace.getConfiguration("tlane");
      const target =
        vscode.workspace.workspaceFolders && vscode.workspace.workspaceFolders.length > 0
          ? vscode.ConfigurationTarget.Workspace
          : vscode.ConfigurationTarget.Global;

      if (choice.action === "store") {
        const val = await vscode.window.showInputBox({
          prompt: "Fieldgraph store path or URI (--store)",
          value: cfg.get("store") || "",
          placeHolder: "./.fg or s3://bucket/prefix",
        });
        if (val === undefined) return;
        await cfg.update("cluster", "", target);
        await cfg.update("store", val.trim(), target);
      } else if (choice.action === "cluster") {
        const val = await vscode.window.showInputBox({
          prompt: "Fieldgraph cluster URL (--cluster)",
          value: cfg.get("cluster") || "",
          placeHolder: "http://localhost:7700",
        });
        if (val === undefined) return;
        await cfg.update("cluster", val.trim(), target);
      } else if (choice.action === "project") {
        const val = await vscode.window.showInputBox({
          prompt: "Fieldgraph project name (--project)",
          value: cfg.get("project") || "",
          placeHolder: "my_project",
        });
        if (val === undefined) return;
        await cfg.update("project", val.trim(), target);
      } else if (choice.action === "clear") {
        await cfg.update("store", "", target);
        await cfg.update("cluster", "", target);
        await cfg.update("project", "", target);
      }

      await context.workspaceState.update(ACTIVE_PROFILE_KEY, "local");
      refreshAll();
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

      const res = await execFg(["cancel", jobId]);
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

      const res = await execFg(["tag", jobId, tagName.trim()]);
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
        ? `SELECT op, error_type, message, _id, time FROM fg.errors WHERE job = '${safeJob}' ORDER BY time DESC LIMIT 50`
        : "SELECT job, op, error_type, message, _id, time FROM fg.errors ORDER BY time DESC LIMIT 50";

      const res = await querySqlRows(sql);
      errorChannel.clear();
      errorChannel.appendLine(
        safeJob ? `=== Fieldgraph Errors for job ${safeJob} ===` : "=== Recent Fieldgraph Errors ==="
      );
      if (!res.ok) {
        errorChannel.appendLine(`Query failed: ${res.error}`);
      } else if (res.rows.length === 0) {
        errorChannel.appendLine("No errors recorded.");
      } else {
        for (const r of res.rows) {
          const head = [r.time, r.job ? `job=${shortId(r.job)}` : null, r.op, r._id ? `_id=${r._id}` : null]
            .filter(Boolean)
            .join(" | ");
          errorChannel.appendLine(`\n[${head}]`);
          errorChannel.appendLine(`${r.error_type || "Error"}: ${r.message || ""}`);
        }
      }
      errorChannel.show(true);
    })
  );
}

module.exports = {
  registerSidebarCommands,
};
