"use strict";

const vscode = require("vscode");
const { SidebarItem, formatRelativeTime, shortId } = require("./helpers");

function sqlStr(val) {
  return `'${String(val || "").replace(/'/g, "''")}'`;
}

class JobsProvider {
  constructor(runtime) {
    this._runtime = runtime;
    this._onDidChangeTreeData = new vscode.EventEmitter();
    this.onDidChangeTreeData = this._onDidChangeTreeData.event;
    this._lastJobs = [];
  }

  refresh() {
    this._onDidChangeTreeData.fire();
  }

  getLastJobs() {
    return this._lastJobs;
  }

  getTreeItem(element) {
    return element;
  }

  async getChildren(element) {
    if (element) return [];

    const [jobsRes, errRes] = await Promise.all([
      this._runtime.querySqlRows(
        "SELECT id, name, status, submitted, finished FROM fg.jobs ORDER BY submitted DESC LIMIT 20"
      ),
      this._runtime.querySqlRows("SELECT job, count(*) AS cnt FROM fg.errors GROUP BY job"),
    ]);

    if (!jobsRes.ok) {
      this._lastJobs = [];
      return [
        new SidebarItem("No store active", vscode.TreeItemCollapsibleState.None, {
          description: jobsRes.error,
          iconPath: new vscode.ThemeIcon("info"),
        }),
      ];
    }

    const errByJob = new Map();
    let totalErrors = 0;
    if (errRes.ok) {
      for (const row of errRes.rows) {
        const cnt = Number(row.cnt || row.count || 0);
        if (row.job) errByJob.set(String(row.job), cnt);
        totalErrors += cnt;
      }
    }

    this._lastJobs = jobsRes.rows;
    if (jobsRes.rows.length === 0 && totalErrors === 0) {
      return [
        new SidebarItem("No jobs recorded", vscode.TreeItemCollapsibleState.None, {
          iconPath: new vscode.ThemeIcon("info"),
        }),
      ];
    }

    const items = [];
    if (totalErrors > 0) {
      const errLabel = `⚠ ${totalErrors} ${totalErrors === 1 ? "error" : "errors"}`;
      items.push(
        new SidebarItem(errLabel, vscode.TreeItemCollapsibleState.None, {
          description: "inspect",
          tooltip: `${totalErrors} total errors across jobs.\nClick to inspect stack traces in Data Explorer.`,
          iconPath: new vscode.ThemeIcon("error", new vscode.ThemeColor("charts.red")),
          contextValue: "tlane.errors.summary",
          command: {
            command: "fieldgraph.openDataExplorer",
            title: "Inspect Errors",
            arguments: [
              {
                target: "fg.errors",
                title: "Recent Errors — Explorer",
                panelKey: "fg.errors::all",
                initialSql:
                  "SELECT job, op, error_type, message, traceback, time FROM fg.errors ORDER BY time DESC LIMIT 50",
              },
            ],
          },
        })
      );
    }

    for (const job of jobsRes.rows) {
      const status = String(job.status || "unknown").toLowerCase();
      const errCount = errByJob.get(String(job.id)) || 0;
      const jobIdStr = String(job.id || "");
      const label = jobIdStr.length <= 14 ? jobIdStr : shortId(jobIdStr);
      const descParts = [status];
      if (job.name) descParts.push(String(job.name));
      if (errCount > 0) descParts.push(`⚠ ${errCount}`);

      let icon;
      if (status === "running" || status === "queued") {
        icon = new vscode.ThemeIcon("sync~spin", new vscode.ThemeColor("charts.blue"));
      } else if (status === "succeeded") {
        icon = new vscode.ThemeIcon("pass", new vscode.ThemeColor("charts.green"));
      } else if (status === "failed") {
        icon = new vscode.ThemeIcon("error", new vscode.ThemeColor("charts.red"));
      } else if (status === "partial") {
        icon = new vscode.ThemeIcon("warning", new vscode.ThemeColor("charts.yellow"));
      } else {
        icon = new vscode.ThemeIcon("circle-slash");
      }

      const isActive = status === "running" || status === "queued";
      const rel = formatRelativeTime(job.submitted);
      const tooltipLines = [
        `Job: ${jobIdStr}`,
        job.name ? `Target: ${job.name}` : null,
        `Status: ${status}`,
        rel ? `Submitted: ${rel} (${job.submitted})` : null,
        job.finished ? `Finished: ${formatRelativeTime(job.finished)} (${job.finished})` : null,
        errCount > 0 ? `Errors: ${errCount}` : null,
        "Click to inspect job in Data Explorer.",
      ].filter(Boolean);

      items.push(
        new SidebarItem(label, vscode.TreeItemCollapsibleState.None, {
          type: "job",
          job,
          jobId: job.id,
          jobName: job.name,
          errCount,
          description: descParts.join(" · "),
          tooltip: tooltipLines.join("\n"),
          iconPath: icon,
          contextValue: isActive
            ? "tlane.job.running"
            : errCount > 0
              ? "tlane.job.errored"
              : "tlane.job",
          command: {
            command: "fieldgraph.openDataExplorer",
            title: "Inspect Job",
            arguments: [
              {
                target: "fg.jobs",
                title: `Job ${label} — Explorer`,
                panelKey: `fg.jobs::${jobIdStr}`,
                initialSql: `SELECT * FROM fg.jobs WHERE id = ${sqlStr(jobIdStr)}`,
              },
            ],
          },
        })
      );
    }

    return items;
  }
}

module.exports = {
  JobsProvider,
};
