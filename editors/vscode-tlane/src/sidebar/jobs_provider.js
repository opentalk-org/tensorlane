"use strict";

const vscode = require("vscode");
const { SidebarItem, formatRelativeTime, shortId } = require("./helpers");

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
    if (element && element.data && element.data.type === "job") {
      const { job, errCount } = element.data;
      const status = String(job.status || "").toLowerCase();
      const isActive = status === "running" || status === "queued";
      const children = [
        new SidebarItem("ID", vscode.TreeItemCollapsibleState.None, {
          description: String(job.id || ""),
          iconPath: new vscode.ThemeIcon("key"),
        }),
        new SidebarItem("Status", vscode.TreeItemCollapsibleState.None, {
          description: status || "unknown",
          iconPath: new vscode.ThemeIcon("pulse"),
        }),
      ];
      if (job.submitted) {
        children.push(
          new SidebarItem("Submitted", vscode.TreeItemCollapsibleState.None, {
            description: `${formatRelativeTime(job.submitted)} (${job.submitted})`,
            iconPath: new vscode.ThemeIcon("clock"),
          })
        );
      }
      if (job.finished) {
        children.push(
          new SidebarItem("Finished", vscode.TreeItemCollapsibleState.None, {
            description: `${formatRelativeTime(job.finished)} (${job.finished})`,
            iconPath: new vscode.ThemeIcon("check"),
          })
        );
      }

      // 1-click job actions
      if (isActive) {
        children.push(
          new SidebarItem("Cancel Job", vscode.TreeItemCollapsibleState.None, {
            iconPath: new vscode.ThemeIcon("stop-circle", new vscode.ThemeColor("charts.red")),
            command: {
              command: "tlane.cancelJob",
              title: "Cancel Job",
              arguments: [{ jobId: job.id, jobName: job.name }],
            },
          })
        );
      }
      children.push(
        new SidebarItem("Pin / Tag Job…", vscode.TreeItemCollapsibleState.None, {
          iconPath: new vscode.ThemeIcon("tag"),
          command: {
            command: "tlane.tagJob",
            title: "Pin / Tag Job",
            arguments: [{ jobId: job.id, jobName: job.name }],
          },
        }),
        new SidebarItem(
          errCount > 0 ? `Show Errors (${errCount})` : "Show Errors",
          vscode.TreeItemCollapsibleState.None,
          {
            iconPath: new vscode.ThemeIcon(
              "warning",
              errCount > 0 ? new vscode.ThemeColor("charts.red") : undefined
            ),
            command: {
              command: "tlane.showJobErrors",
              title: "Show Errors",
              arguments: [{ jobId: job.id, jobName: job.name }],
            },
          }
        )
      );
      return children;
    }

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
        new SidebarItem("Unavailable", vscode.TreeItemCollapsibleState.None, {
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
    if (jobsRes.rows.length === 0) {
      return [
        new SidebarItem("No jobs recorded", vscode.TreeItemCollapsibleState.None, {
          iconPath: new vscode.ThemeIcon("info"),
        }),
      ];
    }

    const items = [];
    if (totalErrors > 0) {
      items.push(
        new SidebarItem("Recent Errors", vscode.TreeItemCollapsibleState.None, {
          description: `${totalErrors} total`,
          iconPath: new vscode.ThemeIcon("error", new vscode.ThemeColor("charts.red")),
          command: {
            command: "tlane.showJobErrors",
            title: "Show Recent Errors",
            arguments: [{ jobId: null }],
          },
        })
      );
    }

    for (const job of jobsRes.rows) {
      const status = String(job.status || "unknown").toLowerCase();
      const errCount = errByJob.get(String(job.id)) || 0;
      const label = job.name ? String(job.name) : shortId(job.id);
      const descParts = [status];
      if (job.name) descParts.push(shortId(job.id));
      if (errCount > 0) descParts.push(`${errCount} err`);
      const rel = formatRelativeTime(job.submitted);
      if (rel) descParts.push(rel);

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
      items.push(
        new SidebarItem(label, vscode.TreeItemCollapsibleState.Collapsed, {
          type: "job",
          job,
          jobId: job.id,
          jobName: job.name,
          errCount,
          description: descParts.join(" · "),
          tooltip: `Job: ${job.id}\nName: ${job.name || "(unnamed)"}\nStatus: ${status}\nErrors: ${errCount}`,
          iconPath: icon,
          contextValue: isActive ? "tlane.job.running" : "tlane.job",
        })
      );
    }

    return items;
  }
}

module.exports = {
  JobsProvider,
};
