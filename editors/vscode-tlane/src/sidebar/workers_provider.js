"use strict";

const vscode = require("vscode");
const { SidebarItem, formatBytes } = require("./helpers");

class WorkersProvider {
  constructor(runtime) {
    this._runtime = runtime;
    this._onDidChangeTreeData = new vscode.EventEmitter();
    this.onDidChangeTreeData = this._onDidChangeTreeData.event;
  }

  refresh() {
    this._onDidChangeTreeData.fire();
  }

  getTreeItem(element) {
    return element;
  }

  async getChildren(element) {
    if (element && element.data && element.data.type === "group") {
      return element.data.children || [];
    }

    if (element && element.data && element.data.type === "worker") {
      const w = element.data.worker;
      const details = [
        ["Host", w.host],
        ["Status", w.status],
        ["CPU", w.cpu !== undefined && w.cpu !== null ? `${w.cpu} cores` : null],
        ["GPU", w.gpu !== undefined && w.gpu !== null ? `${w.gpu}` : null],
        ["Memory", w.memory ? formatBytes(w.memory) : null],
        ["Reason", w.reason],
      ];
      return details
        .filter(([, val]) => val !== null && val !== undefined && String(val).trim() !== "")
        .map(
          ([k, val]) =>
            new SidebarItem(k, vscode.TreeItemCollapsibleState.None, {
              description: String(val),
              iconPath: new vscode.ThemeIcon("dash"),
            })
        );
    }

    if (element && element.data && element.data.type === "node") {
      const n = element.data.node;
      const details = [
        ["Host", n.host],
        ["Alive", n.alive !== undefined ? String(n.alive) : null],
        ["CPU", n.cpu !== undefined && n.cpu !== null ? `${n.cpu} cores` : null],
        ["GPU", n.gpu !== undefined && n.gpu !== null ? `${n.gpu}` : null],
        ["Memory", n.memory ? formatBytes(n.memory) : null],
        ["Budget", n.budget],
        ["Version", n.version],
        ["Labels", typeof n.labels === "object" && n.labels ? JSON.stringify(n.labels) : n.labels],
      ];
      return details
        .filter(([, val]) => val !== null && val !== undefined && String(val).trim() !== "")
        .map(
          ([k, val]) =>
            new SidebarItem(k, vscode.TreeItemCollapsibleState.None, {
              description: String(val),
              iconPath: new vscode.ThemeIcon("dash"),
            })
        );
    }

    if (element) return [];

    const [workersRes, nodesRes] = await Promise.all([
      this._runtime.querySqlRows("SELECT name, host, cpu, gpu, memory, status, reason FROM fg.workers"),
      this._runtime.querySqlRows(
        "SELECT id, host, alive, cpu, gpu, memory, budget, version, labels FROM fg.nodes ORDER BY id"
      ),
    ]);

    if (!workersRes.ok && !nodesRes.ok) {
      return [
        new SidebarItem("Unavailable", vscode.TreeItemCollapsibleState.None, {
          description: workersRes.error || nodesRes.error,
          iconPath: new vscode.ThemeIcon("info"),
        }),
      ];
    }

    const workerItems = (workersRes.ok ? workersRes.rows : []).map((w) => {
      const status = String(w.status || "unknown").toLowerCase();
      const resParts = [status];
      if (w.host) resParts.push(String(w.host));
      if (w.cpu !== undefined && w.cpu !== null) resParts.push(`${w.cpu}c`);
      if (Number(w.gpu) > 0) resParts.push(`${w.gpu} GPU`);
      if (Number(w.memory) > 0) resParts.push(formatBytes(w.memory));

      let icon;
      if (status === "running" || status === "ready" || status === "idle") {
        icon = new vscode.ThemeIcon("server-process", new vscode.ThemeColor("charts.green"));
      } else if (status === "starting" || status === "busy") {
        icon = new vscode.ThemeIcon("sync~spin", new vscode.ThemeColor("charts.blue"));
      } else {
        icon = new vscode.ThemeIcon("error", new vscode.ThemeColor("charts.red"));
      }

      return new SidebarItem(String(w.name || "(worker)"), vscode.TreeItemCollapsibleState.Collapsed, {
        type: "worker",
        worker: w,
        description: resParts.join(" · "),
        tooltip: `Worker: ${w.name}\nHost: ${w.host || "local"}\nStatus: ${status}${w.reason ? `\nReason: ${w.reason}` : ""}`,
        iconPath: icon,
        contextValue: "tlane.worker",
      });
    });

    const nodeItems = (nodesRes.ok ? nodesRes.rows : []).map((n) => {
      const alive = n.alive === true || n.alive === "true" || n.alive === 1;
      const resParts = [alive ? "alive" : "offline"];
      if (n.cpu !== undefined && n.cpu !== null) resParts.push(`${n.cpu}c`);
      if (Number(n.gpu) > 0) resParts.push(`${n.gpu} GPU`);
      if (Number(n.memory) > 0) resParts.push(formatBytes(n.memory));
      if (n.version) resParts.push(`v${n.version}`);

      return new SidebarItem(
        String(n.id || n.host || "(node)"),
        vscode.TreeItemCollapsibleState.Collapsed,
        {
          type: "node",
          node: n,
          description: resParts.join(" · "),
          tooltip: `Node: ${n.id || n.host}\nHost: ${n.host || ""}\nAlive: ${alive}`,
          iconPath: new vscode.ThemeIcon(
            alive ? "vm-running" : "vm-outline",
            alive ? new vscode.ThemeColor("charts.green") : new vscode.ThemeColor("charts.red")
          ),
          contextValue: "tlane.node",
        }
      );
    });

    if (workerItems.length === 0 && nodeItems.length === 0) {
      return [
        new SidebarItem("No active workers or nodes", vscode.TreeItemCollapsibleState.None, {
          iconPath: new vscode.ThemeIcon("info"),
        }),
      ];
    }

    const groups = [];
    if (workerItems.length > 0) {
      groups.push(
        new SidebarItem("Workers", vscode.TreeItemCollapsibleState.Expanded, {
          type: "group",
          description: String(workerItems.length),
          iconPath: new vscode.ThemeIcon("server-process"),
          children: workerItems,
        })
      );
    }
    if (nodeItems.length > 0) {
      groups.push(
        new SidebarItem("Cluster Nodes", vscode.TreeItemCollapsibleState.Expanded, {
          type: "group",
          description: String(nodeItems.length),
          iconPath: new vscode.ThemeIcon("server"),
          children: nodeItems,
        })
      );
    }
    return groups;
  }
}

module.exports = {
  WorkersProvider,
};
