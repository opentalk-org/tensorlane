"use strict";

const vscode = require("vscode");
const { SidebarItem } = require("./helpers");

class ConnectionsProvider {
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
    if (element) return [];

    const { doc, parsed } = this._runtime.getParsedActiveDoc();
    const conn = this._runtime.getActiveConnection(doc && doc.uri, parsed && parsed.project);

    let binaryInfo = this._runtime.getBinaryInfo();
    if (!binaryInfo.checkedAt || binaryInfo.bin !== conn.fgBin) {
      binaryInfo = await this._runtime.refreshBinaryVersion();
    }

    const items = [];

    // Active Profile
    items.push(
      new SidebarItem("Profile", vscode.TreeItemCollapsibleState.None, {
        description: conn.profileName,
        tooltip: `Active profile: ${conn.profileName}\nClick to switch or create a profile.`,
        iconPath: new vscode.ThemeIcon(
          "plug",
          new vscode.ThemeColor("charts.blue")
        ),
        contextValue: "tlane.connection.profile",
        command: { command: "tlane.switchProfile", title: "Switch Profile" },
      })
    );

    // Target Store / Cluster
    const targetLabel = conn.cluster ? "Cluster" : "Store";
    const targetVal = conn.cluster || conn.store || "(from .tlane or default)";
    items.push(
      new SidebarItem(targetLabel, vscode.TreeItemCollapsibleState.None, {
        description: targetVal,
        tooltip: `${targetLabel}: ${targetVal}${conn.project ? `\nProject: ${conn.project}` : ""}\nClick to configure store or cluster.`,
        iconPath: new vscode.ThemeIcon(conn.cluster ? "cloud" : "database"),
        contextValue: "tlane.connection.target",
        command: { command: "tlane.connectStore", title: "Connect Store / Cluster" },
      })
    );

    // Project (if set)
    if (conn.project) {
      items.push(
        new SidebarItem("Project", vscode.TreeItemCollapsibleState.None, {
          description: conn.project,
          tooltip: `Active project: ${conn.project}`,
          iconPath: new vscode.ThemeIcon("folder"),
          contextValue: "tlane.connection.project",
          command: { command: "tlane.connectStore", title: "Connect Store / Cluster" },
        })
      );
    }

    // Binary & Version
    items.push(
      new SidebarItem("Binary", vscode.TreeItemCollapsibleState.None, {
        description: binaryInfo.version,
        tooltip: `Path: ${conn.fgBin}\nVersion: ${binaryInfo.version}`,
        iconPath: new vscode.ThemeIcon(
          binaryInfo.ok ? "terminal" : "warning",
          binaryInfo.ok ? undefined : new vscode.ThemeColor("charts.yellow")
        ),
        contextValue: "tlane.connection.binary",
        command: { command: "tlane.openSettings", title: "Open Settings" },
      })
    );

    // 1-click quick actions
    items.push(
      new SidebarItem("Switch Profile…", vscode.TreeItemCollapsibleState.None, {
        iconPath: new vscode.ThemeIcon("arrow-swap"),
        command: { command: "tlane.switchProfile", title: "Switch Profile" },
      }),
      new SidebarItem("Connect Store / Cluster…", vscode.TreeItemCollapsibleState.None, {
        iconPath: new vscode.ThemeIcon("link"),
        command: { command: "tlane.connectStore", title: "Connect Store / Cluster" },
      }),
      new SidebarItem("Open Settings", vscode.TreeItemCollapsibleState.None, {
        iconPath: new vscode.ThemeIcon("settings-gear"),
        command: { command: "tlane.openSettings", title: "Open Settings" },
      }),
      new SidebarItem("Refresh All", vscode.TreeItemCollapsibleState.None, {
        iconPath: new vscode.ThemeIcon("refresh"),
        command: { command: "tlane.refreshSidebar", title: "Refresh All" },
      })
    );

    return items;
  }
}

module.exports = {
  ConnectionsProvider,
};
