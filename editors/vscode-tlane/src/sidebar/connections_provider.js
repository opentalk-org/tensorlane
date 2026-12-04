"use strict";

const vscode = require("vscode");
const path = require("path");
const { SidebarItem } = require("./helpers");
const { getStatusForFile, inferStoreKind } = require("../core/status_cache");

function formatShortStore(store, trunDir) {
  if (!store) return "";
  if (/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(store)) return store;
  if (trunDir) {
    const rel = path.relative(trunDir, store);
    if (rel && !rel.startsWith("..") && !path.isAbsolute(rel)) return rel;
  }
  return path.basename(store) || store;
}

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
    const runCtx = conn.runCtx;

    let binaryInfo = this._runtime.getBinaryInfo();
    if (!binaryInfo.checkedAt || binaryInfo.bin !== conn.fgBin) {
      binaryInfo = await this._runtime.refreshBinaryVersion();
    }

    const items = [];

    if (runCtx && runCtx.trunPath) {
      const status = await getStatusForFile(runCtx.trunPath);
      const storeKind = String(
        (status && status.ok && status.report && status.report.store_kind) ||
          inferStoreKind(runCtx.store, runCtx.cluster)
      ).toUpperCase();
      const targetText = runCtx.cluster || formatShortStore(runCtx.store, runCtx.trunDir);

      let statusPill = `[${storeKind}]`;
      let statusTooltip = null;
      if (status && status.ok && status.counts) {
        const c = status.counts;
        const countParts = [`✓ ${c.inSync}`, `⚠ ${c.stale}`, `✦ ${c.notRun}`];
        if (c.orphans > 0) {
          countParts.push(`👻 ${c.orphans} orphan${c.orphans === 1 ? "" : "s"}`);
        }
        statusPill = `[${storeKind}] ${countParts.join(" · ")}`;
        statusTooltip = `Status: ${countParts.join(" · ")}`;
      }

      const descParts = [statusPill, runCtx.project, targetText].filter(Boolean);
      const tooltipLines = [
        `Manifest: ${runCtx.trunPath}`,
        `Mode: ${runCtx.mode === "pinned" ? "Pinned .trun" : "Auto-following active file"}`,
        `Environment: [${storeKind}]`,
        statusTooltip,
        runCtx.project ? `Project: ${runCtx.project}` : null,
        runCtx.cluster ? `Cluster: ${runCtx.cluster}` : runCtx.store ? `Store: ${runCtx.store}` : null,
        runCtx.varFiles && runCtx.varFiles.length > 0
          ? `Vars: ${runCtx.varFiles.map((f) => path.basename(f)).join(", ")}`
          : null,
        `Binary: ${conn.fgBin} (${binaryInfo.version})`,
        "Click to switch .trun manifest or connect a remote cluster.",
      ].filter(Boolean);

      items.push(
        new SidebarItem(runCtx.trunName, vscode.TreeItemCollapsibleState.None, {
          description: descParts.join(" · "),
          tooltip: tooltipLines.join("\n"),
          iconPath: new vscode.ThemeIcon(
            runCtx.mode === "pinned" ? "pin" : "file-code",
            new vscode.ThemeColor(runCtx.mode === "pinned" ? "charts.green" : "charts.blue")
          ),
          contextValue: "tlane.manifest",
          command: { command: "tlane.switchManifest", title: "Switch .trun / Connect" },
        })
      );

      for (const runName of runCtx.runs || []) {
        items.push(
          new SidebarItem(runName, vscode.TreeItemCollapsibleState.None, {
            tooltip: `Run target: ${runName}\nfg run ${runCtx.trunPath}::${runName}\nClick to run in background.`,
            iconPath: new vscode.ThemeIcon("play", new vscode.ThemeColor("charts.green")),
            contextValue: "tlane.runTarget",
            filePath: runCtx.trunPath,
            target: runName,
            command: {
              command: "tlane.runTarget",
              title: `Run ${runName}`,
              arguments: [{ filePath: runCtx.trunPath, target: runName }],
            },
          })
        );
      }
      return items;
    }

    if (runCtx && runCtx.mode === "manual") {
      const storeKind = inferStoreKind(runCtx.store, runCtx.cluster);
      const targetVal = runCtx.cluster || runCtx.store || "(unconfigured)";
      const descParts = [`[${storeKind}]`, runCtx.project, targetVal].filter(Boolean);
      items.push(
        new SidebarItem(runCtx.cluster ? "Remote Cluster" : "Manual Store", vscode.TreeItemCollapsibleState.None, {
          description: descParts.join(" · "),
          tooltip: [
            runCtx.cluster ? `Cluster: ${runCtx.cluster}` : `Store: ${runCtx.store}`,
            runCtx.project ? `Project: ${runCtx.project}` : null,
            `Binary: ${conn.fgBin} (${binaryInfo.version})`,
            "Click to switch .trun or reset to auto-follow.",
          ]
            .filter(Boolean)
            .join("\n"),
          iconPath: new vscode.ThemeIcon(runCtx.cluster ? "cloud" : "database", new vscode.ThemeColor("charts.purple")),
          contextValue: "tlane.manifest.manual",
          command: { command: "tlane.switchManifest", title: "Switch .trun / Connect" },
        })
      );
      return items;
    }

    items.push(
      new SidebarItem("No .trun found — Click to Connect", vscode.TreeItemCollapsibleState.None, {
        tooltip: `No .trun manifest discovered in workspace.\nBinary: ${conn.fgBin} (${binaryInfo.version})\nClick to connect a store or cluster.`,
        iconPath: new vscode.ThemeIcon("plug"),
        contextValue: "tlane.manifest.empty",
        command: { command: "tlane.switchManifest", title: "Switch .trun / Connect" },
      })
    );
    return items;
  }
}

module.exports = {
  ConnectionsProvider,
};
