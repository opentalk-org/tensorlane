"use strict";

const vscode = require("vscode");
const {
  SidebarItem,
  formatCount,
  formatBytes,
  summarizePlanForNode,
  formatSinglePlanBadge,
} = require("./helpers");

class TablesProvider {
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

  getPlanState(filePath) {
    if (!filePath) return null;
    const { helpers } = this._runtime;
    if (typeof helpers.getPlanState === "function") return helpers.getPlanState(filePath);
    if (helpers.planCache && typeof helpers.planCache.get === "function") {
      return helpers.planCache.get(filePath) || null;
    }
    return null;
  }

  async getChildren(element) {
    const { doc, parsed } = this._runtime.getParsedActiveDoc();
    const filePath = doc ? doc.uri.fsPath : null;
    const planState = this.getPlanState(filePath);

    // Expanding a table -> show typed columns
    if (element && element.data && element.data.type === "table") {
      const { tableName, columns, filePath: tblFilePath } = element.data;
      const colItems = [];

      if (Array.isArray(columns) && columns.length > 0) {
        for (const col of columns) {
          const typeText = col.typeStr
            ? `: ${col.typeStr}`
            : col.tier
              ? ` ${col.tier}`
              : "";
          const colPlanEntry =
            planState && planState.byNode
              ? planState.byNode.get(`${tableName}.${col.name}`)
              : null;
          const badge = formatSinglePlanBadge(colPlanEntry);
          const descParts = [];
          if (typeText) descParts.push(typeText.trim());
          if (badge) descParts.push(badge);

          colItems.push(
            new SidebarItem(col.name, vscode.TreeItemCollapsibleState.None, {
              description: descParts.join(" · "),
              tooltip: `${tableName}.${col.name}${typeText}${col.sourceLine ? `\n${col.sourceLine}` : ""}`,
              iconPath: new vscode.ThemeIcon(
                col.kind === "field" ? "symbol-field" : "symbol-property"
              ),
              contextValue: "tlane.column",
              command:
                tblFilePath && col.nameRange
                  ? {
                      command: "tlane.revealRange",
                      title: "Go to Column",
                      arguments: [{ filePath: tblFilePath, range: col.nameRange }],
                    }
                  : undefined,
            })
          );
        }
        return colItems;
      }

      // Fallback: query live schema for store-only table if no .tlane columns
      const safeName = String(tableName).replace(/[^A-Za-z0-9_]/g, "");
      if (safeName) {
        const schemaRes = await this._runtime.querySqlRows(`SELECT * FROM ${safeName} LIMIT 0`);
        if (schemaRes.ok && schemaRes.columns.length > 0) {
          return schemaRes.columns.map(
            (c) =>
              new SidebarItem(c, vscode.TreeItemCollapsibleState.None, {
                iconPath: new vscode.ThemeIcon("symbol-field"),
                contextValue: "tlane.column",
              })
          );
        }
      }
      return [
        new SidebarItem("No columns declared", vscode.TreeItemCollapsibleState.None, {
          iconPath: new vscode.ThemeIcon("info"),
        }),
      ];
    }

    // Expanding a group (Actors & Loops / Values / Run Targets)
    if (element && element.data && element.data.type === "group") {
      return element.data.children || [];
    }

    // Root level: merge active .tlane AST + live `fg.tables` + `fg plan`
    const liveRes = await this._runtime.querySqlRows("SELECT name, kind, rows, bytes FROM fg.tables");
    const liveByName = new Map();
    if (liveRes.ok) {
      for (const r of liveRes.rows) {
        if (r && r.name) liveByName.set(String(r.name), r);
      }
    }

    const rootItems = [];
    const seenNames = new Set();
    const actorItems = [];
    const valueItems = [];
    const runItems = [];

    if (parsed && Array.isArray(parsed.letList)) {
      for (const item of parsed.letList) {
        if (item.kind === "table" || item.kind === "view") {
          seenNames.add(item.name);
          const live = liveByName.get(item.name);
          const planSummary = summarizePlanForNode(planState, item.name);
          const descParts = [];
          if (planSummary) descParts.push(planSummary.badge);
          else if (item.tier) descParts.push(item.tier);

          if (live) {
            if (live.rows !== undefined && live.rows !== null) {
              descParts.push(`${formatCount(live.rows)} rows`);
            }
            if (live.bytes !== undefined && live.bytes !== null && Number(live.bytes) > 0) {
              descParts.push(formatBytes(live.bytes));
            }
          }

          const hasCols = Array.isArray(item.columns) && item.columns.length > 0;
          const iconColor =
            planSummary && planSummary.bucket === "stale"
              ? new vscode.ThemeColor("charts.orange")
              : planSummary && planSummary.bucket === "fresh"
                ? new vscode.ThemeColor("charts.blue")
                : planSummary && planSummary.bucket === "cached"
                  ? new vscode.ThemeColor("charts.green")
                  : undefined;

          rootItems.push(
            new SidebarItem(
              item.name,
              hasCols
                ? vscode.TreeItemCollapsibleState.Collapsed
                : vscode.TreeItemCollapsibleState.None,
              {
                type: "table",
                tableName: item.name,
                columns: item.columns || [],
                filePath,
                description: descParts.join(" · "),
                tooltip: [
                  `${item.kind}: ${item.name} (${item.tierLabel || item.tier || ""})`,
                  planSummary ? `Plan: ${planSummary.detail}` : null,
                  live ? `Store: ${live.rows ?? "?"} rows · ${formatBytes(live.bytes)}` : null,
                  "Click to preview table; expand for columns.",
                ]
                  .filter(Boolean)
                  .join("\n"),
                iconPath: new vscode.ThemeIcon(
                  item.kind === "view" ? "eye" : "table",
                  iconColor
                ),
                contextValue: "tlane.table",
                command: {
                  command: "tlane.previewTable",
                  title: "Inspect Table",
                  arguments: [
                    {
                      filePath,
                      target: item.name,
                      columns: (item.columns || []).map((c) => c.name),
                    },
                  ],
                },
              }
            )
          );
        } else if (item.kind === "actor" || item.kind === "loop") {
          actorItems.push(
            new SidebarItem(item.name, vscode.TreeItemCollapsibleState.None, {
              description: item.kind,
              tooltip: item.sourceLine || `${item.kind} ${item.name}`,
              iconPath: new vscode.ThemeIcon(item.kind === "actor" ? "hubot" : "sync"),
              contextValue: `tlane.${item.kind}`,
              command:
                filePath && item.nameRange
                  ? {
                      command: "tlane.revealRange",
                      title: "Go to Definition",
                      arguments: [{ filePath, range: item.nameRange }],
                    }
                  : undefined,
            })
          );
        } else {
          valueItems.push(
            new SidebarItem(item.name, vscode.TreeItemCollapsibleState.None, {
              description: item.tier || "value",
              tooltip: item.sourceLine || `let ${item.name}`,
              iconPath: new vscode.ThemeIcon("symbol-constant"),
              contextValue: "tlane.value",
              command:
                filePath && item.nameRange
                  ? {
                      command: "tlane.revealRange",
                      title: "Go to Definition",
                      arguments: [{ filePath, range: item.nameRange }],
                    }
                  : undefined,
            })
          );
        }
      }

      if (Array.isArray(parsed.runs)) {
        for (const r of parsed.runs) {
          runItems.push(
            new SidebarItem(r.name, vscode.TreeItemCollapsibleState.None, {
              description: "run",
              tooltip: `${r.sourceLine || `run ${r.name}`}\nClick to jump to definition.`,
              iconPath: new vscode.ThemeIcon("play", new vscode.ThemeColor("charts.green")),
              contextValue: "tlane.runTarget",
              filePath,
              target: r.name,
              command:
                filePath && r.nameRange
                  ? {
                      command: "tlane.revealRange",
                      title: "Go to Run Target",
                      arguments: [{ filePath, range: r.nameRange }],
                    }
                  : undefined,
            })
          );
        }
      }
    }

    // Live store tables not declared in the active .tlane file
    for (const [name, live] of liveByName.entries()) {
      if (seenNames.has(name)) continue;
      const descParts = [live.kind || "table"];
      if (live.rows !== undefined && live.rows !== null) {
        descParts.push(`${formatCount(live.rows)} rows`);
      }
      if (live.bytes !== undefined && live.bytes !== null && Number(live.bytes) > 0) {
        descParts.push(formatBytes(live.bytes));
      }
      rootItems.push(
        new SidebarItem(name, vscode.TreeItemCollapsibleState.Collapsed, {
          type: "table",
          tableName: name,
          columns: [],
          filePath,
          description: descParts.join(" · "),
          tooltip: `Live store ${live.kind || "table"}: ${name}\nRows: ${live.rows ?? "?"} · Size: ${formatBytes(live.bytes)}`,
          iconPath: new vscode.ThemeIcon("database"),
          contextValue: "tlane.table",
          command: {
            command: "tlane.previewTable",
            title: "Inspect Table",
            arguments: [{ filePath, target: name, columns: [] }],
          },
        })
      );
    }

    if (runItems.length > 0) {
      rootItems.push(
        new SidebarItem("Run Targets", vscode.TreeItemCollapsibleState.Collapsed, {
          type: "group",
          description: String(runItems.length),
          iconPath: new vscode.ThemeIcon("run-all"),
          children: runItems,
        })
      );
    }
    if (actorItems.length > 0) {
      rootItems.push(
        new SidebarItem("Actors & Loops", vscode.TreeItemCollapsibleState.Collapsed, {
          type: "group",
          description: String(actorItems.length),
          iconPath: new vscode.ThemeIcon("circuit-board"),
          children: actorItems,
        })
      );
    }
    if (valueItems.length > 0) {
      rootItems.push(
        new SidebarItem("Values", vscode.TreeItemCollapsibleState.Collapsed, {
          type: "group",
          description: String(valueItems.length),
          iconPath: new vscode.ThemeIcon("symbol-variable"),
          children: valueItems,
        })
      );
    }

    if (rootItems.length === 0) {
      const msg = !doc && !liveRes.ok
        ? "Open a .tlane file or connect a store"
        : liveRes.ok
          ? "No tables found"
          : `Store offline (${liveRes.error})`;
      rootItems.push(
        new SidebarItem(msg, vscode.TreeItemCollapsibleState.None, {
          iconPath: new vscode.ThemeIcon("info"),
        })
      );
    }

    return rootItems;
  }
}

module.exports = {
  TablesProvider,
};
