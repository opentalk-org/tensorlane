"use strict";

const vscode = require("vscode");
const {
  SidebarItem,
  formatCount,
  formatBytes,
  summarizePlanForNode,
  formatSinglePlanBadge,
} = require("./helpers");
const { getStatusForFile } = require("../core/status_cache");
const { resolveGlobalTableName, quoteSqlIdent } = require("../core/fg_cli");

function formatStatusEntryBadge(entry) {
  if (!entry || !entry.bucket) return null;
  if (entry.bucket === "InSync") {
    return { badge: "✓", label: "In Sync", color: "charts.green" };
  }
  if (entry.bucket === "Stale") {
    return { badge: "⚠", label: "Stale", color: "charts.orange" };
  }
  if (entry.bucket === "NotRun") {
    return { badge: "✦", label: "Not Run", color: "charts.blue" };
  }
  return null;
}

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
      if (tableName) {
        const schemaRes = await this._runtime.querySqlRows(`SELECT * FROM ${quoteSqlIdent(tableName)} LIMIT 0`);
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

    // Root level: merge active .tlane AST + live `fg.tables` + `fg status` + `fg plan`
    const [liveRes, statusState] = await Promise.all([
      this._runtime.querySqlRows("SELECT name, kind, rows, bytes FROM fg.tables"),
      getStatusForFile(filePath),
    ]);
    const liveByName = new Map();
    if (liveRes.ok) {
      for (const r of liveRes.rows) {
        if (r && r.name) liveByName.set(String(r.name), r);
      }
    }
    const statusByName = statusState && statusState.ok ? statusState.byName : null;
    const orphans =
      statusState && statusState.ok && statusState.report && Array.isArray(statusState.report.orphans)
        ? statusState.report.orphans
        : [];
    const orphanNames = new Set(orphans.map((o) => o && o.name).filter(Boolean));

    const rootItems = [];
    const seenNames = new Set();
    const actorItems = [];
    const valueItems = [];

    if (parsed && Array.isArray(parsed.letList)) {
      for (const item of parsed.letList) {
        if (item.kind === "table" || item.kind === "view") {
          const globalName = doc ? resolveGlobalTableName(doc.uri, parsed, item.name) : item.name;
          seenNames.add(item.name);
          seenNames.add(globalName);
          const live = liveByName.get(globalName) || liveByName.get(item.name);
          const stEntry = statusByName
            ? statusByName.get(globalName) || statusByName.get(item.name)
            : null;
          const stBadge = formatStatusEntryBadge(stEntry);
          const planSummary = summarizePlanForNode(planState, item.name, globalName);
          const rowsVal =
            stEntry && stEntry.rows !== null && stEntry.rows !== undefined
              ? stEntry.rows
              : live && live.rows !== undefined && live.rows !== null
                ? live.rows
                : null;
          const bytesVal =
            stEntry && stEntry.bytes !== null && stEntry.bytes !== undefined
              ? stEntry.bytes
              : live
                ? live.bytes
                : null;

          const descParts = [];
          if (stBadge) descParts.push(stBadge.badge);
          if (rowsVal !== null) descParts.push(`${formatCount(rowsVal)} rows`);
          if (!stBadge && planSummary) descParts.push(planSummary.badge);
          else if (descParts.length === 0 && item.tier) descParts.push(item.tier);

          const hasCols = Array.isArray(item.columns) && item.columns.length > 0;
          const iconColor = stBadge
            ? new vscode.ThemeColor(stBadge.color)
            : planSummary && planSummary.bucket === "stale"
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
                tableName: globalName,
                localName: item.name,
                columns: item.columns || [],
                filePath,
                description: descParts.join(" · "),
                tooltip: [
                  `${item.kind}: ${item.name}${globalName !== item.name ? ` (${globalName})` : ""} (${item.tierLabel || item.tier || ""})`,
                  stBadge ? `Status: ${stBadge.badge} ${stBadge.label}` : null,
                  stEntry && stEntry.reason ? `Reason: ${stEntry.reason}` : null,
                  stEntry && stEntry.job ? `Job: ${stEntry.job}` : null,
                  !stBadge && planSummary ? `Plan: ${planSummary.detail}` : null,
                  rowsVal !== null || bytesVal !== null
                    ? `Store: ${rowsVal ?? "?"} rows · ${formatBytes(bytesVal)}`
                    : null,
                  "Click to open in Data Explorer; expand for columns.",
                ]
                  .filter(Boolean)
                  .join("\n"),
                iconPath: new vscode.ThemeIcon(
                  item.kind === "view" ? "eye" : "table",
                  iconColor
                ),
                contextValue: "tlane.table",
                command: {
                  command: "fieldgraph.openDataExplorer",
                  title: "Open in Data Explorer",
                  arguments: [
                    {
                      filePath,
                      target: globalName,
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
    }

    // Live store tables not declared in the active .tlane file (excluding orphans)
    for (const [name, live] of liveByName.entries()) {
      if (seenNames.has(name) || orphanNames.has(name)) continue;
      const stEntry = statusByName ? statusByName.get(name) : null;
      const stBadge = formatStatusEntryBadge(stEntry);
      const rowsVal =
        stEntry && stEntry.rows !== null && stEntry.rows !== undefined
          ? stEntry.rows
          : live.rows;
      const descParts = [];
      if (stBadge) descParts.push(stBadge.badge);
      if (rowsVal !== undefined && rowsVal !== null) {
        descParts.push(`${formatCount(rowsVal)} rows`);
      } else if (live.kind) {
        descParts.push(live.kind);
      }
      rootItems.push(
        new SidebarItem(name, vscode.TreeItemCollapsibleState.Collapsed, {
          type: "table",
          tableName: name,
          columns: [],
          filePath,
          description: descParts.join(" · "),
          tooltip: [
            `Live store ${live.kind || "table"}: ${name}`,
            stBadge ? `Status: ${stBadge.badge} ${stBadge.label}` : null,
            stEntry && stEntry.reason ? `Reason: ${stEntry.reason}` : null,
            `Rows: ${rowsVal ?? "?"} · Size: ${formatBytes(live.bytes)}`,
            "Click to open in Data Explorer.",
          ]
            .filter(Boolean)
            .join("\n"),
          iconPath: new vscode.ThemeIcon(
            live.kind === "view" ? "eye" : "database",
            stBadge ? new vscode.ThemeColor(stBadge.color) : undefined
          ),
          contextValue: "tlane.table",
          command: {
            command: "fieldgraph.openDataExplorer",
            title: "Open in Data Explorer",
            arguments: [{ filePath, target: name, columns: [] }],
          },
        })
      );
    }

    if (orphans.length > 0) {
      const orphanItems = orphans.map((orphan) => {
        const oDesc = [];
        if (orphan.rows !== null && orphan.rows !== undefined) {
          oDesc.push(`${formatCount(orphan.rows)} rows`);
        }
        const oBytes = formatBytes(orphan.bytes);
        if (oBytes) oDesc.push(oBytes);
        return new SidebarItem(orphan.name, vscode.TreeItemCollapsibleState.None, {
          type: "orphan",
          tableName: orphan.name,
          filePath,
          description: oDesc.join(" · "),
          tooltip: [
            `Orphan ${orphan.kind || "table"}: ${orphan.name}`,
            orphan.reason || "Exists in store but not in manifest",
            orphan.rows !== null && orphan.rows !== undefined
              ? `Rows: ${orphan.rows} · Size: ${oBytes || "?"}`
              : null,
            orphan.job ? `Job: ${orphan.job}` : null,
            "Click to open in Data Explorer.",
          ]
            .filter(Boolean)
            .join("\n"),
          iconPath: new vscode.ThemeIcon("database", new vscode.ThemeColor("charts.yellow")),
          contextValue: "tlane.orphan",
          command: {
            command: "fieldgraph.openDataExplorer",
            title: "Open in Data Explorer",
            arguments: [{ filePath, target: orphan.name, columns: [] }],
          },
        });
      });
      rootItems.push(
        new SidebarItem("Orphans (in store only)", vscode.TreeItemCollapsibleState.Collapsed, {
          type: "group",
          description: String(orphanItems.length),
          tooltip: `${orphanItems.length} table(s) exist in the store but not in the manifest.`,
          iconPath: new vscode.ThemeIcon("warning", new vscode.ThemeColor("charts.yellow")),
          children: orphanItems,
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
