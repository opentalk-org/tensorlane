"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");

const LANGUAGE_ID = "tlane";
const ACTIVE_PROFILE_KEY = "tlane.activeProfile";

// ---------------------------------------------------------------------------
// Formatting & Fallback Helpers
// ---------------------------------------------------------------------------

function formatCount(n) {
  if (n === null || n === undefined || Number.isNaN(Number(n))) return "";
  const num = Number(n);
  if (num >= 1e9) return `${(num / 1e9).toFixed(1)}B`;
  if (num >= 1e6) return `${(num / 1e6).toFixed(1)}M`;
  if (num >= 1e3) return `${(num / 1e3).toFixed(1)}k`;
  return String(num);
}

function formatBytes(bytes) {
  if (bytes === null || bytes === undefined || Number.isNaN(Number(bytes))) return "";
  const b = Number(bytes);
  if (b < 0) return "";
  if (b < 1024) return `${b} B`;
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
  if (b < 1024 * 1024 * 1024) return `${(b / (1024 * 1024)).toFixed(1)} MB`;
  return `${(b / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

function formatRelativeTime(ts) {
  if (!ts) return "";
  const parsed = typeof ts === "number" ? (ts < 1e12 ? ts * 1000 : ts) : Date.parse(String(ts));
  if (Number.isNaN(parsed)) return String(ts);
  const diffSec = Math.max(0, Math.floor((Date.now() - parsed) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`;
  return `${Math.floor(diffSec / 86400)}d ago`;
}

function shortId(id) {
  const s = String(id || "");
  return s.length > 10 ? s.slice(0, 10) : s;
}

function fallbackParseJsonRows(stdout) {
  const trimmed = (stdout || "").trim();
  if (!trimmed) return { columns: [], rows: [] };
  let rows = [];
  if (trimmed.startsWith("[")) {
    const parsed = JSON.parse(trimmed);
    if (Array.isArray(parsed)) rows = parsed;
  } else {
    for (const line of trimmed.split(/\r?\n/)) {
      const l = line.trim();
      if (!l) continue;
      if (l.startsWith("{")) {
        rows.push(JSON.parse(l));
      }
    }
  }
  const colSet = new Set();
  for (const r of rows) {
    if (r && typeof r === "object") {
      for (const k of Object.keys(r)) colSet.add(k);
    }
  }
  return { columns: Array.from(colSet), rows };
}

function isExecutableFile(p) {
  try {
    const st = fs.statSync(p);
    if (!st.isFile()) return false;
    fs.accessSync(p, fs.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

function fallbackResolveFgBinary(docUri) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const configured = (cfg.get("fgPath") || "fg").trim();
  if (configured && configured !== "fg") return configured;

  const folders = [];
  if (docUri && docUri.fsPath) folders.push(path.dirname(docUri.fsPath));
  for (const wf of vscode.workspace.workspaceFolders || []) {
    if (!folders.includes(wf.uri.fsPath)) folders.push(wf.uri.fsPath);
  }
  for (const root of folders) {
    for (const rel of ["target/release/fg", "target/debug/fg"]) {
      const cand = path.join(root, rel);
      if (isExecutableFile(cand)) return cand;
    }
  }
  for (const cand of [
    path.join(os.homedir(), ".local", "bin", "fg"),
    path.join(os.homedir(), ".cargo", "bin", "fg"),
    "/usr/local/bin/fg",
    "/usr/bin/fg",
  ]) {
    if (isExecutableFile(cand)) return cand;
  }
  return "fg";
}

function summarizePlanForNode(planState, nodeName) {
  if (!planState || !planState.report || !Array.isArray(planState.report.entries)) {
    return null;
  }
  let cached = 0;
  let stale = 0;
  let fresh = 0;
  const prefix = `${nodeName}.`;
  for (const entry of planState.report.entries) {
    if (!entry || typeof entry.node !== "string") continue;
    if (entry.node === nodeName || entry.node.startsWith(prefix)) {
      if (entry.status === "Cached") cached++;
      else if (entry.status === "StaleOp" || entry.status === "StaleRecipe") stale++;
      else if (entry.status === "New") fresh++;
    }
  }
  if (cached + stale + fresh === 0) return null;
  if (stale > 0) return { bucket: "stale", badge: "⟳ stale", detail: `${stale} stale · ${cached} cached` };
  if (fresh > 0) return { bucket: "fresh", badge: "✦ new", detail: `${fresh} new · ${cached} cached` };
  return { bucket: "cached", badge: "✓ cached", detail: `${cached} cached` };
}

function formatSinglePlanBadge(entry) {
  if (!entry) return "";
  switch (entry.status) {
    case "Cached":
      return "✓ cached";
    case "StaleOp":
    case "StaleRecipe":
      return "⟳ stale";
    case "New":
      return "✦ new";
    default:
      return "";
  }
}

function extractFirstErrorLine(err, stdout, stderr) {
  const raw = String(stderr || stdout || (err && err.message) || "command failed");
  const lines = raw
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter((l) => l && !/^(INFO|DEBUG|TRACE)\b/.test(l));
  return lines[0] || "command failed";
}

// ---------------------------------------------------------------------------
// Profile Normalization
// ---------------------------------------------------------------------------

function readConfiguredProfiles(docUri) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const raw = cfg.get("profiles");
  /** @type {Array<{ name: string, project?: string, store?: string, cluster?: string, fgPath?: string, builtin?: boolean }>} */
  const list = [
    {
      name: "local",
      project: (cfg.get("project") || "").trim(),
      store: (cfg.get("store") || "").trim(),
      cluster: (cfg.get("cluster") || "").trim(),
      fgPath: (cfg.get("fgPath") || "").trim(),
      builtin: true,
    },
  ];

  if (Array.isArray(raw)) {
    for (const item of raw) {
      if (item && typeof item === "object" && typeof item.name === "string" && item.name.trim()) {
        const name = item.name.trim();
        if (name === "local") continue;
        list.push({
          name,
          project: String(item.project || "").trim(),
          store: String(item.store || "").trim(),
          cluster: String(item.cluster || "").trim(),
          fgPath: String(item.fgPath || "").trim(),
        });
      }
    }
  } else if (raw && typeof raw === "object") {
    for (const [k, v] of Object.entries(raw)) {
      const name = String(k || "").trim();
      if (!name || name === "local" || !v || typeof v !== "object") continue;
      list.push({
        name,
        project: String(v.project || "").trim(),
        store: String(v.store || "").trim(),
        cluster: String(v.cluster || "").trim(),
        fgPath: String(v.fgPath || "").trim(),
      });
    }
  }
  return list;
}

// ---------------------------------------------------------------------------
// Tree Item Base
// ---------------------------------------------------------------------------

class SidebarItem extends vscode.TreeItem {
  constructor(label, collapsibleState = vscode.TreeItemCollapsibleState.None, data = {}) {
    super(label, collapsibleState);
    this.data = data;
    if (data.description !== undefined) this.description = data.description;
    if (data.tooltip !== undefined) this.tooltip = data.tooltip;
    if (data.iconPath !== undefined) this.iconPath = data.iconPath;
    if (data.contextValue !== undefined) this.contextValue = data.contextValue;
    if (data.command !== undefined) this.command = data.command;
  }
}

// ---------------------------------------------------------------------------
// Main Registration
// ---------------------------------------------------------------------------

/**
 * Registers the 4 Fieldgraph Activity Bar TreeDataProviders and associated commands.
 *
 * @param {vscode.ExtensionContext} context
 * @param {object} [helpers]
 */
function registerSidebar(context, helpers = {}) {
  const resolveFgBinBase = helpers.resolveFgBinary || fallbackResolveFgBinary;
  const parseTlaneDoc = helpers.parseTlaneDocument || null;
  const parseJsonRows = helpers.parseJsonRowsOutput || fallbackParseJsonRows;
  const errorChannel = vscode.window.createOutputChannel("Fieldgraph Errors");
  context.subscriptions.push(errorChannel);

  /** @type {vscode.TextDocument | null} */
  let lastTlaneDoc = null;
  /** @type {{ bin: string, version: string, ok: boolean, checkedAt: number }} */
  let binaryInfo = { bin: "", version: "checking…", ok: true, checkedAt: 0 };

  function getActiveTlaneDoc() {
    const active = vscode.window.activeTextEditor && vscode.window.activeTextEditor.document;
    if (active && active.languageId === LANGUAGE_ID && active.uri.scheme === "file") {
      lastTlaneDoc = active;
      return active;
    }
    if (lastTlaneDoc && !lastTlaneDoc.isClosed) {
      return lastTlaneDoc;
    }
    const found = vscode.workspace.textDocuments.find(
      (d) => d.languageId === LANGUAGE_ID && d.uri.scheme === "file"
    );
    if (found) {
      lastTlaneDoc = found;
      return found;
    }
    return null;
  }

  function getParsedActiveDoc() {
    const doc = getActiveTlaneDoc();
    if (!doc) return { doc: null, parsed: null };
    if (!parseTlaneDoc) return { doc, parsed: null };
    try {
      return { doc, parsed: parseTlaneDoc(doc.getText(), doc.uri.fsPath) };
    } catch {
      return { doc, parsed: null };
    }
  }

  function getActiveProfileName() {
    return context.workspaceState.get(ACTIVE_PROFILE_KEY, "local") || "local";
  }

  function getActiveConnection(docUri, parsedProject) {
    const uri = docUri || (getActiveTlaneDoc() && getActiveTlaneDoc().uri) || undefined;
    const profiles = readConfiguredProfiles(uri);
    const activeName = getActiveProfileName();
    const profile = profiles.find((p) => p.name === activeName) || profiles[0];

    const fgBin =
      (profile && profile.fgPath && profile.fgPath !== "fg" ? profile.fgPath : null) ||
      resolveFgBinBase(uri);

    const project =
      (profile && profile.project) || (parsedProject && parsedProject.name) || "";
    const cluster =
      (profile && profile.cluster) || (parsedProject && parsedProject.cluster) || "";
    const store = cluster
      ? ""
      : (profile && profile.store) || (parsedProject && parsedProject.store) || "";

    const args = [];
    if (project) args.push("--project", project);
    if (cluster) args.push("--cluster", cluster);
    else if (store) args.push("--store", store);

    const cwd =
      (uri && uri.fsPath ? path.dirname(uri.fsPath) : null) ||
      (vscode.workspace.workspaceFolders &&
        vscode.workspace.workspaceFolders[0] &&
        vscode.workspace.workspaceFolders[0].uri.fsPath) ||
      process.cwd();

    return {
      profileName: profile.name,
      profile,
      fgBin,
      project,
      store,
      cluster,
      args,
      cwd,
      hasLocation: Boolean(project || store || cluster),
    };
  }

  function execFg(args, opts = {}) {
    const { doc, parsed } = getParsedActiveDoc();
    const conn = getActiveConnection(doc && doc.uri, parsed && parsed.project);
    const fullArgs = opts.includeLocation === false ? args : [...args, ...conn.args];
    return new Promise((resolve) => {
      cp.execFile(
        conn.fgBin,
        fullArgs,
        {
          cwd: conn.cwd,
          timeout: opts.timeout || 15000,
          maxBuffer: 8 * 1024 * 1024,
          env: {
            ...process.env,
            ...(opts.jsonSql ? { FG_SQL_FORMAT: "json" } : {}),
          },
        },
        (err, stdout, stderr) => {
          resolve({ err, stdout: stdout || "", stderr: stderr || "", conn });
        }
      );
    });
  }

  async function querySqlRows(sql) {
    const res = await execFg(["sql", sql], { jsonSql: true });
    if (res.err) {
      return { ok: false, error: extractFirstErrorLine(res.err, res.stdout, res.stderr), rows: [] };
    }
    try {
      const parsed = parseJsonRows(res.stdout);
      return { ok: true, error: null, rows: parsed.rows || [], columns: parsed.columns || [] };
    } catch (e) {
      return { ok: false, error: `Invalid JSON: ${e.message}`, rows: [] };
    }
  }

  async function refreshBinaryVersion() {
    const { doc, parsed } = getParsedActiveDoc();
    const conn = getActiveConnection(doc && doc.uri, parsed && parsed.project);
    const res = await execFg(["--version"], { includeLocation: false, timeout: 4000 });
    if (res.err) {
      binaryInfo = {
        bin: conn.fgBin,
        version: res.err.code === "ENOENT" ? "not found" : extractFirstErrorLine(res.err, res.stdout, res.stderr),
        ok: false,
        checkedAt: Date.now(),
      };
    } else {
      binaryInfo = {
        bin: conn.fgBin,
        version: (res.stdout || res.stderr || "ok").trim().split(/\r?\n/)[0],
        ok: true,
        checkedAt: Date.now(),
      };
    }
    return binaryInfo;
  }

  // -------------------------------------------------------------------------
  // 1. Connections & Profiles TreeDataProvider
  // -------------------------------------------------------------------------

  class ConnectionsProvider {
    constructor() {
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

      const { doc, parsed } = getParsedActiveDoc();
      const conn = getActiveConnection(doc && doc.uri, parsed && parsed.project);

      if (!binaryInfo.checkedAt || binaryInfo.bin !== conn.fgBin) {
        await refreshBinaryVersion();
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

  // -------------------------------------------------------------------------
  // 2. Tables & Pipeline TreeDataProvider
  // -------------------------------------------------------------------------

  class TablesProvider {
    constructor() {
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
      if (typeof helpers.getPlanState === "function") return helpers.getPlanState(filePath);
      if (helpers.planCache && typeof helpers.planCache.get === "function") {
        return helpers.planCache.get(filePath) || null;
      }
      return null;
    }

    async getChildren(element) {
      const { doc, parsed } = getParsedActiveDoc();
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
          const schemaRes = await querySqlRows(`SELECT * FROM ${safeName} LIMIT 0`);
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
      const liveRes = await querySqlRows("SELECT name, kind, rows, bytes FROM fg.tables");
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

  // -------------------------------------------------------------------------
  // 3. Jobs & Errors TreeDataProvider
  // -------------------------------------------------------------------------

  class JobsProvider {
    constructor() {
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
        querySqlRows(
          "SELECT id, name, status, submitted, finished FROM fg.jobs ORDER BY submitted DESC LIMIT 20"
        ),
        querySqlRows("SELECT job, count(*) AS cnt FROM fg.errors GROUP BY job"),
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

  // -------------------------------------------------------------------------
  // 4. Workers & Cluster TreeDataProvider
  // -------------------------------------------------------------------------

  class WorkersProvider {
    constructor() {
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
        querySqlRows("SELECT name, host, cpu, gpu, memory, status, reason FROM fg.workers"),
        querySqlRows(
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

  // -------------------------------------------------------------------------
  // Instantiate & Register Views
  // -------------------------------------------------------------------------

  const connectionsProvider = new ConnectionsProvider();
  const tablesProvider = new TablesProvider();
  const jobsProvider = new JobsProvider();
  const workersProvider = new WorkersProvider();

  function refreshConnections() {
    binaryInfo.checkedAt = 0;
    connectionsProvider.refresh();
  }
  function refreshTables() {
    tablesProvider.refresh();
  }
  function refreshJobs() {
    jobsProvider.refresh();
  }
  function refreshWorkers() {
    workersProvider.refresh();
  }
  function refreshAll() {
    refreshConnections();
    refreshTables();
    refreshJobs();
    refreshWorkers();
    const doc = getActiveTlaneDoc();
    if (doc && typeof helpers.runFgPlan === "function") {
      helpers.runFgPlan(doc);
    }
  }

  context.subscriptions.push(
    vscode.window.registerTreeDataProvider("tlane.connectionsView", connectionsProvider),
    vscode.window.registerTreeDataProvider("tlane.tablesView", tablesProvider),
    vscode.window.registerTreeDataProvider("tlane.jobsView", jobsProvider),
    vscode.window.registerTreeDataProvider("tlane.workersView", workersProvider)
  );

  // -------------------------------------------------------------------------
  // Sidebar Commands
  // -------------------------------------------------------------------------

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

  // Auto-refresh Tables view when active .tlane editor or configuration changes
  context.subscriptions.push(
    vscode.window.onDidChangeActiveTextEditor((editor) => {
      if (editor && editor.document.languageId === LANGUAGE_ID) {
        lastTlaneDoc = editor.document;
        refreshTables();
        refreshConnections();
      }
    }),
    vscode.workspace.onDidSaveTextDocument((doc) => {
      if (doc.languageId === LANGUAGE_ID) {
        refreshTables();
      }
    }),
    vscode.workspace.onDidChangeConfiguration((e) => {
      if (e.affectsConfiguration("tlane")) {
        refreshAll();
      }
    })
  );

  return {
    refreshAll,
    refreshConnections,
    refreshTables,
    refreshJobs,
    refreshWorkers,
    getActiveConnection,
    providers: {
      connectionsProvider,
      tablesProvider,
      jobsProvider,
      workersProvider,
    },
  };
}

module.exports = {
  registerSidebar,
};
