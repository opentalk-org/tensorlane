"use strict";

const vscode = require("vscode");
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

function summarizePlanForNode(planState, nodeName, globalName) {
  if (!planState || !planState.report || !Array.isArray(planState.report.entries)) {
    return null;
  }
  let cached = 0;
  let stale = 0;
  let fresh = 0;
  const names = [globalName, nodeName].filter(Boolean);
  for (const entry of planState.report.entries) {
    if (!entry || typeof entry.node !== "string") continue;
    if (names.some((n) => entry.node === n || entry.node.startsWith(`${n}.`))) {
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

module.exports = {
  LANGUAGE_ID,
  ACTIVE_PROFILE_KEY,
  formatCount,
  formatBytes,
  formatRelativeTime,
  shortId,
  fallbackParseJsonRows,
  isExecutableFile,
  fallbackResolveFgBinary,
  summarizePlanForNode,
  formatSinglePlanBadge,
  extractFirstErrorLine,
  readConfiguredProfiles,
  SidebarItem,
};
