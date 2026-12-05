"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");
const { getActiveRunContext } = require("../sidebar/trun_resolver");

/** @type {Map<string, { mtimeMs: number, text: string }>} */
const fileCache = new Map();

/** @type {string | null} */
let cachedWhichFg = null;

function readTextCached(filePath) {
  try {
    const stat = fs.statSync(filePath);
    const cached = fileCache.get(filePath);
    if (cached && cached.mtimeMs === stat.mtimeMs) {
      return cached.text;
    }
    const text = fs.readFileSync(filePath, "utf8");
    fileCache.set(filePath, { mtimeMs: stat.mtimeMs, text });
    return text;
  } catch {
    return null;
  }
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

/**
 * Permanently avoids the bash `fg` job-control builtin by resolving an
 * absolute filesystem path to the Fieldgraph `fg` binary.
 */
function resolveFgBinary(docUri) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const configured = (cfg.get("fgPath") || "fg").trim();

  if (configured && configured !== "fg") {
    if (path.isAbsolute(configured)) {
      return configured;
    }
    const folder = docUri ? vscode.workspace.getWorkspaceFolder(docUri) : undefined;
    if (folder) {
      const candidate = path.join(folder.uri.fsPath, configured);
      if (isExecutableFile(candidate)) return candidate;
    }
    return configured;
  }

  // 1. Walk up from docUri and workspace folders for target/{release,debug}/fg
  const folders = [];
  if (docUri && docUri.fsPath) {
    let dir = path.dirname(docUri.fsPath);
    for (let i = 0; i < 6; i++) {
      if (!folders.includes(dir)) folders.push(dir);
      const parent = path.dirname(dir);
      if (parent === dir) break;
      dir = parent;
    }
    const wf = vscode.workspace.getWorkspaceFolder(docUri);
    if (wf && !folders.includes(wf.uri.fsPath)) folders.push(wf.uri.fsPath);
  }
  for (const wf of vscode.workspace.workspaceFolders || []) {
    if (!folders.includes(wf.uri.fsPath)) folders.push(wf.uri.fsPath);
  }
  for (const root of folders) {
    for (const rel of ["target/release/fg", "target/debug/fg"]) {
      const candidate = path.join(root, rel);
      if (isExecutableFile(candidate)) return candidate;
    }
  }

  // 2. Standard install locations
  const stdCandidates = [
    path.join(os.homedir(), ".local", "bin", "fg"),
    path.join(os.homedir(), ".cargo", "bin", "fg"),
    "/usr/local/bin/fg",
    "/usr/bin/fg",
  ];
  for (const c of stdCandidates) {
    if (isExecutableFile(c)) return c;
  }

  // 3. `which -a fg`, ignoring shell builtins (must start with `/`)
  if (cachedWhichFg && isExecutableFile(cachedWhichFg)) {
    return cachedWhichFg;
  }
  try {
    const out = cp.execFileSync("which", ["-a", "fg"], {
      encoding: "utf8",
      timeout: 2000,
      stdio: ["ignore", "pipe", "ignore"],
    });
    for (const line of out.split(/\r?\n/)) {
      const trimmed = line.trim();
      if (trimmed.startsWith("/") && isExecutableFile(trimmed)) {
        cachedWhichFg = trimmed;
        return trimmed;
      }
    }
  } catch {
    // ignore
  }

  return "fg";
}

function resolveLocationArgs(docUri, parsedProject, includeFileFallback) {
  const runCtx = getActiveRunContext(docUri && docUri.fsPath);
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const cfgProject = (cfg.get("project") || "").trim();
  const cfgStore = (cfg.get("store") || "").trim();
  const cfgCluster = (cfg.get("cluster") || "").trim();

  let project = "";
  let cluster = "";
  let store = "";

  if (runCtx && runCtx.mode === "manual") {
    project = runCtx.project || "";
    cluster = runCtx.cluster || "";
    store = cluster ? "" : runCtx.store || "";
  } else if (runCtx && runCtx.mode === "pinned") {
    project = runCtx.project || cfgProject || (includeFileFallback && parsedProject && parsedProject.name) || "";
    cluster = runCtx.cluster || cfgCluster || (includeFileFallback && parsedProject && parsedProject.cluster) || "";
    store = cluster
      ? ""
      : runCtx.store || cfgStore || (includeFileFallback && parsedProject && parsedProject.store) || "";
  } else {
    const trunProject = (runCtx && runCtx.project) || "";
    const trunCluster = (runCtx && runCtx.cluster) || "";
    const trunStore = (runCtx && runCtx.store) || "";
    const stemFallback =
      (runCtx && runCtx.trunPath && path.basename(runCtx.trunPath, path.extname(runCtx.trunPath))) ||
      (docUri && docUri.fsPath && path.basename(docUri.fsPath, path.extname(docUri.fsPath))) ||
      "";
    project =
      cfgProject ||
      trunProject ||
      (includeFileFallback && parsedProject && parsedProject.name) ||
      stemFallback;
    cluster = cfgCluster || trunCluster || (includeFileFallback && parsedProject && parsedProject.cluster) || "";
    store = cluster
      ? ""
      : cfgStore || trunStore || (includeFileFallback && parsedProject && parsedProject.store) || "";
  }

  const args = [];
  if (project) args.push("--project", project);
  if (cluster) {
    args.push("--cluster", cluster);
  } else if (store) {
    args.push("--store", store);
  }
  return {
    args,
    hasLocation: Boolean(project || store || cluster),
    project,
    store,
    cluster,
    trunPath: (runCtx && runCtx.trunPath) || null,
  };
}

function resolveRelativeTlane(baseDir, rawPath) {
  const cleaned = rawPath.replace(/^["']|["']$/g, "");
  const candidates = [
    path.resolve(baseDir, cleaned),
    path.resolve(baseDir, cleaned + ".tlane"),
    path.resolve(baseDir, cleaned + ".lane"),
    path.resolve(baseDir, cleaned + ".trun"),
    path.resolve(baseDir, cleaned + ".tvar"),
  ];
  for (const c of candidates) {
    if (fs.existsSync(c) && fs.statSync(c).isFile()) {
      return c;
    }
  }
  return null;
}

function quoteSqlIdent(name) {
  const s = String(name || "");
  if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(s)) return s;
  return `"${s.replace(/"/g, '""')}"`;
}

function resolveGlobalTableName(docUri, parsed, localName) {
  const raw = String(localName || "").trim();
  if (!raw || raw.startsWith("fg.") || raw.split(".").length >= 3) return raw;
  const loc = resolveLocationArgs(docUri, parsed && parsed.project, true);
  const project = loc.project || (parsed && parsed.project && parsed.project.name) || "";
  const ns = (parsed && parsed.namespace) || (docUri && docUri.fsPath ? path.basename(docUri.fsPath, path.extname(docUri.fsPath)) : "main") || "main";
  if (!project) return raw;
  if (raw.includes(".")) return `${project}.${raw}`;
  return `${project}.${ns}.${raw}`;
}

function expandSqlShorthand(rawQuery, tableName) {
  const q = (rawQuery || "").trim();
  const ref = quoteSqlIdent(tableName);
  if (!q) return `SELECT * FROM ${ref} LIMIT 100`;
  if (/^(WHERE|ORDER\s+BY)\b/i.test(q)) {
    const hasLimit = /\bLIMIT\s+\d+\b/i.test(q);
    return `SELECT * FROM ${ref} ${q}${hasLimit ? "" : " LIMIT 100"}`;
  }
  if (/^LIMIT\s+\d+\b/i.test(q)) {
    return `SELECT * FROM ${ref} ${q}`;
  }
  return q;
}

function parseJsonRowsOutput(stdout) {
  const trimmed = (stdout || "").trim();
  if (!trimmed) return { columns: [], rows: [] };

  let rows = null;
  try {
    const parsed = JSON.parse(trimmed);
    if (Array.isArray(parsed)) {
      rows = parsed;
    } else if (parsed && Array.isArray(parsed.rows)) {
      rows = parsed.rows;
    } else if (parsed && typeof parsed === "object") {
      const arrayVal = Object.values(parsed).find((v) => Array.isArray(v));
      rows = arrayVal || [parsed];
    }
  } catch {
    const lines = trimmed.split(/\r?\n/).filter((l) => l.trim().length > 0);
    rows = lines.map((l) => JSON.parse(l));
  }

  if (!rows || rows.length === 0) return { columns: [], rows: [] };

  const colSet = new Set();
  const normalizedRows = rows.map((r) => {
    if (r && typeof r === "object" && !Array.isArray(r)) {
      for (const k of Object.keys(r)) colSet.add(k);
      return r;
    }
    colSet.add("value");
    return { value: r };
  });

  return { columns: Array.from(colSet), rows: normalizedRows };
}

function escapeHtml(str) {
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

module.exports = {
  fileCache,
  readTextCached,
  isExecutableFile,
  resolveFgBinary,
  resolveLocationArgs,
  resolveGlobalTableName,
  quoteSqlIdent,
  resolveRelativeTlane,
  expandSqlShorthand,
  parseJsonRowsOutput,
  escapeHtml,
};
