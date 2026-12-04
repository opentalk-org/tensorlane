"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");

const AUDIO_EXT_RE = /\.(wav|mp3|flac|ogg|m4a)(?:\?.*)?$/i;
const IMAGE_EXT_RE = /\.(png|jpg|jpeg|webp)(?:\?.*)?$/i;

// ---------------------------------------------------------------------------
// Local fallback helpers (used if caller omits any helper)
// ---------------------------------------------------------------------------

function stripAnsi(str) {
  return String(str || "").replace(/\x1b\[[0-9;]*[a-zA-Z]/g, "");
}

function stripFgLogs(stderr, stdout, fallbackMsg) {
  const raw = stripAnsi(stderr || stdout || fallbackMsg || "");
  const lines = raw
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(
      (l) =>
        l.length > 0 &&
        !/^(?:INFO|DEBUG|TRACE)\b/.test(l) &&
        !/^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}[^\s]*\s+(?:INFO|DEBUG|TRACE)\b/.test(l)
    );
  return lines.join("\n") || String(fallbackMsg || "fg command failed");
}

function escapeHtmlFallback(str) {
  return String(str == null ? "" : str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function parseJsonRowsFallback(stdout) {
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

function resolveFgBinaryFallback(docUri) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const configured = (cfg.get("fgPath") || "fg").trim();
  if (configured && configured !== "fg") return configured;
  const candidates = [
    path.join(os.homedir(), ".local", "bin", "fg"),
    path.join(os.homedir(), ".cargo", "bin", "fg"),
    "/usr/local/bin/fg",
    "/usr/bin/fg",
  ];
  for (const c of candidates) {
    try {
      fs.accessSync(c, fs.constants.X_OK);
      if (fs.statSync(c).isFile()) return c;
    } catch {
      // ignore
    }
  }
  return "fg";
}

function resolveLocationArgsFallback(docUri, parsedProject, includeFileFallback) {
  const cfg = vscode.workspace.getConfiguration("tlane", docUri);
  const cfgProject = (cfg.get("project") || "").trim();
  const cfgStore = (cfg.get("store") || "").trim();
  const cfgCluster = (cfg.get("cluster") || "").trim();

  const project = cfgProject || (includeFileFallback && parsedProject && parsedProject.name) || "";
  const cluster = cfgCluster || (includeFileFallback && parsedProject && parsedProject.cluster) || "";
  const store = cluster
    ? ""
    : cfgStore || (includeFileFallback && parsedProject && parsedProject.store) || "";

  const args = [];
  if (project) args.push("--project", project);
  if (cluster) args.push("--cluster", cluster);
  else if (store) args.push("--store", store);
  return { args, hasLocation: Boolean(project || store || cluster), project, store, cluster };
}

function quoteSqlIdent(ident) {
  const s = String(ident || "");
  if (/^[a-z_][a-z0-9_]*$/.test(s)) return s;
  return '"' + s.replace(/"/g, '""') + '"';
}

function quoteSqlStr(val) {
  return "'" + String(val == null ? "" : val).replace(/'/g, "''") + "'";
}

function execFgAsync(fgBin, args, opts) {
  return new Promise((resolve) => {
    cp.execFile(fgBin, args, opts, (err, stdout, stderr) => {
      resolve({ err, stdout: stdout || "", stderr: stderr || "" });
    });
  });
}

// ---------------------------------------------------------------------------
// Media path extraction & webview URI mapping
// ---------------------------------------------------------------------------

function extractMediaPath(val) {
  if (typeof val === "string") {
    const trimmed = val.trim();
    if (AUDIO_EXT_RE.test(trimmed) || IMAGE_EXT_RE.test(trimmed)) {
      return trimmed;
    }
    return null;
  }
  if (val && typeof val === "object" && !Array.isArray(val) && typeof val.path === "string") {
    const p = val.path.trim();
    if (AUDIO_EXT_RE.test(p) || IMAGE_EXT_RE.test(p)) {
      return p;
    }
  }
  return null;
}

function resolveLocalMediaPath(rawPath, searchDirs) {
  const clean = rawPath.split("?")[0];
  if (path.isAbsolute(clean)) return clean;
  for (const dir of searchDirs) {
    if (!dir) continue;
    const candidate = path.resolve(dir, clean);
    try {
      if (fs.existsSync(candidate)) return candidate;
    } catch {
      // ignore
    }
  }
  return path.resolve(searchDirs[0] || process.cwd(), clean);
}

function collectMediaUris(rows, webview, searchDirs) {
  const mediaUris = {};
  if (!Array.isArray(rows)) return mediaUris;
  for (const row of rows) {
    if (!row || typeof row !== "object") continue;
    for (const val of Object.values(row)) {
      const rawPath = extractMediaPath(val);
      if (!rawPath || mediaUris[rawPath]) continue;
      if (/^https?:\/\//i.test(rawPath) || /^data:/i.test(rawPath)) {
        mediaUris[rawPath] = rawPath;
        continue;
      }
      const absPath = resolveLocalMediaPath(rawPath, searchDirs);
      try {
        mediaUris[rawPath] = webview.asWebviewUri(vscode.Uri.file(absPath)).toString();
      } catch {
        // ignore invalid URI
      }
    }
  }
  return mediaUris;
}

function buildLocalResourceRoots(filePath) {
  const roots = [];
  if (process.platform !== "win32") {
    roots.push(vscode.Uri.file("/"));
  } else {
    if (filePath) roots.push(vscode.Uri.file(path.parse(filePath).root));
    roots.push(vscode.Uri.file(os.homedir()));
  }
  if (filePath) {
    roots.push(vscode.Uri.file(path.dirname(filePath)));
  }
  for (const wf of vscode.workspace.workspaceFolders || []) {
    roots.push(wf.uri);
  }
  return roots;
}

// ---------------------------------------------------------------------------
// Export formatting
// ---------------------------------------------------------------------------

function formatRowsAsCsv(columns, rows) {
  const esc = (v) => {
    if (v === null || v === undefined) return "";
    const s = typeof v === "object" ? JSON.stringify(v) : String(v);
    return /[",\r\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
  };
  const lines = [columns.map(esc).join(",")];
  for (const r of rows) {
    lines.push(columns.map((c) => esc(r ? r[c] : null)).join(","));
  }
  return lines.join("\n") + "\n";
}

function formatRowsAsJsonl(columns, rows) {
  return (
    rows
      .map((r) => {
        const obj = {};
        for (const c of columns) {
          obj[c] = r ? r[c] : null;
        }
        return JSON.stringify(obj);
      })
      .join("\n") + "\n"
  );
}

module.exports = {
  stripAnsi,
  stripFgLogs,
  escapeHtmlFallback,
  parseJsonRowsFallback,
  resolveFgBinaryFallback,
  resolveLocationArgsFallback,
  quoteSqlIdent,
  quoteSqlStr,
  execFgAsync,
  collectMediaUris,
  buildLocalResourceRoots,
  formatRowsAsCsv,
  formatRowsAsJsonl,
};
