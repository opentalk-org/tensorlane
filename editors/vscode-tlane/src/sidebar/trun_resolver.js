"use strict";

const fs = require("fs");
const path = require("path");

let vscode = null;
try { vscode = require("vscode"); } catch {}

const EXCLUDED_DIRS = new Set(["node_modules", ".git", "target", ".venv", "__pycache__", "my_store"]);
const parseCache = new Map();
let activeOverride = null;
let lastResolvedTrunPath = null;

const isExcludedDir = (name) => EXCLUDED_DIRS.has(name) || name.startsWith(".fg_");

function stripLineComments(text) {
  let out = "", q = null;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (q) {
      out += ch;
      if (ch === "\\" && i + 1 < text.length) out += text[++i];
      else if (ch === q) q = null;
    } else if (ch === '"' || ch === "'") { q = ch; out += ch; }
    else if (ch === "/" && text[i + 1] === "/") {
      while (i < text.length && text[i] !== "\n") i++;
      if (i < text.length) out += "\n";
    } else out += ch;
  }
  return out;
}

function evalScalarExpr(rawExpr, varsMap) {
  const expr = String(rawExpr || "").trim();
  if (!expr) return "";
  if ((expr.startsWith('"') && expr.endsWith('"')) || (expr.startsWith("'") && expr.endsWith("'"))) return expr.slice(1, -1);
  const envMatch = expr.match(/^env\(\s*["']([^"']+)["'](?:\s*,\s*(?:default\s*=\s*)?(.+))?\s*\)$/s);
  if (envMatch) {
    const envVal = process.env[envMatch[1]];
    if (envVal !== undefined && String(envVal).trim() !== "") return String(envVal).trim();
    return envMatch[2] ? evalScalarExpr(envMatch[2], varsMap) : "";
  }
  if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(expr) && varsMap && Object.prototype.hasOwnProperty.call(varsMap, expr)) {
    return varsMap[expr];
  }
  return expr;
}

function resolveStoreValue(rawVal, trunDir) {
  const val = String(rawVal || "").trim();
  if (!val) return "";
  return /^[a-zA-Z][a-zA-Z0-9+.-]*:\/\//.test(val) || path.isAbsolute(val) ? val : path.resolve(trunDir, val);
}

function resolveImportPath(baseDir, rawPath) {
  const cleaned = String(rawPath || "").trim().replace(/^["']|["']$/g, "");
  if (!cleaned) return null;
  for (const ext of ["", ".tlane", ".lane", ".tvar"]) {
    const cand = path.resolve(baseDir, cleaned + ext);
    try { if (fs.statSync(cand).isFile()) return cand; } catch {}
  }
  return null;
}

function parseTvarFile(tvarPath) {
  const vars = {};
  let text;
  try { text = fs.readFileSync(tvarPath, "utf8"); } catch { return vars; }
  for (const line of stripLineComments(text).split(/\r?\n/)) {
    const m = line.match(/^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+?)\s*$/);
    if (m && !/^[\[{]/.test(m[2].trim())) vars[m[1]] = evalScalarExpr(m[2], vars);
  }
  return vars;
}

function extractDirectImports(filePath) {
  let text;
  try { text = fs.readFileSync(filePath, "utf8"); } catch { return []; }
  const baseDir = path.dirname(filePath), results = [];
  for (const m of stripLineComments(text).matchAll(/^\s*import\s+(?:"([^"]+)"|'([^']+)'|(\S+))/gm)) {
    const resolved = resolveImportPath(baseDir, m[1] || m[2] || m[3]);
    if (resolved) results.push(resolved);
  }
  return results;
}

function collectTransitiveImports(trunPath, varFiles) {
  const visited = new Set([path.resolve(trunPath), ...(varFiles || []).map((f) => path.resolve(f))]);
  const queue = extractDirectImports(trunPath);
  while (queue.length > 0 && visited.size < 256) {
    const cur = path.resolve(queue.shift());
    if (visited.has(cur)) continue;
    visited.add(cur);
    for (const next of extractDirectImports(cur)) {
      if (!visited.has(path.resolve(next))) queue.push(next);
    }
  }
  return visited;
}

function splitCallArgs(text, openIdx) {
  const parts = [];
  let cur = "", depth = 0, q = null;
  for (let i = openIdx + 1; i < text.length; i++) {
    const ch = text[i];
    if (q) {
      cur += ch;
      if (ch === "\\" && i + 1 < text.length) cur += text[++i];
      else if (ch === q) q = null;
    } else if (ch === '"' || ch === "'") { q = ch; cur += ch; }
    else if (ch === "(" || ch === "[" || ch === "{") { depth++; cur += ch; }
    else if (ch === ")" && depth === 0) { if (cur.trim()) parts.push(cur.trim()); return parts; }
    else if (ch === ")" || ch === "]" || ch === "}") { depth--; cur += ch; }
    else if (ch === "," && depth === 0) { if (cur.trim()) parts.push(cur.trim()); cur = ""; }
    else cur += ch;
  }
  return parts;
}

function parseTrunFile(trunPath) {
  const absPath = path.resolve(trunPath);
  let stat;
  try { stat = fs.statSync(absPath); } catch { return null; }
  const cached = parseCache.get(absPath);
  if (cached && cached.mtimeMs === stat.mtimeMs) return cached.data;

  const clean = stripLineComments(fs.readFileSync(absPath, "utf8"));
  const trunDir = path.dirname(absPath);
  const varFiles = [], varsMap = {};
  for (const vm of clean.matchAll(/^\s*vars\s+(?:"([^"]+)"|'([^']+)'|(\S+))/gm)) {
    const resolved = resolveImportPath(trunDir, vm[1] || vm[2] || vm[3]);
    if (resolved && !varFiles.includes(resolved)) {
      varFiles.push(resolved);
      Object.assign(varsMap, parseTvarFile(resolved));
    }
  }

  let project = "", store = "", cluster = "";
  const projMatch = clean.match(/\bproject\s*\(/);
  if (projMatch) {
    for (const part of splitCallArgs(clean, projMatch.index + projMatch[0].length - 1)) {
      const kv = part.match(/^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$/s);
      if (kv) {
        const val = evalScalarExpr(kv[2], varsMap);
        if (kv[1] === "name" && !project) project = val;
        else if (kv[1] === "store") store = resolveStoreValue(val, trunDir);
        else if (kv[1] === "cluster") cluster = val;
      } else if (!project) project = evalScalarExpr(part, varsMap);
    }
  }

  const runs = [];
  for (const rm of clean.matchAll(/^\s*run\s+([A-Za-z_][A-Za-z0-9_]*)\b/gm)) {
    if (!runs.includes(rm[1])) runs.push(rm[1]);
  }
  const data = { trunPath: absPath, trunDir, trunName: path.basename(absPath), project, store, cluster, runs, varFiles };
  parseCache.set(absPath, { mtimeMs: stat.mtimeMs, data });
  return data;
}

const discoverCache = new Map();
const DISCOVER_TTL_MS = 30000;
const EXTRA_EXCLUDED = new Set(["scratch", "store", ".fieldgraph", "build", "dist", "data", "datasets"]);

function discoverTrunFiles(roots, maxDepth = 5) {
  const normRoots = (roots || []).filter(Boolean).map((r) => path.resolve(r));
  const key = `${maxDepth}:${normRoots.join("|")}`;
  const hit = discoverCache.get(key);
  if (hit && Date.now() - hit.at < DISCOVER_TTL_MS) {
    return hit.files;
  }
  const found = new Set();
  const walk = (dir, depth) => {
    if (depth > maxDepth) return;
    let entries;
    try { entries = fs.readdirSync(dir, { withFileTypes: true }); } catch { return; }
    for (const ent of entries) {
      if (ent.isDirectory() && !isExcludedDir(ent.name) && !EXTRA_EXCLUDED.has(ent.name)) {
        walk(path.join(dir, ent.name), depth + 1);
      } else if (ent.isFile() && ent.name.endsWith(".trun")) {
        found.add(path.resolve(dir, ent.name));
      }
    }
  };
  for (const r of normRoots) walk(r, 0);
  const files = Array.from(found).sort();
  discoverCache.set(key, { at: Date.now(), files });
  return files;
}

function resolveTrunForFile(activeFilePath, workspaceRoots) {
  const discovered = discoverTrunFiles(Array.isArray(workspaceRoots) ? workspaceRoots.filter(Boolean) : []);
  if (activeFilePath) {
    const absFile = path.resolve(activeFilePath);
    if (absFile.endsWith(".trun") && fs.existsSync(absFile)) {
      const parsed = parseTrunFile(absFile);
      if (parsed) return { ...parsed, mode: "auto", allTrunFiles: discovered };
    }
    const candidates = new Set(discovered);
    for (let dir = path.dirname(absFile), i = 0; i < 4; i++) {
      for (const f of discoverTrunFiles([dir], 1)) candidates.add(f);
      const parent = path.dirname(dir);
      if (parent === dir) break;
      dir = parent;
    }
    const candList = Array.from(candidates).sort();
    if (/\.(tlane|lane|tvar)$/i.test(absFile)) {
      const importers = [];
      for (const tp of candList) {
        const parsed = parseTrunFile(tp);
        if (parsed && collectTransitiveImports(tp, parsed.varFiles).has(absFile)) {
          importers.push({ parsed, dist: path.relative(path.dirname(tp), path.dirname(absFile)).length });
        }
      }
      if (importers.length > 0) {
        importers.sort((a, b) => a.dist - b.dist);
        return { ...importers[0].parsed, mode: "auto", allTrunFiles: candList };
      }
      for (let curDir = path.dirname(absFile), i = 0; i < 5; i++) {
        const inDir = candList.find((p) => path.dirname(p) === curDir);
        const parsed = inDir ? parseTrunFile(inDir) : null;
        if (parsed) return { ...parsed, mode: "auto", allTrunFiles: candList };
        const parent = path.dirname(curDir);
        if (parent === curDir) break;
        curDir = parent;
      }
    }
  }
  const fallback = (lastResolvedTrunPath && fs.existsSync(lastResolvedTrunPath) && lastResolvedTrunPath) || discovered[0];
  const parsed = fallback ? parseTrunFile(fallback) : null;
  return parsed ? { ...parsed, mode: "auto", allTrunFiles: discovered } : null;
}

const getWorkspaceRoots = () =>
  ((vscode && vscode.workspace && vscode.workspace.workspaceFolders) || []).map((f) => f.uri.fsPath);

function getActiveRunContext(hintFilePath) {
  const roots = getWorkspaceRoots();
  if (activeOverride && activeOverride.mode === "manual") {
    return { mode: "manual", trunPath: null, trunDir: roots[0] || process.cwd(), trunName: activeOverride.label || (activeOverride.cluster ? "Cluster" : "Store"), project: activeOverride.project || "", store: activeOverride.cluster ? "" : activeOverride.store || "", cluster: activeOverride.cluster || "", runs: [], varFiles: [], allTrunFiles: discoverTrunFiles(roots) };
  }
  if (activeOverride && activeOverride.mode === "pinned" && fs.existsSync(activeOverride.trunPath)) {
    const parsed = parseTrunFile(activeOverride.trunPath);
    if (parsed) return { ...parsed, mode: "pinned", allTrunFiles: discoverTrunFiles(roots) };
  }
  const ed = vscode && vscode.window && vscode.window.activeTextEditor;
  const activeFile = hintFilePath || (ed && ed.document && ed.document.uri.scheme === "file" ? ed.document.uri.fsPath : null);
  const ctx = resolveTrunForFile(activeFile, roots);
  if (ctx && ctx.trunPath) lastResolvedTrunPath = ctx.trunPath;
  return ctx;
}
const setPinnedTrun = (p) => { activeOverride = p ? { mode: "pinned", trunPath: path.resolve(p) } : null; };
const setManualOverride = ({ store = "", cluster = "", project = "", label = "" }) => { activeOverride = { mode: "manual", store: String(store).trim(), cluster: String(cluster).trim(), project: String(project).trim(), label: String(label).trim() }; };
const resetToAuto = () => { activeOverride = null; };
const getOverrideState = () => activeOverride;
const invalidateCache = (p) => { if (p) parseCache.delete(path.resolve(p)); else parseCache.clear(); };
module.exports = { discoverTrunFiles, parseTvarFile, parseTrunFile, resolveTrunForFile, getActiveRunContext, setPinnedTrun, setManualOverride, resetToAuto, getOverrideState, invalidateCache };
