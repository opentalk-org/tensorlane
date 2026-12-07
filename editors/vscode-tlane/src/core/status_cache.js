"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const path = require("path");
const { resolveFgBinary, resolveLocationArgs } = require("./fg_cli");
const { getActiveRunContext } = require("../sidebar/trun_resolver");

const STATUS_TTL_MS = 15000;

/** @type {Map<string, any>} */
const statusCache = new Map();
/** @type {Map<string, Promise<any>>} */
const inFlight = new Map();
/** @type {Set<(key: string, state: any) => void>} */
const listeners = new Set();

function onStatusUpdated(fn) {
  listeners.add(fn);
  return () => listeners.delete(fn);
}

function inferStoreKind(store, cluster) {
  if (cluster) return "CLUSTER";
  const s = String(store || "").trim().toLowerCase();
  if (!s) return "LOCAL";
  if (s.startsWith("r2://") || s.includes(".r2.cloudflarestorage.com")) return "R2";
  if (s.startsWith("s3://")) return "S3";
  if (s.startsWith("gs://") || s.startsWith("gcs://")) return "GCS";
  if (s.startsWith("az://") || s.startsWith("abfs://")) return "AZURE";
  if (s.startsWith("http://") || s.startsWith("https://")) return "REMOTE";
  return "LOCAL";
}

function formatStatusBytes(bytes) {
  if (bytes === null || bytes === undefined || Number.isNaN(Number(bytes))) return "";
  const b = Number(bytes);
  if (b < 0) return "";
  if (b < 1024) return `${b} B`;
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
  if (b < 1024 * 1024 * 1024) return `${(b / (1024 * 1024)).toFixed(1)} MB`;
  return `${(b / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

function emptyStatusState(error) {
  return {
    ok: false,
    report: null,
    byName: new Map(),
    counts: { inSync: 0, stale: 0, notRun: 0, orphans: 0 },
    fetchedAt: Date.now(),
    error: error || null,
  };
}

function normalizeBucket(raw) {
  const s = String(raw || "").toLowerCase().replace(/[^a-z]/g, "");
  if (s === "insync") return "InSync";
  if (s === "stale") return "Stale";
  if (s === "notrun") return "NotRun";
  if (s === "orphan") return "Orphan";
  return raw || "NotRun";
}

function parseStatusJson(stdout) {
  const trimmed = String(stdout || "").trim();
  if (!trimmed) return null;
  const start = trimmed.indexOf("{");
  const end = trimmed.lastIndexOf("}");
  const jsonText = start >= 0 && end >= start ? trimmed.slice(start, end + 1) : trimmed;
  const report = JSON.parse(jsonText);
  if (!report || typeof report !== "object") return null;

  const normList = (arr, defBucket) =>
    (Array.isArray(arr) ? arr : []).map((e) =>
      e && typeof e === "object" ? { ...e, bucket: normalizeBucket(e.bucket || defBucket) } : e
    );
  const inSync = normList(report.in_sync, "InSync");
  const stale = normList(report.stale, "Stale");
  const notRun = normList(report.not_run, "NotRun");
  const orphans = normList(report.orphans, "Orphan");
  const normReport = { ...report, in_sync: inSync, stale, not_run: notRun, orphans };

  const byName = new Map();
  for (const list of [inSync, stale, notRun, orphans]) {
    for (const entry of list) {
      if (entry && typeof entry.name === "string") byName.set(entry.name, entry);
    }
  }

  return {
    ok: true,
    report: normReport,
    byName,
    counts: { inSync: inSync.length, stale: stale.length, notRun: notRun.length, orphans: orphans.length },
    fetchedAt: Date.now(),
    error: null,
  };
}

function resolveStatusTarget(hintFilePath) {
  const ctx = getActiveRunContext(hintFilePath || null);
  const targetPath =
    (ctx && ctx.trunPath) ||
    (hintFilePath && /\.(trun|tlane|lane)$/i.test(hintFilePath) ? hintFilePath : null);
  if (!targetPath) return null;
  return { targetPath, cwd: (ctx && ctx.trunDir) || path.dirname(targetPath), ctx };
}

function getStatusCached(trunPath) {
  return trunPath ? statusCache.get(trunPath) || null : null;
}

function getStatusCachedForFile(hintFilePath) {
  const target = resolveStatusTarget(hintFilePath);
  return target ? statusCache.get(target.targetPath) || null : null;
}

function invalidateStatusCache(trunPath) {
  if (trunPath) statusCache.delete(trunPath);
  else statusCache.clear();
}

/** @type {(() => any) | null} */
let statusLspGetter = null;

function setStatusLspClient(getter) {
  statusLspGetter = typeof getter === "function" ? getter : null;
}

function fetchStatus(targetPath, cwd, opts = {}) {
  const force = Boolean(opts.force);
  const existing = statusCache.get(targetPath);
  if (!force && existing && Date.now() - existing.fetchedAt < STATUS_TTL_MS) {
    return Promise.resolve(existing);
  }
  if (!force && inFlight.has(targetPath)) return inFlight.get(targetPath);

  const uri = vscode.Uri.file(targetPath);
  const fgBin = resolveFgBinary(uri);
  const loc = resolveLocationArgs(uri, null, false);
  const args = ["status", targetPath, "--json", ...loc.args];

  const finishStatus = (state, resolve) => {
    statusCache.set(targetPath, state);
    inFlight.delete(targetPath);
    for (const fn of listeners) {
      try { fn(targetPath, state); } catch {}
    }
    resolve(state);
  };

  const lsp = statusLspGetter ? statusLspGetter() : null;
  const promise = new Promise((resolve) => {
    if (lsp && lsp.isReady() && !loc.args.includes("--cluster")) {
      lsp
        .request("fg/status", {
          filePath: targetPath,
          store: loc.store || undefined,
          project: loc.project || undefined,
        })
        .then((report) => {
          const state = report ? parseStatusJson(JSON.stringify(report)) : emptyStatusState("Empty status output");
          finishStatus(state || emptyStatusState("Empty status output"), resolve);
        })
        .catch((err) => {
          const msg = String((err && err.message) || err || "fg status failed").split(/\r?\n/)[0];
          finishStatus(emptyStatusState(msg), resolve);
        });
      return;
    }
    cp.execFile(fgBin, args, { cwd, timeout: opts.timeout || 12000, maxBuffer: 8 * 1024 * 1024 }, (err, stdout, stderr) => {
      let state;
      if (!err) {
        try {
          state = parseStatusJson(stdout) || emptyStatusState("Empty status output");
        } catch (parseErr) {
          state = emptyStatusState(String(parseErr));
        }
      } else {
        const msg = String(stderr || stdout || err.message || "fg status failed").trim().split(/\r?\n/)[0];
        state = emptyStatusState(msg || "fg status failed");
      }
      finishStatus(state, resolve);
    });
  });

  inFlight.set(targetPath, promise);
  return promise;
}

function getStatusForFile(hintFilePath, opts = {}) {
  const target = resolveStatusTarget(hintFilePath);
  return target ? fetchStatus(target.targetPath, target.cwd, opts) : Promise.resolve(null);
}

function refreshStatusForActive(hintFilePath) {
  const target = resolveStatusTarget(hintFilePath);
  if (!target) {
    invalidateStatusCache();
    return Promise.resolve(null);
  }
  invalidateStatusCache(target.targetPath);
  return fetchStatus(target.targetPath, target.cwd, { force: true });
}

module.exports = {
  setStatusLspClient,
  statusCache,
  onStatusUpdated,
  inferStoreKind,
  formatStatusBytes,
  parseStatusJson,
  resolveStatusTarget,
  getStatusCached,
  getStatusCachedForFile,
  invalidateStatusCache,
  getStatusForFile,
  refreshStatusForActive,
};
