"use strict";

const {
  stripAnsi,
  stripFgLogs,
  quoteSqlIdent,
  quoteSqlStr,
  execFgAsync,
  collectMediaUris,
} = require("./helpers");

const MAX_HISTORY = 20;

async function handleFetchVersions(ctx) {
  const { panel, fgBin, docUri, latestParsed, tableName, cwd, resolveLocationArgs, parseJsonRowsOutput } =
    ctx;
  const loc = resolveLocationArgs(docUri, latestParsed.project, true);
  const sql = `SELECT version, job, committed, rows FROM fg.versions WHERE table_name = ${quoteSqlStr(tableName)} ORDER BY version DESC LIMIT 20`;
  const res = await execFgAsync(fgBin, ["sql", sql, ...loc.args], {
    cwd,
    timeout: 15000,
    maxBuffer: 4 * 1024 * 1024,
    env: { ...process.env, FG_SQL_FORMAT: "json" },
  });
  if (!res.err) {
    try {
      const data = parseJsonRowsOutput(res.stdout);
      panel.webview.postMessage({ type: "versions", versions: data.rows || [] });
    } catch {
      panel.webview.postMessage({ type: "versions", versions: [] });
    }
  }
}

async function handleQuery(ctx, msg) {
  const {
    context,
    historyKey,
    panel,
    fgBin,
    docUri,
    latestParsed,
    tableName,
    cwd,
    resolveLocationArgs,
    parseJsonRowsOutput,
    getSearchDirs,
  } = ctx;

  if (msg.saveHistory && msg.query && context && context.workspaceState) {
    const cur = context.workspaceState.get(historyKey, []);
    const next = [msg.query, ...cur.filter((q) => q !== msg.query)].slice(0, MAX_HISTORY);
    await context.workspaceState.update(historyKey, next);
    panel.webview.postMessage({ type: "history", history: next });
  }

  const loc = resolveLocationArgs(docUri, latestParsed.project, true);
  const execOpts = {
    cwd,
    timeout: 30000,
    maxBuffer: 16 * 1024 * 1024,
    env: { ...process.env, FG_SQL_FORMAT: "json" },
  };
  const startMs = Date.now();

  if (msg.mode === "sql") {
    const sql = (msg.query || "").trim() || `SELECT * FROM ${quoteSqlIdent(tableName)} LIMIT 100`;
    const res = await execFgAsync(fgBin, ["sql", sql, ...loc.args], execOpts);
    const elapsedMs = Date.now() - startMs;
    if (res.err) {
      panel.webview.postMessage({
        type: "error",
        message: stripFgLogs(res.stderr, res.stdout, res.err.message),
      });
      return;
    }
    try {
      const data = parseJsonRowsOutput(res.stdout);
      const mediaUris = collectMediaUris(data.rows, panel.webview, getSearchDirs(loc));
      panel.webview.postMessage({
        type: "result",
        columns: data.columns,
        rows: data.rows,
        totalRows: null,
        mediaUris,
        elapsedMs,
      });
    } catch (parseErr) {
      panel.webview.postMessage({ type: "error", message: `Failed to parse JSON: ${parseErr.message}` });
    }
    return;
  }

  // Server-side paginated WHERE mode
  const verNum = msg.version ? Number(msg.version) : null;
  const tableRef =
    verNum !== null && Number.isFinite(verNum)
      ? `${quoteSqlIdent(tableName)} FOR VERSION AS OF ${verNum}`
      : quoteSqlIdent(tableName);

  const rawFilter = (msg.query || "").trim().replace(/^WHERE\s+/i, "");
  const whereClause = rawFilter ? ` WHERE ${rawFilter}` : "";
  const sortDir = msg.sortDir === "DESC" ? "DESC" : "ASC";
  const orderClause = msg.sortCol ? ` ORDER BY ${quoteSqlIdent(msg.sortCol)} ${sortDir}` : "";
  const limit = Math.max(1, Math.min(500, Number(msg.pageSize) || 50));
  const offset = Math.max(0, Number(msg.offset) || 0);

  const countSql = `SELECT COUNT(*) AS n FROM ${tableRef}${whereClause}`;
  const dataSql = `SELECT * FROM ${tableRef}${whereClause}${orderClause} LIMIT ${limit} OFFSET ${offset}`;

  const [countRes, dataRes] = await Promise.all([
    execFgAsync(fgBin, ["sql", countSql, ...loc.args], execOpts),
    execFgAsync(fgBin, ["sql", dataSql, ...loc.args], execOpts),
  ]);
  const elapsedMs = Date.now() - startMs;

  if (dataRes.err) {
    const detail = stripFgLogs(dataRes.stderr, dataRes.stdout, dataRes.err.message);
    panel.webview.postMessage({
      type: "error",
      message: `${detail} — click ⚡ Dry-Run 5 to preview without materializing.`,
    });
    return;
  }

  let totalRows = null;
  if (!countRes.err) {
    try {
      const parsedCount = parseJsonRowsOutput(countRes.stdout);
      if (parsedCount.rows.length > 0) {
        const val = Object.values(parsedCount.rows[0])[0];
        if (typeof val === "number") totalRows = val;
        else if (val != null && !Number.isNaN(Number(val))) totalRows = Number(val);
      }
    } catch {
      // ignore count parse failure
    }
  }

  try {
    const data = parseJsonRowsOutput(dataRes.stdout);
    const mediaUris = collectMediaUris(data.rows, panel.webview, getSearchDirs(loc));
    panel.webview.postMessage({
      type: "result",
      columns: data.columns,
      rows: data.rows,
      totalRows,
      mediaUris,
      elapsedMs,
    });
  } catch (parseErr) {
    panel.webview.postMessage({ type: "error", message: `Failed to parse JSON: ${parseErr.message}` });
  }
}

async function handleDryRun(ctx, msg) {
  const {
    panel,
    fgBin,
    docUri,
    latestParsed,
    filePath,
    tableName,
    cwd,
    resolveLocationArgs,
    parseJsonRowsOutput,
    getSearchDirs,
  } = ctx;

  const limit = msg.limit || 5;
  const loc = resolveLocationArgs(docUri, latestParsed.project, false);
  const args = ["preview", `${filePath}::${tableName}`, "--limit", String(limit), ...loc.args];
  const startMs = Date.now();
  const res = await execFgAsync(fgBin, args, {
    cwd,
    timeout: 60000,
    maxBuffer: 16 * 1024 * 1024,
  });
  const elapsedMs = Date.now() - startMs;
  if (res.err) {
    panel.webview.postMessage({
      type: "error",
      message: stripFgLogs(res.stderr, res.stdout, res.err.message),
    });
    return;
  }
  try {
    const data = parseJsonRowsOutput(res.stdout);
    const mediaUris = collectMediaUris(data.rows, panel.webview, getSearchDirs(loc));
    panel.webview.postMessage({
      type: "result",
      columns: data.columns,
      rows: data.rows,
      totalRows: data.rows.length,
      mediaUris,
      elapsedMs,
    });
  } catch (parseErr) {
    panel.webview.postMessage({
      type: "error",
      message: `Failed to parse preview JSON: ${parseErr.message}`,
    });
  }
}

async function handleTraceRow(ctx, msg) {
  const { panel, fgBin, docUri, latestParsed, tableName, cwd, resolveLocationArgs } = ctx;
  const loc = resolveLocationArgs(docUri, latestParsed.project, true);
  const args = ["table", "trace", tableName, "--id", String(msg.rowId), ...loc.args];
  const res = await execFgAsync(fgBin, args, {
    cwd,
    timeout: 20000,
    maxBuffer: 4 * 1024 * 1024,
  });
  if (res.err) {
    panel.webview.postMessage({
      type: "traceResult",
      rowId: msg.rowId,
      error: stripFgLogs(res.stderr, res.stdout, res.err.message),
    });
  } else {
    panel.webview.postMessage({
      type: "traceResult",
      rowId: msg.rowId,
      output: stripAnsi(res.stdout).trim() || "(empty trace)",
    });
  }
}

async function handleFetchErrors(ctx, msg) {
  const { panel, fgBin, docUri, latestParsed, cwd, resolveLocationArgs, parseJsonRowsOutput } = ctx;
  const loc = resolveLocationArgs(docUri, latestParsed.project, true);
  const execOpts = {
    cwd,
    timeout: 20000,
    maxBuffer: 8 * 1024 * 1024,
    env: { ...process.env, FG_SQL_FORMAT: "json" },
  };

  const errPreds = [];
  if (msg.rowId) errPreds.push(`_id = ${quoteSqlStr(msg.rowId)}`);
  if (msg.rowCall) errPreds.push(`call = ${quoteSqlStr(msg.rowCall)}`);
  const errWhere = errPreds.length ? ` WHERE ${errPreds.join(" OR ")}` : "";
  const errSql = `SELECT job, op, call, attempts, error_type, message, traceback, time, _id FROM fg.errors${errWhere} LIMIT 20`;

  const logPreds = [];
  if (msg.rowId) logPreds.push(`_id = ${quoteSqlStr(msg.rowId)}`);
  if (msg.rowJob) logPreds.push(`job = ${quoteSqlStr(msg.rowJob)}`);
  const logWhere = logPreds.length ? ` WHERE ${logPreds.join(" OR ")}` : "";
  const logSql = `SELECT job, op, stream, line, time FROM fg.logs${logWhere} LIMIT 50`;

  const [errRes, logRes] = await Promise.all([
    execFgAsync(fgBin, ["sql", errSql, ...loc.args], execOpts),
    execFgAsync(fgBin, ["sql", logSql, ...loc.args], execOpts),
  ]);

  let errors = [];
  let logs = [];
  let errMsg = null;

  if (errRes.err) {
    errMsg = stripFgLogs(errRes.stderr, errRes.stdout, errRes.err.message);
  } else {
    try {
      errors = parseJsonRowsOutput(errRes.stdout).rows || [];
    } catch {
      errors = [];
    }
  }
  if (!logRes.err) {
    try {
      logs = parseJsonRowsOutput(logRes.stdout).rows || [];
    } catch {
      logs = [];
    }
  }

  panel.webview.postMessage({
    type: "errorsResult",
    cacheKey: msg.cacheKey,
    errors,
    logs,
    error: errMsg,
  });
}

module.exports = {
  handleFetchVersions,
  handleQuery,
  handleDryRun,
  handleTraceRow,
  handleFetchErrors,
};
