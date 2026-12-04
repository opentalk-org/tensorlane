// -------------------------------------------------------------------------
// Query execution & events
// -------------------------------------------------------------------------

function runQuery(saveToHistory) {
  banner.style.display = "none";
  metaInfo.textContent = "running…";
  const raw = queryInput.value.trim();
  if (mode === "where" && /^(SELECT|WITH|EXPLAIN|SHOW)\b/i.test(raw)) {
    setMode("sql");
  }
  vscode.postMessage({
    type: "query",
    mode,
    query: raw,
    version: selectedVersion,
    sortCol,
    sortDir,
    pageSize,
    offset,
    saveHistory: Boolean(saveToHistory && raw),
  });
}

modeWhereBtn.onclick = () => setMode("where");
modeSqlBtn.onclick = () => setMode("sql");

queryInput.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) {
    e.preventDefault();
    offset = 0;
    runQuery(true);
  }
});
queryInput.addEventListener("input", () => {
  queryInput.style.height = "26px";
  queryInput.style.height = Math.min(88, Math.max(26, queryInput.scrollHeight)) + "px";
});

historySelect.onchange = () => {
  if (!historySelect.value) return;
  queryInput.value = historySelect.value;
  historySelect.value = "";
  offset = 0;
  runQuery(false);
};

versionSelect.onchange = () => {
  selectedVersion = versionSelect.value;
  offset = 0;
  traceCache.clear();
  runQuery(false);
};

pageSizeSelect.onchange = () => {
  pageSize = Number(pageSizeSelect.value) || 50;
  offset = 0;
  runQuery(false);
};

prevPageBtn.onclick = () => {
  offset = Math.max(0, offset - pageSize);
  runQuery(false);
};

nextPageBtn.onclick = () => {
  offset += pageSize;
  runQuery(false);
};

runTargetBtn.onclick = () => vscode.postMessage({ type: "runTarget" });
dryRunBtn.onclick = () => {
  banner.style.display = "none";
  metaInfo.textContent = "dry-run 5…";
  vscode.postMessage({ type: "dryRun", limit: 5 });
};
refreshBtn.onclick = () => {
  traceCache.clear();
  errorsCache.clear();
  vscode.postMessage({ type: "fetchVersions" });
  runQuery(false);
};

colsBtn.onclick = (e) => {
  e.stopPropagation();
  exportPopover.classList.remove("open");
  colsPopover.classList.toggle("open");
};
exportBtn.onclick = (e) => {
  e.stopPropagation();
  colsPopover.classList.remove("open");
  exportPopover.classList.toggle("open");
};
document.addEventListener("click", (e) => {
  if (!colsPopover.contains(e.target) && e.target !== colsBtn) colsPopover.classList.remove("open");
  if (!exportPopover.contains(e.target) && e.target !== exportBtn) exportPopover.classList.remove("open");
});

exportCsvBtn.onclick = () => {
  exportPopover.classList.remove("open");
  vscode.postMessage({ type: "export", format: "csv", columns: visibleColumns(), rows: currentRows });
};
exportJsonlBtn.onclick = () => {
  exportPopover.classList.remove("open");
  vscode.postMessage({ type: "export", format: "jsonl", columns: visibleColumns(), rows: currentRows });
};

document.querySelectorAll(".drawer-tab").forEach((btn) => {
  btn.onclick = () => {
    activeTab = btn.dataset.tab;
    renderDrawerTab();
  };
});
drawerCloseBtn.onclick = () => {
  drawer.classList.remove("open");
  selectedRowIdx = -1;
  gridWrap.querySelectorAll("tbody tr.selected-row").forEach((tr) => tr.classList.remove("selected-row"));
};

lightbox.onclick = () => lightbox.classList.remove("open");
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape") lightbox.classList.remove("open");
});

window.addEventListener("message", (event) => {
  const msg = event.data;
  if (msg.type === "result") {
    banner.style.display = "none";
    if (Array.isArray(msg.columns) && msg.columns.length > 0) {
      allColumns = msg.columns;
      renderColsPopover();
    }
    currentRows = Array.isArray(msg.rows) ? msg.rows : [];
    mediaUris = msg.mediaUris || {};
    totalRows = typeof msg.totalRows === "number" ? msg.totalRows : null;
    selectedRowIdx = -1;
    const countText =
      totalRows !== null
        ? totalRows.toLocaleString() + " rows"
        : currentRows.length.toLocaleString() + " rows";
    const verText = selectedVersion ? " · v" + selectedVersion : "";
    metaInfo.textContent = countText + verText + " · " + msg.elapsedMs + " ms";
    renderGrid();
  } else if (msg.type === "error") {
    banner.textContent = msg.message;
    banner.style.display = "block";
    metaInfo.textContent = "error";
  } else if (msg.type === "versions") {
    const prev = versionSelect.value;
    versionSelect.innerHTML = '<option value="">Latest</option>';
    for (const v of msg.versions || []) {
      const opt = document.createElement("option");
      opt.value = String(v.version);
      const rowsPart = v.rows != null ? " · " + v.rows + " rows" : "";
      const jobPart = v.job ? " · " + String(v.job).slice(0, 14) : "";
      opt.textContent = "v" + v.version + rowsPart + jobPart;
      versionSelect.appendChild(opt);
    }
    versionSelect.value = prev;
  } else if (msg.type === "history") {
    queryHistory = msg.history || [];
    renderHistory();
  } else if (msg.type === "traceResult") {
    traceCache.set(msg.rowId, msg);
    if (activeTab === "trace") renderDrawerTab();
  } else if (msg.type === "setQuery") {
    if (msg.mode) setMode(msg.mode);
    if (typeof msg.query === "string") queryInput.value = msg.query;
    offset = 0;
    runQuery(false);
  } else if (msg.type === "errorsResult") {
    errorsCache.set(msg.cacheKey, msg);
    if (activeTab === "errors") renderDrawerTab();
  }
});

renderHistory();
renderColsPopover();
if (INIT.initialMode === "sql") setMode("sql");
if (INIT.initialQuery) queryInput.value = INIT.initialQuery;
if (!INIT.initialQuery && !String(INIT.tableName || "").startsWith("fg.")) {
  vscode.postMessage({ type: "fetchVersions" });
}
runQuery(false);
