"use strict";

function buildPreviewWebviewScript(initialColsJson) {
  return `  const vscode = acquireVsCodeApi();
  const sqlInput = document.getElementById("sqlInput");
  const runBtn = document.getElementById("runBtn");
  const dryRunBtn = document.getElementById("dryRunBtn");
  const copyCsvBtn = document.getElementById("copyCsvBtn");
  const banner = document.getElementById("banner");
  const gridWrap = document.getElementById("gridWrap");
  const metaInfo = document.getElementById("metaInfo");
  const drawer = document.getElementById("drawer");
  const drawerTitle = document.getElementById("drawerTitle");
  const drawerBody = document.getElementById("drawerBody");
  const drawerCopyBtn = document.getElementById("drawerCopyBtn");
  const drawerCloseBtn = document.getElementById("drawerCloseBtn");

  let currentColumns = ${initialColsJson};
  let currentRows = [];
  let sortCol = null;
  let sortAsc = true;
  let selectedTd = null;
  let drawerRawText = "";

  function isNumericColumn(col, rows) {
    let seen = false;
    for (let i = 0; i < Math.min(rows.length, 30); i++) {
      const v = rows[i][col];
      if (v === null || v === undefined) continue;
      if (typeof v !== "number") return false;
      seen = true;
    }
    return seen;
  }

  function openCellDrawer(col, rowIdx, val, td) {
    if (selectedTd) selectedTd.classList.remove("selected");
    selectedTd = td;
    td.classList.add("selected");
    drawerTitle.textContent = col + " · row " + (rowIdx + 1);
    if (val === null || val === undefined) {
      drawerRawText = "null";
    } else if (typeof val === "object") {
      drawerRawText = JSON.stringify(val, null, 2);
    } else {
      drawerRawText = String(val);
    }
    drawerBody.textContent = drawerRawText;
    drawer.classList.add("open");
  }

  function renderGrid() {
    if (!currentRows.length) {
      gridWrap.innerHTML = '<div class="empty-state">No rows returned.</div>';
      return;
    }

    const rowsToShow = [...currentRows];
    if (sortCol !== null) {
      rowsToShow.sort((a, b) => {
        const av = a[sortCol];
        const bv = b[sortCol];
        if (av === bv) return 0;
        if (av === null || av === undefined) return 1;
        if (bv === null || bv === undefined) return -1;
        if (typeof av === "number" && typeof bv === "number") {
          return sortAsc ? av - bv : bv - av;
        }
        const sa = typeof av === "object" ? JSON.stringify(av) : String(av);
        const sb = typeof bv === "object" ? JSON.stringify(bv) : String(bv);
        return sortAsc ? sa.localeCompare(sb) : sb.localeCompare(sa);
      });
    }

    const numericCols = new Set(currentColumns.filter((c) => isNumericColumn(c, rowsToShow)));
    const table = document.createElement("table");
    const thead = document.createElement("thead");
    const hr = document.createElement("tr");

    for (const col of currentColumns) {
      const th = document.createElement("th");
      if (numericCols.has(col)) th.className = "num-col";
      const arrow = sortCol === col ? (sortAsc ? " ↑" : " ↓") : "";
      th.textContent = col + arrow;
      th.addEventListener("click", () => {
        if (sortCol === col) sortAsc = !sortAsc;
        else { sortCol = col; sortAsc = true; }
        renderGrid();
      });
      hr.appendChild(th);
    }
    thead.appendChild(hr);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    rowsToShow.forEach((row, rowIdx) => {
      const tr = document.createElement("tr");
      for (const col of currentColumns) {
        const td = document.createElement("td");
        const val = row[col];
        if (val === null || val === undefined) {
          td.className = "null-val";
          td.textContent = "null";
        } else if (typeof val === "number") {
          td.className = "num-val";
          td.textContent = String(val);
        } else if (typeof val === "boolean") {
          td.className = "bool-val";
          td.textContent = String(val);
        } else if (typeof val === "object") {
          td.className = "json-val";
          const s = JSON.stringify(val);
          td.textContent = s.length > 80 ? s.slice(0, 80) + "…" : s;
        } else {
          td.textContent = String(val);
        }
        td.addEventListener("click", () => openCellDrawer(col, rowIdx, val, td));
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);

    gridWrap.innerHTML = "";
    gridWrap.appendChild(table);
  }

  function toCsv() {
    if (!currentColumns.length) return "";
    const esc = (v) => {
      if (v === null || v === undefined) return "";
      const s = typeof v === "object" ? JSON.stringify(v) : String(v);
      return /[",\\r\\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
    };
    const lines = [currentColumns.map(esc).join(",")];
    for (const r of currentRows) {
      lines.push(currentColumns.map((c) => esc(r[c])).join(","));
    }
    return lines.join("\\n");
  }

  function runSql() {
    banner.style.display = "none";
    metaInfo.textContent = "running…";
    vscode.postMessage({ type: "runSql", query: sqlInput.value });
  }

  function runDryPreview() {
    banner.style.display = "none";
    metaInfo.textContent = "dry-run…";
    vscode.postMessage({ type: "dryRun", limit: 5 });
  }

  runBtn.addEventListener("click", runSql);
  dryRunBtn.addEventListener("click", runDryPreview);
  copyCsvBtn.addEventListener("click", () => {
    const csv = toCsv();
    if (!csv) return;
    vscode.postMessage({ type: "copy", text: csv, label: "CSV" });
  });
  drawerCopyBtn.addEventListener("click", () => {
    vscode.postMessage({ type: "copy", text: drawerRawText, label: "Cell" });
  });
  drawerCloseBtn.addEventListener("click", () => {
    drawer.classList.remove("open");
    if (selectedTd) { selectedTd.classList.remove("selected"); selectedTd = null; }
  });

  sqlInput.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      runSql();
    }
  });
  sqlInput.addEventListener("input", () => {
    sqlInput.style.height = "26px";
    sqlInput.style.height = Math.min(96, Math.max(26, sqlInput.scrollHeight)) + "px";
  });

  window.addEventListener("message", (event) => {
    const msg = event.data;
    if (msg.type === "result") {
      banner.style.display = "none";
      if (msg.columns && msg.columns.length > 0) currentColumns = msg.columns;
      currentRows = msg.rows || [];
      sortCol = null;
      metaInfo.textContent = currentRows.length + " rows · " + currentColumns.length + " cols · " + msg.elapsedMs + " ms";
      renderGrid();
    } else if (msg.type === "error") {
      banner.textContent = msg.message;
      banner.style.display = "block";
      metaInfo.textContent = "error";
    }
  });

  runSql();`;
}

module.exports = {
  buildPreviewWebviewScript,
};
