// -------------------------------------------------------------------------
// Row Inspector Drawer (4 tabs)
// -------------------------------------------------------------------------

function selectRow(idx) {
  selectedRowIdx = idx;
  const rows = gridWrap.querySelectorAll("tbody tr");
  rows.forEach((tr, i) => tr.classList.toggle("selected-row", i === idx));
  const row = currentRows[idx];
  if (!row) return;
  const idPart = row._id != null ? " · _id: " + row._id : "";
  drawerRowLabel.textContent = "Row #" + (offset + idx + 1) + idPart;
  drawer.classList.add("open");
  renderDrawerTab();
}

function renderNestedValue(val) {
  if (val === null || val === undefined) {
    const span = document.createElement("span");
    span.className = "null-val";
    span.textContent = "null";
    return span;
  }
  const blobPath = getBlobPath(val);
  if (blobPath && AUDIO_RE.test(blobPath)) {
    const wrap = document.createElement("div");
    const audio = document.createElement("audio");
    audio.controls = true;
    audio.src = mediaUris[blobPath] || blobPath;
    audio.style.height = "28px";
    wrap.appendChild(audio);
    const cap = document.createElement("div");
    cap.style.opacity = "0.7";
    cap.style.fontSize = "11px";
    cap.textContent = blobPath;
    wrap.appendChild(cap);
    return wrap;
  }
  if (blobPath && IMAGE_RE.test(blobPath)) {
    const wrap = document.createElement("div");
    const img = document.createElement("img");
    img.src = mediaUris[blobPath] || blobPath;
    img.style.maxHeight = "96px";
    img.style.borderRadius = "3px";
    img.style.cursor = "zoom-in";
    img.onclick = () => {
      lightboxImg.src = img.src;
      lightboxCaption.textContent = blobPath;
      lightbox.classList.add("open");
    };
    wrap.appendChild(img);
    const cap = document.createElement("div");
    cap.style.opacity = "0.7";
    cap.style.fontSize = "11px";
    cap.textContent = blobPath;
    wrap.appendChild(cap);
    return wrap;
  }
  const tensor = getTensorNumbers(val);
  if (tensor) {
    const wrap = document.createElement("div");
    wrap.className = "tensor-cell";
    const dim = document.createElement("span");
    dim.className = "tensor-dim";
    dim.textContent = "[" + tensor.shape.join("×") + "]";
    wrap.appendChild(dim);
    wrap.appendChild(buildSparklineSvg(tensor.nums));
    const preview = document.createElement("span");
    preview.style.opacity = "0.7";
    preview.textContent =
      " [" + tensor.nums.slice(0, 6).map(fmtNumShort).join(", ") + ", …]";
    wrap.appendChild(preview);
    return wrap;
  }
  if (typeof val === "object") {
    const det = document.createElement("details");
    det.className = "nested-struct";
    const sum = document.createElement("summary");
    const keys = Array.isArray(val) ? "Array(" + val.length + ")" : "Object{" + Object.keys(val).length + "}";
    sum.textContent = keys;
    det.appendChild(sum);
    const pre = document.createElement("pre");
    pre.className = "code-block";
    pre.style.marginTop = "4px";
    pre.textContent = JSON.stringify(val, null, 2);
    det.appendChild(pre);
    return det;
  }
  return document.createTextNode(String(val));
}

function renderDrawerTab() {
  const row = currentRows[selectedRowIdx];
  if (!row) return;

  document.querySelectorAll(".drawer-tab").forEach((b) => {
    b.classList.toggle("active", b.dataset.tab === activeTab);
  });

  drawerContent.innerHTML = "";

  if (activeTab === "fields") {
    const tbl = document.createElement("table");
    tbl.className = "kv-table";
    for (const col of allColumns) {
      if (!(col in row)) continue;
      const tr = document.createElement("tr");
      const ktd = document.createElement("td");
      ktd.className = "kv-key";
      ktd.textContent = col;
      const vtd = document.createElement("td");
      vtd.className = "kv-val";
      vtd.appendChild(renderNestedValue(row[col]));
      tr.appendChild(ktd);
      tr.appendChild(vtd);
      tbl.appendChild(tr);
    }
    drawerContent.appendChild(tbl);
    return;
  }

  if (activeTab === "json") {
    const bar = document.createElement("div");
    bar.className = "tab-toolbar";
    const copyBtn = document.createElement("button");
    copyBtn.className = "tb-btn";
    copyBtn.textContent = "Copy JSON";
    const pretty = JSON.stringify(row, null, 2);
    copyBtn.onclick = () => vscode.postMessage({ type: "copy", text: pretty, label: "Row JSON" });
    bar.appendChild(copyBtn);
    drawerContent.appendChild(bar);
    const pre = document.createElement("pre");
    pre.className = "code-block";
    pre.textContent = pretty;
    drawerContent.appendChild(pre);
    return;
  }

  if (activeTab === "trace") {
    const pills = document.createElement("div");
    pills.className = "lineage-pills";
    for (const field of ["_id", "_parent", "_job", "_call", "_source"]) {
      if (row[field] !== undefined && row[field] !== null) {
        const p = document.createElement("span");
        p.className = "lineage-pill";
        p.innerHTML = "<b>" + escHtml(field) + "</b>" + escHtml(String(row[field]));
        pills.appendChild(p);
      }
    }
    drawerContent.appendChild(pills);

    if (row._id === undefined || row._id === null) {
      const msg = document.createElement("div");
      msg.style.opacity = "0.65";
      msg.textContent = "This row does not include an _id column to trace.";
      drawerContent.appendChild(msg);
      return;
    }

    const rowId = String(row._id);
    const cached = traceCache.get(rowId);
    if (!cached) {
      const loading = document.createElement("div");
      loading.style.opacity = "0.65";
      loading.textContent = "Running fg trace " + INIT.tableName + " --id " + rowId + "…";
      drawerContent.appendChild(loading);
      vscode.postMessage({ type: "traceRow", rowId });
    } else {
      const pre = document.createElement("pre");
      pre.className = "code-block";
      pre.textContent = cached.output || cached.error || "(no trace output)";
      drawerContent.appendChild(pre);
    }
    return;
  }

  if (activeTab === "errors") {
    const rowId = row._id != null ? String(row._id) : "";
    const rowCall = row._call != null ? String(row._call) : "";
    const rowJob = row._job != null ? String(row._job) : "";
    const cacheKey = rowId + "|" + rowCall + "|" + rowJob;

    const bar = document.createElement("div");
    bar.className = "tab-toolbar";
    const copySnippetBtn = document.createElement("button");
    copySnippetBtn.className = "tb-btn primary";
    copySnippetBtn.textContent = "Copy p.inputs(...) Python debug snippet";
    copySnippetBtn.onclick = () => {
      vscode.postMessage({
        type: "copyDebugSnippet",
        rowId,
        rowCall,
        rowJob,
      });
    };
    bar.appendChild(copySnippetBtn);
    drawerContent.appendChild(bar);

    const cached = errorsCache.get(cacheKey);
    if (!cached) {
      const loading = document.createElement("div");
      loading.style.opacity = "0.65";
      loading.textContent = "Querying fg.errors and fg.logs…";
      drawerContent.appendChild(loading);
      vscode.postMessage({ type: "fetchErrors", cacheKey, rowId, rowCall, rowJob });
      return;
    }

    if (cached.error) {
      const pre = document.createElement("pre");
      pre.className = "code-block";
      pre.textContent = cached.error;
      drawerContent.appendChild(pre);
      return;
    }

    if (!cached.errors.length) {
      const none = document.createElement("div");
      none.style.opacity = "0.68";
      none.style.marginBottom = "10px";
      none.textContent = "No matching records in fg.errors for this row.";
      drawerContent.appendChild(none);
    } else {
      for (const e of cached.errors) {
        const card = document.createElement("div");
        card.className = "err-card";
        const head = document.createElement("div");
        head.className = "err-head";
        head.textContent =
          (e.error_type || "Error") +
          (e.op ? " in " + e.op : "") +
          (e.attempts ? " (" + e.attempts + " attempts)" : "");
        card.appendChild(head);
        if (e.message) {
          const msgEl = document.createElement("div");
          msgEl.style.marginBottom = "6px";
          msgEl.textContent = String(e.message);
          card.appendChild(msgEl);
        }
        if (e.traceback) {
          const tb = document.createElement("pre");
          tb.className = "code-block";
          tb.textContent = String(e.traceback);
          card.appendChild(tb);
        }
        drawerContent.appendChild(card);
      }
    }

    if (cached.logs && cached.logs.length) {
      const logTitle = document.createElement("div");
      logTitle.style.fontWeight = "600";
      logTitle.style.margin = "8px 0 4px";
      logTitle.textContent = "Matching fg.logs (" + cached.logs.length + ")";
      drawerContent.appendChild(logTitle);
      const pre = document.createElement("pre");
      pre.className = "code-block";
      pre.textContent = cached.logs
        .map((l) => "[" + (l.stream || "log") + "] " + (l.line || ""))
        .join("\n");
      drawerContent.appendChild(pre);
    }
  }
}
