function renderCellContent(td, val) {
  if (val === null || val === undefined) {
    td.className = "null-val";
    td.textContent = "null";
    return;
  }

  const blobPath = getBlobPath(val);
  if (blobPath && AUDIO_RE.test(blobPath)) {
    const uri = mediaUris[blobPath] || blobPath;
    const wrap = document.createElement("span");
    wrap.className = "audio-cell";
    const btn = document.createElement("button");
    btn.className = "audio-play-btn";
    btn.textContent = "▶";
    btn.title = "Play / Pause " + blobPath;
    const audio = document.createElement("audio");
    audio.preload = "none";
    audio.src = uri;
    audio.onended = () => {
      btn.textContent = "▶";
      if (activeAudioEl === audio) {
        activeAudioEl = null;
        activeAudioBtn = null;
      }
    };
    btn.onclick = (e) => {
      e.stopPropagation();
      if (audio.paused) {
        if (activeAudioEl && activeAudioEl !== audio) {
          activeAudioEl.pause();
          if (activeAudioBtn) activeAudioBtn.textContent = "▶";
        }
        audio.play().catch(() => {});
        btn.textContent = "⏸";
        activeAudioEl = audio;
        activeAudioBtn = btn;
      } else {
        audio.pause();
        btn.textContent = "▶";
      }
    };
    const lbl = document.createElement("span");
    lbl.className = "audio-label";
    lbl.textContent = baseName(blobPath);
    lbl.title = blobPath;
    wrap.appendChild(btn);
    wrap.appendChild(lbl);
    wrap.appendChild(audio);
    td.appendChild(wrap);
    return;
  }

  if (blobPath && IMAGE_RE.test(blobPath)) {
    const uri = mediaUris[blobPath] || blobPath;
    const wrap = document.createElement("span");
    wrap.className = "img-cell";
    const img = document.createElement("img");
    img.className = "img-thumb";
    img.src = uri;
    img.alt = baseName(blobPath);
    img.title = "Click to zoom: " + blobPath;
    img.onclick = (e) => {
      e.stopPropagation();
      lightboxImg.src = uri;
      const hashSuffix =
        val && typeof val === "object" && val.hash ? " · hash: " + String(val.hash).slice(0, 12) : "";
      lightboxCaption.textContent = blobPath + hashSuffix;
      lightbox.classList.add("open");
    };
    const lbl = document.createElement("span");
    lbl.className = "audio-label";
    lbl.textContent = baseName(blobPath);
    wrap.appendChild(img);
    wrap.appendChild(lbl);
    td.appendChild(wrap);
    return;
  }

  const tensor = getTensorNumbers(val);
  if (tensor) {
    let min = Infinity;
    let max = -Infinity;
    for (const n of tensor.nums) {
      if (n < min) min = n;
      if (n > max) max = n;
    }
    const wrap = document.createElement("span");
    wrap.className = "tensor-cell";
    const dim = document.createElement("span");
    dim.className = "tensor-dim";
    dim.textContent = "[" + tensor.shape.join("×") + "]";
    const rng = document.createElement("span");
    rng.className = "tensor-range";
    rng.textContent = fmtNumShort(min) + ".." + fmtNumShort(max);
    wrap.appendChild(dim);
    wrap.appendChild(rng);
    wrap.appendChild(buildSparklineSvg(tensor.nums));
    td.appendChild(wrap);
    return;
  }

  if (typeof val === "number") {
    td.className = "num-val";
    td.textContent = String(val);
    return;
  }
  if (typeof val === "boolean") {
    td.className = "bool-val";
    td.textContent = String(val);
    return;
  }
  if (typeof val === "object") {
    const s = JSON.stringify(val);
    const pill = document.createElement("span");
    pill.className = "struct-pill";
    pill.textContent = s.length > 64 ? s.slice(0, 64) + "…" : s;
    pill.title = "Click row to expand in Inspector";
    td.appendChild(pill);
    return;
  }
  td.textContent = String(val);
  td.title = String(val);
}

function isNumericColumn(col) {
  let seen = false;
  for (let i = 0; i < Math.min(currentRows.length, 30); i++) {
    const v = currentRows[i] && currentRows[i][col];
    if (v === null || v === undefined) continue;
    if (typeof v !== "number") return false;
    seen = true;
  }
  return seen;
}

function renderGrid() {
  const cols = visibleColumns();
  if (!currentRows.length) {
    gridWrap.innerHTML = '<div class="empty-state">No rows returned.</div>';
    updatePager();
    return;
  }

  const numericCols = new Set(cols.filter((c) => isNumericColumn(c)));
  const table = document.createElement("table");
  table.className = "data-grid";

  const thead = document.createElement("thead");
  const hr = document.createElement("tr");
  const numTh = document.createElement("th");
  numTh.className = "row-num-col";
  numTh.textContent = "#";
  hr.appendChild(numTh);

  for (const col of cols) {
    const th = document.createElement("th");
    if (numericCols.has(col)) th.className = "num-col";
    const arrow = sortCol === col ? (sortDir === "ASC" ? " ↑" : " ↓") : "";
    th.textContent = col + arrow;
    th.title = "Click to sort by " + col;
    th.onclick = () => {
      if (sortCol === col) {
        if (sortDir === "ASC") sortDir = "DESC";
        else sortCol = null;
      } else {
        sortCol = col;
        sortDir = "ASC";
      }
      offset = 0;
      if (mode === "sql") {
        clientSortCurrentRows();
        renderGrid();
      } else {
        runQuery(false);
      }
    };
    hr.appendChild(th);
  }
  thead.appendChild(hr);
  table.appendChild(thead);

  const tbody = document.createElement("tbody");
  currentRows.forEach((row, idx) => {
    const tr = document.createElement("tr");
    if (idx === selectedRowIdx) tr.className = "selected-row";
    const numTd = document.createElement("td");
    numTd.className = "row-num";
    numTd.textContent = String(offset + idx + 1);
    tr.appendChild(numTd);

    for (const col of cols) {
      const td = document.createElement("td");
      renderCellContent(td, row ? row[col] : null);
      tr.appendChild(td);
    }
    tr.onclick = () => selectRow(idx);
    tbody.appendChild(tr);
  });
  table.appendChild(tbody);

  gridWrap.innerHTML = "";
  gridWrap.appendChild(table);
  updatePager();
}

function clientSortCurrentRows() {
  if (!sortCol) return;
  const asc = sortDir === "ASC";
  currentRows.sort((a, b) => {
    const av = a[sortCol];
    const bv = b[sortCol];
    if (av === bv) return 0;
    if (av === null || av === undefined) return 1;
    if (bv === null || bv === undefined) return -1;
    if (typeof av === "number" && typeof bv === "number") return asc ? av - bv : bv - av;
    const sa = typeof av === "object" ? JSON.stringify(av) : String(av);
    const sb = typeof bv === "object" ? JSON.stringify(bv) : String(bv);
    return asc ? sa.localeCompare(sb) : sb.localeCompare(sa);
  });
}

function updatePager() {
  if (mode === "sql") {
    pagerInfo.textContent = "SQL mode · " + currentRows.length + " rows";
    prevPageBtn.disabled = true;
    nextPageBtn.disabled = true;
    return;
  }
  const start = currentRows.length ? offset + 1 : 0;
  const end = offset + currentRows.length;
  const totalTxt = totalRows !== null ? " of " + totalRows.toLocaleString() : "";
  pagerInfo.textContent = "Showing " + start.toLocaleString() + "–" + end.toLocaleString() + totalTxt;
  prevPageBtn.disabled = offset <= 0;
  nextPageBtn.disabled =
    totalRows !== null ? offset + currentRows.length >= totalRows : currentRows.length < pageSize;
}
