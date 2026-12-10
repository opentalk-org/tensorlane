/* Universal Cell Format Detector & Right-Side Row/Cell Inspector (Images, Audio, Video, PDF, SVG, HTML, JSON, Vectors, CSV, Markdown, Binary Hex) */
window.FG_INSPECTOR = (() => {
  const { esc } = window.FG_EDITOR;
  const isNull = (v) => v == null || v === "null";
  const isNum = (v) => !isNull(v) && /^-?\d+(\.\d+)?$/.test(String(v).trim());
  const fmtBytes = (n) => (n >= 1048576 ? `${(n / 1048576).toFixed(1)} MB` : n >= 1024 ? `${(n / 1024).toFixed(1)} KB` : `${n} B`);
  const parseJson = (v) => {
    if (typeof v !== "string") return null;
    const t = v.trim();
    if (!t.startsWith("{") && !t.startsWith("[")) return null;
    try { return JSON.parse(t); } catch { return null; }
  };

  function detect(raw) {
    if (isNull(raw)) return { kind: "null", label: "NULL" };
    const s = String(raw), t = s.trim();
    const obj = parseJson(t);
    if (obj && typeof obj === "object" && !Array.isArray(obj) && obj.__fg_media__) {
      const m = (obj.mime || "").toLowerCase();
      const k = m.startsWith("image/svg") ? "svg-media"
        : m.startsWith("image/") ? "image"
        : m.startsWith("audio/") ? "audio"
        : m.startsWith("video/") ? "video"
        : m === "application/pdf" ? "pdf"
        : m.startsWith("text/html") ? "html-media"
        : "binary";
      return { kind: k, label: k.replace("-media", "").toUpperCase(), media: obj, mime: m };
    }
    const dm = t.match(/^data:(image\/svg\+xml|image\/[a-z0-9.+-]+|audio\/[a-z0-9.+-]+|video\/[a-z0-9.+-]+|application\/pdf);base64,/i);
    if (dm) {
      const m = dm[1].toLowerCase();
      const k = m.startsWith("image/") ? "image" : m.startsWith("audio/") ? "audio" : m.startsWith("video/") ? "video" : "pdf";
      return { kind: k, label: k.toUpperCase(), media: { url: t, mime: m, size: Math.round(t.length * 0.75) }, mime: m };
    }
    if (/^https?:\/\/\S+$/i.test(t)) {
      if (/\.(png|jpe?g|webp|gif|avif|bmp|ico|svg)(\?.*)?$/i.test(t)) return { kind: "image", label: "IMG", media: { url: t, mime: "image/*" } };
      if (/\.(mp3|wav|ogg|flac|m4a|aac|opus)(\?.*)?$/i.test(t)) return { kind: "audio", label: "AUDIO", media: { url: t, mime: "audio/*" } };
      if (/\.(mp4|webm|mov|m4v)(\?.*)?$/i.test(t)) return { kind: "video", label: "VIDEO", media: { url: t, mime: "video/*" } };
      if (/\.pdf(\?.*)?$/i.test(t)) return { kind: "pdf", label: "PDF", media: { url: t, mime: "application/pdf" } };
    }
    if (t.startsWith("%PDF-")) return { kind: "pdf-raw", label: "PDF" };
    if (/^(<\?xml[^>]*>\s*)?<svg[\s>]/i.test(t)) return { kind: "svg", label: "SVG" };
    if (/^(<!doctype\s+html|<html[\s>]|<head[\s>]|<body[\s>])/i.test(t) || (/<(div|article|section|table|p|h1|ul)\b[^>]*>/i.test(t) && /<\/(div|article|section|table|p|h1|ul)>/i.test(t))) {
      return { kind: "html", label: "HTML" };
    }
    if (obj && !Array.isArray(obj)) return { kind: "json-obj", label: "JSON", obj };
    if (Array.isArray(obj)) {
      if (obj.length >= 2 && obj.every((x) => typeof x === "number" && isFinite(x))) return { kind: "vector", label: `VEC[${obj.length}]`, arr: obj };
      if (obj.length >= 1 && obj.every((x) => x && typeof x === "object" && !Array.isArray(x))) return { kind: "json-table", label: `ROWS[${obj.length}]`, arr: obj };
      return { kind: "json-arr", label: `ARR[${obj.length}]`, arr: obj };
    }
    const lines = t.split("\n");
    if (lines.length >= 3 && lines.length <= 500) {
      const sep = lines[0].includes("\t") ? "\t" : (lines[0].split(",").length >= 3 ? "," : null);
      if (sep) {
        const c0 = lines[0].split(sep).length;
        if (c0 >= 2 && lines.slice(1, 5).every((l) => !l.trim() || l.split(sep).length === c0)) return { kind: "csv", label: sep === "\t" ? "TSV" : "CSV", sep };
      }
    }
    if (lines.length >= 2 && (/^#{1,4}\s+\S/m.test(t) || /```/.test(t) || (/^[-*]\s+\S/m.test(t) && /\[[^\]]+\]\(https?:/.test(t)))) {
      return { kind: "markdown", label: "MD" };
    }
    return { kind: "text", label: "TEXT" };
  }

  function cellPreview(v) {
    const d = detect(v);
    if (d.kind === "null") return '<span class="exp-null">null</span>';
    if (d.media) {
      const lbl = d.media.name || (d.media.mime || d.label);
      const sz = d.media.size ? ` · ${fmtBytes(d.media.size)}` : "";
      return `<span class="exp-kind">${esc(d.label)}</span>${esc(lbl)}${esc(sz)}`;
    }
    if (d.kind === "pdf-raw") return `<span class="exp-kind">PDF</span>${fmtBytes(String(v).length)}`;
    if (d.kind === "svg") return `<span class="exp-kind">SVG</span>${fmtBytes(String(v).length)}`;
    if (d.kind === "html") {
      const s = String(v), tm = s.match(/<title[^>]*>([^<]{1,80})/i);
      const clean = tm ? tm[1].trim()
        : s.replace(/<(script|style|head)[\s\S]*?<\/\1>/gi, " ").replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").trim().slice(0, 70);
      return `<span class="exp-kind">html</span>${esc(clean || fmtBytes(s.length))}`;
    }
    if (d.kind === "json-obj") {
      const lead = d.obj.title || d.obj.name || d.obj.url || d.obj.domain || d.obj.label;
      return esc(lead ? String(lead) : Object.entries(d.obj).slice(0, 3).map(([k, x]) => `${k}: ${x}`).join(" · "));
    }
    if (d.kind === "vector") return `<span class="exp-kind">${esc(d.label)}</span>${d.arr.slice(0, 4).map((x) => x.toFixed(3)).join(", ")}…`;
    if (d.kind === "json-table" || d.kind === "json-arr") return `<span class="exp-kind">${esc(d.label)}</span>${esc(String(v).slice(0, 70))}`;
    if (d.kind === "csv" || d.kind === "markdown") return `<span class="exp-kind">${esc(d.label)}</span>${esc(String(v).split("\n")[0].slice(0, 80))}`;
    const s = String(v);
    return esc(s.length > 140 ? s.slice(0, 140) + "…" : s);
  }

  function renderKv(obj) {
    return `<table class="ins-kv">${Object.entries(obj).map(([k, v]) => {
      const s = v == null ? "null" : (typeof v === "object" ? JSON.stringify(v) : String(v));
      const valHtml = /^https?:\/\/\S+$/i.test(s)
        ? `<a class="ins-link" href="${esc(s)}" target="_blank" rel="noopener">${esc(s)}</a>`
        : (v == null ? '<span class="exp-null">null</span>' : esc(s));
      return `<tr><td class="ins-k">${esc(k)}</td><td class="ins-v">${valHtml}</td></tr>`;
    }).join("")}</table>`;
  }

  function renderMiniTable(cols, rows) {
    const ths = cols.map((c) => `<th>${esc(c)}</th>`).join("");
    const trs = rows.slice(0, 100).map((r) => `<tr>${cols.map((c) => `<td>${esc(r[c] == null ? "null" : (typeof r[c] === "object" ? JSON.stringify(r[c]) : String(r[c])))}</td>`).join("")}</tr>`).join("");
    return `<div class="ins-tbl-wrap"><table class="ins-tbl"><thead><tr>${ths}</tr></thead><tbody>${trs}</tbody></table></div>`;
  }

  function renderVector(arr) {
    let mn = Infinity, mx = -Infinity, sum = 0, sq = 0;
    for (const x of arr) { if (x < mn) mn = x; if (x > mx) mx = x; sum += x; sq += x * x; }
    const mean = sum / arr.length, norm = Math.sqrt(sq), span = mx - mn || 1;
    const step = Math.max(1, Math.floor(arr.length / 200)), pts = [];
    for (let i = 0; i < arr.length; i += step) {
      const x = ((i / Math.max(1, arr.length - 1)) * 380).toFixed(1);
      const y = (74 - ((arr[i] - mn) / span) * 68).toFixed(1);
      pts.push(`${x},${y}`);
    }
    return `<div class="ins-vec">
      <div class="ins-vec-stats">
        <span>dim <b>${arr.length}</b></span><span>min <b>${mn.toFixed(4)}</b></span>
        <span>max <b>${mx.toFixed(4)}</b></span><span>mean <b>${mean.toFixed(4)}</b></span><span>L2 <b>${norm.toFixed(4)}</b></span>
      </div>
      <svg class="ins-spark" viewBox="0 0 380 80" preserveAspectRatio="none"><polyline fill="none" stroke="var(--accent)" stroke-width="1.5" points="${pts.join(" ")}"/></svg>
      <pre class="ins-pre">${esc("[" + arr.slice(0, 64).map((x) => x.toFixed(5)).join(", ") + (arr.length > 64 ? `, … (${arr.length - 64} more)` : "") + "]")}</pre>
    </div>`;
  }

  function renderMarkdown(s) {
    let h = esc(s);
    h = h.replace(/```(\w*)\n([\s\S]*?)```/g, '<pre class="ins-md-code">$2</pre>');
    h = h.replace(/^####\s+(.+)$/gm, "<h4>$1</h4>").replace(/^###\s+(.+)$/gm, "<h3>$1</h3>").replace(/^##\s+(.+)$/gm, "<h2>$1</h2>").replace(/^#\s+(.+)$/gm, "<h1>$1</h1>");
    h = h.replace(/`([^`\n]+)`/g, '<code class="ins-md-in">$1</code>');
    h = h.replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>");
    h = h.replace(/\[([^\]]+)\]\((https?:\/\/[^)\s]+)\)/g, '<a class="ins-link" href="$2" target="_blank" rel="noopener">$1</a>');
    h = h.replace(/^[-*]\s+(.+)$/gm, "<li>$1</li>");
    return `<div class="ins-md">${h}</div>`;
  }

  function renderHex(hex) {
    if (!hex) return '<div class="ins-empty">Binary payload (use Download to inspect)</div>';
    const lines = [];
    for (let i = 0; i < hex.length; i += 32) {
      const chunk = hex.slice(i, i + 32), bytes = chunk.match(/.{1,2}/g) || [];
      const ascii = bytes.map((b) => { const n = parseInt(b, 16); return n >= 32 && n < 127 ? String.fromCharCode(n) : "."; }).join("");
      lines.push(`${(i / 2).toString(16).padStart(6, "0")}  ${bytes.join(" ").padEnd(47, " ")}  ${ascii}`);
    }
    return `<pre class="ins-pre">${esc(lines.join("\n"))}</pre>`;
  }

  function fmtOptions(d) {
    switch (d.kind) {
      case "image": case "audio": case "video": case "pdf": case "svg-media": case "html-media":
        return [["preview", "Preview"], ["meta", "Info"]];
      case "svg": case "html": case "markdown": return [["preview", "Preview"], ["raw", "Raw"]];
      case "json-obj": return [["fields", "Fields"], ["json", "JSON"]];
      case "json-table": return [["table", "Table"], ["json", "JSON"]];
      case "vector": return [["vector", "Vector"], ["json", "JSON"]];
      case "json-arr": return [["json", "JSON"]];
      case "csv": return [["table", "Table"], ["raw", "Raw"]];
      case "binary": return [["hex", "Hex"], ["meta", "Info"]];
      case "pdf-raw": return [["meta", "Info"], ["raw", "Raw"]];
      default: return [["read", "Text"], ["raw", "Raw"]];
    }
  }

  function renderCellBody(raw, d, fmt, baseUrl, cellUrl) {
    if (d.kind === "null") return { html: '<div class="ins-empty">null</div>', isFrame: false };
    const mu = window.FG_MEDIA_UI;
    const url = d.media?.url || cellUrl || "";
    if (fmt === "meta") return { html: renderKv(d.media || { format: d.label, size: fmtBytes(String(raw).length) }), isFrame: false };
    if ((d.kind === "image" || d.kind === "svg-media") && fmt === "preview") {
      return { html: mu.imageHtml(url, d.media), isFrame: true };
    }
    if (d.kind === "audio" && fmt === "preview") return { html: mu.audioHtml(url, d.media), isFrame: false };
    if (d.kind === "video" && fmt === "preview") return { html: mu.videoHtml(url, d.media), isFrame: false };
    if ((d.kind === "pdf" || d.kind === "html-media") && fmt === "preview" && url) {
      return { html: `<iframe class="ins-iframe" ${d.kind === "html-media" ? 'sandbox=""' : ""} src="${esc(url)}"></iframe>`, isFrame: true };
    }
    if (d.kind === "svg" && fmt === "preview") {
      return { html: mu.imageHtml(`data:image/svg+xml;charset=utf-8,${encodeURIComponent(String(raw))}`, { name: "svg", mime: "image/svg+xml" }), isFrame: true };
    }
    if (d.kind === "html" && fmt === "preview") {
      const s = String(raw);
      const inject = `${baseUrl && !/<base[\s>]/i.test(s) ? `<base href="${esc(baseUrl)}">` : ""}<style>html,body{overflow:auto!important;height:auto!important;max-height:none!important;position:static!important;}</style>`;
      const doc = /<head[^>]*>/i.test(s) ? s.replace(/<head([^>]*)>/i, `<head$1>${inject}`) : `${inject}${s}`;
      return { html: `<iframe class="ins-iframe" sandbox="" referrerpolicy="no-referrer" srcdoc="${esc(doc)}"></iframe>`, isFrame: true };
    }
    if (d.kind === "markdown" && fmt === "preview") return { html: renderMarkdown(String(raw)), isFrame: false };
    if (d.kind === "json-obj" && fmt === "fields") return { html: renderKv(d.obj), isFrame: false };
    if (d.kind === "json-table" && fmt === "table") {
      const cols = [...new Set(d.arr.slice(0, 20).flatMap((o) => Object.keys(o)))];
      return { html: renderMiniTable(cols, d.arr), isFrame: false };
    }
    if (d.kind === "vector" && fmt === "vector") return { html: renderVector(d.arr), isFrame: false };
    if (d.kind === "csv" && fmt === "table") {
      const ls = String(raw).trim().split("\n"), hdr = ls[0].split(d.sep).map((x) => x.trim());
      const rows = ls.slice(1).map((l) => Object.fromEntries(hdr.map((h, i) => [h, (l.split(d.sep)[i] || "").trim()])));
      return { html: renderMiniTable(hdr, rows), isFrame: false };
    }
    if (d.kind === "binary" && fmt === "hex") return { html: renderHex(d.media?.hex), isFrame: false };
    if (fmt === "json" && (d.obj || d.arr)) return { html: `<pre class="ins-pre">${esc(JSON.stringify(d.obj || d.arr, null, 2))}</pre>`, isFrame: false };
    if (fmt === "read") return { html: `<div class="ins-prose">${esc(String(raw))}</div>`, isFrame: false };
    return { html: `<pre class="ins-pre">${esc(String(raw))}</pre>`, isFrame: false };
  }

  function renderPane(st, cols, rows, traceTbl, jobId) {
    if (!st.cell) return "";
    const rowArr = rows[st.cell.row] || [];
    const cacheKey = st.cell.rowId && traceTbl ? `${traceTbl}:${st.cell.rowId}` : null;
    const fullRow = cacheKey ? st.fullRowCache[cacheKey] : null;
    const rawVal = (fullRow && fullRow[st.cell.col] !== undefined) ? fullRow[st.cell.col] : st.cell.val;
    const d = detect(rawVal);
    const opts = fmtOptions(d);
    const curFmt = opts.some(([id]) => id === st.insFmt) ? st.insFmt : opts[0][0];
    const fmtBtns = st.insTab === "cell" ? opts.map(([id, lbl]) => `<button class="ins-fbtn${curFmt === id ? " active" : ""}" data-fmt="${id}">${lbl}</button>`).join("") : "";
    const cellUrl = st.cell.rowId && traceTbl
      ? `/api/jobs/${encodeURIComponent(jobId)}/cell?table=${encodeURIComponent(traceTbl)}&id=${encodeURIComponent(st.cell.rowId)}&col=${encodeURIComponent(st.cell.col)}`
      : "";
    const dlUrl = d.media?.url && d.media.url.startsWith("/api/") ? `${d.media.url}&download=1` : (cellUrl ? `${cellUrl}&download=1` : "");

    let bodyHtml = "", isFrame = false;
    if (st.insTab === "row") {
      bodyHtml = `<div class="ins-row-list">${cols.map((c, ci) => {
        const v = (fullRow && fullRow[c] !== undefined) ? fullRow[c] : rowArr[ci];
        const fd = detect(v);
        const inner = fd.kind === "json-obj" ? renderKv(fd.obj)
          : fd.kind === "null" ? '<span class="exp-null">null</span>'
          : (fd.media || fd.kind === "html" || fd.kind === "svg" || fd.kind === "pdf-raw")
            ? `<div class="ins-snip">${cellPreview(v)} — click to preview</div>`
            : `<div class="ins-val-wrap">${esc(String(v).length > 500 ? String(v).slice(0, 500) + "…" : String(v))}</div>`;
        const sz = fd.kind === "null" ? "" : fmtBytes(fd.media?.size || String(v).length);
        return `<div class="ins-field${c === st.cell.col ? " active" : ""}" data-fcol="${esc(c)}" data-fci="${ci}">
          <div class="ins-fhdr"><span>${esc(c)}</span><span class="ins-fmeta">${fd.label} · ${sz}</span></div>${inner}</div>`;
      }).join("")}</div>`;
    } else {
      const metaRaw = fullRow?.meta ?? rowArr[cols.indexOf("meta")];
      const baseUrl = parseJson(String(metaRaw || ""))?.url || "";
      const res = renderCellBody(rawVal, d, curFmt, baseUrl, cellUrl);
      bodyHtml = res.html; isFrame = res.isFrame;
    }

    const sz = d.kind === "null" ? "" : fmtBytes(d.media?.size || String(rawVal).length);
    const loadTag = st.fullLoading ? '<span class="ins-fmeta">…</span>' : "";
    const dlBtn = dlUrl && (d.media || d.kind === "pdf-raw") ? `<a class="ghost ins-dl" href="${esc(dlUrl)}" title="Download (${sz})" download>↓</a>` : "";
    return `<div id="resIns" class="ins-resizer" title="Drag to resize Inspector"></div>
      <div id="insPane" class="ins-pane">
        <div class="ins-hdr">
          <div class="ins-tabs">
            <button class="ins-tab${st.insTab === "cell" ? " active" : ""}" data-itab="cell">${esc(st.cell.col)}</button>
            <button class="ins-tab${st.insTab === "row" ? " active" : ""}" data-itab="row">Row ${st.offset + st.cell.row + 1}</button>
          </div>
          <div class="ins-acts">${loadTag}${fmtBtns}${dlBtn}<button class="ghost" id="cdCopy" title="Copy value">Copy</button><button class="ghost" id="cdClose" title="Close">×</button></div>
        </div>
        <div class="ins-body${isFrame ? " is-frame" : ""}">${bodyHtml}</div>
      </div>`;
  }

  return { isNum, cellPreview, renderPane };
})();
