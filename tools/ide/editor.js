/* Syntax highlighting (.tlane/.trun/.tvar/SQL/Python), Inlay Hints, CodeLens, Go-to-Def & Hover Cards */
window.FG_EDITOR = (() => {
  const KW = new Set(["namespace","project","vars","import","from","python","as","let","op","actor","fn","return","loop","type","tune","storage","worker","run","stream","sql","key"]);
  const PY_KW = new Set(["def","async","await","class","return","import","from","as","if","elif","else","for","in","while","with","try","except","finally","raise","pass","yield","lambda","and","or","not","is","None","True","False"]);
  const BUILTIN = new Set(["str","int","float","bool","bytes","json","any","list","dict","true","false","none","secret","from_store","from_parquet","from_jsonl","env","param","remote"]);
  const SQL_KW = new Set(["SELECT","FROM","WHERE","JOIN","LEFT","RIGHT","INNER","FULL","CROSS","ON","GROUP","BY","ORDER","HAVING","LIMIT","AS","AND","OR","NOT","IN","IS","NULL","CASE","WHEN","THEN","ELSE","END","DISTINCT","COUNT","SUM","AVG","MIN","MAX","COALESCE","CAST"]);
  const KW_DOCS = {
    "$=": "Stored tier: persisted in the project store and per-cell cached.",
    "$~=": "Disk-cached stored tier: persisted + local worker NVMe disk cache.",
    "~=": "Cached tier: per-cell/op cached without registering a stored target.",
    "namespace": "Logical namespace prefix for tables in this .tlane module.",
    "from_store": "Zero-copy pointer to a shared root table stored in the project store.",
    "from_parquet": "Zero-copy external Parquet root table seed.",
    "from_jsonl": "JSONL file seed for a root table.",
    "secret": "Symbolic secret reference resolved at runtime on workers (never stored in plaintext).",
  };

  const esc = (s) =>
    String(s)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  const span = (cls, text, attrs = "") => `<span class="${cls}"${attrs}>${esc(text)}</span>`;

  function markFind(html, find) {
    if (!find) return html;
    const q = esc(find).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const re = new RegExp(`(<[^>]+>|&[a-zA-Z0-9#]+;)|(${q})`, "gi");
    return html.replace(re, (m, skip, hit) => (skip ? skip : `<mark>${hit}</mark>`));
  }

  function tokenizePythonLine(line, pyCtx, find) {
    let out = "", i = 0, n = line.length;
    while (i < n) {
      if (pyCtx.triple) {
        const idx = line.indexOf(pyCtx.triple, i);
        if (idx < 0) { out += span("tok-str", line.slice(i)); break; }
        out += span("tok-str", line.slice(i, idx + 3));
        i = idx + 3; pyCtx.triple = null; continue;
      }
      const ch = line[i];
      if (ch === "#") { out += span("tok-cmt", line.slice(i)); break; }
      if (ch === "@" && /^\s*$/.test(line.slice(0, i))) {
        const mDec = line.slice(i).match(/^@[A-Za-z_][\w.]*/);
        if (mDec) { out += span("tok-ty", mDec[0]); i += mDec[0].length; continue; }
      }
      const mPref = line.slice(i).match(/^([fFrRbBuU]{1,2})("""|'''|"|')/);
      if (mPref || ch === '"' || ch === "'") {
        const pref = mPref ? mPref[1] : "";
        const q3 = line.slice(i + pref.length, i + pref.length + 3);
        const delim = (q3 === '"""' || q3 === "'''") ? q3 : (mPref ? mPref[2] : ch);
        let j = i + pref.length + delim.length;
        if (delim.length === 3) {
          const end = line.indexOf(delim, j);
          if (end < 0) { out += span("tok-str", line.slice(i)); pyCtx.triple = delim; break; }
          out += span("tok-str", line.slice(i, end + 3)); i = end + 3; continue;
        }
        while (j < n && line[j] !== delim) { if (line[j] === "\\") j++; j++; }
        out += span("tok-str", line.slice(i, Math.min(j + 1, n)));
        i = j + 1; continue;
      }
      const mNum = line.slice(i).match(/^\b(\d+(?:\.\d+)?)\b/);
      if (mNum && (i === 0 || !/\w/.test(line[i - 1]))) { out += span("tok-num", mNum[1]); i += mNum[1].length; continue; }
      const mId = line.slice(i).match(/^([A-Za-z_]\w*)/);
      if (mId) {
        const w = mId[1], after = line.slice(i + w.length);
        if (PY_KW.has(w)) out += span("tok-kw", w);
        else if (BUILTIN.has(w)) out += span("tok-ty", w);
        else if (/^\s*\(/.test(after)) out += span("tok-fn", w);
        else out += esc(w);
        i += w.length; continue;
      }
      out += esc(ch); i++;
    }
    return markFind(out, find);
  }

  function tokenizeSqlChunk(chunk) {
    let out = "", i = 0, n = chunk.length;
    while (i < n) {
      if (chunk.slice(i, i + 2) === "--") { out += span("tok-cmt", chunk.slice(i)); break; }
      if (chunk[i] === "'") {
        let j = i + 1;
        while (j < n) {
          if (chunk[j] === "'" && chunk[j + 1] === "'") { j += 2; continue; }
          if (chunk[j] === "'") { j++; break; }
          j++;
        }
        out += span("tok-str", chunk.slice(i, j)); i = j; continue;
      }
      const mId = chunk.slice(i).match(/^([A-Za-z_]\w*)/);
      if (mId) {
        const w = mId[1];
        out += SQL_KW.has(w.toUpperCase()) ? span("tok-sqlkw", w) : esc(w);
        i += w.length; continue;
      }
      out += esc(chunk[i]); i++;
    }
    return out;
  }

  function tokenizeLaneLine(line, ctx, syms, find) {
    let out = "", i = 0, n = line.length, prevWord = "", prevWasDot = false;
    while (i < n) {
      if (ctx.inSql) {
        if (line[i] === "`") { out += span("tok-str", "`"); ctx.inSql = false; i++; continue; }
        if (line.slice(i, i + 2) === "${") {
          const end = line.indexOf("}", i + 2);
          const inner = end < 0 ? line.slice(i + 2) : line.slice(i + 2, end);
          const tbl = inner.split("@")[0].trim();
          const isTbl = !!syms.tables[tbl];
          out += span("tok-sigil", "${") + (isTbl ? span("tok-tbl hov", inner, ` data-kind="table" data-name="${esc(tbl)}"`) : span("tok-col", inner)) + (end < 0 ? "" : span("tok-sigil", "}"));
          i = end < 0 ? n : end + 1; continue;
        }
        let j = i;
        while (j < n && line[j] !== "`" && line.slice(j, j + 2) !== "${") j++;
        out += tokenizeSqlChunk(line.slice(i, j));
        i = j; continue;
      }
      const ch = line[i];
      if (ch === "#" || line.slice(i, i + 2) === "//") { out += span("tok-cmt", line.slice(i)); break; }
      if (ch === '"') {
        let j = i + 1; while (j < n && line[j] !== '"') { if (line[j] === "\\") j++; j++; }
        out += span("tok-str", line.slice(i, Math.min(j + 1, n))); i = j + 1; prevWasDot = false; continue;
      }
      if (ch === "`") { out += span("tok-str", "`"); ctx.inSql = true; i++; continue; }
      const mSig = line.slice(i).match(/^(\$~=|\$=|~=)/);
      if (mSig) { out += span("tok-sigil hov", mSig[1], ` data-kind="kw" data-name="${esc(mSig[1])}"`); i += mSig[1].length; prevWasDot = false; continue; }
      const mNum = line.slice(i).match(/^\b(\d+(?:\.\d+)?(?:ms|s|m|h|TB|GB|MB|KB|B)?)\b/);
      if (mNum && (i === 0 || !/\w/.test(line[i - 1]))) { out += span("tok-num", mNum[1]); i += mNum[1].length; prevWasDot = false; continue; }
      const mId = line.slice(i).match(/^([A-Za-z_]\w*)/);
      if (mId) {
        const w = mId[1], after = line.slice(i + w.length);
        const isColDecl = ctx.inTable && /^\s*$/.test(line.slice(0, i)) && /^\s*(?:\$~?=|~?=|=|:)/.test(after);
        if (prevWasDot && (syms.tables[prevWord] || (syms.values && syms.values[prevWord]))) {
          out += span("tok-col hov", w, ` data-kind="column" data-table="${esc(prevWord)}" data-name="${esc(w)}"`);
        } else if (isColDecl) {
          out += span("tok-col hov", w, ` data-kind="column" data-table="${esc(ctx.inTable)}" data-name="${esc(w)}"`);
        } else if (KW.has(w)) {
          const hov = KW_DOCS[w] ? ` hov" data-kind="kw" data-name="${esc(w)}` : "";
          out += `<span class="tok-kw${hov}">${esc(w)}</span>`;
        } else if (syms.tables[w]) {
          out += span("tok-tbl hov", w, ` data-kind="table" data-name="${esc(w)}"`);
        } else if (syms.ops[w]) {
          out += span("tok-fn hov", w, ` data-kind="op" data-name="${esc(w)}"`);
        } else if (syms.types[w]) {
          out += span("tok-ty hov", w, ` data-kind="type" data-name="${esc(w)}"`);
        } else if (syms.values && syms.values[w]) {
          out += span("tok-col hov", w, ` data-kind="value" data-name="${esc(w)}"`);
        } else if (syms.consts && syms.consts[w]) {
          out += span("tok-param hov", w, ` data-kind="const" data-name="${esc(w)}"`);
        } else if (BUILTIN.has(w)) {
          const hov = KW_DOCS[w] ? ` hov" data-kind="kw" data-name="${esc(w)}` : "";
          out += `<span class="tok-ty${hov}">${esc(w)}</span>`;
        } else if (/^\s*=\s*[^=]/.test(after)) {
          out += span("tok-param", w);
        } else {
          out += esc(w);
        }
        prevWord = w; prevWasDot = false; i += w.length; continue;
      }
      prevWasDot = (ch === ".");
      out += esc(ch); i++;
    }
    return markFind(out, find);
  }

  function braceDelta(l) {
    let d = 0, inS = false, e = false;
    for (const c of l) {
      if (e) e = false;
      else if (inS) { e = c === "\\"; inS = c !== '"'; }
      else if (c === '"') inS = true;
      else if (c === "#") break;
      else if (c === "{") d++;
      else if (c === "}") d--;
    }
    return d;
  }

  function colCacheBadge(tName, colName, colOp, cs) {
    if (!cs || !cs.items) return "";
    const opBase = (colOp || "").split("(")[0].trim();
    const hit = cs.items.find((it) => it.kind === "edge" && (it.label === `${tName}.${colName}` || (opBase && it.op_name === opBase)));
    if (!hit) return "";
    const { fmtBytes } = window.FG_CACHE || { fmtBytes: (b) => b + "B" };
    return ` · ${fmtBytes(hit.bytes)}`;
  }

  function matchPlanStatus(planEntries, tbl, col, opName) {
    if (!planEntries || !planEntries.length) return null;
    const hit = planEntries.find((e) => {
      const n = String(e.node || "");
      if (col && (n === `${tbl}.${col}` || n.endsWith(`.${tbl}.${col}`))) return true;
      if (!col && tbl && (n === tbl || n.endsWith(`.${tbl}`))) return true;
      if (opName && e.op_name && e.op_name === opName) return true;
      return false;
    });
    return hit ? String(hit.status || "").toLowerCase() : null;
  }

  function renderCode(text, opts) {
    if (!text) return '<div class="empty">No content recorded for this file in this run.</div>';
    const { lang, syms, find, inlayHints, flashLine, cacheSummary, planEntries } = opts;
    const lines = text.replace(/\n$/, "").split("\n");
    const ctx = { inSql: false, inTable: null, depth: 0 }, pyCtx = { triple: null };
    const rows = [];
    for (let idx = 0; idx < lines.length; idx++) {
      const l = lines[idx], ln = idx + 1;
      const mTbl = lang === "lane" && !ctx.inTable && l.match(/^\s*let\s+(\w+)\s*(?:\$~?=|~?=|=)\s*(?:\w+\s+)?(\{|sql)/);
      const mVal = lang === "lane" && !ctx.inTable && !mTbl && l.match(/^\s*let\s+(\w+)\s*(?:\$~?=|~?=|=)\s*(\w+)\(/);
      let planSt = null;
      if (mTbl) planSt = matchPlanStatus(planEntries, mTbl[1], null, null);
      else if (mVal) planSt = matchPlanStatus(planEntries, mVal[1], null, mVal[2]);
      if (mTbl && mTbl[2] === "{") { ctx.inTable = mTbl[1]; ctx.depth = 0; }
      let html = lang === "python" ? tokenizePythonLine(l, pyCtx, find) : tokenizeLaneLine(l, ctx, syms, find);
      if (lang === "lane" && ctx.inTable && ctx.depth === 1) {
        const mCol = l.match(/^\s*(\w+)\s*(?:\$~?=|~?=|=)\s*(\w+)\(/);
        if (mCol) {
          planSt = matchPlanStatus(planEntries, ctx.inTable, mCol[1], mCol[2]) || planSt;
          if (inlayHints && syms.tables[ctx.inTable]) {
            const c = syms.tables[ctx.inTable].columns.find((x) => x.name === mCol[1]);
            if (c) {
              const ty = c.type && c.type !== "any" ? `: ${c.type}` : "";
              const cb = colCacheBadge(ctx.inTable, c.name, c.op, cacheSummary);
              if (ty || cb) html += `<span class="inlay-hint">${esc(ty + cb)}</span>`;
            }
          }
        }
      }
      if (planSt && ["cached", "stale", "new"].includes(planSt)) {
        const lbl = planSt === "stale" ? "stale · recompute" : planSt;
        html += `<span class="plan-tag plan-${planSt}">${lbl}</span>`;
      }
      if (ctx.inTable) { ctx.depth += braceDelta(l); if (ctx.depth <= 0) { ctx.inTable = null; ctx.depth = 0; } }
      const pCls = planSt && ["cached", "stale", "new"].includes(planSt) ? ` plan-line-${planSt}` : "";
      const cls = `ed-line${flashLine === ln ? " line-flash" : ""}${pCls}`;
      rows.push(`<span id="L${ln}" class="${cls}">${html || " "}</span>`);
    }
    return rows.join("\n");
  }

  function renderDiff(aText, bText, syms, find) {
    const a = (aText || "").split("\n"), b = (bText || "").split("\n"), max = Math.max(a.length, b.length);
    const ctxA = { inSql: false, inTable: null }, ctxB = { inSql: false, inTable: null };
    let rows = "";
    for (let i = 0; i < max; i++) {
      const la = a[i], lb = b[i];
      if (la === lb) {
        tokenizeLaneLine(la ?? "", ctxA, syms, "");
        rows += `<tr><td class="ln">${i + 1}</td><td class="lc">${tokenizeLaneLine(lb ?? "", ctxB, syms, find)}</td></tr>`;
      } else {
        if (la !== undefined) rows += `<tr class="diff-del"><td class="ln">-${i + 1}</td><td class="lc">${tokenizeLaneLine(la, ctxA, syms, find)}</td></tr>`;
        if (lb !== undefined) rows += `<tr class="diff-add"><td class="ln">+${i + 1}</td><td class="lc">${tokenizeLaneLine(lb, ctxB, syms, find)}</td></tr>`;
      }
    }
    return `<table class="code-table">${rows}</table>`;
  }

  function renderSampleHtml(s) {
    if (!s) return '<div class="hc-src">Loading sample rows...</div>';
    if (s.note && !s.rows.length) return `<div class="hc-src">${esc(s.note)}</div>`;
    const statBits = [];
    if (s.stats && s.stats.distinct !== undefined) statBits.push(`${s.stats.distinct} distinct`);
    if (s.stats && s.stats.nulls !== undefined) statBits.push(`${s.stats.nulls} nulls`);
    const statStr = statBits.length ? ` · ${statBits.join(" · ")}` : "";
    if (!s.rows.length) return `<div class="hc-src">${s.total_rows} rows (empty)${statStr}</div>`;
    const th = s.columns.map((c) => `<th>${esc(c)}</th>`).join("");
    const tr = s.rows.map((r) => `<tr>${r.map((v) => `<td title="${esc(v)}">${esc(v)}</td>`).join("")}</tr>`).join("");
    return `<div class="hc-sec"><span>Sample Data${esc(statStr)}</span><span>${s.rows.length} of ${s.total_rows} rows</span></div><table class="sample-tbl"><thead><tr>${th}</tr></thead><tbody>${tr}</tbody></table>`;
  }

  const HOV_KW = new Set(["interface", "type", "let", "def", "async", "class"]);
  const HOV_TY = new Set(["str", "int", "float", "bool", "bytes", "tensor", "list", "dict", "any", "None", "blob", "path", "timestamp"]);

  function highlightHoverCode(code) {
    return String(code || "").split("\n").map((line) => {
      const cIdx = line.indexOf("//");
      const head = cIdx >= 0 ? line.slice(0, cIdx) : line;
      const tail = cIdx >= 0 ? span("tok-cmt", line.slice(cIdx)) : "";
      let out = "", i = 0, n = head.length, prevKw = "";
      while (i < n) {
        const ch = head[i];
        if (ch === '"' || ch === "'") {
          let j = i + 1; while (j < n && head[j] !== ch) { if (head[j] === "\\") j++; j++; }
          out += span("tok-str", head.slice(i, Math.min(j + 1, n))); i = j + 1; continue;
        }
        const mn = head.slice(i).match(/^\b(\d+(?:\.\d+)?)\b/);
        if (mn && (i === 0 || !/\w/.test(head[i - 1]))) { out += span("tok-num", mn[1]); i += mn[1].length; continue; }
        const mi = head.slice(i).match(/^([A-Za-z_]\w*)/);
        if (mi) {
          const w = mi[1], after = head.slice(i + w.length);
          if (HOV_KW.has(w)) { out += span("tok-kw", w); prevKw = w; }
          else if (prevKw === "interface" || prevKw === "type" || prevKw === "class") { out += span("tok-tbl", w); prevKw = ""; }
          else if (prevKw === "def" || /^\s*\(/.test(after)) { out += span("tok-fn", w); prevKw = ""; }
          else if (HOV_TY.has(w) || (/^[A-Z]/.test(w) && !/^\s*:/.test(after))) { out += span("tok-ty", w); prevKw = ""; }
          else if (/^\s*:/.test(after) || prevKw === "let") { out += span("tok-col", w); prevKw = ""; }
          else { out += esc(w); prevKw = ""; }
          i += w.length; continue;
        }
        out += esc(ch); i++;
      }
      return out + tail;
    }).join("\n");
  }

  function buildHoverHtml(kind, name, tbl, syms, cachedSample) {
    if (kind === "table" && syms.tables[name]) {
      const t = syms.tables[name];
      const body = t.columns.map((c) => `  ${c.name}: ${c.type};${c.op ? "  // " + c.op : ""}`).join("\n");
      return `<div class="hc-hdr"><span>${esc(t.kind)} <code>${esc(name)}</code></span><span style="display:flex;gap:12px"><span class="hc-link" data-open-data="${esc(name)}">Data</span><span class="hc-link" data-open-sql="${esc(name)}">SQL</span><span class="hc-link" data-open-dag="${esc(name)}">DAG</span><span class="hc-link" data-pin-tbl="${esc(name)}">Pin</span></span></div><div class="hc-code">${highlightHoverCode(`interface ${name} {\n${body}\n}`)}</div><div id="hcSample">${renderSampleHtml(cachedSample)}</div>`;
    }
    if (kind === "column" && syms.tables[tbl]) {
      const col = syms.tables[tbl].columns.find((c) => c.name === name) || { name, type: "any", op: "", line: 1 };
      const opBase = (col.op || "").split("(")[0].trim();
      const pinLnk = opBase ? `<span class="hc-link" data-pin-op="${esc(opBase)}" data-pin-lbl="${esc(tbl + "." + name)}">Pin</span>` : "";
      const code = `${tbl}.${name}: ${col.type}${col.op ? "\n// " + col.op : ""}`;
      return `<div class="hc-hdr"><span><code>${esc(tbl)}.${esc(name)}</code></span><span style="display:flex;gap:10px">${pinLnk}<span class="hc-link" data-goto="table" data-line="${col.line || 1}">:${col.line || 1}</span></span></div><div class="hc-code">${highlightHoverCode(code)}</div><div id="hcSample">${renderSampleHtml(cachedSample)}</div>`;
    }
    if (kind === "column" && syms.values && syms.values[tbl]) {
      const v = syms.values[tbl];
      return `<div class="hc-hdr"><span>value field <code>${esc(tbl)}.${esc(name)}</code></span><span class="hc-link" data-goto="table" data-line="${v.line}">Go to line ${v.line}</span></div><div class="hc-code">${highlightHoverCode(`${tbl}.${name}  // from ${v.type}`)}</div><div id="hcSample">${renderSampleHtml(cachedSample)}</div>`;
    }
    if (kind === "op" && syms.ops[name]) {
      const o = syms.ops[name];
      const base = String(o.source || "").split("/").pop() || o.source || "";
      const codeHtml = cachedSample && cachedSample.pySnippet
        ? highlightPySnippet(cachedSample.pySnippet)
        : highlightHoverCode(o.signature);
      const vers = Array.isArray(o.versions) ? o.versions : [];
      const verHtml = vers.length ? `<div class="hc-vers"><div class="hc-vers-hdr"><span>Versions</span><span class="hc-ver-badge${o.older_active ? " multi" : ""}">${esc(o.version_badge || `v${vers[0].ver}`)}</span></div>${vers.map((v) => {
        const rows = Number(v.rows_out || 0) + Number(v.rows_cached || 0);
        return `<div class="hc-ver-row${v.current ? " is-cur" : ""}"><span><b>v${v.ver}</b> <code>${esc((v.op_key || "").slice(0, 8))}</code>${v.current ? " · current" : " · prior (kept)"}</span><span>${rows.toLocaleString()} rows${v.defined_in_job ? ` · ${esc(v.defined_in_job)}` : ""}</span></div>`;
      }).join("")}</div>` : "";
      return `<div class="hc-code" id="hcOpCode" style="margin:0 0 8px">${codeHtml}</div>${verHtml}<div class="hc-foot"><span class="hc-link" data-goto="py" data-path="${esc(o.source)}" data-line="${o.py_line || 1}">${esc(base)}:${o.py_line || 1}</span><span class="hc-src">⌘/Ctrl+Click</span></div>`;
    }
    if (kind === "type" && syms.types[name]) {
      const t = syms.types[name];
      const code = t.kind === "record" ? `interface ${name} {\n${t.fields.map((f) => `  ${f.name}: ${f.type};`).join("\n")}\n}` : `type ${name} = ${t.rhs}`;
      return `<div class="hc-hdr"><span>type <code>${esc(name)}</code></span><span class="hc-link" data-goto="table" data-line="${t.line}">Go to line ${t.line}</span></div><div class="hc-code">${highlightHoverCode(code)}</div>`;
    }
    if (kind === "value" && syms.values && syms.values[name]) {
      const v = syms.values[name];
      return `<div class="hc-hdr"><span>value <code>${esc(name)}</code></span><span class="hc-link" data-goto="table" data-line="${v.line}">Go to line ${v.line}</span></div><div class="hc-code">${highlightHoverCode(`let ${name}: ${v.type} = ${v.op}`)}</div><div id="hcSample">${renderSampleHtml(cachedSample)}</div>`;
    }
    if (kind === "const" && syms.consts && syms.consts[name]) {
      const c = syms.consts[name];
      const gotoTab = c.source === "tvar" ? "tvar" : "table";
      return `<div class="hc-hdr"><span>const <code>${esc(name)}</code> (${esc(c.source)})</span><span class="hc-link" data-goto="${gotoTab}" data-line="${c.line}">Go to line ${c.line}</span></div><div class="hc-code">${highlightHoverCode(`${name} = ${c.value}`)}</div>`;
    }
    if (kind === "kw" && KW_DOCS[name]) {
      return `<div class="hc-hdr"><code>${esc(name)}</code></div><div class="hc-doc">${esc(KW_DOCS[name])}</div>`;
    }
    return null;
  }

  function quickExtractSyms(tlane) {
    const tables = {}, ops = {}, types = {}, values = {}, consts = {};
    if (!tlane) return { tables, ops, types, values, consts, actors: [], views: [], dag: { edges: [] } };
    const lines = tlane.split("\n");
    lines.forEach((l, i) => {
      const ln = i + 1;
      let m;
      if ((m = l.match(/^\s*from\s+python\("([^"]+)"\)\s+import\s+(.+)$/))) {
        m[2].replace(/[()]/g, "").split(",").forEach((p) => {
          const parts = p.trim().split(/\s+as\s+/);
          const local = (parts[1] || parts[0] || "").trim();
          if (local) ops[local] = { name: local, py_name: parts[0].trim(), source: m[1], line: ln, py_line: 1, signature: `def ${parts[0].trim()}(...)`, return_type: "any", doc: "" };
        });
      } else if ((m = l.match(/^\s*type\s+(\w+)\s*(?:\{|=)/))) {
        types[m[1]] = { kind: "record", line: ln, fields: [] };
      } else if ((m = l.match(/^\s*let\s+(\w+)\s*(?:\$~?=|~?=|=)\s*(?:\w+\s+)?(\{|sql)/))) {
        tables[m[1]] = { kind: m[2] === "sql" ? "view" : "table", line: ln, sources: [], columns: [{ name: "_id", type: "str", op: "", line: ln }] };
      } else if ((m = l.match(/^\s*let\s+(\w+)\s*(?:\$~?=|~?=|=)\s*(.+)$/))) {
        if (!tables[m[1]]) values[m[1]] = { name: m[1], line: ln, op: m[2].trim(), type: "any" };
      }
    });
    return { tables, ops, types, values, consts, actors: [], views: [], dag: { edges: [] } };
  }

  function highlightPySnippet(code) {
    const pyCtx = { triple: null };
    return String(code || "").split("\n").map((l) => tokenizePythonLine(l, pyCtx, "")).join("\n");
  }

  return { esc, renderCode, renderDiff, renderSampleHtml, buildHoverHtml, highlightPySnippet, quickExtractSyms };
})();
