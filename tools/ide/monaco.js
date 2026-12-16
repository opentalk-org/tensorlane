/* Monaco Editor (VS Code engine) + fg-lane LSP bridge + metrics-viewer theme */
window.FG_MONACO = (() => {
  const CDN = "https://cdn.jsdelivr.net/npm/monaco-editor@0.52.2/min/vs";
  let loadPromise = null, registered = false, ed = null, mountedContainer = null, ctxRef = null, lensEmitter = null;
  let diagTimer = null, planDecos = [], suppressChange = false, lastModelKey = null;

  async function lsp(method, text, uri, line = 0, col = 0) {
    try {
      const r = await fetch("/api/lsp", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ method, text, uri: uri || "file:///pipeline.tlane", line, col }),
      });
      if (!r.ok) return null;
      return (await r.json()).result;
    } catch { return null; }
  }

  function ensureMonaco() {
    if (window.monaco) return Promise.resolve(window.monaco);
    if (loadPromise) return loadPromise;
    loadPromise = new Promise((resolve, reject) => {
      const s = document.createElement("script");
      s.src = `${CDN}/loader.js`;
      s.onload = () => {
        window.require.config({ paths: { vs: CDN } });
        window.require(["vs/editor/editor.main"], () => {
          registerLanguageAndTheme(window.monaco);
          resolve(window.monaco);
        }, reject);
      };
      s.onerror = () => reject(new Error("Monaco CDN unreachable"));
      document.head.appendChild(s);
    });
    return loadPromise;
  }

  function registerLanguageAndTheme(m) {
    if (registered) return;
    registered = true;
    m.languages.register({ id: "tlane", extensions: [".tlane", ".trun", ".tvar"] });
    m.languages.setLanguageConfiguration("tlane", {
      comments: { lineComment: "#" },
      brackets: [["{", "}"], ["[", "]"], ["(", ")"]],
      autoClosingPairs: [{ open: "{", close: "}" }, { open: "[", close: "]" }, { open: "(", close: ")" }, { open: '"', close: '"' }, { open: "`", close: "`" }],
      surroundingPairs: [{ open: "{", close: "}" }, { open: "[", close: "]" }, { open: "(", close: ")" }, { open: '"', close: '"' }],
    });
    m.languages.setMonarchTokensProvider("tlane", {
      keywords: ["namespace", "project", "vars", "import", "from", "python", "as", "let", "op", "actor", "fn", "return", "loop", "type", "tune", "storage", "worker", "run", "stream", "sql", "key"],
      types: ["str", "int", "float", "bool", "bytes", "json", "any", "list", "dict", "tensor", "blob", "path", "timestamp", "true", "false", "none", "secret", "from_store", "from_parquet", "from_jsonl", "env", "param", "remote"],
      sqlKeywords: ["SELECT", "FROM", "WHERE", "JOIN", "LEFT", "RIGHT", "INNER", "FULL", "CROSS", "ON", "GROUP", "BY", "ORDER", "HAVING", "LIMIT", "AS", "AND", "OR", "NOT", "IN", "IS", "NULL", "CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT", "COUNT", "SUM", "AVG", "MIN", "MAX", "COALESCE", "CAST"],
      tokenizer: {
        root: [
          [/#.*$/, "comment"],
          [/\/\/.*$/, "comment"],
          [/\b(let|from|type|actor|op)\b(\s+)([A-Za-z_]\w*)/, ["keyword", "", "type"]],
          [/([A-Za-z_]\w*)(\.)([A-Za-z_]\w*)/, ["type", "delimiter", "property"]],
          [/([A-Za-z_]\w*)(\s*)(:|\$~?=|~?=)/, ["property", "", "operator.sigil"]],
          [/\$~=|\$=|~=/, "operator.sigil"],
          [/`/, { token: "string", next: "@sql" }],
          [/"([^"\\]|\\.)*"/, "string"],
          [/\b\d+(?:\.\d+)?(?:ms|s|m|h|TB|GB|MB|KB|B)?\b/, "number"],
          [/[A-Za-z_]\w*(?=\s*\()/, { cases: { "@keywords": "keyword", "@types": "type", "@default": "function" } }],
          [/[A-Za-z_]\w*/, { cases: { "@keywords": "keyword", "@types": "type", "@default": "identifier" } }],
          [/[{}()\[\],.:=]/, "delimiter"],
        ],
        sql: [
          [/`/, { token: "string", next: "@pop" }],
          [/\$\{[^}]*\}/, "type"],
          [/--.*$/, "comment"],
          [/'([^']|'')*'/, "string"],
          [/[A-Za-z_]\w*/, { cases: { "@sqlKeywords": "keyword", "@default": "identifier" } }],
        ],
      },
    });

    m.editor.defineTheme("metrics-viewer-dark", {
      base: "vs-dark",
      inherit: true,
      semanticHighlighting: true,
      rules: [
        { token: "comment", foreground: "999fa7", fontStyle: "italic" },
        { token: "keyword", foreground: "9792ec" },
        { token: "string", foreground: "71b262" },
        { token: "number", foreground: "ffb06e" },
        { token: "operator", foreground: "ffb06e" },
        { token: "operator.sigil", foreground: "ffb06e", fontStyle: "bold" },
        { token: "type", foreground: "0db5b5" },
        { token: "class", foreground: "0db5b5" },
        { token: "namespace", foreground: "0db5b5" },
        { token: "function", foreground: "609efa" },
        { token: "property", foreground: "9cdcfe" },
        { token: "parameter", foreground: "ffb06e" },
        { token: "variable", foreground: "e5e8ec" },
        { token: "identifier", foreground: "e5e8ec" },
        { token: "delimiter", foreground: "b9bec4" },
      ],
      colors: {
        "editor.background": "#0d1116",
        "editor.foreground": "#e5e8ec",
        "editorGutter.background": "#13181d",
        "editorLineNumber.foreground": "#646971",
        "editorLineNumber.activeForeground": "#b9bec4",
        "editor.selectionBackground": "#1c314e",
        "editor.lineHighlightBackground": "#1c2127",
        "editorCursor.foreground": "#609efa",
        "editorWidget.background": "#252b32",
        "editorWidget.border": "#2f353c",
        "editorHoverWidget.background": "#252b32",
        "editorHoverWidget.border": "#2f353c",
        "editorSuggestWidget.background": "#252b32",
        "editorSuggestWidget.border": "#2f353c",
        "editorSuggestWidget.selectedBackground": "#1c314e",
        "editorInlayHint.foreground": "#646971",
        "editorInlayHint.background": "#00000000",
      },
    });

    const semLegend = {
      tokenTypes: ["function", "class", "property", "variable", "type", "operator", "keyword", "parameter", "namespace"],
      tokenModifiers: ["declaration", "readonly"],
    };
    m.languages.registerDocumentSemanticTokensProvider("tlane", {
      getLegend: () => semLegend,
      async provideDocumentSemanticTokens(model) {
        const res = await lsp("textDocument/semanticTokens/full", model.getValue(), ctxRef?.uri);
        const data = res && Array.isArray(res.data) ? new Uint32Array(res.data) : new Uint32Array(0);
        return { data };
      },
      releaseDocumentSemanticTokens() {},
    });

    const kindMap = { 3: 1, 5: 3, 6: 4, 7: 5, 14: 17, 21: 14 };
    m.languages.registerCompletionItemProvider("tlane", {
      triggerCharacters: [".", "$", "~", "@", '"'],
      async provideCompletionItems(model, pos) {
        const uri = ctxRef?.uri || "file:///pipeline.tlane";
        const word = model.getWordUntilPosition(pos);
        const range = { startLineNumber: pos.lineNumber, endLineNumber: pos.lineNumber, startColumn: word.startColumn, endColumn: word.endColumn };
        const res = await lsp("completion", model.getValue(), uri, pos.lineNumber - 1, pos.column - 1);
        const list = Array.isArray(res) ? res : (res && Array.isArray(res.items) ? res.items : []);
        const out = list.map((it) => ({
          label: it.label, kind: kindMap[it.kind] || m.languages.CompletionItemKind.Text,
          detail: it.detail || "", documentation: typeof it.documentation === "string" ? it.documentation : it.documentation?.value || "",
          insertText: it.insertText || it.label, range,
        }));
        const linePrefix = model.getLineContent(pos.lineNumber).slice(0, pos.column - 1);
        const dotMatch = linePrefix.match(/(\w+)\.\w*$/);
        const syms = ctxRef?.syms || {};
        if (dotMatch && syms.tables?.[dotMatch[1]]) {
          const seen = new Set(out.map((x) => x.label));
          for (const c of syms.tables[dotMatch[1]].columns || []) {
            if (!seen.has(c.name)) out.push({ label: c.name, kind: m.languages.CompletionItemKind.Field, detail: c.type, insertText: c.name, range });
          }
        } else if (!out.length) {
          Object.keys(syms.tables || {}).forEach((t) => out.push({ label: t, kind: m.languages.CompletionItemKind.Struct, detail: "table", insertText: t, range }));
          Object.keys(syms.ops || {}).forEach((o) => out.push({ label: o, kind: m.languages.CompletionItemKind.Function, detail: syms.ops[o].signature || "op", insertText: o, range }));
          Object.keys(syms.types || {}).forEach((t) => out.push({ label: t, kind: m.languages.CompletionItemKind.Interface, detail: "type", insertText: t, range }));
        }
        return { suggestions: out };
      },
    });

    m.languages.registerDefinitionProvider("tlane", {
      async provideDefinition(model, pos) {
        const w = model.getWordAtPosition(pos);
        if (!w || !ctxRef) return null;
        const word = w.word, syms = ctxRef.syms || {};
        if (syms.ops?.[word] && ctxRef.onOpenPy) {
          ctxRef.onOpenPy(syms.ops[word].source, syms.ops[word].py_line || 1);
          return null;
        }
        if (syms.tables?.[word]) return { uri: model.uri, range: new m.Range(syms.tables[word].line || 1, 1, syms.tables[word].line || 1, 1) };
        if (syms.types?.[word]) return { uri: model.uri, range: new m.Range(syms.types[word].line || 1, 1, syms.types[word].line || 1, 1) };
        const res = await lsp("definition", model.getValue(), ctxRef.uri, pos.lineNumber - 1, pos.column - 1);
        const loc = Array.isArray(res) ? res[0] : res;
        if (loc?.range) return { uri: model.uri, range: new m.Range(loc.range.start.line + 1, loc.range.start.character + 1, loc.range.end.line + 1, loc.range.end.character + 1) };
        return null;
      },
    });

    m.languages.registerDocumentFormattingEditProvider("tlane", {
      async provideDocumentFormattingEdits(model) {
        const res = await lsp("formatting", model.getValue(), ctxRef?.uri);
        if (!Array.isArray(res)) return [];
        return res.map((e) => ({
          range: new m.Range(e.range.start.line + 1, e.range.start.character + 1, e.range.end.line + 1, e.range.end.character + 1),
          text: e.newText,
        }));
      },
    });

    lensEmitter = new m.Emitter();
    m.languages.registerCodeLensProvider("tlane", {
      onDidChange: lensEmitter.event,
      provideCodeLenses(model) {
        const syms = ctxRef?.syms || {};
        const cs = ctxRef?.cacheSummary;
        const { fmtBytes } = window.FG_CACHE || { fmtBytes: (b) => b + "B" };
        const lenses = [];
        const lines = model.getValue().split("\n");
        for (let i = 0; i < lines.length; i++) {
          const mt = lines[i].match(/^\s*let\s+(\w+)\s*(?:\$~?=|~?=|=)\s*(?:\w+\s+)?(\{|sql)/);
          if (!mt) continue;
          const t = mt[1], tObj = syms.tables?.[t] || {}, ln = i + 1;
          const range = { startLineNumber: ln, startColumn: 1, endLineNumber: ln, endColumn: 1 };
          const nCols = Math.max(0, (tObj.columns || []).length - 1);
          const ops = new Set((tObj.columns || []).map((c) => (c.op || "").split("(")[0].trim()).filter(Boolean));
          const hits = (cs?.items || []).filter((it) => (it.kind === "group" && (it.label === t || (it.label || "").endsWith("." + t))) || (it.kind === "edge" && ((it.label || "").startsWith(t + ".") || (it.op_name && ops.has(it.op_name)))));
          const sz = hits.reduce((a, x) => a + (x.bytes || 0), 0);
          const pinned = hits.some((x) => x.status === "pinned");
          const stDot = pinned ? "◆" : (sz > 0 ? "●" : "○");
          const info = sz > 0 && nCols > 0 ? `${stDot} ${fmtBytes(sz)} · ${nCols} cols` : (sz > 0 ? `${stDot} ${fmtBytes(sz)}` : (nCols > 0 ? `${stDot} ${nCols} cols` : ""));
          if (info) lenses.push({ range, command: { id: "fg.openData", title: info, arguments: [t] } });
          lenses.push({ range, command: { id: "fg.openData", title: "⊞ Data", arguments: [t] } });
          lenses.push({ range, command: { id: "fg.openDag", title: "⑂ DAG", arguments: [t] } });
          lenses.push({ range, command: { id: "fg.openSql", title: ">_ SQL", arguments: [t] } });
          if (hits.length) lenses.push({ range, command: { id: "fg.pinTable", title: pinned ? "◈ Unpin" : "◇ Pin", arguments: [t, hits[0].kind, hits[0].key, pinned] } });
        }
        return { lenses, dispose: () => {} };
      },
    });
    m.editor.registerCommand("fg.openData", (_a, t) => ctxRef?.onLens?.("preview", t));
    m.editor.registerCommand("fg.openDag", (_a, t) => ctxRef?.onLens?.("dag", t));
    m.editor.registerCommand("fg.openSql", (_a, t) => ctxRef?.onLens?.("sql", t));
    m.editor.registerCommand("fg.pinTable", (_a, t, kind, key, pinned) => ctxRef?.onLens?.("pin", t, { kind, key, pinned }));

    m.languages.registerInlayHintsProvider("tlane", {
      async provideInlayHints(model) {
        if (!ctxRef?.inlayHints) return { hints: [], dispose: () => {} };
        const res = await lsp("inlayHint", model.getValue(), ctxRef.uri);
        if (!Array.isArray(res)) return { hints: [], dispose: () => {} };
        return {
          hints: res.map((h) => ({
            position: { lineNumber: (h.position?.line || 0) + 1, column: (h.position?.character || 0) + 1 },
            label: typeof h.label === "string" ? h.label : (h.label || []).map((x) => x.value).join(""),
            kind: m.languages.InlayHintKind.Type, paddingLeft: true,
          })),
          dispose: () => {},
        };
      },
    });
  }

  function resolveHoverToken(model, pos, syms) {
    if (!model || !pos || !syms) return null;
    const w = model.getWordAtPosition(pos);
    if (!w) return null;
    const word = w.word, line = model.getLineContent(pos.lineNumber);
    const before = line.slice(0, w.startColumn - 1);
    const dot = before.match(/(\w+)\.$/);
    if (dot && (syms.tables?.[dot[1]] || syms.values?.[dot[1]])) return { kind: "column", name: word, tbl: dot[1] };
    if (syms.tables?.[word]) return { kind: "table", name: word, tbl: "" };
    if (syms.ops?.[word]) return { kind: "op", name: word, tbl: "" };
    if (syms.types?.[word]) return { kind: "type", name: word, tbl: "" };
    if (syms.values?.[word]) return { kind: "value", name: word, tbl: "" };
    if (syms.consts?.[word]) return { kind: "const", name: word, tbl: "" };
    for (const [tn, tv] of Object.entries(syms.tables || {})) {
      if ((tv.columns || []).some((c) => c.name === word && c.line === pos.lineNumber)) return { kind: "column", name: word, tbl: tn };
    }
    return null;
  }

  function scheduleDiags(m, model, uri) {
    clearTimeout(diagTimer);
    diagTimer = setTimeout(async () => {
      if (!model || model.isDisposed()) return;
      const ds = await lsp("diagnostics", model.getValue(), uri);
      if (!Array.isArray(ds) || model.isDisposed()) return;
      const sevMap = { 1: m.MarkerSeverity.Error, 2: m.MarkerSeverity.Warning, 3: m.MarkerSeverity.Info, 4: m.MarkerSeverity.Hint };
      m.editor.setModelMarkers(model, "fg-lane", ds.map((d) => ({
        severity: sevMap[d.severity] || m.MarkerSeverity.Error,
        message: d.message || "",
        startLineNumber: (d.range?.start?.line || 0) + 1, startColumn: (d.range?.start?.character || 0) + 1,
        endLineNumber: (d.range?.end?.line || 0) + 1, endColumn: Math.max(2, (d.range?.end?.character || 0) + 2),
      })));
    }, 260);
  }

  function findPlanItem(planEntries, tbl, col, op) {
    return planEntries.find((e) => { const n = String(e.node || ""); return (col && (n === `${tbl}.${col}` || n.endsWith(`.${tbl}.${col}`))) || (!col && tbl && (n === tbl || n.endsWith(`.${tbl}`))) || (op && e.op_name === op); }) || null;
  }
  function findCacheMatch(cs, entry, tbl, col) {
    const items = cs?.items; if (!items) return null;
    return (entry?.edge_hash && items.find((i) => i.hash === entry.edge_hash))
      || (col && tbl && items.find((i) => i.kind === "edge" && i.label === `${tbl}.${col}`))
      || (entry?.op_name && items.find((i) => i.op_name === entry.op_name))
      || (tbl && items.find((i) => i.label === tbl || (i.label || "").endsWith(`.${tbl}`))) || null;
  }
  function extractDefSnippets(src) {
    const map = new Map(), lines = String(src || "").split("\n");
    const norm = (s) => s.replace(/\s+/g, " ").trim();
    let curTbl = null, depth = 0;
    for (let i = 0; i < lines.length; i++) {
      const l = lines[i];
      const mTbl = !curTbl && l.match(/^\s*let\s+(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(?:\w+\s+)?(\{|sql)/);
      const mVal = !curTbl && !mTbl && l.match(/^\s*let\s+(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(\w+)\(/);
      if (mVal) map.set(mVal[1], norm(l));
      if (mTbl) {
        if (mTbl[2] === "sql") {
          let blk = l, j = i, ticks = (l.match(/`/g) || []).length;
          while (ticks < 2 && ++j < lines.length) { blk += "\n" + lines[j]; ticks += (lines[j].match(/`/g) || []).length; }
          map.set(mTbl[1], norm(blk));
        } else { curTbl = mTbl[1]; depth = 0; }
      }
      if (curTbl && depth === 1) {
        const mc = l.match(/^\s*(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(\w+)\(/);
        if (mc) map.set(`${curTbl}.${mc[1]}`, norm(l));
        if (/\bfrom\s+sql`/.test(l)) {
          let blk = l, j = i, ticks = (l.match(/`/g) || []).length;
          while (ticks < 2 && ++j < lines.length) { blk += "\n" + lines[j]; ticks += (lines[j].match(/`/g) || []).length; }
          map.set(curTbl, norm(blk));
        }
      }
      if (curTbl) { for (const c of l) { if (c === "{") depth++; else if (c === "}") depth--; } if (depth <= 0) { curTbl = null; depth = 0; } }
    }
    return map;
  }
  function staleReason(rawSt, entry, tbl, col, curMap, savedMap) {
    if (rawSt === "staleop") return "op changed";
    if (!savedMap || !savedMap.size) return entry?.op_name ? "args changed" : "sql changed";
    const key = col ? `${tbl}.${col}` : tbl;
    const cur = curMap.get(key), prev = savedMap.get(key);
    if (cur && prev && cur !== prev) return entry?.op_name ? "args changed" : "sql changed";
    return "upstream changed";
  }
  function formatPlanLabel(st, cm, reason) {
    const { fmtBytes, fmtUsd } = window.FG_CACHE || { fmtBytes: (b) => b + "B", fmtUsd: () => "" };
    const bits = [];
    if (cm?.cells > 0) bits.push(`${cm.cells.toLocaleString()} rows`);
    if (st === "cached") { if (cm?.bytes > 0) bits.push(fmtBytes(cm.bytes)); return `  ✓ cached${bits.length ? " · " + bits.join(" · ") : ""}`; }
    if (st.startsWith("stale")) { if (cm?.recompute_usd >= 0.001) bits.push(fmtUsd(cm.recompute_usd)); return `  ↻ recompute${reason ? ` (${reason})` : ""}${bits.length ? " · " + bits.join(" · ") : ""}`; }
    if (cm?.bytes > 0) bits.push(fmtBytes(cm.bytes));
    return `  + new${bits.length ? " · " + bits.join(" · ") : ""}`;
  }

  function applyHistoricalDecorations(m, editor, text, syms) {
    const ops = syms?.ops || {}, lines = text.split("\n"), decos = [];
    let curTbl = null, depth = 0;
    for (let i = 0; i < lines.length; i++) {
      const l = lines[i], ln = i + 1;
      const mTbl = !curTbl && l.match(/^\s*let\s+(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(?:\w+\s+)?(\{|sql)/);
      const mVal = !curTbl && !mTbl && l.match(/^\s*let\s+(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(\w+)\(/);
      let opCall = mVal ? mVal[2] : null;
      if (mTbl && mTbl[2] === "{") { curTbl = mTbl[1]; depth = 0; }
      if (curTbl && depth === 1) {
        const mc = l.match(/^\s*(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(\w+)\(/);
        if (mc) opCall = mc[2];
      }
      if (curTbl) { for (const c of l) { if (c === "{") depth++; else if (c === "}") depth--; } if (depth <= 0) { curTbl = null; depth = 0; } }
      const opInfo = opCall && ops[opCall];
      if (!opInfo) continue;
      const rng = new m.Range(ln, 1, ln, l.length + 1);
      if (opInfo.version_badge) {
        decos.push({ range: rng, options: { after: { content: opInfo.version_badge, inlineClassName: "plan-ver", cursorStops: m.editor.InjectedTextCursorStops.None } } });
      }
      const out = opInfo.job_outcome;
      if (out) {
        const isFail = out.status === "failed", isComp = out.status === "computed";
        const cls = isFail ? "plan-tag plan-failed" : (isComp ? "plan-tag plan-new" : "plan-tag plan-cached");
        const rLbl = (n) => `${n.toLocaleString()} ${n === 1 ? "row" : "rows"}`;
        const txt = isFail ? `⊗ failed${out.failed ? ` · ${rLbl(out.failed)}` : ""}` : (isComp ? `✓ computed${out.out ? ` · ${rLbl(out.out)}` : ""}` : `✓ cached${out.cached ? ` · ${rLbl(out.cached)}` : ""}`);
        decos.push({ range: rng, options: { after: { content: opInfo.version_badge ? txt : `  ${txt}`, inlineClassName: cls, cursorStops: m.editor.InjectedTextCursorStops.None } } });
      }
    }
    planDecos = editor.deltaDecorations(planDecos, decos);
  }

  function applyPlanDecorations(m, editor, text, planEntries, cs, savedText) {
    if (!planEntries || !planEntries.length) { planDecos = editor.deltaDecorations(planDecos, []); return; }
    const decos = [], lines = text.split("\n");
    const curMap = extractDefSnippets(text), savedMap = savedText ? extractDefSnippets(savedText) : null;
    let curTbl = null, depth = 0;
    for (let i = 0; i < lines.length; i++) {
      const l = lines[i], ln = i + 1;
      const mTbl = !curTbl && l.match(/^\s*let\s+(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(?:\w+\s+)?(\{|sql)/);
      const mVal = !curTbl && !mTbl && l.match(/^\s*let\s+(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(\w+)\(/);
      let entry = null, tbl = null, col = null, opCall = null;
      if (mTbl) { tbl = mTbl[1]; entry = findPlanItem(planEntries, tbl, null, null); }
      else if (mVal) { tbl = mVal[1]; opCall = mVal[2]; entry = findPlanItem(planEntries, tbl, null, mVal[2]); }
      if (mTbl && mTbl[2] === "{") { curTbl = mTbl[1]; depth = 0; }
      if (curTbl && depth === 1) {
        const mc = l.match(/^\s*(\w+)(?:\s*:\s*[^=~$\n]+)?\s*(?:\$~?=|~?=|=)\s*(\w+)\(/);
        if (mc) { tbl = curTbl; col = mc[1]; opCall = mc[2]; entry = findPlanItem(planEntries, curTbl, mc[1], mc[2]) || entry; }
      }
      if (curTbl) { for (const c of l) { if (c === "{") depth++; else if (c === "}") depth--; } if (depth <= 0) { curTbl = null; depth = 0; } }
      const rawSt = entry ? String(entry.status || "").toLowerCase() : null;
      const st = rawSt && rawSt.startsWith("stale") ? "stale" : rawSt;
      if (st && ["cached", "stale", "new"].includes(st)) {
        const cm = findCacheMatch(cs, entry, tbl, col);
        const opInfo = (opCall && ctxRef?.syms?.ops?.[opCall]) || (entry?.op_name && ctxRef?.syms?.ops?.[entry.op_name]) || null;
        if (opInfo?.version_badge) {
          decos.push({
            range: new m.Range(ln, 1, ln, l.length + 1),
            options: {
              after: {
                content: opInfo.version_badge,
                inlineClassName: opInfo.older_active ? "plan-ver plan-ver-multi" : "plan-ver",
                cursorStops: m.editor.InjectedTextCursorStops.None,
              },
            },
          });
        }
        const reason = st === "stale" ? staleReason(rawSt, entry, tbl, col, curMap, savedMap) : "";
        const lbl = formatPlanLabel(rawSt, cm, reason);
        decos.push({
          range: new m.Range(ln, 1, ln, l.length + 1),
          options: {
            isWholeLine: true,
            className: `monaco-plan-${st}`,
            linesDecorationsClassName: `monaco-gutter-${st}`,
            after: { content: opInfo?.version_badge ? lbl.trimStart() : lbl, inlineClassName: `plan-tag plan-${st}`, cursorStops: m.editor.InjectedTextCursorStops.None },
          },
        });
      }
    }
    planDecos = editor.deltaDecorations(planDecos, decos);
  }

  function applyProvenanceDecorations(m, editor, text, prov) {
    if (!prov || !prov.length) return;
    const lines = text.split("\n");
    const decos = [];
    for (const p of prov) {
      if (p.line < 1 || p.line > lines.length || !p.label) continue;
      const rng = new m.Range(p.line, 1, p.line, lines[p.line - 1].length + 1);
      if (p.ver) {
        decos.push({
          range: rng,
          options: {
            after: {
              content: p.ver,
              inlineClassName: p.multi ? "plan-ver plan-ver-multi" : "plan-ver",
              cursorStops: m.editor.InjectedTextCursorStops.None,
            },
          },
        });
      }
      decos.push({
        range: rng,
        options: {
          after: {
            content: p.ver ? p.label : `  ${p.label}`,
            inlineClassName: "plan-tag plan-cached",
            cursorStops: m.editor.InjectedTextCursorStops.None,
          },
        },
      });
    }
    planDecos = editor.deltaDecorations(planDecos, decos);
  }

  async function mount(container, text, opts) {
    let m;
    try { m = await ensureMonaco(); } catch { window.FG_SANDBOX.mountLiveEditor(container, text, opts); return; }
    const uri = `file:///pipeline.${opts.tabKey || "tlane"}`;
    const modelKey = `${opts.jobId}:${opts.tabKey}:${opts.lang}`;
    ctxRef = { jobId: opts.jobId, syms: opts.syms, uri, inlayHints: opts.inlayHints, cacheSummary: opts.cacheSummary, onOpenPy: opts.onOpenPy, onLens: opts.onLens, onHoverToken: opts.onHoverToken, onHoverLeave: opts.onHoverLeave };
    if (mountedContainer !== container || !container.querySelector("#monacoHost") || !ed) {
      if (ed) { ed.dispose(); ed = null; }
      mountedContainer = container;
      container.innerHTML = `<div class="monaco-wrap"><div id="monacoHost" class="monaco-host"></div></div>`;
      ed = m.editor.create(container.querySelector("#monacoHost"), {
        value: text || "", language: opts.lang === "python" ? "python" : "tlane",
        theme: "metrics-viewer-dark", readOnly: !opts.editable, automaticLayout: true, codeLens: true,
        hover: { enabled: false }, "semanticHighlighting.enabled": true,
        lineNumbersMinChars: 4, lineDecorationsWidth: 20, glyphMargin: false,
        fontFamily: '"JetBrains Mono", "SFMono-Regular", ui-monospace, monospace', fontSize: 13, lineHeight: 21,
        minimap: { enabled: false }, scrollBeyondLastLine: false, tabSize: 2,
        renderWhitespace: "none", smoothScrolling: true, padding: { top: 12, bottom: 16 },
        inlayHints: { enabled: opts.inlayHints ? "on" : "off" },
      });
      ed.onDidChangeModelContent(() => {
        if (suppressChange) return;
        const v = ed.getValue();
        if (ctxRef?.onChange) ctxRef.onChange(v);
        if (ed.getModel()?.getLanguageId() === "tlane") scheduleDiags(m, ed.getModel(), ctxRef?.uri);
      });
      ed.onMouseMove((e) => {
        if (ed.getModel()?.getLanguageId() !== "tlane") return;
        const tok = e.target?.position ? resolveHoverToken(ed.getModel(), e.target.position, ctxRef?.syms) : null;
        if (ctxRef?.onHoverToken) ctxRef.onHoverToken(tok, e.event.browserEvent);
      });
      ed.onMouseLeave(() => { if (ctxRef?.onHoverLeave) ctxRef.onHoverLeave(); });
      ed.onDidScrollChange(() => { if (ctxRef?.onHoverLeave) ctxRef.onHoverLeave(true); });
      ed.onMouseDown((e) => {
        if (ctxRef?.onHoverLeave) ctxRef.onHoverLeave(true);
        if ((e.event.ctrlKey || e.event.metaKey) && e.target.position) {
          const w = ed.getModel()?.getWordAtPosition(e.target.position);
          if (w && ctxRef?.syms?.ops?.[w.word] && ctxRef.onOpenPy) ctxRef.onOpenPy(ctxRef.syms.ops[w.word].source, ctxRef.syms.ops[w.word].py_line || 1);
        }
      });
    }
    ctxRef.onChange = opts.onChange;
    const langId = opts.lang === "python" ? "python" : "tlane";
    ed.updateOptions({ readOnly: !opts.editable, codeLens: langId === "tlane", inlayHints: { enabled: opts.inlayHints ? "on" : "off" } });
    if (lastModelKey !== modelKey || ed.getValue() !== (text || "")) {
      suppressChange = true;
      m.editor.setModelLanguage(ed.getModel(), langId);
      ed.setValue(text || "");
      suppressChange = false;
      lastModelKey = modelKey;
    }
    if (opts.flashLine) { ed.revealLineInCenter(opts.flashLine); ed.setPosition({ lineNumber: opts.flashLine, column: 1 }); }
    if (langId === "tlane") {
      if (lensEmitter) lensEmitter.fire();
      if (opts.tabKey === "tlane") scheduleDiags(m, ed.getModel(), uri);
      else m.editor.setModelMarkers(ed.getModel(), "fg-lane", []);
      if (opts.isHistorical) applyHistoricalDecorations(m, ed, ed.getValue(), opts.syms);
      else applyPlanDecorations(m, ed, ed.getValue(), opts.planEntries, opts.cacheSummary, opts.savedText);
      if (opts.provenance && opts.provenance.length) applyProvenanceDecorations(m, ed, ed.getValue(), opts.provenance);
    } else {
      m.editor.setModelMarkers(ed.getModel(), "fg-lane", []);
      planDecos = ed.deltaDecorations(planDecos, []);
    }
    requestAnimationFrame(() => { if (ed) ed.layout(); });
  }

  function dispose() { if (ed) { ed.dispose(); ed = null; lastModelKey = null; mountedContainer = null; } }
  return { mount, dispose };
})();
