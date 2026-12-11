/* ComfyUI-style Column & Op Graph Builder (clean connected ports, zero duplicate labels, metrics-viewer sizing) */
window.FG_GRAPH_BUILD = (() => {
  const SOCKET_TOP = 38, SOCKET_ROW = 20, PAD_B = 10, FOOT_H = 26;

  function typeColor(ty) {
    const t = String(ty || "").toLowerCase();
    if (!t) return "var(--fg-muted)";
    if (/blob|bytes|audio|file|path|image/.test(t)) return "#56d364";
    if (/float|int|num|double|dec/.test(t)) return "#6cb6ff";
    if (/str|text/.test(t)) return "#d2a8ff";
    if (/bool/.test(t)) return "#e3b341";
    if (/row|table|list|dict|iter/.test(t)) return "#39c5cf";
    return "#79c0ff";
  }

  function parseCallExpr(expr) {
    const s = String(expr || "").trim();
    const m = s.match(/^([A-Za-z_][A-Za-z0-9_.]*)\s*\(([\s\S]*)\)$/);
    if (!m) return { fn: s.split("(")[0].trim(), args: [] };
    const fn = m[1], inner = m[2].trim();
    if (!inner) return { fn, args: [] };
    const args = [];
    let depth = 0, cur = "", quote = null;
    for (let i = 0; i < inner.length; i++) {
      const ch = inner[i];
      if (quote) { cur += ch; if (ch === quote && inner[i - 1] !== "\\") quote = null; continue; }
      if (ch === '"' || ch === "'") { quote = ch; cur += ch; continue; }
      if (ch === "(" || ch === "[" || ch === "{") depth++;
      else if (ch === ")" || ch === "]" || ch === "}") depth--;
      if (ch === "," && depth === 0) { if (cur.trim()) args.push(cur.trim()); cur = ""; }
      else cur += ch;
    }
    if (cur.trim()) args.push(cur.trim());
    return { fn, args };
  }

  function extractRefs(argExpr, knownTables, knownValues, currentTable, siblingCols) {
    const refs = [];
    const stripped = String(argExpr || "").replace(/^[A-Za-z_][A-Za-z0-9_]*\s*=\s*/, "").trim();
    const isStream = /^stream\s*\(/.test(stripped);
    const cleaned = stripped.replace(/^stream\s*\(([\s\S]*)\)$/, "$1").trim();
    const dotRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
    let m;
    while ((m = dotRe.exec(cleaned))) {
      if (knownTables.has(m[1])) refs.push({ kind: "col", table: m[1], col: m[2], isStream });
    }
    if (!refs.length) {
      const idRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
      while ((m = idRe.exec(cleaned))) {
        const id = m[1];
        if (knownTables.has(id)) refs.push({ kind: "table", table: id, col: null, isStream });
        else if (knownValues.has(id)) refs.push({ kind: "value", value: id, isStream });
        else if (currentTable && siblingCols && siblingCols.has(id)) refs.push({ kind: "col", table: currentTable, col: id, isStream });
      }
    }
    return refs;
  }

  function build(syms) {
    const tables = syms.tables || {}, opsMeta = syms.ops || {}, values = syms.values || {};
    const knownTables = new Set(Object.keys(tables));
    const knownValues = new Set(Object.keys(values));
    const nodes = new Map();
    const edges = [];
    const colProducer = new Map(); // "tbl.col" -> { nodeId, portId, type }
    const tableNodeFor = new Map(); // "tbl" -> nodeId

    const addNode = (n) => { n.inPorts = []; n.outPorts = []; nodes.set(n.id, n); return n; };
    const ensurePort = (list, id, name, type) => {
      let p = list.find((x) => x.id === id);
      if (!p) { p = { id, name: name || id, type: type || "", color: typeColor(type) }; list.push(p); }
      return p;
    };
    const addEdge = (fromNode, fromPort, toNode, toPort, type, opName, isStream) => {
      if (!fromNode || !toNode || fromNode === toNode) return;
      const key = `${fromNode}:${fromPort}->${toNode}:${toPort}`;
      if (edges.some((e) => e.id === key)) return;
      edges.push({ id: key, fromNode, fromPort, toNode, toPort, type: type || "", color: typeColor(type), opName: opName || "", isStream: Boolean(isStream) });
    };

    const isComputedCol = (c) => Boolean(c.op) && !String(c.op).trim().startsWith("<- ");

    // Pass 1: base table & SQL view boxes
    for (const [tName, t] of Object.entries(tables)) {
      const cols = (t.columns || []).filter((c) => c.name !== "_id");
      const rawCols = cols.filter((c) => !isComputedCol(c));
      const isView = t.kind === "view";
      const hasSources = (t.sources || []).length > 0;
      const baseId = `tbl:${tName}`;
      const baseNode = addNode({
        id: baseId, kind: isView ? "view" : (hasSources ? "table" : "editable"),
        title: tName, tableName: tName, line: t.line,
      });
      rawCols.forEach((c) => {
        ensurePort(baseNode.outPorts, c.name, c.name, c.type);
        colProducer.set(`${tName}.${c.name}`, { nodeId: baseId, portId: c.name, type: c.type });
      });
      if (!rawCols.length && !cols.some(isComputedCol)) {
        ensurePort(baseNode.outPorts, "rows", "rows", "rows");
      }
      tableNodeFor.set(tName, baseId);
    }

    // Pass 2: Op boxes for 1->N row-producing ops and computed columns
    for (const [tName, t] of Object.entries(tables)) {
      const rowOpCol = (t.columns || []).find((c) => c.name === "_id" && isComputedCol(c));
      if (rowOpCol) {
        const { fn, args } = parseCallExpr(rowOpCol.op);
        const opInfo = opsMeta[fn] || null;
        const opId = `op:${tName}.rows`;
        const opNode = addNode({
          id: opId, kind: "op", title: fn || tName, opName: fn, tableName: tName, colName: "rows",
          line: rowOpCol.line || t.line, pyPath: opInfo?.source || "", pyLine: opInfo?.py_line || 1,
        });
        ensurePort(opNode.outPorts, "rows", "rows", "rows");
        args.forEach((arg) => {
          extractRefs(arg, knownTables, knownValues, null, null).forEach((r) => {
            if (r.kind === "col") {
              const prod = colProducer.get(`${r.table}.${r.col}`);
              const ty = prod?.type || (tables[r.table]?.columns || []).find((x) => x.name === r.col)?.type || "";
              const pid = `${r.table}.${r.col}`;
              ensurePort(opNode.inPorts, pid, r.col, ty);
              if (prod) addEdge(prod.nodeId, prod.portId, opId, pid, ty, fn, r.isStream);
              else {
                const sn = nodes.get(tableNodeFor.get(r.table));
                if (sn) { ensurePort(sn.outPorts, r.col, r.col, ty); addEdge(sn.id, r.col, opId, pid, ty, fn, r.isStream); }
              }
            } else if (r.kind === "table") {
              const sn = nodes.get(tableNodeFor.get(r.table));
              ensurePort(opNode.inPorts, r.table, r.table, "rows");
              if (sn) {
                const sp = sn.outPorts[0] || ensurePort(sn.outPorts, "rows", "rows", "rows");
                addEdge(sn.id, sp.id, opId, r.table, "rows", fn);
              }
            }
          });
        });
        const baseNode = nodes.get(`tbl:${tName}`);
        if (baseNode) {
          ensurePort(baseNode.inPorts, "rows", fn || "rows", "rows");
          addEdge(opId, "rows", baseNode.id, "rows", "rows", fn);
        }
      }
      const cols = (t.columns || []).filter((c) => c.name !== "_id");
      const siblingCols = new Set(cols.map((c) => c.name));
      const compCols = cols.filter(isComputedCol);

      for (const c of compCols) {
        const { fn, args } = parseCallExpr(c.op);
        const opInfo = opsMeta[fn] || null;
        const opId = `op:${tName}.${c.name}`;
        const opNode = addNode({
          id: opId, kind: "op", title: fn || c.name, opName: fn, tableName: tName, colName: c.name,
          line: c.line || t.line, pyPath: opInfo?.source || "", pyLine: opInfo?.py_line || 1,
        });
        ensurePort(opNode.outPorts, c.name, c.name, c.type);

        let wired = false;
        args.forEach((arg) => {
          extractRefs(arg, knownTables, knownValues, tName, siblingCols).forEach((r) => {
            if (r.kind === "col") {
              const prod = colProducer.get(`${r.table}.${r.col}`);
              const ty = prod?.type || (tables[r.table]?.columns || []).find((x) => x.name === r.col)?.type || "";
              const pid = `${r.table}.${r.col}`;
              const baseLbl = r.table === tName ? r.col : `${r.table}.${r.col}`;
              const lbl = r.isStream ? `stream(${baseLbl})` : baseLbl;
              ensurePort(opNode.inPorts, pid, lbl, ty);
              if (prod) { addEdge(prod.nodeId, prod.portId, opId, pid, ty, fn, r.isStream); wired = true; }
              else {
                const sn = nodes.get(tableNodeFor.get(r.table));
                if (sn) { ensurePort(sn.outPorts, r.col, r.col, ty); addEdge(sn.id, r.col, opId, pid, ty, fn, r.isStream); wired = true; }
              }
            } else if (r.kind === "table") {
              const sn = nodes.get(tableNodeFor.get(r.table));
              ensurePort(opNode.inPorts, r.table, r.table, "rows");
              if (sn) {
                const sp = sn.outPorts[0] || ensurePort(sn.outPorts, "rows", "rows", "rows");
                addEdge(sn.id, sp.id, opId, r.table, "rows", fn); wired = true;
              }
            } else if (r.kind === "value") {
              ensurePort(opNode.inPorts, r.value, r.value, values[r.value]?.type || "");
              addEdge(`val:${r.value}`, r.value, opId, r.value, values[r.value]?.type || "", fn);
              wired = true;
            }
          });
        });

        if (!wired && (t.sources || []).length) {
          const sn = nodes.get(tableNodeFor.get(t.sources[0]));
          if (sn) {
            const sp = sn.outPorts[0] || ensurePort(sn.outPorts, "rows", "rows", "rows");
            ensurePort(opNode.inPorts, t.sources[0], t.sources[0], "rows");
            addEdge(sn.id, sp.id, opId, t.sources[0], "rows", fn);
          }
        }
        colProducer.set(`${tName}.${c.name}`, { nodeId: opId, portId: c.name, type: c.type });
      }
    }

    // Pass 3: wire table-to-table / SQL view source edges
    for (const [tName, t] of Object.entries(tables)) {
      const baseNode = nodes.get(`tbl:${tName}`);
      if (!baseNode || !(t.sources || []).length) continue;
      for (const src of t.sources) {
        if (!knownTables.has(src) || src === tName) continue;
        const srcCols = (tables[src]?.columns || []).filter((c) => c.name !== "_id");
        const srcComp = srcCols.filter(isComputedCol);
        // If view/table consumes a table with computed columns, wire from the terminal computed op(s) too
        if (srcComp.length) {
          const leafOps = srcComp.filter((c) => {
            const pid = `op:${src}.${c.name}`;
            return !edges.some((e) => e.fromNode === pid);
          });
          (leafOps.length ? leafOps : [srcComp[srcComp.length - 1]]).forEach((c) => {
            const prod = colProducer.get(`${src}.${c.name}`);
            if (prod) {
              ensurePort(baseNode.inPorts, `${src}.${c.name}`, c.name, c.type);
              addEdge(prod.nodeId, prod.portId, baseNode.id, `${src}.${c.name}`, c.type, "");
            }
          });
        } else {
          const sn = nodes.get(tableNodeFor.get(src));
          if (sn) {
            const sp = sn.outPorts.find((p) => p.id === "rows") || sn.outPorts[0] || ensurePort(sn.outPorts, "rows", "rows", "rows");
            ensurePort(baseNode.inPorts, src, src, "rows");
            addEdge(sn.id, sp.id, baseNode.id, src, "rows", "");
          }
        }
      }
    }

    // Pass 4: scalar Value / Reducer boxes (with full table/col/value fallback)
    for (const [vName, v] of Object.entries(values)) {
      const { fn, args } = parseCallExpr(v.op || "");
      const opInfo = opsMeta[fn] || null;
      const vId = `val:${vName}`;
      const vNode = addNode({
        id: vId, kind: fn ? "op" : "value", title: fn || vName, opName: fn, valueName: vName, line: v.line,
        pyPath: opInfo?.source || "", pyLine: opInfo?.py_line || 1,
      });
      ensurePort(vNode.outPorts, vName, vName, v.type || "");
      args.forEach((arg) => {
        extractRefs(arg, knownTables, knownValues, null, null).forEach((r) => {
          if (r.kind === "col") {
            const prod = colProducer.get(`${r.table}.${r.col}`);
            const ty = prod?.type || (tables[r.table]?.columns || []).find((x) => x.name === r.col)?.type || "";
            const pid = `${r.table}.${r.col}`;
            const lbl = r.isStream ? `stream(${r.col})` : r.col;
            ensurePort(vNode.inPorts, pid, lbl, ty);
            if (prod) addEdge(prod.nodeId, prod.portId, vId, pid, ty, fn, r.isStream);
            else {
              const sn = nodes.get(tableNodeFor.get(r.table));
              if (sn) { ensurePort(sn.outPorts, r.col, r.col, ty); addEdge(sn.id, r.col, vId, pid, ty, fn, r.isStream); }
            }
          } else if (r.kind === "table") {
            const sn = nodes.get(tableNodeFor.get(r.table));
            const lbl = r.isStream ? `stream(${r.table})` : r.table;
            ensurePort(vNode.inPorts, r.table, lbl, "rows");
            if (sn) {
              const sp = sn.outPorts[0] || ensurePort(sn.outPorts, "rows", "rows", "rows");
              addEdge(sn.id, sp.id, vId, r.table, "rows", fn, r.isStream);
            }
          } else if (r.kind === "value" && r.value !== vName) {
            ensurePort(vNode.inPorts, r.value, r.value, values[r.value]?.type || "");
            addEdge(`val:${r.value}`, r.value, vId, r.value, values[r.value]?.type || "", fn, r.isStream);
          }
        });
      });
    }

    // Prune empty derived table shells that have no inputs, no outputs, and no edges
    for (const [id, n] of [...nodes.entries()]) {
      if (!n.inPorts.length && !n.outPorts.length && !edges.some((e) => e.fromNode === id || e.toNode === id)) {
        nodes.delete(id);
      }
    }

    // Compute clean dynamic dimensions (never collide left & right port labels)
    const parents = new Map([...nodes.keys()].map((k) => [k, []]));
    const children = new Map([...nodes.keys()].map((k) => [k, []]));
    edges.forEach((e) => {
      if (parents.has(e.toNode) && children.has(e.fromNode)) {
        parents.get(e.toNode).push(e.fromNode);
        children.get(e.fromNode).push(e.toNode);
      }
    });

    nodes.forEach((n) => {
      const maxIn = n.inPorts.reduce((m, p) => Math.max(m, p.name.length), 0);
      const maxOut = n.outPorts.reduce((m, p) => Math.max(m, p.name.length + (p.type && p.type !== p.name ? Math.min(p.type.length, 8) + 1 : 0)), 0);
      const labelW = (maxIn ? maxIn * 6.5 + 16 : 0) + (maxOut ? maxOut * 6.5 + 16 : 0) + (maxIn && maxOut ? 22 : 0);
      const titleW = n.title.length * 7.2 + 78;
      n.w = Math.max(196, Math.min(310, Math.ceil(Math.max(labelW, titleW))));
      const rows = Math.max(n.inPorts.length, n.outPorts.length, 1);
      n.h = SOCKET_TOP + rows * SOCKET_ROW + FOOT_H + PAD_B;
    });

    return { nodes, edges, parents, children, SOCKET_TOP, SOCKET_ROW, FOOT_H, PAD_B };
  }

  return { build, typeColor, SOCKET_TOP, SOCKET_ROW, FOOT_H };
})();
