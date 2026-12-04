"use strict";

const SQL_KEYWORDS = new Set([
  "select", "distinct", "all", "from", "where", "join", "inner", "left", "right",
  "full", "outer", "cross", "natural", "on", "using", "group", "by", "having",
  "order", "asc", "desc", "nulls", "first", "last", "limit", "offset", "union",
  "intersect", "except", "as", "and", "or", "not", "in", "is", "null", "true",
  "false", "case", "when", "then", "else", "end", "between", "like", "ilike",
  "cast", "exists", "over", "partition", "window", "with", "recursive", "values",
  "into", "set",
]);

function extractSqlBody(rawBody) {
  const m = /\bsql\s*`([\s\S]*?)`/.exec(rawBody || "");
  return (m ? m[1] : String(rawBody || ""))
    .replace(/--[^\n]*/g, " ")
    .replace(/\/\*[\s\S]*?\*\//g, " ");
}

function scanTopLevel(str, onTopChar) {
  let depth = 0;
  let quote = null;
  for (let i = 0; i < str.length; i++) {
    const ch = str[i];
    if (quote) {
      if (ch === quote && str[i + 1] === quote) i++;
      else if (ch === quote) quote = null;
      continue;
    }
    if (ch === "'" || ch === '"') quote = ch;
    else if (ch === "(" || ch === "[") depth++;
    else if (ch === ")" || ch === "]") depth = Math.max(0, depth - 1);
    else if (depth === 0 && onTopChar(ch, i) === false) break;
  }
}

function splitTopLevelCommas(str) {
  const parts = [];
  let start = 0;
  scanTopLevel(str, (ch, i) => {
    if (ch === ",") {
      const p = str.slice(start, i).trim();
      if (p) parts.push(p);
      start = i + 1;
    }
  });
  const tail = str.slice(start).trim();
  if (tail) parts.push(tail);
  return parts;
}

function extractFirstSelectClause(sql) {
  const selMatch = /\bSELECT\b(?:\s+(?:DISTINCT|ALL)\b)?/i.exec(sql);
  if (!selMatch) return "";
  const rest = sql.slice(selMatch.index + selMatch[0].length);
  let end = rest.length;
  scanTopLevel(rest, (_ch, i) => {
    if ((i === 0 || /\W/.test(rest[i - 1])) && /^FROM\b/i.test(rest.slice(i))) {
      end = i;
      return false;
    }
  });
  return rest.slice(0, end).trim();
}

function findTopLevelAs(item) {
  let lastAs = -1;
  scanTopLevel(item, (_ch, i) => {
    if (i > 0 && /\s/.test(item[i - 1]) && /^AS\s+/i.test(item.slice(i))) lastAs = i;
  });
  if (lastAs === -1) return null;
  const rhs = item.slice(lastAs).replace(/^AS\s+/i, "").trim();
  const am = /^(?:"([^"]+)"|`([^`]+)`|([A-Za-z_][A-Za-z0-9_]*))$/.exec(rhs);
  if (!am) return null;
  return { expr: item.slice(0, lastAs).trim(), alias: am[1] || am[2] || am[3] };
}

function inferExprType(rawExpr, aliasMap, fromTables, nodeById) {
  let expr = rawExpr.trim();
  while (expr.startsWith("(") && expr.endsWith(")")) {
    const inner = expr.slice(1, -1).trim();
    let d = 0;
    let ok = true;
    for (const ch of inner) {
      if (ch === "(") d++;
      else if (ch === ")" && --d < 0) { ok = false; break; }
    }
    if (!ok || d !== 0) break;
    expr = inner;
  }
  if (/^'(?:''|[^'])*'$/.test(expr)) return "str";
  if (/^[+-]?\d+$/.test(expr)) return "int";
  if (/^[+-]?\d+\.\d+(?:[eE][+-]?\d+)?$/.test(expr)) return "float";
  if (/^(?:true|false)$/i.test(expr)) return "bool";
  if (/^COUNT\s*\(/i.test(expr)) return "int";
  if (/^(?:AVG|SUM|MIN|MAX)\s*\(/i.test(expr)) return "float";

  const coal = /^COALESCE\s*\(([\s\S]+)\)$/i.exec(expr);
  if (coal) {
    for (const a of splitTopLevelCommas(coal[1])) {
      const t = inferExprType(a, aliasMap, fromTables, nodeById);
      if (t) return t;
    }
    return null;
  }
  const cast = /^CAST\s*\([\s\S]+\s+AS\s+([A-Za-z0-9_]+)\s*\)$/i.exec(expr);
  if (cast) {
    const ct = cast[1].toLowerCase();
    if (/int/.test(ct)) return "int";
    if (/float|double|real|dec|num/.test(ct)) return "float";
    if (/char|text|str/.test(ct)) return "str";
    if (/bool/.test(ct)) return "bool";
    return ct;
  }
  const qual = /^([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)$/.exec(expr);
  if (qual) {
    const entry = aliasMap.get(qual[1]);
    const dep = entry && nodeById.get(entry.tableId);
    const col = dep && (dep.columns || []).find((c) => c.name === qual[2]);
    return (col && col.typeStr) || null;
  }
  if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(expr)) {
    for (const tid of fromTables) {
      const dep = nodeById.get(tid);
      const col = dep && (dep.columns || []).find((c) => c.name === expr);
      if (col) return col.typeStr || null;
    }
  }
  return null;
}

function parseSqlView(rawBody, resolveRef, nodeById) {
  const sql = extractSqlBody(rawBody);
  const sqlBadges = [];
  if (/\bJOIN\b/i.test(sql)) sqlBadges.push("JOIN");
  if (/\bGROUP\s+BY\b/i.test(sql)) sqlBadges.push("GROUP BY");
  if (/\b(?:WHERE|HAVING)\b/i.test(sql)) sqlBadges.push("FILTER");
  if (/\bUNION\b/i.test(sql)) sqlBadges.push("UNION");
  if (/\$\{\s*[A-Za-z_][A-Za-z0-9_]*\s*@"[^"]*"\s*\}/.test(sql)) sqlBadges.push("@tag");

  const aliasMap = new Map();
  const fromTables = [];
  const addFromTable = (tid) => { if (tid && !fromTables.includes(tid)) fromTables.push(tid); };

  const fromJoinRe =
    /\b(?:FROM|(?:LEFT|RIGHT|INNER|FULL|CROSS|NATURAL)?\s*(?:OUTER\s+)?JOIN)\s+\$\{\s*([A-Za-z_][A-Za-z0-9_]*)(?:\s*@"([^"]*)")?\s*\}(?:\s+(?:AS\s+)?([A-Za-z_][A-Za-z0-9_]*))?/gi;
  let m;
  while ((m = fromJoinRe.exec(sql)) !== null) {
    const tableId = resolveRef(m[1]);
    if (!tableId) continue;
    addFromTable(tableId);
    const rawAlias = m[3] || null;
    if (rawAlias && !SQL_KEYWORDS.has(rawAlias.toLowerCase())) {
      aliasMap.set(rawAlias, { tableId, tag: m[2] || null, alias: rawAlias });
    }
    if (!aliasMap.has(m[1])) aliasMap.set(m[1], { tableId, tag: m[2] || null, alias: null });
  }
  const anyInterpRe = /\$\{\s*([A-Za-z_][A-Za-z0-9_]*)(?:\s*@"([^"]*)")?\s*\}/g;
  while ((m = anyInterpRe.exec(sql)) !== null) {
    const tableId = resolveRef(m[1]);
    if (!tableId) continue;
    addFromTable(tableId);
    if (!aliasMap.has(m[1])) aliasMap.set(m[1], { tableId, tag: m[2] || null, alias: null });
  }

  const outputColumns = [];
  const seenOut = new Set();
  const selectTargetByCol = new Map();
  const pushOut = (name, typeStr, exprText) => {
    if (!name || name === "_id" || seenOut.has(name)) return;
    seenOut.add(name);
    outputColumns.push({ name, typeStr: typeStr || null });
    if (!exprText) return;
    const cleanExpr = exprText.replace(/'(?:''|[^'])*'/g, " ");
    const qRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
    let qm;
    while ((qm = qRe.exec(cleanExpr)) !== null) {
      const entry = aliasMap.get(qm[1]);
      if (entry && !selectTargetByCol.has(`${entry.tableId}:${qm[2]}`)) {
        selectTargetByCol.set(`${entry.tableId}:${qm[2]}`, name);
      }
    }
    const bareExpr = cleanExpr.replace(/\b[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\b/g, " ");
    const idRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
    while ((qm = idRe.exec(bareExpr)) !== null) {
      const id = qm[1];
      if (/^\s*\(/.test(bareExpr.slice(qm.index + id.length))) continue;
      if (id === "_id" || SQL_KEYWORDS.has(id.toLowerCase()) || aliasMap.has(id)) continue;
      for (const tid of fromTables) {
        if (!selectTargetByCol.has(`${tid}:${id}`)) selectTargetByCol.set(`${tid}:${id}`, name);
      }
    }
  };
  for (const item of splitTopLevelCommas(extractFirstSelectClause(sql))) {
    if (item === "*") {
      for (const tid of fromTables) {
        for (const c of (nodeById.get(tid) && nodeById.get(tid).columns) || []) pushOut(c.name, c.typeStr, c.name);
      }
      continue;
    }
    const starQual = /^([A-Za-z_][A-Za-z0-9_]*)\.\*$/.exec(item);
    if (starQual) {
      const entry = aliasMap.get(starQual[1]);
      const dep = entry && nodeById.get(entry.tableId);
      for (const c of (dep && dep.columns) || []) pushOut(c.name, c.typeStr, `${starQual[1]}.${c.name}`);
      continue;
    }
    const asParts = findTopLevelAs(item);
    if (asParts) {
      pushOut(asParts.alias, inferExprType(asParts.expr, aliasMap, fromTables, nodeById), asParts.expr);
      continue;
    }
    const qual = /^([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)$/.exec(item);
    if (qual) pushOut(qual[2], inferExprType(item, aliasMap, fromTables, nodeById), item);
    else if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(item)) pushOut(item, inferExprType(item, aliasMap, fromTables, nodeById), item);
  }

  const scanSql = sql
    .replace(/'(?:''|[^'])*'/g, " ")
    .replace(/\$\{[^}]*\}/g, " ")
    .replace(/\bAS\s+(?:"[^"]+"|`[^`]+`|[A-Za-z_][A-Za-z0-9_]*)/gi, " ");
  const inputColRefs = [];
  const seenRefs = new Set();
  const pushRef = (tableId, colName, alias) => {
    if (!tableId || !colName || colName === "_id") return;
    const key = `${tableId}:${colName}`;
    if (!seenRefs.has(key)) {
      seenRefs.add(key);
      const targetCol = selectTargetByCol.get(key) || (seenOut.has(colName) ? colName : null);
      inputColRefs.push({ tableId, colName, alias: alias || null, targetCol });
    }
  };
  const isUnion = sqlBadges.includes("UNION");
  const qualRefRe = /\b([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = qualRefRe.exec(scanSql)) !== null) {
    const entry = aliasMap.get(m[1]);
    if (entry) pushRef(entry.tableId, m[2], entry.alias || m[1]);
  }
  const bareSql = scanSql.replace(/\b[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\b/g, " ");
  const identRe = /\b([A-Za-z_][A-Za-z0-9_]*)\b/g;
  while ((m = identRe.exec(bareSql)) !== null) {
    const ident = m[1];
    if (/^\s*\(/.test(bareSql.slice(m.index + ident.length))) continue;
    if (ident === "_id" || SQL_KEYWORDS.has(ident.toLowerCase()) || aliasMap.has(ident)) continue;
    for (const tid of fromTables) {
      const dep = nodeById.get(tid);
      if (dep && (dep.columns || []).some((c) => c.name === ident)) {
        pushRef(tid, ident, null);
        if (!isUnion) break;
      }
    }
  }
  const matchedTables = new Set();
  for (const ref of inputColRefs) {
    const dep = nodeById.get(ref.tableId);
    if (dep && (dep.columns || []).some((c) => c.name === ref.colName)) matchedTables.add(ref.tableId);
  }
  const fallbackTables = fromTables.filter((tid) => !matchedTables.has(tid));
  return { outputColumns, inputColRefs, fallbackTables, sqlBadges, fromTables };
}

function orderPendingViews(pendingViews) {
  const byId = new Map(pendingViews.map((v) => [v.viewId, v]));
  const ordered = [];
  const visited = new Set();
  const visit = (v) => {
    if (visited.has(v.viewId)) return;
    visited.add(v.viewId);
    for (const depId of v.deps.keys()) { if (byId.has(depId)) visit(byId.get(depId)); }
    ordered.push(v);
  };
  for (const v of pendingViews) visit(v);
  return ordered;
}

module.exports = { parseSqlView, orderPendingViews };
