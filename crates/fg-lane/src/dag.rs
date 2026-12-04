//! Column-level dependency graph construction and cycle detection for `.lane`.

use crate::ast::{Expr, Item, SqlPart};
use crate::resolve::Error;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

pub(crate) type DepMap = BTreeMap<String, BTreeSet<String>>;

/// Build the column-level dependency graph and return `(deps, topo_order)`.
///
/// Cycles inside `loop { ... }` are permitted; any cycle outside `loop` returns [`Error::Cycle`].
pub(crate) fn build_dag(items: &[Item]) -> Result<(DepMap, Vec<String>), Error> {
    let mut deps: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut tables: HashSet<String> = HashSet::new();
    let mut computed_cols: HashSet<String> = HashSet::new();
    let mut all_bindings: HashSet<String> = HashSet::new();

    for item in items {
        match item {
            Item::OpDecl { name, .. } | Item::ActorDecl { name, .. } => {
                all_bindings.insert(name.clone());
                deps.entry(name.clone()).or_default();
            }
            Item::Let { pat, value, .. } => {
                for name in pat.bound_names() {
                    all_bindings.insert(name.to_string());
                    deps.entry(name.to_string()).or_default();
                }
                if let Expr::TableBlock(tb, _) = value
                    && let Some(t) = pat.bound_names().first()
                {
                    tables.insert((*t).to_string());
                    for col in &tb.columns {
                        for c in col.pat.bound_names() {
                            let key = format!("{t}.{c}");
                            computed_cols.insert(key.clone());
                            deps.entry(key).or_default();
                        }
                    }
                }
            }
            _ => {}
        }
    }

    let ctx = RefCtx { bindings: &all_bindings, tables: &tables, computed_cols: &computed_cols };
    for item in items {
        if let Item::OpDecl { name, value, .. } | Item::ActorDecl { name, value, .. } = item {
            let mut refs = BTreeSet::new();
            ctx.collect(value, &mut refs, None);
            refs.remove(name);
            deps.entry(name.clone()).or_default().extend(refs);
            continue;
        }
        let Item::Let { pat, value, .. } = item else { continue };
        match value {
            Expr::TableBlock(tb, _) => {
                let t = pat.bound_names()[0].to_string();
                let mut root_refs = BTreeSet::new();
                for src in &tb.sources {
                    ctx.collect(&src.expr, &mut root_refs, None);
                }
                deps.entry(t.clone()).or_default().extend(root_refs);
                for col in &tb.columns {
                    let mut col_refs = BTreeSet::new();
                    col_refs.insert(t.clone());
                    ctx.collect(&col.value, &mut col_refs, Some(&t));
                    for c in col.pat.bound_names() {
                        let key = format!("{t}.{c}");
                        col_refs.remove(&key);
                        deps.entry(key).or_default().extend(col_refs.iter().cloned());
                    }
                }
            }
            Expr::Loop { body, .. } => {
                let mut internal: HashSet<String> = HashSet::new();
                for bi in body {
                    if let Item::Let { pat: bp, .. } = bi {
                        internal.extend(bp.bound_names().into_iter().map(str::to_string));
                    }
                }
                let mut ext_refs = BTreeSet::new();
                for bi in body {
                    if let Item::Let { value: bv, .. } = bi {
                        ctx.collect(bv, &mut ext_refs, None);
                    }
                }
                ext_refs.retain(|r| !internal.contains(r.split('.').next().unwrap_or(r)));
                for name in pat.bound_names() {
                    deps.entry(name.to_string()).or_default().extend(ext_refs.iter().cloned());
                }
            }
            other => {
                let mut refs = BTreeSet::new();
                ctx.collect(other, &mut refs, None);
                for name in pat.bound_names() {
                    refs.remove(name);
                    deps.entry(name.to_string()).or_default().extend(refs.iter().cloned());
                }
            }
        }
    }

    // Add implicit `tbl.col -> tbl` edges for referenced source/schema columns.
    let mut implicit = Vec::new();
    for ds in deps.values() {
        for r in ds {
            if let Some((t, _)) = r.split_once('.')
                && tables.contains(t)
                && !computed_cols.contains(r)
            {
                implicit.push((r.clone(), t.to_string()));
            }
        }
    }
    for (col_node, tbl) in implicit {
        deps.entry(col_node).or_default().insert(tbl);
    }

    let order = topo_sort(&deps)?;
    Ok((deps, order))
}

struct RefCtx<'a> {
    bindings: &'a HashSet<String>,
    tables: &'a HashSet<String>,
    computed_cols: &'a HashSet<String>,
}

impl RefCtx<'_> {
    fn collect(&self, expr: &Expr, out: &mut BTreeSet<String>, cur_tbl: Option<&str>) {
        match expr {
            Expr::Field { base, field, .. } => {
                if let Expr::Ident(root, _) = base.as_ref()
                    && self.bindings.contains(root)
                {
                    let key = format!("{root}.{field}");
                    if self.tables.contains(root) || self.computed_cols.contains(&key) {
                        out.insert(key);
                    } else {
                        out.insert(root.clone());
                    }
                    return;
                }
                self.collect(base, out, cur_tbl);
            }
            Expr::Ident(n, _) => {
                if self.bindings.contains(n) && Some(n.as_str()) != cur_tbl {
                    out.insert(n.clone());
                }
            }
            Expr::Index { base, index, .. } => {
                self.collect(base, out, cur_tbl);
                self.collect(index, out, cur_tbl);
            }
            Expr::VersionAt { base, .. } => self.collect(base, out, cur_tbl),
            Expr::Call { callee, args, .. } | Expr::Actor { callee, args, .. } => {
                self.collect(callee, out, cur_tbl);
                args.iter().for_each(|a| self.collect(&a.value, out, cur_tbl));
            }
            Expr::Stream { target, args, .. } => {
                self.collect(target, out, cur_tbl);
                args.iter().for_each(|a| self.collect(&a.value, out, cur_tbl));
            }
            Expr::Sql { params, parts, .. } => {
                params.iter().for_each(|a| self.collect(&a.value, out, cur_tbl));
                for p in parts {
                    if let SqlPart::Interp(e) = p {
                        self.collect(e, out, cur_tbl);
                    }
                }
            }
            Expr::TableBlock(tb, _) => {
                tb.sources.iter().for_each(|s| self.collect(&s.expr, out, cur_tbl));
                tb.columns.iter().for_each(|c| self.collect(&c.value, out, cur_tbl));
                tb.inline_rows.iter().for_each(|r| self.collect(r, out, cur_tbl));
            }
            Expr::Spread(inner, _) => self.collect(inner, out, cur_tbl),
            Expr::List(xs, _) | Expr::Tuple(xs, _) => {
                xs.iter().for_each(|x| self.collect(x, out, cur_tbl));
            }
            Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| self.collect(v, out, cur_tbl)),
            Expr::BinOp { lhs, rhs, .. } => {
                self.collect(lhs, out, cur_tbl);
                self.collect(rhs, out, cur_tbl);
            }
            Expr::Loop { .. } | Expr::Lit(_, _) => {}
        }
    }
}

fn topo_sort(deps: &BTreeMap<String, BTreeSet<String>>) -> Result<Vec<String>, Error> {
    let mut state: HashMap<String, u8> = HashMap::new();
    let mut stack: Vec<String> = Vec::new();
    let mut order: Vec<String> = Vec::new();

    fn dfs(
        node: &str,
        deps: &BTreeMap<String, BTreeSet<String>>,
        state: &mut HashMap<String, u8>,
        stack: &mut Vec<String>,
        order: &mut Vec<String>,
    ) -> Result<(), Error> {
        match state.get(node).copied().unwrap_or(0) {
            2 => return Ok(()),
            1 => {
                let idx = stack.iter().position(|n| n == node).unwrap_or(0);
                let mut cycle = stack[idx..].to_vec();
                cycle.push(node.to_string());
                return Err(Error::Cycle(cycle));
            }
            _ => {}
        }
        state.insert(node.to_string(), 1);
        stack.push(node.to_string());
        if let Some(upstreams) = deps.get(node) {
            for up in upstreams {
                dfs(up, deps, state, stack, order)?;
            }
        }
        stack.pop();
        state.insert(node.to_string(), 2);
        order.push(node.to_string());
        Ok(())
    }

    for node in deps.keys() {
        dfs(node, deps, &mut state, &mut stack, &mut order)?;
    }
    Ok(order)
}

pub(crate) fn is_ident(s: &str) -> bool {
    let mut cs = s.chars();
    cs.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && cs.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub(crate) fn brace_delta(c: char) -> i32 {
    i32::from(matches!(c, '(' | '[' | '{')) - i32::from(matches!(c, ')' | ']' | '}'))
}

pub(crate) fn find_top(s: &str, target: char, init: i32) -> Option<usize> {
    let mut d = init;
    s.char_indices().find_map(|(i, ch)| {
        let hit = ch == target && d == 0;
        d += brace_delta(ch);
        (hit || (ch == target && init > 0 && d == 0)).then_some(i)
    })
}

pub(crate) fn split_top(s: &str, sep: char) -> Vec<&str> {
    let (mut out, mut rest) = (Vec::new(), s);
    while let Some(k) = find_top(rest, sep, 0) {
        out.push(&rest[..k]);
        rest = &rest[k + sep.len_utf8()..];
    }
    out.push(rest);
    out
}

pub(crate) fn strip_py_line(line: &str, drop_str: bool) -> String {
    let (mut out, mut q, mut esc) = (String::with_capacity(line.len()), 0u8, false);
    for b in line.bytes() {
        if q == 0 && b == b'#' {
            break;
        }
        if q == 0 && matches!(b, b'\'' | b'"') {
            q = b;
            out.push(if drop_str { ' ' } else { b as char });
        } else if q != 0 {
            if !drop_str {
                out.push(b as char);
            }
            (q, esc) = match (esc, b) {
                (true, _) => (q, false),
                (false, b'\\') => (q, true),
                (false, c) if c == q => (0, false),
                _ => (q, false),
            };
        } else {
            out.push(b as char);
        }
    }
    out
}

pub(crate) fn const_param(val: &serde_json::Value) -> fg_logic::ir::Param {
    use arrow_array::{
        ArrayRef, BooleanArray, Float64Array, Int64Array, NullArray, RecordBatch, StringArray, UInt64Array,
    };
    use arrow_schema::{Field, Schema};
    use fg_model::ids::{Domain, Key};
    use serde_json::Value as J;
    use std::sync::Arc;
    let nested = matches!(val, J::Array(_) | J::Object(_)).then(|| {
        let line = format!("{{\"value\":{}}}\n", serde_json::to_string(val).ok()?);
        let (sc, _) =
            arrow_json::reader::infer_json_schema_from_seekable(std::io::Cursor::new(line.as_bytes()), None)
                .ok()?;
        let mut r =
            arrow_json::ReaderBuilder::new(Arc::new(sc)).build(std::io::Cursor::new(line.as_bytes())).ok()?;
        r.next()?.ok().filter(|b| b.num_rows() == 1 && b.num_columns() == 1)
    });
    let batch = nested.flatten().unwrap_or_else(|| {
        let col: ArrayRef = match val {
            J::Bool(b) => Arc::new(BooleanArray::from(vec![*b])),
            J::Number(n) if n.is_i64() => Arc::new(Int64Array::from(vec![n.as_i64().unwrap()])),
            J::Number(n) if n.is_u64() => Arc::new(UInt64Array::from(vec![n.as_u64().unwrap()])),
            J::Number(n) => Arc::new(Float64Array::from(vec![n.as_f64().unwrap_or(0.0)])),
            J::String(s) => Arc::new(StringArray::from(vec![s.as_str()])),
            _ => Arc::new(NullArray::new(1)),
        };
        let f = Field::new("value", col.data_type().clone(), true);
        RecordBatch::try_new(Arc::new(Schema::new(vec![f])), vec![col]).expect("const batch")
    });
    let mut buf = Vec::new();
    let mut w = arrow_ipc::writer::StreamWriter::try_new(&mut buf, &batch.schema()).expect("ipc header");
    w.write(&batch).expect("ipc write");
    w.finish().expect("ipc finish");
    let value: String = buf.iter().map(|b| format!("{b:02x}")).collect();
    fg_logic::ir::Param::Constant { hash: Key::derive(Domain::Cell, &[b"const", &buf]), value }
}

pub(crate) fn resolve_entry_source(base_dir: &std::path::Path, source: &str) -> String {
    if source.ends_with(".py") || source.contains('/') || source.contains('\\') {
        let p = std::path::Path::new(source);
        let full = if p.is_absolute() { p.to_path_buf() } else { base_dir.join(p) };
        return std::fs::canonicalize(&full).unwrap_or(full).to_string_lossy().into_owned();
    }
    source.to_owned()
}

pub(crate) fn root_ident(mut cur: &Expr) -> Option<&str> {
    while let Expr::Field { base, .. } = cur {
        cur = base.as_ref();
    }
    if let Expr::Ident(r, _) = cur { Some(r.as_str()) } else { None }
}

pub(crate) fn field_chain<'a>(base: &'a Expr, field: &'a str) -> (Option<&'a str>, Vec<String>) {
    let (mut chain, mut cur) = (vec![field.to_string()], base);
    while let Expr::Field { base: b, field: f, .. } = cur {
        chain.push(f.clone());
        cur = b.as_ref();
    }
    chain.reverse();
    let root = if let Expr::Ident(r, _) = cur { Some(r.as_str()) } else { None };
    (root, chain)
}

pub(crate) fn stream_param(target: &Expr, resolve: impl Fn(&str) -> String) -> fg_logic::ir::Param {
    use crate::plan::expr_path;
    let (t, col) = match target {
        Expr::Field { base, field, .. } => {
            (resolve(&expr_path(base).unwrap_or_default()), Some(field.clone()))
        }
        Expr::VersionAt { base, tag, .. } => (format!("{}@{tag}", expr_path(base).unwrap_or_default()), None),
        other => (resolve(&expr_path(other).unwrap_or_default()), None),
    };
    fg_logic::ir::Param::Stream { table: t, column: col, fields: vec![] }
}

pub(crate) fn whole_row_param(
    table: &str,
    defined: Option<&BTreeSet<String>>,
    schema_cols: impl Iterator<Item = String>,
    eph_col: &HashMap<(String, String), String>,
) -> fg_logic::ir::Param {
    let cols: Vec<String> = defined
        .map(|s| s.iter().cloned().collect())
        .unwrap_or_else(|| schema_cols.filter(|c| !c.starts_with('_')).collect());
    fg_logic::ir::Param::Map(
        cols.into_iter()
            .map(|c| {
                let col = eph_col.get(&(table.to_string(), c.clone())).cloned().unwrap_or_else(|| c.clone());
                (c, fg_logic::ir::Param::Column { column: col, fields: vec![] })
            })
            .collect(),
    )
}
