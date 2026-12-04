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
        let Item::Let { pat, value, .. } = item else { continue };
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

    let ctx = RefCtx { bindings: &all_bindings, tables: &tables, computed_cols: &computed_cols };
    for item in items {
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
            }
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
