//! AST-based `.tlane`/`.tvar` symbol, schema, op, value, and DAG inspector for IDEs and CLI.

use crate::ast::{Expr, Item, Lit, SqlPart, TypeBody, TypeExpr};
use crate::pyast::{PySymbol, inspect_file};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct InspectReport {
    pub tables: BTreeMap<String, TableSym>,
    pub ops: BTreeMap<String, OpSym>,
    pub types: BTreeMap<String, TypeSym>,
    pub values: BTreeMap<String, ValueSym>,
    pub consts: BTreeMap<String, ConstSym>,
    pub actors: Vec<ActorSym>,
    pub views: Vec<String>,
    pub dag: DagGraph,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableSym {
    pub kind: String,
    pub line: usize,
    pub sources: Vec<String>,
    pub columns: Vec<ColSym>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColSym {
    pub name: String,
    pub r#type: String,
    pub op: String,
    pub line: usize,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpSym {
    pub name: String,
    pub py_name: String,
    pub source: String,
    pub line: usize,
    pub py_line: usize,
    pub signature: String,
    pub return_type: String,
    pub doc: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TypeSym {
    pub kind: String,
    pub line: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<FieldSym>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub rhs: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FieldSym {
    pub name: String,
    pub r#type: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ValueSym {
    pub name: String,
    pub line: usize,
    pub op: String,
    pub r#type: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConstSym {
    pub name: String,
    pub line: usize,
    pub value: String,
    pub source: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ActorSym {
    pub name: String,
    pub line: usize,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DagGraph {
    pub edges: Vec<DagEdge>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DagEdge {
    pub from: String,
    pub to: String,
    pub label: String,
}

fn line_starts(src: &str) -> Vec<usize> {
    std::iter::once(0)
        .chain(src.bytes().enumerate().filter_map(|(i, b)| (b == b'\n').then_some(i + 1)))
        .collect()
}
fn line_of(starts: &[usize], offset: usize) -> usize {
    starts.partition_point(|&s| s <= offset).max(1)
}
fn fmt_ty(t: &TypeExpr) -> String {
    match t {
        TypeExpr::Named(n) => n.clone(),
        TypeExpr::List(i) => format!("list[{}]", fmt_ty(i)),
        TypeExpr::Dict(k, v) => format!("dict[{}, {}]", fmt_ty(k), fmt_ty(v)),
        TypeExpr::Optional(i) => format!("{}?", fmt_ty(i)),
    }
}

fn fmt_expr(e: &Expr) -> String {
    match e {
        Expr::Ident(n, _) => n.clone(),
        Expr::Field { base, field, .. } => format!("{}.{field}", fmt_expr(base)),
        Expr::Lit(Lit::Str(s), _) => format!("{s:?}"),
        Expr::Lit(Lit::Int(n), _) => n.to_string(),
        Expr::Lit(Lit::Float(f), _) => f.to_string(),
        Expr::Lit(Lit::Bool(b), _) => b.to_string(),
        Expr::Lit(Lit::None, _) => "null".into(),
        Expr::Lit(Lit::DurationMs(ms), _) => format!("{ms}ms"),
        Expr::Lit(Lit::SizeBytes(b), _) => format!("{b}B"),
        Expr::Call { callee, args, .. } | Expr::Actor { callee, args, .. } => {
            let fmt_a = |ar: &crate::ast::Arg| {
                ar.name
                    .as_ref()
                    .map_or_else(|| fmt_expr(&ar.value), |k| format!("{k}={}", fmt_expr(&ar.value)))
            };
            format!("{}({})", fmt_expr(callee), args.iter().map(fmt_a).collect::<Vec<_>>().join(", "))
        }
        Expr::Stream { target, .. } => format!("stream({})", fmt_expr(target)),
        Expr::VersionAt { base, tag, .. } => format!("{}@{tag}", fmt_expr(base)),
        Expr::Index { base, index, .. } => format!("{}[{}]", fmt_expr(base), fmt_expr(index)),
        Expr::List(xs, _) => format!("[{}]", xs.iter().map(fmt_expr).collect::<Vec<_>>().join(", ")),
        Expr::Tuple(xs, _) => format!("({})", xs.iter().map(fmt_expr).collect::<Vec<_>>().join(", ")),
        _ => "<expr>".into(),
    }
}

fn root_ident(e: &Expr) -> Option<String> {
    match e {
        Expr::Ident(n, _) => Some(n.clone()),
        Expr::Index { base, .. } | Expr::Field { base, .. } => root_ident(base),
        _ => None,
    }
}
fn callee_ident(e: &Expr) -> Option<String> {
    match e {
        Expr::Ident(n, _) | Expr::Field { field: n, .. } => Some(n.clone()),
        _ => None,
    }
}

fn py_line_and_doc(src_text: &str, py_name: &str) -> (usize, String) {
    let lines: Vec<&str> = src_text.lines().collect();
    let needles = [format!("def {py_name}("), format!("async def {py_name}("), format!("class {py_name}")];
    for (idx, line) in lines.iter().enumerate() {
        let t = line.trim_start();
        if needles.iter().any(|n| t.starts_with(n.as_str())) {
            let doc = lines
                .get(idx + 1)
                .map(|l| l.trim())
                .filter(|l| l.starts_with("\"\"\"") || l.starts_with("'''"))
                .map(|l| l.trim_matches('"').trim_matches('\'').trim().to_owned())
                .unwrap_or_default();
            return (idx + 1, doc);
        }
    }
    (1, String::new())
}

fn py_symbol_info(source: &str, py_name: &str) -> (String, String, usize, String) {
    let default = (format!("def {py_name}(...)"), "any".into(), 1, String::new());
    let p = Path::new(source);
    let Ok(pm) = (if p.is_file() { inspect_file(p).ok() } else { None }).ok_or(()) else {
        return default;
    };
    let (py_line, doc) =
        std::fs::read_to_string(p).map(|s| py_line_and_doc(&s, py_name)).unwrap_or((1, String::new()));
    match pm.symbols.get(py_name) {
        Some(PySymbol::Func(f)) => {
            let args: Vec<_> = f
                .params
                .iter()
                .map(|p| p.annotation.as_ref().map_or_else(|| p.name.clone(), |t| format!("{}: {t}", p.name)))
                .collect();
            let ret = f.return_type.clone().unwrap_or_else(|| "any".into());
            (format!("def {py_name}({}) -> {ret}", args.join(", ")), ret, py_line, doc)
        }
        Some(PySymbol::Class(_)) => (format!("class {py_name}"), py_name.into(), py_line, doc),
        None => default,
    }
}

/// Parses `.tlane` (and optional `.tvar`) with `fg-lane`'s real parser and returns IDE symbols & DAG.
pub fn inspect_lane_source(tlane: &str, tvar: Option<&str>) -> Result<InspectReport, String> {
    let file = crate::parse(tlane).map_err(|e| e.to_string())?;
    let starts = line_starts(tlane);
    let mut rep = InspectReport::default();

    for item in &file.items {
        if let Item::PyImport { source, items, span } = item {
            let ln = line_of(&starts, span.start);
            for it in items {
                let local = it.alias.clone().unwrap_or_else(|| it.name.clone());
                let (sig, ret, py_ln, doc) = py_symbol_info(source, &it.name);
                rep.ops.insert(
                    local.clone(),
                    OpSym {
                        name: local,
                        py_name: it.name.clone(),
                        source: source.clone(),
                        line: ln,
                        py_line: py_ln,
                        signature: sig,
                        return_type: ret,
                        doc,
                    },
                );
            }
        }
    }

    for item in &file.items {
        match item {
            Item::Type(td) => {
                let ln = line_of(&starts, td.span.start);
                match &td.body {
                    TypeBody::Record(fs) => {
                        let fields = fs
                            .iter()
                            .map(|f| FieldSym { name: f.name.clone(), r#type: fmt_ty(&f.ty) })
                            .collect();
                        rep.types.insert(
                            td.name.clone(),
                            TypeSym { kind: "record".into(), line: ln, fields, rhs: String::new() },
                        );
                    }
                    TypeBody::Union(alts) => {
                        rep.types.insert(
                            td.name.clone(),
                            TypeSym { kind: "union".into(), line: ln, fields: vec![], rhs: alts.join(" | ") },
                        );
                    }
                }
            }
            Item::ActorDecl { name, span, .. } => {
                rep.actors.push(ActorSym { name: name.clone(), line: line_of(&starts, span.start) });
            }
            Item::Let { pat, value, span, .. } => {
                let ln = line_of(&starts, span.start);
                let lname = pat.bound_names().first().copied().unwrap_or("_").to_owned();
                match value {
                    Expr::TableBlock(tb, _) => {
                        let mut cols = vec![ColSym {
                            name: "_id".into(),
                            r#type: "str".into(),
                            op: String::new(),
                            line: ln,
                        }];
                        let mut sources = Vec::new();
                        if let Some(bt) = &tb.base_type
                            && let Some(ts) = rep.types.get(bt)
                        {
                            for f in &ts.fields {
                                cols.push(ColSym {
                                    name: f.name.clone(),
                                    r#type: f.r#type.clone(),
                                    op: format!("<- {bt}"),
                                    line: ln,
                                });
                            }
                        }
                        for fs in &tb.sources {
                            if let Some(sn) = root_ident(&fs.expr) {
                                sources.push(sn.clone());
                                rep.dag.edges.push(DagEdge {
                                    from: sn.clone(),
                                    to: lname.clone(),
                                    label: "from".into(),
                                });
                                if let Some(st) = rep.tables.get(&sn) {
                                    for sc in &st.columns {
                                        if sc.name != "_id" && !cols.iter().any(|c| c.name == sc.name) {
                                            cols.push(ColSym {
                                                name: sc.name.clone(),
                                                r#type: sc.r#type.clone(),
                                                op: format!("<- {sn}"),
                                                line: line_of(&starts, fs.span.start),
                                            });
                                        }
                                    }
                                }
                            }
                        }
                        for sf in &tb.fields {
                            cols.push(ColSym {
                                name: sf.name.clone(),
                                r#type: fmt_ty(&sf.ty),
                                op: String::new(),
                                line: line_of(&starts, sf.span.start),
                            });
                        }
                        for cd in &tb.columns {
                            let cln = line_of(&starts, cd.span.start);
                            let expr_s = fmt_expr(&cd.value);
                            let ret = match &cd.value {
                                Expr::Call { callee, .. } => callee_ident(callee)
                                    .and_then(|c| rep.ops.get(&c))
                                    .map_or_else(|| "any".into(), |o| o.return_type.clone()),
                                _ => "any".into(),
                            };
                            for n in cd.pat.bound_names() {
                                cols.push(ColSym {
                                    name: n.to_owned(),
                                    r#type: ret.clone(),
                                    op: expr_s.clone(),
                                    line: cln,
                                });
                            }
                        }
                        rep.tables.insert(
                            lname,
                            TableSym { kind: "table".into(), line: ln, sources, columns: cols },
                        );
                    }
                    Expr::Sql { parts, .. } => {
                        rep.views.push(lname.clone());
                        let srcs: BTreeSet<String> = parts
                            .iter()
                            .filter_map(|p| if let SqlPart::Interp(e) = p { root_ident(e) } else { None })
                            .collect();
                        let sources: Vec<String> = srcs.into_iter().collect();
                        sources.iter().for_each(|s| {
                            rep.dag.edges.push(DagEdge {
                                from: s.clone(),
                                to: lname.clone(),
                                label: "sql".into(),
                            })
                        });
                        let col =
                            ColSym { name: "_id".into(), r#type: "str".into(), op: String::new(), line: ln };
                        rep.tables.insert(
                            lname,
                            TableSym { kind: "view".into(), line: ln, sources, columns: vec![col] },
                        );
                    }
                    Expr::Actor { .. } => rep.actors.push(ActorSym { name: lname, line: ln }),
                    Expr::Call { callee, .. } => {
                        let expr_s = fmt_expr(value);
                        let ret = callee_ident(callee)
                            .and_then(|c| rep.ops.get(&c))
                            .map_or_else(|| "any".into(), |o| o.return_type.clone());
                        rep.values.insert(
                            lname.clone(),
                            ValueSym { name: lname, line: ln, op: expr_s, r#type: ret },
                        );
                    }
                    _ => {
                        rep.consts.insert(
                            lname.clone(),
                            ConstSym {
                                name: lname,
                                line: ln,
                                value: fmt_expr(value),
                                source: "tlane".into(),
                            },
                        );
                    }
                }
            }
            _ => {}
        }
    }

    // Promote any `let` value referenced by `from <name>` (e.g. stream split outputs) to a table.
    for s in rep.dag.edges.iter().map(|e| e.from.clone()).collect::<BTreeSet<_>>() {
        if !rep.tables.contains_key(&s)
            && let Some(v) = rep.values.remove(&s)
        {
            let col = ColSym { name: "_id".into(), r#type: "str".into(), op: v.op, line: v.line };
            rep.tables.insert(
                s,
                TableSym { kind: "table".into(), line: v.line, sources: vec![], columns: vec![col] },
            );
        }
    }
    for (idx, line) in tvar.unwrap_or("").lines().enumerate() {
        if let Some((k, v)) = line.split_once('=').map(|(a, b)| (a.trim(), b.trim()))
            && !k.is_empty()
            && !k.starts_with('#')
            && !rep.tables.contains_key(k)
        {
            rep.consts.insert(
                k.into(),
                ConstSym { name: k.into(), line: idx + 1, value: v.into(), source: "tvar".into() },
            );
        }
    }
    Ok(rep)
}

#[cfg(test)]
#[path = "tests/inspect.rs"]
mod tests;
