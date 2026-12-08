//! Op call argument checking (`stream(...)`, single-root, no-op-args) and disjoint struct reader lint.

use crate::ast::{Arg, Expr, FromSource, Item, Span, SqlPart};
use crate::check::{Checker, Diag, OpInfo, TableSchema};
use crate::plan::callee_name;
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet};

type FieldReads = BTreeMap<(String, String), BTreeMap<String, BTreeSet<String>>>;

const SQL_ALIAS_KWS: &str =
    "ON WHERE JOIN LEFT RIGHT INNER OUTER CROSS GROUP ORDER LIMIT HAVING UNION SELECT FROM";

impl Checker {
    pub(crate) fn check_stream_args(
        &mut self,
        op: &OpInfo,
        args: &[Arg],
        cur: Option<(&str, &TableSchema)>,
        call_span: Span,
    ) {
        self.called_ops.push((op.clone(), args.to_vec(), call_span));
        self.check_no_op_args(args, &op.local_name, false);
        let params = op.symbol.params();
        let mut roots = Vec::new();
        for (i, a) in args.iter().enumerate() {
            let p =
                a.name.as_deref().map_or_else(|| params.get(i), |kw| params.iter().find(|p| p.name == kw));
            if p.and_then(|p| p.annotation.as_deref()).is_some_and(is_stream_ann)
                && !matches!(a.value, Expr::Stream { .. })
            {
                self.err(
                    a.span,
                    format!("parameter '{}' of '{}' requires `stream(...)`", p.unwrap().name, op.local_name),
                );
            } else if let Expr::Ident(tbl, sp) = &a.value
                && (cur.is_some_and(|(n, _)| n == tbl) || self.report.tables.contains_key(tbl))
            {
                self.err(
                    *sp,
                    format!(
                        "cannot pass whole table '{tbl}' to '{}' — pass only the specific columns it reads (e.g. `{tbl}.col`) so unused columns do not pollute the cache key",
                        op.local_name
                    ),
                );
            } else if matches!(a.value, Expr::Field { .. })
                && let Some(tbl) = crate::dag::root_ident(&a.value)
                && (cur.is_some_and(|(n, _)| n == tbl) || self.report.tables.contains_key(tbl))
            {
                roots.push(self.resolve_root(tbl).to_string());
            }
        }
        if !roots.is_empty() && !args.iter().any(|a| matches!(a.value, Expr::Stream { .. })) {
            let keys: Vec<_> =
                roots.iter().map(|r| Key::derive(fg_model::ids::Domain::Group, &[r.as_bytes()])).collect();
            if let Err(msg) = fg_logic::value_edge::check_single_root(&keys) {
                self.err(call_span, format!("op '{}': {msg}", op.local_name));
            }
        }
        crate::types::check_call_structural(&self.report, &self.mod_records, cur, op, args, &mut self.diags);
    }

    pub(crate) fn check_no_op_args(&mut self, args: &[Arg], target: &str, in_init: bool) {
        args.iter().for_each(|a| self.check_expr_no_op(&a.value, target, in_init));
    }

    fn check_expr_no_op(&mut self, e: &Expr, target: &str, in_init: bool) {
        match e {
            Expr::Ident(id, sp)
                if self.report.ops.contains_key(id)
                    && !self.report.tables.contains_key(id)
                    && !self.report.views.contains(id)
                    && !self.report.values.contains(id) =>
            {
                self.err(
                    *sp,
                    format!(
                        "cannot pass Python op '{id}' as an argument to '{target}'; \
                     expose a plain Python function per implementation and import it directly \
                     (do not use a factory or string dispatcher)"
                    ),
                );
            }
            Expr::Stream { span, .. } if in_init => {
                self.err(*span, format!("cannot pass `stream(...)` inside op init arguments of '{target}'"));
            }
            Expr::Call { callee, args, span } => match callee_name(callee) {
                Some("secret" | "env") => {}
                Some(cname) if self.report.ops.contains_key(cname) => {
                    let inline_op = self.report.ops[cname].clone();
                    if inline_op.symbol.is_generator() || self.report.actors.contains(cname) {
                        self.err(
                            *span,
                            format!("generator/actor op '{cname}' cannot be called inline inside arguments of '{target}'"),
                        );
                    } else {
                        self.called_ops.push((inline_op, args.clone(), *span));
                        self.check_no_op_args(args, cname, in_init);
                    }
                }
                other => self.err(
                    *span,
                    format!(
                        "call '{}(...)' inside arguments of '{target}' cannot be lowered (unknown op)",
                        other.unwrap_or("<expr>")
                    ),
                ),
            },
            Expr::List(xs, _) | Expr::Tuple(xs, _) => {
                xs.iter().for_each(|x| self.check_expr_no_op(x, target, in_init))
            }
            Expr::Record(xs, _) => xs.iter().for_each(|(_, v)| self.check_expr_no_op(v, target, in_init)),
            _ => {}
        }
    }

    pub(crate) fn check_disjoint_struct_readers(&mut self, items: &[Item]) {
        let (mut reads, mut col_spans) = (FieldReads::new(), BTreeMap::new());
        collect_struct_field_reads(items, &self.report.tables, &mut reads, &mut col_spans);
        for ((tbl, col), consumers) in reads {
            let Some(ty_raw) = self.report.tables.get(&tbl).and_then(|t| t.columns.get(&col)) else {
                continue;
            };
            let ty_name = ty_raw.trim().trim_end_matches('?').trim_end_matches("| None").trim();
            let Some(fields) = self.report.records.get(ty_name).filter(|fs| fs.len() >= 2) else { continue };
            let valid: BTreeSet<&str> = fields.iter().map(|f| f.name.as_str()).collect();
            let filtered: Vec<_> = consumers
                .iter()
                .map(|(c, fs)| {
                    (c, fs.iter().map(String::as_str).filter(|f| valid.contains(f)).collect::<BTreeSet<_>>())
                })
                .filter(|(_, fs)| !fs.is_empty() && fs.len() < valid.len())
                .collect();
            'pair: for i in 0..filtered.len() {
                for j in (i + 1)..filtered.len() {
                    if filtered[i].1.is_disjoint(&filtered[j].1) {
                        let join = |s: &BTreeSet<&str>| s.iter().copied().collect::<Vec<_>>().join(", ");
                        let span = col_spans.get(&(tbl.clone(), col.clone())).copied().unwrap_or_default();
                        let message = format!(
                            "column '{tbl}.{col}' (type '{ty_name}') has disjoint field readers ('{}' reads {{{}}} vs '{}' reads {{{}}}) — split into sibling table columns so each consumer only hashes and reads what it needs",
                            filtered[i].0,
                            join(&filtered[i].1),
                            filtered[j].0,
                            join(&filtered[j].1),
                        );
                        self.report.warnings.push(Diag { span, message });
                        break 'pair;
                    }
                }
            }
        }
    }
}

fn is_stream_ann(ann: &str) -> bool {
    matches!(ann.trim().split('[').next().unwrap_or(""), "Iterator" | "Iterable" | "Generator")
}

fn collect_struct_field_reads(
    items: &[Item],
    tables: &BTreeMap<String, TableSchema>,
    reads: &mut FieldReads,
    col_spans: &mut BTreeMap<(String, String), Span>,
) {
    for item in items {
        let Item::Let { pat, value, .. } = item else { continue };
        let owner = pat.bound_names().first().copied().unwrap_or("_");
        match value {
            Expr::TableBlock(tb, _) => {
                let single_from = match tb.sources.as_slice() {
                    [FromSource { expr: Expr::Ident(t, _), .. }] => Some(t.as_str()),
                    _ => None,
                };
                tb.fields
                    .iter()
                    .for_each(|f| _ = col_spans.entry((owner.into(), f.name.clone())).or_insert(f.span));
                for c in &tb.columns {
                    let cname = c.pat.bound_names().first().copied().unwrap_or("_");
                    col_spans.entry((owner.into(), cname.into())).or_insert(c.span);
                    collect_expr_field_reads(
                        &c.value,
                        single_from,
                        owner,
                        tables,
                        &format!("{owner}.{cname}"),
                        reads,
                    );
                }
            }
            Expr::Sql { parts, .. } => collect_sql_field_reads(parts, owner, tables, reads),
            Expr::Loop { body, .. } => collect_struct_field_reads(body, tables, reads, col_spans),
            other => collect_expr_field_reads(other, None, owner, tables, owner, reads),
        }
    }
}

fn collect_expr_field_reads(
    expr: &Expr,
    single_from: Option<&str>,
    self_tbl: &str,
    tables: &BTreeMap<String, TableSchema>,
    consumer: &str,
    reads: &mut FieldReads,
) {
    match expr {
        Expr::Field { base: inner, field, .. } => {
            let target = match inner.as_ref() {
                Expr::Field { base, field: col, .. } => match base.as_ref() {
                    Expr::Ident(tbl, _) if tables.contains_key(tbl) => Some((tbl.clone(), col.clone())),
                    _ => None,
                },
                Expr::Ident(col, _) => {
                    let tbl = if tables.get(self_tbl).is_some_and(|t| t.columns.contains_key(col)) {
                        Some(self_tbl)
                    } else {
                        single_from.filter(|t| tables.get(*t).is_some_and(|s| s.columns.contains_key(col)))
                    };
                    tbl.map(|t| (t.to_string(), col.clone()))
                }
                _ => None,
            };
            if let Some(key) = target {
                reads.entry(key).or_default().entry(consumer.to_string()).or_default().insert(field.clone());
                return;
            }
            collect_expr_field_reads(inner, single_from, self_tbl, tables, consumer, reads);
        }
        Expr::Call { callee, args, .. } => {
            collect_expr_field_reads(callee, single_from, self_tbl, tables, consumer, reads);
            args.iter().for_each(|a| {
                collect_expr_field_reads(&a.value, single_from, self_tbl, tables, consumer, reads)
            });
        }
        Expr::List(xs, _) | Expr::Tuple(xs, _) => xs
            .iter()
            .for_each(|x| collect_expr_field_reads(x, single_from, self_tbl, tables, consumer, reads)),
        Expr::Record(xs, _) => xs
            .iter()
            .for_each(|(_, v)| collect_expr_field_reads(v, single_from, self_tbl, tables, consumer, reads)),
        Expr::BinOp { lhs: a, rhs: b, .. } | Expr::Index { base: a, index: b, .. } => {
            collect_expr_field_reads(a, single_from, self_tbl, tables, consumer, reads);
            collect_expr_field_reads(b, single_from, self_tbl, tables, consumer, reads);
        }
        _ => {}
    }
}

fn collect_sql_field_reads(
    parts: &[SqlPart],
    consumer: &str,
    tables: &BTreeMap<String, TableSchema>,
    reads: &mut FieldReads,
) {
    let (mut aliases, mut full_sql) = (BTreeMap::new(), String::new());
    for (idx, part) in parts.iter().enumerate() {
        match part {
            SqlPart::Text(s) => full_sql.push_str(s),
            SqlPart::Interp(Expr::Ident(tbl, _)) if tables.contains_key(tbl) => {
                if let Some(SqlPart::Text(next)) = parts.get(idx + 1) {
                    let mut toks = next.split_whitespace();
                    let cand = toks
                        .next()
                        .and_then(|f| if f.eq_ignore_ascii_case("AS") { toks.next() } else { Some(f) });
                    if let Some(a) =
                        cand.map(|c| c.trim_matches(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_'))
                        && !a.is_empty()
                        && !SQL_ALIAS_KWS.split(' ').any(|k| k.eq_ignore_ascii_case(a))
                    {
                        aliases.insert(a.to_string(), tbl.clone());
                    }
                }
                aliases.entry(tbl.clone()).or_insert_with(|| tbl.clone());
                full_sql.push_str(tbl);
            }
            SqlPart::Interp(_) => {}
        }
    }
    if aliases.is_empty() {
        return;
    }
    // Scan for `<alias>.<col>.<field>` tokens outside single-quoted SQL strings.
    let (bytes, mut i, mut in_sq) = (full_sql.as_bytes(), 0, false);
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            in_sq = !in_sq;
            i += 1;
        } else if !in_sq && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'.')
            {
                i += 1;
            }
            let segs: Vec<&str> = full_sql[start..i].split('.').collect();
            if segs.len() >= 3
                && let Some(tbl) = aliases.get(segs[0])
            {
                reads
                    .entry((tbl.clone(), segs[1].to_string()))
                    .or_default()
                    .entry(consumer.to_string())
                    .or_default()
                    .insert(segs[2].to_string());
            }
        } else {
            i += 1;
        }
    }
}
