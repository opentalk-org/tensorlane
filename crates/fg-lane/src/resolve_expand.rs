//! Item expansion for `.tlane`/`.trun` projects: `fn` inlining, glob expansion, shorthand
//! normalization, and SQL snippet substitution.

use crate::ast::{Expr, FromSource, Item, Pattern, SqlPart, TableBlock, Tier, rename_item, subst_expr};
use crate::check::Diag;
use crate::dag::build_dag;
use crate::names::BindingOrigin;
use crate::resolve::{Error, Resolved};
use crate::tvar::TvarBindings;
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;

type FnDef = (Vec<String>, Vec<Item>, Option<Expr>);

pub(crate) fn resolve_items(
    entry: PathBuf,
    files: Vec<PathBuf>,
    raw_items: Vec<Item>,
    mut origins: Vec<(String, BindingOrigin)>,
    vars: TvarBindings,
    mut diags: Vec<Diag>,
    globs: &HashMap<String, Vec<String>>,
) -> Result<Resolved, Error> {
    let mut fns: HashMap<String, FnDef> = HashMap::new();
    let mut fn_referenced: BTreeSet<String> = BTreeSet::new();
    let mut sql_snippets: HashMap<String, Vec<SqlPart>> = HashMap::new();
    let mut expanded = Vec::new();

    for item in raw_items {
        let item = expand_globs_in_item(normalize_shorthand(item), globs);
        match item {
            Item::Fn { name, params, body, ret, .. } => {
                crate::plan::check_sql_fn_macro(&name, ret.as_ref(), &mut diags);
                crate::check::collect_used_idents(&body, &mut fn_referenced);
                if let Some(r) = &ret {
                    crate::check::collect_expr_idents(r, &mut fn_referenced);
                }
                fns.insert(name, (params, body, ret));
            }
            Item::Let { pat, tier, value, span } => {
                if let Expr::Call { callee, args, .. } = &value
                    && let Expr::Ident(fn_name, _) = callee.as_ref()
                    && let Some((params, body, ret)) = fns.get(fn_name)
                {
                    if args.len() != params.len() {
                        return Err(Error::Arity {
                            name: fn_name.clone(),
                            expected: params.len(),
                            got: args.len(),
                        });
                    }
                    let mut subst: HashMap<String, Expr> =
                        params.iter().zip(args.iter()).map(|(p, a)| (p.clone(), a.value.clone())).collect();
                    if body.is_empty() {
                        if let Some(ret_expr) = ret {
                            let val = inline_sql(subst_expr(ret_expr.clone(), &subst), &sql_snippets);
                            record_snippet(&pat, tier, &val, &mut sql_snippets);
                            expanded.push(Item::Let { pat, tier, value: val, span });
                        }
                    } else {
                        let bound = pat.bound_names();
                        let ret_names = ret.as_ref().map(expr_tuple_idents).unwrap_or_default();
                        let prefix = bound.first().copied().unwrap_or(fn_name.as_str());
                        for b_item in body {
                            if let Item::Let { pat: bpat, span: bspan, .. } = b_item {
                                for bn in bpat.bound_names() {
                                    let mapped = ret_names
                                        .iter()
                                        .position(|r| r == bn)
                                        .and_then(|i| bound.get(i).copied())
                                        .map(str::to_string)
                                        .unwrap_or_else(|| format!("{prefix}__{bn}"));
                                    subst.insert(bn.to_string(), Expr::Ident(mapped, *bspan));
                                }
                            }
                        }
                        let call_origin = origins.iter().find(|(k, _)| k == prefix).map(|(_, o)| o.clone());
                        for b_item in body {
                            let inlined =
                                inline_sql_in_item(rename_item(b_item.clone(), &subst), &sql_snippets);
                            if let Item::Let { pat: p, tier: t, value: v, .. } = &inlined {
                                record_snippet(p, *t, v, &mut sql_snippets);
                            }
                            crate::names::record_fn_origins(&inlined, call_origin.as_ref(), &mut origins);
                            expanded.push(inlined);
                        }
                    }
                } else {
                    let val = inline_sql(value, &sql_snippets);
                    record_snippet(&pat, tier, &val, &mut sql_snippets);
                    expanded.push(Item::Let { pat, tier, value: val, span });
                }
            }
            other => expanded.push(inline_sql_in_item(other, &sql_snippets)),
        }
    }

    crate::types::expand_type_bindings(&mut expanded);
    let (deps, order) = build_dag(&expanded)?;
    Ok(Resolved { entry, files, items: expanded, origins, vars, diags, deps, order, fn_referenced })
}

fn normalize_shorthand(item: Item) -> Item {
    let Item::Let { pat, tier, value, span } = item else { return item };
    let val = match value {
        Expr::Index { base, index, span: s } => {
            let src = FromSource { key: None, expr: Expr::Index { base, index, span: s }, span: s };
            Expr::TableBlock(TableBlock { sources: vec![src], ..Default::default() }, s)
        }
        Expr::List(items, s) if items.iter().any(|e| matches!(e, Expr::Spread(..))) => {
            let sources = items
                .into_iter()
                .map(|it| match it {
                    Expr::Spread(inner, sp) => FromSource { key: None, expr: *inner, span: sp },
                    other => FromSource { key: None, span: other.span(), expr: other },
                })
                .collect();
            Expr::TableBlock(TableBlock { sources, ..Default::default() }, s)
        }
        Expr::List(items, s) if tier.is_stored() => {
            Expr::TableBlock(TableBlock { inline_rows: items, ..Default::default() }, s)
        }
        other => other,
    };
    Item::Let { pat, tier, value: val, span }
}

fn record_snippet(pat: &Pattern, tier: Tier, val: &Expr, snippets: &mut HashMap<String, Vec<SqlPart>>) {
    if tier == Tier::Ephemeral
        && let (Pattern::Ident(name, _), Expr::Sql { params, parts, .. }) = (pat, val)
        && params.is_empty()
        && !is_sql_query(parts)
    {
        snippets.insert(name.clone(), parts.clone());
    }
}

fn is_sql_query(parts: &[SqlPart]) -> bool {
    parts
        .iter()
        .find_map(|p| match p {
            SqlPart::Text(t) if !t.trim().is_empty() => Some(t.trim_start()),
            _ => None,
        })
        .is_some_and(|s| {
            let head = s.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
            head.eq_ignore_ascii_case("SELECT") || head.eq_ignore_ascii_case("WITH")
        })
}

fn expr_tuple_idents(expr: &Expr) -> Vec<String> {
    match expr {
        Expr::Ident(n, _) => vec![n.clone()],
        Expr::Tuple(xs, _) => xs
            .iter()
            .filter_map(|e| match e {
                Expr::Ident(n, _) => Some(n.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn expand_globs_in_item(item: Item, globs: &HashMap<String, Vec<String>>) -> Item {
    let Item::Let { pat, tier, value: Expr::TableBlock(mut tb, tspan), span } = item else { return item };
    let mut new_sources = Vec::new();
    for src in tb.sources {
        if let Expr::Field { base, field, span: fspan } = &src.expr
            && let Expr::Field { base: alias_box, field: star, .. } = base.as_ref()
            && star == "*"
            && let Expr::Ident(alias, _) = alias_box.as_ref()
            && let Some(stems) = globs.get(alias)
        {
            for stem in stems {
                let expr = Expr::Ident(format!("{stem}.{field}"), *fspan);
                new_sources.push(FromSource { key: src.key.clone(), expr, span: src.span });
            }
        } else {
            new_sources.push(src);
        }
    }
    tb.sources = new_sources;
    Item::Let { pat, tier, value: Expr::TableBlock(tb, tspan), span }
}

fn inline_sql_in_item(item: Item, snippets: &HashMap<String, Vec<SqlPart>>) -> Item {
    match item {
        Item::Let { pat, tier, value, span } => {
            Item::Let { pat, tier, value: inline_sql(value, snippets), span }
        }
        other => other,
    }
}

fn inline_sql(expr: Expr, snippets: &HashMap<String, Vec<SqlPart>>) -> Expr {
    match expr {
        Expr::Sql { params, parts, span } => {
            let mut out = Vec::new();
            for part in parts {
                match part {
                    SqlPart::Interp(Expr::Ident(ref name, _)) if snippets.contains_key(name) => {
                        out.extend(snippets[name].clone());
                    }
                    SqlPart::Interp(Expr::Sql { params: p2, parts: sub, .. }) if p2.is_empty() => {
                        out.extend(sub);
                    }
                    other => out.push(other),
                }
            }
            Expr::Sql { params, parts: out, span }
        }
        Expr::TableBlock(mut tb, span) => {
            tb.sources.iter_mut().for_each(|s| s.expr = inline_sql(s.expr.clone(), snippets));
            tb.columns.iter_mut().for_each(|c| c.value = inline_sql(c.value.clone(), snippets));
            Expr::TableBlock(tb, span)
        }
        other => other,
    }
}
