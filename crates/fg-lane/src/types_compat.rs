//! Structural subtyping, Python annotation compatibility, and SQL alias checks.

use crate::ast::{Arg, Expr, Lit, SqlPart};
use crate::check::{CheckReport, Diag, OpInfo, TableSchema};
use crate::dag::{find_top, split_top};
use crate::pyast::PyField;
use std::collections::{BTreeMap, BTreeSet, HashMap};

const PY_BUILTINS: &str = concat!(
    "str int float bool bytes bytearray memoryview None none Path PurePath path Blob blob Tensor tensor ",
    "Json json ndarray NDArray ArrayLike dict Dict Mapping list List Sequence Iterable Iterator ",
    "AsyncIterator AsyncIterable Generator AsyncGenerator tuple Tuple set Set frozenset Optional Union ",
    "Any any object Self ... datetime date time timedelta timestamp UUID Decimal Callable"
);

/// Check structural subtyping: every required field in `expected_fields` must exist in
/// `actual_fields` with a compatible type. Extra fields and different type names are allowed.
pub fn check_structural_compat(
    actual_fields: &[PyField],
    expected_fields: &[PyField],
) -> Result<(), Vec<String>> {
    let actual_map: HashMap<&str, &str> =
        actual_fields.iter().map(|f| (f.name.as_str(), f.annotation.as_str())).collect();
    let mut errors = Vec::new();
    for exp in expected_fields {
        match actual_map.get(exp.name.as_str()) {
            None if !unwrap_optional(&exp.annotation).0 => {
                errors.push(format!("missing required field '{}' (expected '{}')", exp.name, exp.annotation));
            }
            Some(&act_ty) if !types_compatible(act_ty, &exp.annotation) => errors.push(format!(
                "field '{}' has incompatible type '{}', expected '{}'",
                exp.name, act_ty, exp.annotation
            )),
            _ => {}
        }
    }
    if errors.is_empty() { Ok(()) } else { Err(errors) }
}

/// Check structural compatibility of table/record arguments passed to a Python op.
pub(crate) fn check_call_structural(
    report: &CheckReport,
    mod_records: &BTreeMap<String, Vec<PyField>>,
    cur_table: Option<(&str, &TableSchema)>,
    op: &OpInfo,
    args: &[Arg],
    diags: &mut Vec<Diag>,
) {
    let find_table = |tbl: &str| {
        cur_table
            .and_then(|(n, s)| (n == tbl).then_some(s))
            .or_else(|| report.tables.get(tbl))
            .filter(|t| !t.is_open)
    };
    let tbl_fields = |cols: &BTreeMap<String, String>| {
        cols.iter().map(|(k, v)| PyField { name: k.clone(), annotation: v.clone() }).collect::<Vec<_>>()
    };
    let params = op.symbol.params();
    for (i, a) in args.iter().enumerate() {
        let Some(param) =
            a.name.as_deref().map_or_else(|| params.get(i), |kw| params.iter().find(|p| p.name == kw))
        else {
            continue;
        };
        let Some(ann) = param.annotation.as_deref() else { continue };
        let (actual_fields, expected_name) = match &a.value {
            Expr::Stream { target, .. } => {
                let Expr::Ident(tbl, _) = target.as_ref() else { continue };
                let (Some(ts), Some(inner)) = (find_table(tbl), unwrap_stream_elem(ann)) else { continue };
                (tbl_fields(&ts.columns), inner)
            }
            Expr::Ident(tbl, _) => {
                let Some(ts) = find_table(tbl) else { continue };
                (tbl_fields(&ts.columns), unwrap_optional(ann).1)
            }
            Expr::Record(pairs, _) => (
                pairs
                    .iter()
                    .map(|(k, v)| PyField { name: k.clone(), annotation: infer_expr_ty(v).into() })
                    .collect(),
                unwrap_optional(ann).1,
            ),
            _ => continue,
        };
        let Some(exp) = mod_records.get(expected_name).or_else(|| report.records.get(expected_name)) else {
            continue;
        };
        if let Err(errs) = check_structural_compat(&actual_fields, exp) {
            diags.extend(errs.into_iter().map(|e| Diag {
                span: a.span,
                message: format!("argument '{}' of '{}': {e}", param.name, op.local_name),
            }));
        }
    }
}

fn strip_wrap<'a>(s: &'a str, wraps: &[&str]) -> Option<&'a str> {
    wraps.iter().find_map(|w| s.trim().strip_prefix(w)?.strip_suffix(']'))
}

fn unwrap_stream_elem(ann: &str) -> Option<&str> {
    let inner = strip_wrap(ann, &["Iterator[", "Iterable[", "Generator[", "Sequence[", "list[", "List["])?;
    Some(unwrap_optional(split_top(inner, ',').first()?.trim()).1)
}

fn unwrap_optional(ty: &str) -> (bool, &str) {
    let s = ty.trim();
    if let Some(inner) = strip_wrap(s, &["NotRequired["]) {
        return (true, unwrap_optional(inner).1);
    }
    if let Some(inner) = s.strip_suffix('?').or_else(|| strip_wrap(s, &["Optional["])) {
        return (true, inner.trim());
    }
    let parts = split_top(s, '|');
    if parts.len() == 2 {
        match (parts[0].trim(), parts[1].trim()) {
            ("None", b) => return (true, b),
            (a, "None") => return (true, a),
            _ => {}
        }
    }
    (false, s)
}

pub(crate) fn types_compatible(actual: &str, expected: &str) -> bool {
    let ((a_opt, a), (e_opt, e)) = (unwrap_optional(actual), unwrap_optional(expected));
    if matches!(a.trim(), "any" | "Any" | "object" | "json")
        || matches!(e.trim(), "any" | "Any" | "object" | "json")
    {
        return true;
    }
    if a_opt && !e_opt {
        return false;
    }
    let (ca, ce) = (canon_prim(a), canon_prim(e));
    if ca == ce || (ca == "int" && ce == "float") {
        return true;
    }
    if let (Some(ai), Some(ei)) =
        (strip_wrap(a, &["list[", "List[", "Sequence["]), strip_wrap(e, &["list[", "List[", "Sequence["]))
    {
        return types_compatible(ai.trim(), ei.trim());
    }
    if let (Some(ad), Some(ed)) =
        (strip_wrap(a, &["dict[", "Dict[", "Mapping["]), strip_wrap(e, &["dict[", "Dict[", "Mapping["]))
    {
        let (ap, ep) = (split_top(ad, ','), split_top(ed, ','));
        return ap.len() == 2
            && ep.len() == 2
            && types_compatible(ap[0], ep[0])
            && types_compatible(ap[1], ep[1]);
    }
    false
}

fn canon_prim(t: &str) -> &str {
    match t.trim() {
        "blob" | "bytes" | "path" | "Path" | "pathlib.Path" | "Blob" | "fg.Blob" => "bytes",
        "tensor" | "np.ndarray" | "numpy.ndarray" | "ndarray" | "torch.Tensor" | "Tensor" => "tensor",
        other => other,
    }
}

fn infer_expr_ty(e: &Expr) -> &'static str {
    match e {
        Expr::Lit(Lit::Str(_), _) => "str",
        Expr::Lit(Lit::Int(_), _) => "int",
        Expr::Lit(Lit::Float(_), _) => "float",
        Expr::Lit(Lit::Bool(_), _) => "bool",
        _ => "any",
    }
}

/// Extract non-builtin custom type names referenced in a Python annotation that are not
/// declared via `.tlane` `type Name { ... }`.
pub(crate) fn undeclared_py_types(ann: &str, tlane_types: &BTreeSet<String>) -> Vec<String> {
    let mut out = Vec::new();
    collect_undeclared_py(ann, tlane_types, &mut out);
    out
}

fn collect_undeclared_py(ann: &str, tlane_types: &BTreeSet<String>, out: &mut Vec<String>) {
    let s = ann.trim().trim_matches(|c| matches!(c, '"' | '\'')).trim();
    if s.is_empty() {
        return;
    }
    let parts = split_top(s, '|');
    if parts.len() > 1 {
        return parts.into_iter().for_each(|p| collect_undeclared_py(p, tlane_types, out));
    }
    if let Some(inner) = s.strip_suffix('?') {
        return collect_undeclared_py(inner, tlane_types, out);
    }
    if let Some(k) = find_top(s, '[', 0)
        && s.ends_with(']')
    {
        let head = s[..k].trim();
        let head_tail = head.rsplit_once('.').map_or(head, |(_, t)| t);
        let args = &s[k + 1..s.len() - 1];
        if matches!(head_tail, "Literal" | "Final" | "Callable") {
            return;
        }
        let iter = split_top(args, ',');
        let slice = if head_tail == "Annotated" { &iter[..iter.len().min(1)] } else { &iter[..] };
        return slice.iter().for_each(|a| collect_undeclared_py(a, tlane_types, out));
    }
    let tail = s.rsplit_once('.').map_or(s, |(_, t)| t).trim();
    if !tail.is_empty()
        && !PY_BUILTINS.split(' ').any(|b| b == tail)
        && !tlane_types.contains(tail)
        && !tlane_types.contains(s)
        && !out.iter().any(|x| x == tail)
    {
        out.push(tail.to_string());
    }
}

/// Detect 1-letter SQL table aliases after `FROM ${...}` / `JOIN ${...}` (e.g. `FROM ${t} s`).
pub(crate) fn find_single_letter_sql_alias(parts: &[SqlPart]) -> Option<String> {
    for w in parts.windows(3) {
        let [SqlPart::Text(prev), SqlPart::Interp(_), SqlPart::Text(after)] = w else { continue };
        let kw = prev.split_whitespace().last().unwrap_or("");
        if !kw.eq_ignore_ascii_case("FROM") && !kw.eq_ignore_ascii_case("JOIN") {
            continue;
        }
        let mut toks = after.split_whitespace();
        let first = toks.next().unwrap_or("");
        let cand = if first.eq_ignore_ascii_case("AS") { toks.next().unwrap_or("") } else { first };
        let ident = cand.trim_end_matches(|c: char| ",);".contains(c));
        if ident.len() == 1 && ident.as_bytes()[0].is_ascii_alphabetic() {
            return Some(ident.to_owned());
        }
    }
    None
}
