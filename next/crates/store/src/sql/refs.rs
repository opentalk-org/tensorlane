//! Which stored views can be position references (design §8): a filter over one table that
//! passes `_id` through and selects plain columns, so each view row is one input row. And
//! the job and call refs of `FOR VERSION AS OF` on the coordinator (spec 6.8).

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, Expr, GroupByExpr, Ident, ObjectNamePart, SelectItem, SetExpr, TableFactor,
};
use fg_core::{Error, Result};

use crate::catalog::db::Catalog;

/// A view `SELECT <columns> FROM <table> [WHERE <filter>]`. `columns`: `(input column, view
/// column)` of user columns; `None` for `*`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RefShape {
    pub table: String,
    pub columns: Option<Vec<(String, String)>>,
    pub filter: Option<String>,
}

/// The name DataFusion resolves an identifier to (unquoted names are lowercased).
fn name(i: &Ident) -> String {
    if i.quote_style.is_some() {
        i.value.clone()
    } else {
        i.value.to_lowercase()
    }
}

/// `Some` when every view row is one row of a single input, its `_id` unchanged.
pub fn ref_shape(stmt: &Statement) -> Option<RefShape> {
    let ast::Statement::Query(q) = crate::sql::rewrite::inner(stmt)? else {
        return None;
    };
    if q.with.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    let grouped =
        !matches!(&sel.group_by, GroupByExpr::Expressions(e, m) if e.is_empty() && m.is_empty());
    let [from] = sel.from.as_slice() else {
        return None;
    };
    if grouped
        || sel.distinct.is_some()
        || sel.top.is_some()
        || sel.having.is_some()
        || sel.qualify.is_some()
        || sel.prewhere.is_some()
        || !sel.lateral_views.is_empty()
        || !sel.named_window.is_empty()
        || !from.joins.is_empty()
    {
        return None;
    }
    let TableFactor::Table {
        name: table,
        alias,
        args: None,
        version: None,
        ..
    } = &from.relation
    else {
        return None;
    };
    let [ObjectNamePart::Identifier(t)] = table.0.as_slice() else {
        return None;
    };
    if t.value.contains("@@") {
        return None; // a pinned version is not a live input
    }
    let qualifier = alias
        .as_ref()
        .map(|a| name(&a.name))
        .unwrap_or_else(|| name(t));
    let column = |e: &Expr| match e {
        Expr::Identifier(i) => Some(name(i)),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 && name(&parts[0]) == qualifier => {
            Some(name(&parts[1]))
        }
        _ => None,
    };
    let mut columns = Vec::new();
    let (mut star, mut has_id) = (false, false);
    for item in &sel.projection {
        let (from, to) = match item {
            SelectItem::Wildcard(opts) if *opts == Default::default() => {
                star = true;
                continue;
            }
            SelectItem::UnnamedExpr(e) => column(e).map(|c| (c.clone(), c))?,
            SelectItem::ExprWithAlias { expr, alias } => (column(expr)?, name(alias)),
            _ => return None,
        };
        match (from.as_str(), to.as_str()) {
            ("_id", "_id") => has_id = true,
            (f, t) if f.starts_with('_') || t.starts_with('_') => return None,
            _ => columns.push((from, to)),
        }
    }
    let columns = match (star, has_id, columns.is_empty()) {
        (true, false, true) => None,
        (false, true, _) => Some(columns),
        _ => return None,
    };
    Some(RefShape {
        table: name(t),
        columns,
        filter: sel.selection.as_ref().map(|e| e.to_string()),
    })
}

/// Sql("job <j> is still running").
pub fn job_running(job: &str) -> Error {
    Error::Sql(format!("job {job} is still running"))
}

/// Sql("<id> is not a call").
pub fn not_a_call(id: &str) -> Error {
    Error::Sql(format!("{id} is not a call"))
}

/// VersionGone naming the job (today's text, `S/sql/engine.rs:763`).
pub fn version_gone(job: &str) -> Error {
    Error::VersionGone(format!(
        "the versions of job {job} were removed by garbage collection (pin a job to keep its versions)"
    ))
}

/// `version_gone` when garbage collection removed `job`, else `NotFound(what)`.
async fn gone_or(catalog: &Catalog, project: &str, job: &str, what: String) -> Result<Error> {
    Ok(if catalog.collected(project).await?.contains_key(job) {
        version_gone(job)
    } else {
        Error::NotFound(what)
    })
}

/// The manifest size of `table` at `version` from its `table_versions` row.
async fn manifest_size(
    catalog: &Catalog,
    project: &str,
    table: &str,
    version: u64,
    job: &str,
) -> Result<u64> {
    let rows = catalog.versions(project, Some(table)).await?;
    rows.into_iter()
        .find(|r| r.version == version)
        .map(|r| r.manifest_size)
        .ok_or_else(|| version_gone(job))
}

/// Job refs on the coordinator (spec 6.8): `jobs.outputs` (`Catalog::job_version`, or the
/// in-memory map `known`), else `jobs.inputs`; a running job → `job_running`.
pub async fn resolve_job_ref(
    catalog: &Catalog,
    project: &str,
    job: &str,
    table: &str,
    known: Option<u64>,
) -> Result<(u64, u64)> {
    let Some(row) = catalog.job(project, job).await? else {
        return Err(gone_or(catalog, project, job, format!("job {job}")).await?);
    };
    if matches!(row.status.as_str(), "queued" | "running") {
        return Err(job_running(job));
    }
    if let Some(v) = known {
        return Ok((v, manifest_size(catalog, project, table, v, job).await?));
    }
    if let Some(v) = catalog.job_version(project, job, table).await? {
        return Ok((v.version, v.manifest_size));
    }
    let inputs: serde_json::Value = serde_json::from_str(&row.inputs).unwrap_or_default();
    let input_version = inputs
        .get(table)
        .and_then(serde_json::Value::as_u64)
        .or_else(|| {
            let alt = sibling_alt_name(project, table)?;
            inputs.get(&alt).and_then(serde_json::Value::as_u64)
        });
    if let Some(v) = input_version {
        let size = if crate::sql::engine::project_table(table).is_some() {
            0
        } else {
            manifest_size(catalog, project, table, v, job).await?
        };
        return Ok((v, size));
    }
    Err(gone_or(
        catalog,
        project,
        job,
        format!("job {job} neither read nor wrote {table}"),
    )
    .await?)
}

fn sibling_alt_name(project: &str, table: &str) -> Option<String> {
    let (proj_ref, tbl) = crate::sql::engine::project_table(table)?;
    let org = crate::auth::registry::org_of(project);
    match proj_ref.split_once('.') {
        Some((o, p)) if o == org => Some(format!("{p}.{tbl}")),
        None => Some(format!("{org}.{proj_ref}.{tbl}")),
        _ => None,
    }
}

/// A call's final read position on `table` from its cursor (today's `cursor_position`,
/// `S/sql/engine.rs:850`): a JSON list (or object) of `{param, table, version, pass, offset}`;
/// rows only within the first pass.
fn cursor_position(cursor: &str, table: &str) -> Option<(u64, Option<u64>)> {
    let v: serde_json::Value = serde_json::from_str(cursor).ok()?;
    let entries: Vec<serde_json::Value> = match v {
        serde_json::Value::Array(a) => a,
        serde_json::Value::Object(o) => match o.get("streams") {
            Some(serde_json::Value::Array(a)) => a.clone(),
            _ => vec![serde_json::Value::Object(o)],
        },
        _ => return None,
    };
    let num = |e: &serde_json::Value, k: &str| e.get(k).and_then(|p| p.as_u64()).unwrap_or(0);
    let mine = entries
        .iter()
        .filter(|e| e.get("table").and_then(|t| t.as_str()) == Some(table));
    let e = mine.max_by_key(|e| (num(e, "pass"), num(e, "offset")))?;
    let rows = (num(e, "pass") == 0)
        .then(|| e.get("offset").and_then(|o| o.as_u64()))
        .flatten();
    Some((e.get("version")?.as_u64()?, rows))
}

/// A call ref (`FOR VERSION AS OF '<call id>'`, spec 6.8): per input table the cursor's
/// `{version, rows}`, for its output the job's version of it. Returns (version,
/// manifest_size, rows).
pub async fn resolve_call_ref(
    catalog: &Catalog,
    project: &str,
    call: &str,
    table: &str,
) -> Result<(u64, u64, Option<u64>)> {
    if !call.starts_with("call-") {
        return Err(not_a_call(call));
    }
    let Some(row) = catalog.call(project, call).await? else {
        return Err(Error::NotFound(format!("call {call}")));
    };
    if row.status == "running" {
        return Err(Error::Sql(format!("call {call} is still running")));
    }
    let cursor_pos = row.cursor.as_deref().and_then(|c| {
        cursor_position(c, table).or_else(|| {
            let alt = sibling_alt_name(project, table)?;
            cursor_position(c, &alt)
        })
    });
    if let Some((version, rows)) = cursor_pos {
        let size = if crate::sql::engine::project_table(table).is_some() {
            0
        } else {
            manifest_size(catalog, project, table, version, &row.job).await?
        };
        return Ok((version, size, rows));
    }
    if row.table.as_deref() == Some(table) {
        let v = catalog.job_version(project, &row.job, table).await?;
        return v
            .map(|v| (v.version, v.manifest_size, None))
            .ok_or_else(|| version_gone(&row.job));
    }
    Err(gone_or(
        catalog,
        project,
        &row.job,
        format!("call {call} did not read {table}"),
    )
    .await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::engine::parse;

    fn shape(sql: &str) -> Option<RefShape> {
        ref_shape(&parse(sql).unwrap())
    }

    #[test]
    fn filters_of_one_table_with_plain_columns_qualify() {
        let s = shape("SELECT _id, x, y AS z FROM t WHERE x > 3").unwrap();
        assert_eq!(s.table, "t");
        assert_eq!(
            s.columns,
            Some(vec![("x".into(), "x".into()), ("y".into(), "z".into())])
        );
        assert_eq!(s.filter.as_deref(), Some("x > 3"));
        assert_eq!(shape("SELECT * FROM t").unwrap().columns, None);
        for sql in [
            "SELECT x FROM t",
            "SELECT _id, x * 2 AS y FROM t",
            "SELECT _id, x FROM t JOIN u ON t._id = u._id",
            "SELECT DISTINCT _id, x FROM t",
        ] {
            assert_eq!(shape(sql), None, "{sql}");
        }
    }

    #[test]
    fn cursor_positions() {
        let c = r#"[{"param": "examples", "table": "t", "version": 4, "pass": 0, "offset": 50},
                    {"param": "validation", "table": "v", "version": 2, "pass": 3, "offset": 7}]"#;
        assert_eq!(cursor_position(c, "t"), Some((4, Some(50))));
        assert_eq!(cursor_position(c, "v"), Some((2, None)));
        assert_eq!(cursor_position(c, "w"), None);
    }
}
