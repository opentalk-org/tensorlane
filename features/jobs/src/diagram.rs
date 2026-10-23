//! `fg diagram`: the definitions jobs were submitted with, drawn by `fg_graph::render`
//! with each stored table's columns and first rows.

use std::collections::{BTreeMap, BTreeSet};

use datafusion::arrow::array::{Array, ArrayRef, Int64Array, ListArray, StringArray, StructArray};
use datafusion::arrow::datatypes::Field;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use fg_catalog::Catalog;
use fg_core::{Error, Result};
use fg_graph::{Counts, Described, Sample};
use fg_protocol::{GraphSpec, Progress};
use fg_sql::{Params, Snapshot, SqlEngine};
use futures::TryStreamExt;

/// System columns the boxes leave out (`_id` is shown after the user columns).
const HIDDEN: &[&str] = &["_pos", "_parent", "_job", "_call", "_cursor"];

fn set_based(sql: &str, live: &BTreeSet<String>) -> bool {
    fg_sql::classify(sql, live).is_ok_and(|s| s.is_set_based())
}

fn counts(progress: &BTreeMap<String, Progress>) -> Counts {
    progress
        .iter()
        .map(|(op, p)| (op.clone(), (p.done, p.cached)))
        .collect()
}

/// The project's definitions (`job` = None: every job's, later ones replacing earlier
/// ones), or what `job` ran with its per-op counts. `live`: counters of a job still
/// running on this coordinator.
pub async fn diagram(
    catalog: &Catalog,
    sql: &SqlEngine,
    job: Option<&str>,
    rows: usize,
    live: Option<BTreeMap<String, Progress>>,
) -> Result<String> {
    let graphs = catalog.job_graphs().await?;
    let parse =
        |g: &str| serde_json::from_str::<GraphSpec>(g).map_err(|e| Error::Protocol(e.to_string()));
    let mut d = match job {
        Some(id) => {
            let Some((_, graph, stored)) = graphs.iter().find(|(j, _, _)| j == id) else {
                return Err(Error::Definition(format!("no job {id} in this project")));
            };
            let progress: BTreeMap<String, Progress> = match (live, stored) {
                (Some(l), _) if !l.is_empty() => l,
                (_, Some(s)) => serde_json::from_str(s).unwrap_or_default(),
                _ => BTreeMap::new(),
            };
            fg_graph::describe(&parse(graph)?, &set_based, &counts(&progress), None)?
        }
        None => {
            if graphs.is_empty() {
                return Err(Error::Definition(
                    "no definitions yet: they reach the catalog when p.run submits them".into(),
                ));
            }
            let current: BTreeSet<String> = catalog
                .current_recipes()
                .await?
                .into_iter()
                .filter(|r| !r.version.starts_with(fg_sql::DELETED))
                .map(|r| format!("{}.{}", r.table_name, r.column))
                .collect();
            let mut all = vec![];
            for (_, graph, _) in &graphs {
                let spec = parse(graph)?;
                all.push(fg_graph::describe(
                    &spec,
                    &set_based,
                    &Counts::new(),
                    Some(&current),
                )?);
            }
            fg_graph::merge(all)
        }
    };
    sample(&mut d, sql, rows).await;
    Ok(fg_graph::render(&d.diagram))
}

/// Fill each box with its table's columns and first `rows` rows, read as committed: user
/// columns in definition order, then `_id`. A table nothing has committed yet keeps the
/// columns its definition names.
async fn sample(d: &mut Described, sql: &SqlEngine, rows: usize) {
    for b in &mut d.diagram.boxes {
        let (table, limit, yields) = match d.samples.get(&b.key) {
            Some(Sample::Rows { table, yields }) => (table, rows, *yields),
            Some(Sample::Columns { table }) => (table, 0, false),
            _ => continue,
        };
        let query = format!("SELECT * FROM \"{table}\" LIMIT {limit}");
        let Ok(stream) = sql.query(&query, &Params::None, &Snapshot::default()).await else {
            continue;
        };
        let schema = stream.schema();
        let Ok(batches) = stream.try_collect::<Vec<_>>().await else {
            continue;
        };
        let shown = |i: &usize| {
            let name = schema.field(*i).name();
            !HIDDEN.contains(&name.as_str())
                && !name.starts_with('~')
                && !(yields && name == "type")
        };
        let id = schema.index_of("_id").ok();
        let keep: Vec<usize> = (0..schema.fields().len())
            .filter(|i| shown(i) && Some(*i) != id)
            .chain(id)
            .collect();
        b.columns = keep
            .iter()
            .map(|&i| schema.field(i).name().clone())
            .collect();
        b.rows.clear();
        for batch in &batches {
            let columns: Vec<Vec<String>> = keep
                .iter()
                .map(|&i| cells(schema.field(i), batch.column(i)))
                .collect();
            for r in 0..batch.num_rows() {
                b.rows.push(columns.iter().map(|c| c[r].clone()).collect());
            }
        }
    }
}

/// One column's cells as text: tensors as dtype and shape (`f32[2×4]`), blobs as
/// `blob:<first 8 hex>`, everything else as Arrow prints it.
fn cells(field: &Field, column: &ArrayRef) -> Vec<String> {
    let n = column.len();
    if let Some(s) = column.as_any().downcast_ref::<StructArray>()
        && let (Some(shape), Some(dtype)) = (s.column_by_name("shape"), s.column_by_name("dtype"))
        && s.column_by_name("data").is_some()
        && let (Some(shape), Some(dtype)) = (
            shape.as_any().downcast_ref::<ListArray>(),
            dtype.as_any().downcast_ref::<StringArray>(),
        )
    {
        return (0..n)
            .map(|r| {
                if s.is_null(r) {
                    return String::new();
                }
                let dims = shape.value(r);
                let dims: Vec<String> = dims
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .map(|a| a.values().iter().map(i64::to_string).collect())
                    .unwrap_or_default();
                format!("{}[{}]", short_dtype(dtype.value(r)), dims.join("×"))
            })
            .collect();
    }
    if field.metadata().contains_key("fg.blob")
        && let Some(hashes) = column.as_any().downcast_ref::<StringArray>()
    {
        return (0..n)
            .map(|r| match hashes.is_null(r) {
                true => String::new(),
                false => format!("blob:{}", &hashes.value(r)[..8.min(hashes.value(r).len())]),
            })
            .collect();
    }
    match ArrayFormatter::try_new(column, &FormatOptions::default()) {
        Ok(f) => (0..n).map(|r| f.value(r).to_string()).collect(),
        Err(_) => vec![String::new(); n],
    }
}

/// `float32` → `f32`, `torch.bfloat16` → `bf16`, `int64` → `i64`, `uint8` → `u8`, `bool` as is.
fn short_dtype(dtype: &str) -> String {
    let d = dtype.trim_start_matches("torch.");
    for (long, short) in [
        ("bfloat", "bf"),
        ("float", "f"),
        ("uint", "u"),
        ("int", "i"),
        ("complex", "c"),
    ] {
        if let Some(bits) = d.strip_prefix(long) {
            return format!("{short}{bits}");
        }
    }
    d.to_string()
}
