//! `fg diagram` and `fg ui`: the definitions jobs were submitted with, drawn by
//! `fg_graph::render` (or sent as JSON) with each stored table's columns and first rows.

use std::collections::{BTreeMap, BTreeSet};

use datafusion::arrow::array::{Array, ArrayRef, Int64Array, ListArray, StringArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use fg_core::{Error, Result};
use fg_graph::{BoxKind, Counts, Described, Sample};
use fg_protocol::{GraphSpec, Progress};
use fg_store::catalog::Catalog;
use fg_store::sql::{Params, Snapshot, SqlEngine};
use futures::TryStreamExt;

/// System columns the boxes leave out (`_id` is shown after the user columns).
const HIDDEN: &[&str] = &["_pos", "_parent", "_job", "_call", "_cursor", "_source"];

fn set_based(sql: &str, live: &BTreeSet<String>, upstream: &dyn Fn(&str, &str) -> bool) -> bool {
    fg_store::sql::classify(sql, live, upstream, &|_| false).is_ok_and(|s| s.is_set_based())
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
    let counts = match job {
        Some(id) => {
            let progress = match live {
                Some(l) if !l.is_empty() => l,
                _ => match catalog.job_progress(id).await? {
                    Some(s) => serde_json::from_str(&s).unwrap_or_default(),
                    None => BTreeMap::new(),
                },
            };
            counts(&progress)
        }
        None => Counts::new(),
    };
    let d = described(catalog, sql, job, rows, &counts).await?;
    Ok(fg_graph::render(&d.diagram))
}

/// What `job` ran, as JSON for `fg ui`: `boxes` (key, `kind` "table" or "op", title, notes,
/// columns, rows, the op or view whose counters it shows) and `edges` (from, to, label).
/// Without a job, every job's definitions (`history`). It carries no counters; `fg ui` polls
/// them apart.
pub async fn graph(
    catalog: &Catalog,
    sql: &SqlEngine,
    job: Option<&str>,
    rows: usize,
) -> Result<serde_json::Value> {
    let d = match job {
        Some(_) => described(catalog, sql, job, rows, &Counts::new()).await?,
        None => history(catalog, sql, rows).await?,
    };
    Ok(json_of(&d))
}

/// `p.diagram`: the definitions in `graph`, drawn without a job: no counters, and the first
/// `rows` rows of the tables already committed.
pub async fn draw(sql: &SqlEngine, graph: &GraphSpec, rows: usize) -> Result<String> {
    Ok(fg_graph::render(&planned(sql, graph, rows).await?.diagram))
}

/// `p.diagram(json=True)`: what `draw` draws, as the JSON of `graph`.
pub async fn draw_json(
    sql: &SqlEngine,
    graph: &GraphSpec,
    rows: usize,
) -> Result<serde_json::Value> {
    Ok(json_of(&planned(sql, graph, rows).await?))
}

async fn planned(sql: &SqlEngine, graph: &GraphSpec, rows: usize) -> Result<Described> {
    let mut d = fg_graph::describe(
        graph,
        &set_based,
        &fg_store::sql::identifiers,
        &Counts::new(),
        None,
    )?;
    sample(&mut d, sql, rows).await;
    Ok(d)
}

/// Boxes (with their sample rows and the op whose counters each shows), edges and graph
/// invocations.
fn json_of(d: &Described) -> serde_json::Value {
    let boxes: Vec<serde_json::Value> = d
        .diagram
        .boxes
        .iter()
        .map(|b| {
            serde_json::json!({
                "key": b.key,
                "kind": match b.kind {
                    BoxKind::Table => "table",
                    BoxKind::Op => "op",
                },
                "title": b.title,
                "notes": b.notes,
                "columns": b.columns,
                "rows": b.rows,
                "counters": d.counters.get(&b.key),
            })
        })
        .collect();
    let edges: Vec<serde_json::Value> = d
        .diagram
        .edges
        .iter()
        .map(|e| serde_json::json!({"from": e.from, "to": e.to, "label": e.label}))
        .collect();
    let groups: Vec<serde_json::Value> = d
        .groups
        .iter()
        .map(|g| {
            serde_json::json!({"id": g.id, "name": g.name, "parent": g.parent, "members": g.members})
        })
        .collect();
    serde_json::json!({"boxes": boxes, "edges": edges, "groups": groups})
}

async fn described(
    catalog: &Catalog,
    sql: &SqlEngine,
    job: Option<&str>,
    rows: usize,
    counts: &Counts,
) -> Result<Described> {
    let parse =
        |g: &str| serde_json::from_str::<GraphSpec>(g).map_err(|e| Error::Protocol(e.to_string()));
    let mut d = match job {
        Some(id) => {
            let Some(graph) = catalog.job_graph(id).await? else {
                return Err(Error::Definition(format!("no job {id} in this project")));
            };
            fg_graph::describe(
                &parse(&graph)?,
                &set_based,
                &fg_store::sql::identifiers,
                counts,
                None,
            )?
        }
        None => {
            let graphs = catalog.job_graphs().await?;
            if graphs.is_empty() {
                return Err(Error::Definition(
                    "no definitions yet: they reach the catalog when p.run submits them".into(),
                ));
            }
            let current: BTreeSet<String> = catalog
                .current_recipes()
                .await?
                .into_iter()
                .filter(|r| !r.removed())
                .map(|r| format!("{}.{}", r.table_name, r.column))
                .collect();
            let mut all = vec![];
            for (_, graph) in &graphs {
                let spec = parse(graph)?;
                all.push(fg_graph::describe(
                    &spec,
                    &set_based,
                    &fg_store::sql::identifiers,
                    &Counts::new(),
                    Some(&current),
                )?);
            }
            let mut d = fg_graph::merge(all);
            without_dropped(&mut d, catalog).await?;
            d
        }
    };
    sample(&mut d, sql, rows).await;
    Ok(d)
}

/// Leave out the tables and views `p.drop` removed, the ops writing them and their edges.
async fn without_dropped(d: &mut Described, catalog: &Catalog) -> Result<()> {
    let current = fg_store::system::definitions(catalog).await?.tables;
    let dropped: BTreeSet<String> = catalog
        .drops()
        .await?
        .into_keys()
        .filter(|n| !current.contains_key(n))
        .collect();
    if dropped.is_empty() {
        return Ok(());
    }
    let gone = |key: &str| {
        let output = key.strip_prefix("op:").unwrap_or(key);
        let output = output.split('@').next().unwrap_or(output);
        dropped.contains(output.split('.').next().unwrap_or(output))
    };
    d.diagram.boxes.retain(|b| !gone(&b.key));
    d.diagram.edges.retain(|e| !gone(&e.from) && !gone(&e.to));
    d.samples.retain(|k, _| !gone(k));
    d.counters.retain(|k, _| !gone(k));
    d.flows.retain(|f| !gone(&f.downstream));
    Ok(())
}

/// Every job's definitions in one graph: an op box per output and op, so ops with the same
/// code share a box and an output's earlier ops keep theirs, noted `replaced` (their caches
/// may still hold rows). Tables and views take their latest job's definition.
async fn history(catalog: &Catalog, sql: &SqlEngine, rows: usize) -> Result<Described> {
    let graphs = catalog.job_graphs().await?;
    if graphs.is_empty() {
        return Err(Error::Definition(
            "no definitions yet: they reach the catalog when p.run submits them".into(),
        ));
    }
    let mut all = vec![];
    // Output box key → the op of the latest job writing it.
    let mut writer: BTreeMap<String, String> = BTreeMap::new();
    for (job_id, graph) in &graphs {
        let spec =
            serde_json::from_str::<GraphSpec>(graph).map_err(|e| Error::Protocol(e.to_string()))?;
        let mut d = fg_graph::describe(
            &spec,
            &set_based,
            &fg_store::sql::identifiers,
            &Counts::new(),
            None,
        )?;
        let renamed: BTreeMap<String, String> = d
            .diagram
            .boxes
            .iter()
            .filter(|b| b.kind == BoxKind::Op)
            .filter_map(|b| {
                let op = d.counters.get(&b.key)?;
                writer.insert(b.key.clone(), op.clone());
                Some((b.key.clone(), format!("{}@{op}", b.key)))
            })
            .collect();
        let key = |k: &mut String| {
            if let Some(n) = renamed.get(k.as_str()) {
                *k = n.clone();
            }
        };
        for group in &mut d.groups {
            group.id = format!("{job_id}:{}", group.id);
            group.parent = group.parent.take().map(|id| format!("{job_id}:{id}"));
            for member in &mut group.members {
                key(member);
            }
        }
        for b in &mut d.diagram.boxes {
            key(&mut b.key);
        }
        for e in &mut d.diagram.edges {
            key(&mut e.from);
            key(&mut e.to);
        }
        for f in &mut d.flows {
            f.upstream.as_mut().map(key);
            key(&mut f.downstream);
        }
        d.samples = std::mem::take(&mut d.samples)
            .into_iter()
            .map(|(mut k, v)| {
                key(&mut k);
                (k, v)
            })
            .collect();
        d.counters = std::mem::take(&mut d.counters)
            .into_iter()
            .map(|(mut k, v)| {
                key(&mut k);
                (k, v)
            })
            .collect();
        all.push(d);
    }
    let mut d = fg_graph::merge(all);
    without_dropped(&mut d, catalog).await?;
    for b in &mut d.diagram.boxes {
        let Some((output, op)) = b.key.rsplit_once('@') else {
            continue;
        };
        if b.kind == BoxKind::Op && writer.get(output).is_some_and(|w| w != op) {
            b.notes.push("replaced".into());
            d.samples.remove(&b.key);
        }
    }
    sample(&mut d, sql, rows).await;
    Ok(d)
}

/// Fill each box with its table's columns and first `rows` rows by position, read as
/// committed: user columns in definition order, then `_id`; an op's box with its column's
/// first rows, when there are any. A table nothing has committed yet keeps the columns its
/// definition names.
async fn sample(d: &mut Described, sql: &SqlEngine, rows: usize) {
    let none: &[String] = &[];
    for b in &mut d.diagram.boxes {
        let (table, limit, yields, computed, only) = match d.samples.get(&b.key) {
            Some(Sample::Rows {
                table,
                yields,
                computed,
            }) => (table, rows, *yields, computed.as_slice(), None),
            Some(Sample::Columns { table }) => (table, 0, false, none, None),
            Some(Sample::Column { table, column }) if rows > 0 => {
                (table, rows, false, none, Some(column))
            }
            _ => continue,
        };
        let query = match only {
            Some(c) => format!(
                "SELECT \"{}\", _id FROM \"{table}\" ORDER BY _pos LIMIT {limit}",
                c.replace('"', "\"\"")
            ),
            None => format!("SELECT * FROM \"{table}\" ORDER BY _pos LIMIT {limit}"),
        };
        let Ok(stream) = sql.query(&query, &Params::None, &Snapshot::default()).await else {
            continue;
        };
        let schema = stream.schema();
        let Ok(batches) = stream.try_collect::<Vec<_>>().await else {
            continue;
        };
        if only.is_some() && batches.iter().all(|b| b.num_rows() == 0) {
            continue;
        }
        let shown = |i: &usize| {
            let name = schema.field(*i).name();
            !HIDDEN.contains(&name.as_str())
                && (only.is_some() || !name.starts_with('~'))
                && !(yields && name == "type")
                && !computed.contains(name)
        };
        let id = schema.index_of("_id").ok();
        // The first two user columns, then arrays, tensors and blobs (which a box shows
        // differently from plain values), then the others, then `_id`.
        let user: Vec<usize> = (0..schema.fields().len())
            .filter(|i| shown(i) && Some(*i) != id)
            .collect();
        let (first, rest) = user.split_at(user.len().min(2));
        let (typed, plain): (Vec<usize>, Vec<usize>) =
            rest.iter().partition(|&&i| is_typed(schema.field(i)));
        let keep: Vec<usize> = first
            .iter()
            .copied()
            .chain(typed)
            .chain(plain)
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

/// A tensor (a struct of `data`, `shape`, `dtype`) or a blob column.
fn is_typed(field: &Field) -> bool {
    let tensor = match field.data_type() {
        DataType::Struct(fields) => ["data", "shape", "dtype"]
            .iter()
            .all(|n| fields.iter().any(|f| f.name() == n)),
        _ => false,
    };
    tensor || field.metadata().contains_key("fg.blob")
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{Fields, Float32Type, Int64Type};

    use super::*;

    #[test]
    fn tensors_show_dtype_and_shape_and_blobs_their_hash() {
        let data = ListArray::from_iter_primitive::<Float32Type, _, _>([Some(
            (0..8).map(|v| Some(v as f32)).collect::<Vec<_>>(),
        )]);
        let shape =
            ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(2), Some(4)])]);
        let dtype = StringArray::from(vec!["float32"]);
        let fields = Fields::from(vec![
            Field::new("data", data.data_type().clone(), true),
            Field::new("shape", shape.data_type().clone(), true),
            Field::new("dtype", DataType::Utf8, true),
        ]);
        let tensor: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(data), Arc::new(shape), Arc::new(dtype)],
            None,
        ));
        let field = Field::new("gram", DataType::Struct(fields), true);
        assert_eq!(cells(&field, &tensor), ["f32[2×4]"]);

        let blob = Field::new("invoice", DataType::Utf8, true)
            .with_metadata([("fg.blob".to_string(), String::new())].into());
        let hashes: ArrayRef = Arc::new(StringArray::from(vec![Some("0123456789abcdef"), None]));
        assert_eq!(cells(&blob, &hashes), ["blob:01234567", ""]);
    }
}
