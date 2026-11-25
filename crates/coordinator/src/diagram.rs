//! `fg graph`, `fg ui` and the metrics viewer: the definitions jobs were submitted with
//! and the tables and views the project declared, as JSON boxes and edges with each stored
//! table's columns and first rows, and the latest run of each op and view.

use std::collections::{BTreeMap, BTreeSet};

use datafusion::arrow::array::{Array, ArrayRef, Int64Array, ListArray, StringArray, StructArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use fg_core::{Error, Result};
use fg_graph::{BoxKind, Described, Edge, NodeBox, Sample};
use fg_protocol::{GraphSpec, Progress};
use fg_store::catalog::Catalog;
use fg_store::sql::{Params, Snapshot, SqlEngine};
use futures::TryStreamExt;

/// System columns the boxes leave out (`_id` is shown after the user columns).
const HIDDEN: &[&str] = &["_pos", "_parent", "_job", "_call", "_cursor", "_source"];

fn set_based(sql: &str, live: &BTreeSet<String>, upstream: &dyn Fn(&str, &str) -> bool) -> bool {
    fg_store::sql::classify(sql, live, upstream, &|_| false).is_ok_and(|s| s.is_set_based())
}

/// What `job` ran, or without a job everything the project defines (`project`). JSON:
/// `boxes` (key, `kind` "table" or "op", title, notes, columns, rows, `counters`: the op or
/// view whose counters it shows), `edges` (from, to, label) and `groups` (one per
/// `@fg.graph` call). Without a job each box with counters also has `run`: the latest job
/// that ran its op or view (`job`, `status`, `progress`: its counters in that job), or null
/// when none did. A job's
/// live counters come from the `progress` call.
pub async fn graph(
    catalog: &Catalog,
    sql: &SqlEngine,
    job: Option<&str>,
    rows: usize,
) -> Result<serde_json::Value> {
    let Some(id) = job else {
        let d = project(catalog, sql, rows).await?;
        let runs = runs(catalog).await?;
        let mut g = json_of(&d);
        for b in g["boxes"].as_array_mut().into_iter().flatten() {
            if let Some(op) = b["counters"].as_str() {
                b["run"] = runs.get(op).cloned().unwrap_or(serde_json::Value::Null);
            }
        }
        return Ok(g);
    };
    let Some(graph) = catalog.job_graph(id).await? else {
        return Err(Error::Definition(format!("no job {id} in this project")));
    };
    let mut d = fg_graph::describe(
        &parse(&graph)?,
        &set_based,
        &fg_store::sql::identifiers,
        None,
    )?;
    sample(&mut d, sql, rows).await;
    Ok(json_of(&d))
}

/// `p.diagram`: the definitions in `graph` as `graph` gives them, without a job: no
/// counters, and the first `rows` rows of the tables already committed.
pub async fn draw(sql: &SqlEngine, graph: &GraphSpec, rows: usize) -> Result<serde_json::Value> {
    let mut d = fg_graph::describe(graph, &set_based, &fg_store::sql::identifiers, None)?;
    sample(&mut d, sql, rows).await;
    Ok(json_of(&d))
}

fn parse(graph: &str) -> Result<GraphSpec> {
    serde_json::from_str(graph).map_err(|e| Error::Protocol(e.to_string()))
}

/// Op or view name → its latest run: the last job (by submission) whose counters name it.
async fn runs(catalog: &Catalog) -> Result<BTreeMap<String, serde_json::Value>> {
    let progress = catalog.job_progresses().await?;
    let mut runs = BTreeMap::new();
    for job in catalog.jobs().await? {
        let Some(p) = progress.get(&job.id) else {
            continue;
        };
        let ops: BTreeMap<String, Progress> = serde_json::from_str(p).unwrap_or_default();
        for (op, counters) in ops {
            runs.insert(
                op,
                serde_json::json!({"job": job.id, "status": job.status, "progress": counters}),
            );
        }
    }
    Ok(runs)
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

/// The tables and views `p.drop` removed and nothing defined again.
async fn dropped(catalog: &Catalog) -> Result<BTreeSet<String>> {
    let current = fg_store::system::definitions(catalog).await?.tables;
    Ok(catalog
        .drops()
        .await?
        .into_keys()
        .filter(|n| !current.contains_key(n))
        .collect())
}

/// Leave out the `dropped` tables and views, the ops writing them and their edges.
fn without_dropped(d: &mut Described, dropped: &BTreeSet<String>) {
    if dropped.is_empty() {
        return;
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
}

/// Everything the project defines: every job's definitions in one graph (`history`), and
/// the editable tables and views declared with no job since, a view with an edge from each
/// table it names.
async fn project(catalog: &Catalog, sql: &SqlEngine, rows: usize) -> Result<Described> {
    let dropped = dropped(catalog).await?;
    let mut d = history(catalog).await?;
    without_dropped(&mut d, &dropped);
    for t in catalog.tables().await? {
        let shown = matches!(t.kind.as_str(), "editable" | "view")
            && !t.name.starts_with('_')
            && !dropped.contains(&t.name)
            && !d.diagram.boxes.iter().any(|b| b.key == t.name);
        if !shown {
            continue;
        }
        let view = match t.kind.as_str() {
            "view" => catalog.view(&t.name).await?,
            _ => None,
        };
        let title = match view {
            Some(_) => format!("view `{}`", t.name),
            None => format!("editable table `{}`", t.name),
        };
        d.diagram.boxes.push(NodeBox {
            key: t.name.clone(),
            kind: BoxKind::Table,
            title,
            ..Default::default()
        });
        let sample = match &view {
            Some(v) if !v.stored => Sample::Columns {
                table: t.name.clone(),
            },
            _ => Sample::Rows {
                table: t.name.clone(),
                yields: false,
                computed: vec![],
            },
        };
        d.samples.insert(t.name.clone(), sample);
        let Some(v) = view else {
            continue;
        };
        if v.stored {
            d.counters.insert(t.name.clone(), t.name.clone());
        }
        let names = fg_store::sql::identifiers(&v.sql);
        let inputs: Vec<String> = d
            .diagram
            .boxes
            .iter()
            .filter(|b| b.kind == BoxKind::Table && b.key != t.name && names.contains(&b.key))
            .map(|b| b.key.clone())
            .collect();
        for from in inputs {
            d.diagram.edges.push(Edge {
                from,
                to: t.name.clone(),
                label: vec![],
            });
        }
    }
    sample(&mut d, sql, rows).await;
    Ok(d)
}

/// Every job's definitions in one graph: an op box per output and op, so ops with the same
/// code share a box and an output's earlier ops keep theirs, noted `replaced` (their caches
/// may still hold rows). Tables and views take their latest job's definition.
async fn history(catalog: &Catalog) -> Result<Described> {
    let graphs = catalog.job_graphs().await?;
    // `table.column` of each current recipe: a removed column leaves the graph.
    let current: BTreeSet<String> = catalog
        .current_recipes()
        .await?
        .into_iter()
        .filter(|r| !r.removed())
        .map(|r| format!("{}.{}", r.table_name, r.column))
        .collect();
    let mut all = vec![];
    // Output box key → the op of the latest job writing it.
    let mut writer: BTreeMap<String, String> = BTreeMap::new();
    // Edges from the op of a table writer (a `~` column) into the table, of every job.
    let mut writes: Vec<Edge> = vec![];
    for (job_id, graph) in &graphs {
        let mut d = fg_graph::describe(
            &parse(graph)?,
            &set_based,
            &fg_store::sql::identifiers,
            Some(&current),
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
        writes.extend(
            d.diagram
                .edges
                .iter()
                .filter(|e| e.from.contains(".~"))
                .cloned(),
        );
        all.push(d);
    }
    let mut d = fg_graph::merge(all);
    for b in &mut d.diagram.boxes {
        let Some((output, op)) = b.key.rsplit_once('@') else {
            continue;
        };
        if b.kind == BoxKind::Op && writer.get(output).is_some_and(|w| w != op) {
            b.notes.push("replaced".into());
            d.samples.remove(&b.key);
        }
    }
    // A later job's definition of a table drops the edges into it from earlier jobs, but the
    // writers other scripts added still write it: keep their edges.
    for e in writes {
        let current = |key: &str| {
            d.diagram
                .boxes
                .iter()
                .any(|b| b.key == key && !b.notes.iter().any(|n| n == "replaced"))
        };
        if current(&e.from) && current(&e.to) && !d.diagram.edges.contains(&e) {
            d.diagram.edges.push(e);
        }
    }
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
            // Columns only: a `store=False` view has no `_pos` to order by.
            None if limit == 0 => format!("SELECT * FROM \"{table}\" LIMIT 0"),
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
