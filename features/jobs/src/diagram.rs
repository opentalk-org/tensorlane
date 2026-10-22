//! `fg diagram`: the definitions jobs were submitted with, drawn by `fg_graph::render`
//! with each stored table's columns and first rows.

use std::collections::{BTreeMap, BTreeSet};

use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use fg_catalog::Catalog;
use fg_core::{Error, Result};
use fg_graph::{Counts, Described, Sample};
use fg_protocol::{GraphSpec, Progress};
use fg_sql::{Params, Snapshot, SqlEngine};
use futures::TryStreamExt;

/// Columns every row has that the boxes leave out to save width.
const HIDDEN: &[&str] = &["_pos", "_job", "_call", "_cursor"];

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

/// Fill each box with its table's columns and first `rows` rows, read as committed. A
/// table nothing has committed yet keeps the columns its definition names.
async fn sample(d: &mut Described, sql: &SqlEngine, rows: usize) {
    for b in &mut d.diagram.boxes {
        let (table, limit) = match d.samples.get(&b.key) {
            Some(Sample::Rows(t)) => (t, rows),
            Some(Sample::Columns(t)) => (t, 0),
            _ => continue,
        };
        // `*` leaves out `_parent`; tables without one take the plain query.
        let mut stream = None;
        for columns in ["_id, _parent, * EXCLUDE (_id)", "*"] {
            let query = format!("SELECT {columns} FROM \"{table}\" LIMIT {limit}");
            if let Ok(s) = sql.query(&query, &Params::None, &Snapshot::default()).await {
                stream = Some(s);
                break;
            }
        }
        let Some(stream) = stream else {
            continue;
        };
        let schema = stream.schema();
        let Ok(batches) = stream.try_collect::<Vec<_>>().await else {
            continue;
        };
        let keep: Vec<usize> = (0..schema.fields().len())
            .filter(|&i| {
                let name = schema.field(i).name();
                !HIDDEN.contains(&name.as_str()) && !name.starts_with('~')
            })
            .collect();
        b.columns = keep
            .iter()
            .map(|&i| schema.field(i).name().clone())
            .collect();
        b.rows.clear();
        let options = FormatOptions::default();
        for batch in &batches {
            let formatters: Vec<_> = keep
                .iter()
                .filter_map(|&i| ArrayFormatter::try_new(batch.column(i), &options).ok())
                .collect();
            for r in 0..batch.num_rows() {
                b.rows
                    .push(formatters.iter().map(|f| f.value(r).to_string()).collect());
            }
        }
        // Rows that are no one's children: their empty `_parent` only takes width.
        if let Some(i) = b.columns.iter().position(|c| c == "_parent")
            && b.rows.iter().all(|r| r[i].is_empty())
        {
            b.columns.remove(i);
            for r in &mut b.rows {
                r.remove(i);
            }
        }
    }
}
