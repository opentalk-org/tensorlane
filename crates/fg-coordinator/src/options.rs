//! How a run's options reach its leases: `keep=` rows recorded at planning, and each lease's
//! `LeaseOptions` (`follow`, `limit`, the `refresh=` op keys and slices, `index=` columns).

use fg_logic::ir::{GraphSpec, Name, Node};
use fg_model::Result;
use fg_model::ids::{Key, TableId};
use fg_store::catalog::Catalog;
use fg_store::objstore::Store;

/// The options of a lease running `names` on `t`: the run's `follow` and `limit`, its slices, the
/// op keys it refreshes, and `t`'s `index=` columns.
pub(crate) async fn lease_options(
    (store, catalog, t, run): (&Store, &Catalog, TableId, &fg_model::rpc::RunOptions),
    graph: &GraphSpec,
    names: &[Name],
) -> Result<fg_model::lease::LeaseOptions> {
    let slice = slices(store, catalog, &run.slices, graph, names).await?;
    let refresh = names.iter().filter_map(|n| match graph.nodes.get(n) {
        Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => Some(op),
        _ => None,
    });
    let refresh = refresh.filter(|op| run.refresh.contains(&op.name)).map(|op| op.op_key).collect();
    let table = catalog.tables().await?.into_iter().find(|x| x.id == t);
    let index = table.map(|x| serde_json::from_str(&x.index_cols).unwrap_or_default()).unwrap_or_default();
    let (follow, limit) = (run.follow, run.limit);
    Ok(fg_model::lease::LeaseOptions { follow, limit, slice, index, refresh, ..Default::default() })
}

/// Records `keep=`: the new key of each kept op keeps the key that last wrote its output
/// (`outputs`), and every key that one kept, so the mapping persists into later runs.
pub(crate) async fn keep(
    catalog: &Catalog,
    graph: &GraphSpec,
    selection: &fg_logic::ir::Selection,
    opts: &fg_model::rpc::RunOptions,
    outputs: &std::collections::BTreeMap<Name, Key>,
) -> Result<()> {
    use fg_logic::ir::Node;
    for name in &selection.run {
        let op = match graph.nodes.get(name) {
            Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => op,
            _ => continue,
        };
        let Some(&old) = outputs.get(name).filter(|k| **k != op.op_key && opts.keep.contains(&op.name))
        else {
            continue;
        };
        let keep =
            |kept_key| fg_model::fleet::Keep { op_key: op.op_key, kept_key, defined: crate::jobs::now() };
        let kept: Vec<_> = std::iter::once(old).chain(catalog.keeps(old).await?).map(keep).collect();
        catalog.put(&kept).await?;
    }
    Ok(())
}

/// The rows each `Slice` of an op the lease runs selects, as `LeaseOptions.slice`: the first
/// column of its SQL, as text.
async fn slices(
    store: &Store,
    catalog: &Catalog,
    slices: &[fg_model::rpc::Slice],
    graph: &GraphSpec,
    names: &[Name],
) -> Result<Vec<(Key, Vec<String>)>> {
    let mut out = vec![];
    for name in names {
        let op = match graph.nodes.get(name) {
            Some(Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. }) => op,
            _ => continue,
        };
        for slice in slices.iter().filter(|s| s.op == op.name) {
            let params = crate::control::params(&slice.params)?;
            let batches = fg_store::sql::query_with(store, catalog, &slice.sql, &params).await?;
            let mut values = vec![];
            for b in batches.iter().filter(|b| b.num_columns() > 0) {
                let text = lance::deps::datafusion::arrow::compute::cast(
                    b.column(0),
                    &arrow_schema::DataType::Utf8,
                )?;
                values.extend(
                    arrow_array::cast::AsArray::as_string::<i32>(&text).iter().flatten().map(String::from),
                );
            }
            out.push((op.op_key, values));
        }
    }
    Ok(out)
}
