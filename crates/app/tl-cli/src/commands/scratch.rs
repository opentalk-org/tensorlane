//! `tl __scratch`: a throwaway checkout with a store of its own, for a preview that touches nothing else.
use std::{fs, path::Path, sync::Arc};

use arrow_array::RecordBatch;
use arrow_cast::{CastOptions, cast_with_options};
use futures_util::TryStreamExt;
use serde_json::json;
use tl_api::{Parameters, Query};
use tl_columns::decode_literal;
use tl_core::{Result, invalid, runtime};
use tl_engine::{EditOp, EditSource};
use tl_graph::Schema;
use tl_repo::GitRepository;
use tl_syntax::PREVIEW_ROWS;

use super::actor::closed;
use crate::{
    LocalHost,
    host::LocalProject,
    output::emit,
    place::{self, Local, Place},
    settings::{Branch, Location, Selected},
    source::{Frozen, blocking},
};

const BRANCH: &str = "scratch";
/// Of all inputs together.
const MAX_INPUT: usize = 32 << 20;

/// A table whose rows come from the selected project.
struct Input {
    source: EditSource,
    /// The columns that the store keeps.
    kept: Schema,
}

fn staged(root: &Path, store: &Path) -> Result<tl_repo::Scratch> {
    let repo = GitRepository::open(root).map_err(|_| invalid("expected a Git working tree"))?;
    let checkout = repo.scratch(store, |path, bytes| {
        if !path.ends_with(".tlane") {
            return Ok(bytes);
        }
        let text = String::from_utf8(bytes).map_err(|_| invalid(format!("{path} is not UTF-8")))?;
        Ok(tl_syntax::sample_source(text)?.into_bytes())
    })?;
    fs::create_dir(checkout.path().join(".tensorlane")).map_err(runtime)?;
    Ok(checkout)
}

/// The editable tables that `target` depends on.
fn inputs(root: &Path, target: &str) -> Result<Vec<Input>> {
    let frozen = Frozen::checkout(root, false)?;
    let input = |(name, _): (String, String)| {
        let source = frozen.editable(&name)?;
        let temp = &frozen.compilation.names.tables[&name].temp;
        let kept = source.schema.iter().filter(|field| !temp.contains(&field.name)).cloned();
        let kept: Schema = kept.collect();
        if kept.iter().any(|field| field.ty.contains_blob()) {
            return Err(invalid(format!("{name} has files, which a preview cannot copy")));
        }
        Ok(Input { source, kept })
    };
    tl_lang::check_sample(&frozen.compilation, target)?.into_iter().map(input).collect()
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The first rows of a table at `commit`, in the types of the checkout.
async fn sample(place: &dyn Place, commit: &str, input: &Input, budget: &mut usize) -> Result<Vec<EditOp>> {
    let names: Vec<_> = input.kept.iter().map(|field| quoted(&field.name)).collect();
    let (columns, table) = (names.join(", "), quoted(&input.source.name));
    let statement = format!("SELECT {columns} FROM {table} ORDER BY _pos LIMIT {PREVIEW_ROWS}");
    let query = Query { statement, parameters: Parameters::default() };
    let mut batches = place.sql(query, Some(commit)).await?;
    let types = decode_literal(&input.kept, &[])?.schema();
    let mut rows = Vec::new();
    while let Some(batch) = batches.try_next().await? {
        let left = budget.checked_sub(batch.get_array_memory_size());
        *budget = left.ok_or_else(|| invalid("the inputs of the preview are larger than 32 MiB"))?;
        // A value that the type of the checkout cannot hold is no missing one.
        let strict = CastOptions { safe: false, ..CastOptions::default() };
        let fields = types.fields().iter();
        let columns = batch.columns().iter().zip(fields);
        let columns = columns.map(|(column, field)| cast_with_options(column, field.data_type(), &strict));
        let columns = columns.collect::<std::result::Result<_, _>>().map_err(runtime)?;
        rows.push(EditOp::Append(RecordBatch::try_new(types.clone(), columns).map_err(runtime)?));
    }
    Ok(rows)
}

/// Stage the checkout, say where it is, and remove it when standard input closes.
pub(crate) async fn scratch(
    host: &Arc<dyn LocalHost>,
    selected: &Selected,
    target: String,
    from: Option<String>,
) -> Result<u8> {
    let closed = closed()?;
    let prepared = prepare(host, selected, target, from.as_deref());
    tokio::pin!(closed);
    tokio::select! {
        _ = &mut closed => Ok(0),
        prepared = prepared => {
            let (checkout, inputs) = prepared?;
            let root = checkout.path().canonicalize().map_err(runtime)?;
            emit(|out| writeln!(out, "{}", json!({ "root": root, "inputs": inputs })))?;
            let _ = closed.await;
            drop(checkout);
            Ok(0)
        }
    }
}

async fn prepare(
    host: &Arc<dyn LocalHost>,
    selected: &Selected,
    target: String,
    from: Option<&str>,
) -> Result<(tl_repo::Scratch, usize)> {
    let store = match &selected.location {
        Location::Local(store) => store.clone(),
        Location::Remote { .. } | Location::Bucket(_) => selected.root.join(".tensorlane"),
    };
    let root = selected.root.clone();
    let (checkout, inputs) = blocking(move || {
        let checkout = staged(&root, &store)?;
        let inputs = inputs(checkout.path(), &target)?;
        Ok((checkout, inputs))
    })
    .await?;
    if inputs.is_empty() {
        return Ok((checkout, 0));
    }
    let commit = from.ok_or_else(|| invalid("preview needs a saved version of the editable inputs"))?;
    let place = place::open(selected, host).await?;
    let mut budget = MAX_INPUT;
    let mut rows = Vec::new();
    for input in &inputs {
        rows.push((input.source.clone(), sample(place.as_ref(), commit, input, &mut budget).await?));
    }
    let own = LocalProject::new(checkout.path(), checkout.path().join(".tensorlane"), BRANCH.into());
    let branch = Branch { named: Some(BRANCH.into()), configured: None };
    // Closed again before anybody else opens it.
    Local::open(host.clone(), own, branch).await?.seed(&rows).await?;
    Ok((checkout, inputs.len()))
}
