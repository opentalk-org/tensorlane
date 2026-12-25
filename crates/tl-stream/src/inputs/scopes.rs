//! The earlier result of a grouped or windowed call, and how a worker finds
//! the groups or windows that can keep it.
use arrow_array::{RecordBatch, UInt32Array};
use futures::{Stream, TryStreamExt, future::try_join_all};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use tl_catalog::TableRoot;
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_graph::{PortId, Schema, SlotKey};
use tl_pack::{EarlierPages, EarlierScopes};
use tl_work::Scan;

#[derive(Clone, Serialize, Deserialize)]
pub struct ScopePlan {
    pub ports: Map<PortId, EarlierOutput>,
    pub changed: ChangedScopes,
}

#[derive(Clone, Serialize, Deserialize)]
pub enum ChangedScopes {
    /// The edits of a source: how many key fields, and the changed keys.
    Keys(usize, Set<String>),
    /// Unknown until the rows that the result came from are compared.
    Compare(Map<SlotKey, EarlierColumn>),
}

#[derive(Clone, Serialize, Deserialize)]
pub struct EarlierOutput {
    pub root: TableRoot,
    pub schema: Schema,
    /// Where the rows of each scope end, unless every scope has one row.
    pub ends: Option<Vec<u64>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct EarlierColumn {
    pub root: TableRoot,
    pub schema: Schema,
    pub column: usize,
}

/// `None` once the pages exceed the budget.
async fn collect(
    mut pages: impl Stream<Item = Result<RecordBatch>> + Unpin,
    rows: u64,
    remaining: &AtomicUsize,
    limit: usize,
) -> Result<Option<Vec<RecordBatch>>> {
    let mut parts = Vec::new();
    while let Some(page) = pages.try_next().await? {
        let bytes = page.get_array_memory_size();
        let fits = |left: usize| left.checked_sub(bytes);
        if parts.len() >= limit || remaining.try_update(Ordering::Relaxed, Ordering::Relaxed, fits).is_err() {
            return Ok(None);
        }
        parts.push(page);
    }
    if parts.iter().map(RecordBatch::num_rows).sum::<usize>() as u64 != rows {
        return Err(Error::PlanStale);
    }
    Ok(Some(parts))
}

impl ScopePlan {
    /// Kept results are optional: past these sizes calling again is the
    /// bounded choice.
    pub const RESULT_BYTES: usize = 64 << 20;
    pub const RESULT_PAGES: usize = 128;
    pub const INPUT_BYTES: usize = 128 << 20;

    pub fn roots(&self) -> Set<tl_core::Hash> {
        let ports = self.ports.values().map(|port| &port.root);
        let inputs = match &self.changed {
            ChangedScopes::Keys(..) => None,
            ChangedScopes::Compare(columns) => Some(columns.values().map(|column| &column.root)),
        };
        ports.chain(inputs.into_iter().flatten()).map(|root| root.content.clone()).collect()
    }

    pub fn compares(&self) -> bool {
        matches!(self.changed, ChangedScopes::Compare(_))
    }

    /// The columns to read: every one of a result, and those compared.
    pub fn reads(&self, root: &str, column: usize) -> bool {
        self.ports.values().any(|port| port.root.content == root)
            || matches!(&self.changed, ChangedScopes::Compare(columns)
                if columns.values().any(|input| input.root.content == root && input.column == column))
    }

    /// `None` means that every scope has to be called.
    pub async fn read<B: Stream<Item = Result<RecordBatch>> + Unpin + Send>(
        &self,
        scan: impl Fn(Scan<'_>) -> B + Send + Sync,
    ) -> Result<Option<EarlierScopes>> {
        let (results, rows) = (AtomicUsize::new(Self::RESULT_BYTES), AtomicUsize::new(Self::INPUT_BYTES));
        let ports = self.ports.iter().map(|(name, port)| {
            let projection = (0..port.schema.len()).collect::<Vec<_>>();
            let pages =
                scan(Scan { root: &port.root.content, schema: &port.schema, projection: &projection });
            let results = &results;
            async move {
                let pages = collect(pages, port.root.rows, results, Self::RESULT_PAGES).await?;
                Ok::<_, Error>(
                    pages.map(|pages| (name.clone(), EarlierPages { pages, ends: port.ends.clone() })),
                )
            }
        });
        let columns = match &self.changed {
            ChangedScopes::Keys(..) => None,
            ChangedScopes::Compare(columns) => Some(columns),
        };
        let inputs = columns.into_iter().flatten().map(|(slot, column)| {
            let projection = [column.column];
            let pages =
                scan(Scan { root: &column.root.content, schema: &column.schema, projection: &projection });
            let rows = &rows;
            async move {
                let pages = collect(pages, column.root.rows, rows, usize::MAX).await?;
                Ok::<_, Error>(pages.map(|pages| (slot.clone(), pages)))
            }
        });
        let (ports, inputs) = futures::join!(try_join_all(ports), try_join_all(inputs));
        let Some(mut ports) = ports?.into_iter().collect::<Option<Map<_, _>>>() else { return Ok(None) };
        if let ChangedScopes::Keys(fields, changed) = &self.changed {
            for port in ports.values_mut() {
                unchanged(&mut port.pages, *fields, changed)?;
            }
            return Ok(Some(EarlierScopes { ports, inputs: None }));
        }
        // No commit has to keep the rows that an earlier result came from.
        // If they were collected, the call runs over all its input again.
        let inputs = inputs.ok().and_then(|all| all.into_iter().collect::<Option<Map<_, _>>>());
        Ok(inputs.map(|inputs| EarlierScopes { ports, inputs: Some(inputs) }))
    }
}

/// Drop the rows of the changed keys.
fn unchanged(pages: &mut [RecordBatch], fields: usize, changed: &Set<String>) -> Result<()> {
    if pages.is_empty() {
        return Err(invalid("an earlier result has no rows to keep"));
    }
    for page in pages {
        let keys = tl_columns::hash_rows(page.columns().get(..fields).ok_or(Error::PlanStale)?)?;
        let retain = UInt32Array::from_iter_values(
            keys.iter().enumerate().filter_map(|(i, id)| (!changed.contains(id)).then_some(i as u32)),
        );
        *page = arrow_select::take::take_record_batch(page, &retain).map_err(runtime)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "scopes_tests.rs"]
mod tests;
