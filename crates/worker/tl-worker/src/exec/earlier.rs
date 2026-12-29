//! The result that a grouped stage replaces, read for a comparison with what the stage reads now.
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures_util::TryStreamExt;
use futures_util::future::{try_join, try_join_all};
use tl_core::{Map, Result, Set, invalid};
use tl_exec::{Earlier, EarlierPort, Read, Streams, UnitRef};
use tl_types::WorkUnit;

use super::Host;
use super::budget::Share;
use super::input::{Given, Inputs};
use super::source::{self, Pages};
use crate::stage::{EarlierResult, EarlierTable, InputTable, StageSpec};

/// Largest earlier rows to hold. Calling every group again needs none of them.
const MAX_BYTES: usize = 64 << 20;

/// All pages, unless they exceed what is `left`.
async fn hold(mut pages: Pages, left: &AtomicUsize) -> Result<Option<Vec<RecordBatch>>> {
    let mut held = Vec::new();
    while let Some(page) = pages.try_next().await? {
        let bytes = page.get_array_memory_size();
        if left.try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(bytes)).is_err() {
            return Ok(None);
        }
        held.push(page);
    }
    Ok(Some(held))
}

/// Where the rows of each group end.
fn ends(counts: &[RecordBatch]) -> Result<Vec<u64>> {
    let mut end = 0_u64;
    let counts = counts.iter().flat_map(|page| page.column(0).as_primitive::<Int64Type>().values());
    let next = |count: &i64| {
        end = u64::try_from(*count).ok().and_then(|count| end.checked_add(count))?;
        Some(end)
    };
    counts.map(next).collect::<Option<_>>().ok_or_else(|| invalid("a group has no number of rows"))
}

impl EarlierResult {
    /// `None` if it is too large to be compared.
    pub(super) async fn load(
        self,
        host: &Host,
        unit: &WorkUnit,
        spec: &StageSpec,
        waiting: Share,
    ) -> Result<Option<Earlier>> {
        let Some(call) = spec.call() else { return Ok(None) };
        let mut before = StageSpec::new(spec.operation.clone(), spec.work.clone(), spec.scope.clone());
        before.inputs = self.inputs;
        let given = Given { upstream: None, prefetched: None, selection: None, values: None, waiting };
        let streams = &Inputs::new(host, unit, &before, given).await?;
        let left = &AtomicUsize::new(MAX_BYTES);
        let slots: Set<_> = call.collected().into_values().flatten().collect();
        let inputs = slots.into_iter().map(|slot| async move {
            let pages = streams.input(Read::Unit { slot: &slot, unit: &UnitRef::Global }).await?;
            Ok::<_, tl_core::Error>(hold(pages, left).await?.map(|pages| (slot, pages)))
        });
        let table = |table: InputTable| async move {
            let columns = (0..table.schema.len()).collect();
            hold(source::open(host, unit, &table, columns, false, None).await?, left).await
        };
        let ports = self.ports.into_iter().map(|(port, EarlierTable { rows, counts })| async move {
            let counts = async {
                match counts {
                    Some(counts) => table(counts).await.map(Some),
                    None => Ok(None),
                }
            };
            let (pages, counts) = try_join(table(rows), counts).await?;
            let ends = match counts {
                Some(None) => return Ok(None),
                Some(Some(counts)) => Some(ends(&counts)?),
                None => None,
            };
            Ok::<_, tl_core::Error>(pages.map(|pages| (port, EarlierPort { pages, ends })))
        });
        let (inputs, ports) = try_join(try_join_all(inputs), try_join_all(ports)).await?;
        let inputs = inputs.into_iter().collect::<Option<Map<_, _>>>();
        let ports = ports.into_iter().collect::<Option<Map<_, _>>>();
        Ok(inputs.zip(ports).map(|(inputs, ports)| Earlier { ports, inputs: Some(inputs) }))
    }
}
