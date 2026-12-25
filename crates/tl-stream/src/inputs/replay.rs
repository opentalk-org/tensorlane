//! Materialize one bounded checkpoint from a local scan or signed grants.
use arrow_array::RecordBatch;
use futures::{Stream, TryStreamExt};
use serde::{Deserialize, Serialize};
use tl_catalog::TableRoot;
use tl_core::{Error, Result, invalid};
use tl_graph::Schema;
use tl_pack::QueryGrants;
use tl_work::Scan;

#[derive(Clone, Serialize, Deserialize)]
pub enum Kept {
    Rows(ReplayPlan),
    Scopes(super::scopes::ScopePlan),
}

impl Kept {
    pub fn roots(&self) -> tl_core::Set<tl_core::Hash> {
        match self {
            Self::Rows(plan) => tl_core::Set::from([plan.root.content.clone()]),
            Self::Scopes(plan) => plan.roots(),
        }
    }

    pub async fn read<B: Stream<Item = Result<RecordBatch>> + Unpin + Send>(
        &self,
        schema: Option<&Schema>,
        scan: impl Fn(Scan<'_>) -> B + Send + Sync,
    ) -> Result<tl_pack::Replay> {
        match self {
            Self::Rows(plan) => plan.read(schema.ok_or(Error::PlanStale)?, scan).await,
            Self::Scopes(plan) => plan.read(scan).await.map(tl_pack::Replay::Scopes),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct RemoteReplay {
    pub plan: Kept,
    pub grants: QueryGrants,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ReplayPlan {
    pub root: TableRoot,
    pub selected: Vec<u32>,
    pub omitted: Vec<(u32, String)>,
    pub consumed: Option<tl_work::IteratorPositions>,
    pub parent_offsets: Vec<u32>,
}

impl ReplayPlan {
    async fn read<B: Stream<Item = Result<RecordBatch>> + Unpin + Send>(
        &self,
        schema: &Schema,
        scan: impl FnOnce(Scan<'_>) -> B + Send,
    ) -> Result<tl_pack::Replay> {
        let projection = (0..schema.len()).collect::<Vec<_>>();
        let mut pages = scan(Scan { root: &self.root.content, schema, projection: &projection });
        let mut parts = Vec::new();
        let mut bytes = 0;
        while let Some(page) = pages.try_next().await? {
            bytes += page.get_array_memory_size();
            // The writer bounded what it kept. Decoding can round buffers up.
            if bytes > 2 * tl_pack::RETAINED_BYTES {
                return Err(invalid("replay output exceeds capacity"));
            }
            parts.push(page);
        }
        if parts.iter().map(RecordBatch::num_rows).sum::<usize>() as u64 != self.root.rows {
            return Err(Error::PlanStale);
        }
        let batch = match parts.len() {
            0 => None,
            1 => parts.pop(),
            _ => Some(
                arrow_select::concat::concat_batches(&parts[0].schema(), &parts).map_err(tl_core::runtime)?,
            ),
        };
        Ok(match &self.consumed {
            Some(consumed) => tl_pack::Replay::Prefix {
                consumed: consumed.clone(),
                parent_offsets: self.parent_offsets.clone(),
                prior: batch.ok_or(Error::PlanStale)?,
            },
            None => tl_pack::Replay::Sparse {
                selected: self.selected.clone(),
                prior: batch,
                omitted: self.omitted.clone(),
            },
        })
    }
}
