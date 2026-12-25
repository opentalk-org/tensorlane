//! Evaluate a hosted SQL slice on a trusted node. Source rows arrive only
//! through the exporting owner's signed reads. Every encoded block waits
//! for a destination grant, so the coordinators never receive Arrow data.
use super::{Lane, receive, send};
use futures::TryStreamExt;
use std::io::Write;
use tl_core::{Result, invalid, runtime};
use tl_pack::WriteGrant;
use tl_sql::{DataFusion, Engine};
use tl_stream::BlockInfo;

pub(super) async fn slice(lane: &Lane<'_>, header: &[u8], capacity: &tl_job::Capacity) -> Result<()> {
    let job: tl_job::QueryAssignment<(_, Vec<tl_sql::CatalogView>, tl_pack::QueryGrants)> =
        serde_json::from_slice(header).map_err(|_| invalid("invalid slice assignment"))?;
    let (query, views, mut grants) = job.request;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(runtime)?;
    let ttl = job.expires_at_s.saturating_sub(now.as_secs());
    if !(1..=900).contains(&ttl) || grants.shuffle().is_some() {
        return Err(invalid("invalid slice assignment"));
    }
    let mut remaining = grants.catalog_len()?;
    if remaining > 0 {
        let mut file = tempfile::tempfile().map_err(runtime)?;
        while remaining > 0 {
            let data = lane.receive().await?;
            remaining = remaining
                .checked_sub(data.len() as u64)
                .filter(|_| !data.is_empty())
                .ok_or_else(|| invalid("slice catalog length mismatch"))?;
            file.write_all(&data).map_err(runtime)?;
        }
        grants.attach_catalog(file)?;
    }
    let run = async {
        let memory = usize::try_from(capacity.ram_bytes / 4).unwrap_or(usize::MAX).clamp(64 << 20, 1 << 30);
        let engine = DataFusion::with_spill(memory, 1, crate::query::spill(capacity))?;
        let observed = tl_pack::Observed::default();
        let rows = engine.query(query, &views, move |scan| grants.scan(scan, &observed)).await?;
        let schema = tl_sql::logical_schema(rows.schema())?;
        send(lane, Ok(schema.clone())).await?;
        let mut blocks = BlockInfo::encode(&schema, None, rows);
        while let Some((info, data)) = blocks.try_next().await? {
            send(lane, Ok(Some(info))).await?;
            let grant: WriteGrant = receive(lane).await?;
            send(lane, Ok(grant.upload(data).await?)).await?;
        }
        send(lane, Ok(None::<BlockInfo>)).await
    };
    tokio::time::timeout(std::time::Duration::from_secs(ttl), run).await.map_err(runtime)?
}
