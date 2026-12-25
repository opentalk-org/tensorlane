//! Live inventory is one snapshot at query binding. Historical lease
//! totals never acquire a later worker's capacity or usage.
use crate::system::*;
use tl_run::NodeCapacity;

pub(super) fn rows(
    history: &[tl_owner::CommitManifest],
    live: Arc<Map<String, NodeCapacity>>,
) -> Result<Vec<(&'static str, ArrayRef)>> {
    let mut records = live.iter().map(|(id, node)| (None, id, 0, Some(node))).collect::<Vec<_>>();
    for row in history {
        if let Some(stats) = &row.stats {
            for (id, count) in &stats.workers {
                records.push((Some(&row.git.run_id), id, *count, None));
            }
        }
    }
    let measurement = |field: fn(&NodeCapacity) -> u64| -> Result<ArrayRef> {
        let values = records
            .iter()
            .map(|r| r.3.map(|node| i64::try_from(field(node))).transpose().map_err(runtime))
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Int64Array::from(values)))
    };
    Ok(vec![
        ("job", strings(records.iter().map(|w| w.0))),
        ("id", strings(records.iter().map(|w| Some(w.1)))),
        ("leases", counts(records.iter().map(|w| w.2))?),
        ("slots", measurement(|n| n.slots as u64)?),
        ("available", measurement(|n| n.available as u64)?),
        ("cpu_millis", measurement(|n| n.cpu_millis.into())?),
        ("ram_bytes", measurement(|n| n.ram_bytes)?),
        ("disk_bytes", measurement(|n| n.disk_bytes)?),
        ("gpus", measurement(|n| n.gpus.into())?),
        ("resident_bytes", measurement(|n| n.usage.resident_bytes)?),
        ("free_disk_bytes", measurement(|n| n.usage.free_disk_bytes)?),
        ("peer_cache_bytes", measurement(|n| n.usage.peer_cache_bytes)?),
        ("cache_read_bytes", measurement(|n| n.usage.cache_read_bytes)?),
        ("payload_read_bytes", measurement(|n| n.usage.payload_read_bytes)?),
        ("payload_written_bytes", measurement(|n| n.usage.payload_written_bytes)?),
        ("pending_uploads", measurement(|n| n.usage.pending_uploads)?),
        ("queued_uploads", measurement(|n| n.usage.queued_uploads)?),
    ])
}
