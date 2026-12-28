//! Assignment IDs are owner-issued. Older aggregate-only records may
//! lack a call ID and are never attributed to a particular invocation.
use crate::system::*;
use tl_owner::CommitManifest;
use tl_work::CallInfo;

type Fields = Vec<(&'static str, ArrayRef)>;

struct Record<'a> {
    job: &'a str,
    op: &'a str,
    worker: Option<&'a str>,
    call: Option<&'a CallInfo>,
    activity: Option<&'a tl_work::CallActivity>,
    rows: u64,
    cached: u64,
    seconds: Option<f64>,
    status: &'static str,
}

fn numbers(values: impl Iterator<Item = Option<u64>>) -> Result<ArrayRef> {
    let values =
        values.map(|n| n.map(i64::try_from).transpose().map_err(runtime)).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Int64Array::from(values)))
}

pub(super) fn rows(headers: &[CommitManifest]) -> Result<Fields> {
    let mut records = Vec::new();
    for row in headers {
        let job = &row.git.run_id;
        for (node, metrics) in &row.metrics {
            let mut add = |worker, rows, seconds| {
                records.push(Record {
                    job,
                    op: &node.0,
                    worker,
                    call: metrics.call.as_ref(),
                    activity: metrics.activity.as_ref(),
                    rows,
                    cached: metrics.rows_cached,
                    seconds: Some(seconds),
                    status: "complete",
                })
            };
            if metrics.placements.is_empty() {
                add(None, metrics.rows, metrics.worker_s);
            }
            for (worker, &(rows, time)) in &metrics.placements {
                add(Some(worker), rows, time);
            }
        }
        if let Some(stats) = &row.stats {
            for (id, failed) in &stats.failures {
                let Some(call) = &failed.call else { continue };
                records.push(Record {
                    job,
                    op: &id.0,
                    worker: Some(&call.worker),
                    call: Some(call),
                    activity: None,
                    rows: failed.rows().map(|s| s.root.rows).sum(),
                    cached: 0,
                    seconds: None,
                    status: "failed",
                });
            }
        }
    }
    fields(&records)
}

pub(super) fn page(page: &tl_owner::CallHistory) -> Result<RecordBatch> {
    let records = page
        .entries
        .iter()
        .map(|entry| Record {
            job: &page.job,
            op: &entry.op.0,
            worker: Some(&entry.call.worker),
            call: Some(&entry.call),
            activity: entry.activity.as_ref(),
            rows: entry.rows,
            cached: entry.cached,
            seconds: Some(entry.seconds),
            status: "complete",
        })
        .collect::<Vec<_>>();
    RecordBatch::try_from_iter(fields(&records)?).map_err(runtime)
}

fn fields(records: &[Record<'_>]) -> Result<Fields> {
    let seconds = |f: fn(&tl_work::CallActivity) -> u64| -> ArrayRef {
        Arc::new(Float64Array::from_iter(records.iter().map(|r| Some(f(r.activity?) as f64 * 1e-9))))
    };
    Ok(vec![
        ("id", strings(records.iter().map(|r| Some(&r.call?.id)))),
        ("job", strings(records.iter().map(|r| Some(r.job)))),
        ("op", strings(records.iter().map(|r| Some(r.op)))),
        ("op_hash", strings(records.iter().map(|r| Some(&r.call?.op_hash)))),
        ("call_key", strings(records.iter().map(|r| Some(&r.call?.key)))),
        ("worker", strings(records.iter().map(|r| r.worker))),
        ("attempt", numbers(records.iter().map(|r| Some(r.call?.attempt)))?),
        ("status", strings(records.iter().map(|r| Some(r.status)))),
        ("rows_in", numbers(records.iter().map(|r| r.call?.rows_in))?),
        ("rows_out", counts(records.iter().map(|r| r.rows))?),
        ("rows_cached", counts(records.iter().map(|r| r.cached))?),
        ("worker_s", Arc::new(Float64Array::from_iter(records.iter().map(|r| r.seconds)))),
        ("wait_s", seconds(|a| a.wait_ns)),
        ("transfer_s", seconds(|a| a.transfer_ns)),
        ("blob_s", seconds(|a| a.blob_ns)),
        ("bytes_in", numbers(records.iter().map(|r| Some(r.activity?.bytes_in)))?),
        ("bytes_out", numbers(records.iter().map(|r| r.activity?.bytes_out))?),
        ("peak_ram_bytes", numbers(records.iter().map(|r| r.activity?.peak_ram_bytes))?),
        ("peak_vram_bytes", numbers(records.iter().map(|r| r.activity?.peak_vram_bytes))?),
    ])
}

pub(super) fn errors(headers: &[CommitManifest]) -> Result<Fields> {
    let mut failures = Vec::new();
    for row in headers {
        let Some(stats) = &row.stats else { continue };
        if stats.failures.is_empty() {
            if let Some(error) = &stats.error {
                failures.push((row, None, error.to_string(), None, None, Some(error.code())));
            }
        } else {
            for (id, failed) in &stats.failures {
                let call = failed.call.as_ref();
                for (uid, message) in failed.errors() {
                    failures.push((
                        row,
                        Some(&id.0),
                        message.clone(),
                        uid,
                        call,
                        call.and_then(|c| c.error_type.as_deref()),
                    ));
                }
            }
        }
    }
    Ok(vec![
        ("job", strings(failures.iter().map(|f| Some(&f.0.git.run_id)))),
        ("op", strings(failures.iter().map(|f| f.1))),
        ("call", strings(failures.iter().map(|f| Some(&f.4?.id)))),
        ("attempts", numbers(failures.iter().map(|f| Some(f.4?.attempt)))?),
        ("error_type", strings(failures.iter().map(|f| f.5))),
        // A worker diagnostic splits into its message line and call sites.
        ("message", strings(failures.iter().map(|f| Some(tl_core::traceback(&f.2).0)))),
        ("traceback", strings(failures.iter().map(|f| tl_core::traceback(&f.2).1))),
        ("_id", strings(failures.iter().map(|f| f.3))),
        ("time", Arc::new(Int64Array::from_iter(failures.iter().map(|f| f.0.stats.as_ref()?.finished_at)))),
    ])
}
