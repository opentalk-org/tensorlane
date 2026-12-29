//! A run and the workers behind it, for a person or as one line of JSON.
use std::io::{self, Write};

use serde_json::json;
use tl_api::{RunInfo, RunState};
use tl_core::Result;

use super::{Detail, emit};

pub(crate) fn display(info: &RunInfo, json: bool, detail: &Detail, timed_out: bool) -> Result<()> {
    let failures = detail.failures(info);
    let groups = detail.groups(&failures);
    let progress = &info.progress;
    let (status, commit) = match &progress.state {
        RunState::Queued => ("queued", None),
        RunState::Running => ("running", None),
        RunState::Succeeded(id) => ("succeeded", Some(id)),
        RunState::Partial(id) => ("partial", Some(id)),
        RunState::Failed => ("failed", info.failed_commit.as_ref()),
        RunState::Cancelled => ("cancelled", info.failed_commit.as_ref()),
    };
    emit(|out| {
        if json {
            let mut view = json!({
                "run_id":progress.run, "sequence":progress.sequence,
                "status":status, "commit":commit, "branch":info.branch,
                "git_sha":info.git_sha, "run_message":info.run_message, "plan_hash":info.plan_hash,
                "leases":info.leases, "cached":info.cached, "timed_out":timed_out,
                "completed_rows":progress.completed_rows, "failed_rows":progress.failed_rows,
                "prefetched_rows":progress.prefetched_rows, "error":info.error.as_ref().map(ToString::to_string)
            });
            if let Some(live) = &info.live {
                view["live"] = json!(live);
            }
            if let Some(error) = &info.error {
                view["code"] = json!(error.code());
            }
            if let Some(id) = &info.retry_of {
                view["retry_of"] = json!(id);
            }
            if detail.workers {
                view["workers"] = json!(info.workers);
            }
            if detail.errors {
                view["errors"] = json!(failures.iter().map(|f| f.message.as_ref()).collect::<Vec<_>>());
                view["error_details"] = json!(failures);
            }
            if let Some(groups) = groups {
                view["groups"] = json!(groups);
            }
            return writeln!(out, "{view}");
        }
        writeln!(
            out,
            "{}  {status}  {}  {} rows  {} leases",
            progress.run, info.git_sha, progress.completed_rows, info.leases
        )?;
        if let Some(p) = &info.live {
            writeln!(
                out,
                "Stages {} complete  {} pending  {} cached  {} failed rows  {} prefetched",
                p.completed_stages,
                p.pending_stages,
                info.cached,
                progress.failed_rows,
                progress.prefetched_rows
            )?;
            writeln!(
                out,
                "Known input at most {} rows  {} dynamic stages  {:.2}/{:.2} rows/s (5m/15m)",
                p.known_input_rows_upper_bound, p.dynamic_inputs, p.rows_per_s_5m, p.rows_per_s_15m
            )?;
            write!(out, "{} commits  {:.2}/s", p.commits, p.commits_per_s)?;
            if let (Some(age), Some(ms)) = (p.last_commit_age_ms, p.commit_latency_ms) {
                write!(out, "  last commit {age} ms ago in {ms:.2} ms")?;
            }
            if let Some(eta) = p.stage_eta_s {
                write!(out, "  estimated {eta:.1} s remaining")?;
            }
            writeln!(out, "{}", if p.stalled { "  STALL DETECTED" } else { "" })?;
        }
        if timed_out {
            writeln!(out, "Wait timed out")?;
        }
        if detail.workers {
            if let Some(p) = &info.live {
                workers(out, &p.nodes)?;
            }
            for (id, count) in &info.workers {
                writeln!(out, "Worker {id}  {count} active")?;
            }
        }
        if detail.errors {
            for failure in &failures {
                writeln!(
                    out,
                    "{}  {}  {}",
                    failure.op.unwrap_or("run"),
                    failure.id.unwrap_or(""),
                    failure.message
                )?;
            }
        } else if let Some(error) = &info.error {
            writeln!(out, "{error}")?;
        }
        if let Some(groups) = groups {
            for (value, count) in groups {
                writeln!(out, "{count}  {value}")?;
            }
        }
        Ok(())
    })
}

pub(crate) fn workers(
    out: &mut dyn Write,
    nodes: &tl_core::Map<String, tl_api::NodeCapacity>,
) -> io::Result<()> {
    if nodes.is_empty() {
        return writeln!(out, "No execution node is connected.");
    }
    for (id, node) in nodes {
        write!(
            out,
            "Worker {id}  {:?}  {} of {} slots free  {} mCPU  {} bytes RAM  {} bytes disk  {} mGPU",
            node.health,
            node.available,
            node.slots,
            node.cpu_millis,
            node.ram_bytes,
            node.disk_bytes,
            node.gpu_millis
        )?;
        match node.vram_bytes {
            Some(vram) => writeln!(out, "  {vram} bytes VRAM")?,
            None => writeln!(out)?,
        }
        let sample = &node.usage;
        write!(
            out,
            "  Resident {} bytes  free RAM {} bytes  free disk {} bytes",
            sample.resident_bytes, sample.available_ram_bytes, sample.free_disk_bytes
        )?;
        if let Some(cpu) = sample.cpu_time_us {
            write!(out, "  CPU {cpu} µs")?;
        }
        if let Some(cpu) = sample.throttled_us {
            write!(out, "  throttled {cpu} µs")?;
        }
        writeln!(out, "  peer cache {} bytes", sample.peer_cache_bytes)?;
        writeln!(
            out,
            "  Network frames {} bytes received  {} sent",
            sample.channel_read_bytes, sample.channel_written_bytes
        )?;
        if let Some(cache) = &sample.build_cache {
            if cache.complete {
                writeln!(
                    out,
                    "  Build cache {} binaries ({} bytes), {} unreferenced ({} bytes), {} missing, {} invalid references",
                    cache.binaries,
                    cache.bytes,
                    cache.orphaned,
                    cache.orphaned_bytes,
                    cache.missing_binaries,
                    cache.invalid_references
                )?;
            } else {
                writeln!(out, "  Build cache scan incomplete after 65,536 entries")?;
            }
        }
        writeln!(
            out,
            "  Payload {} bytes read  {} cached  {} written  {} uploads pending  {} queued  {} ms upload wait  {} ms transferring",
            sample.payload_read_bytes,
            sample.cache_read_bytes,
            sample.payload_written_bytes,
            sample.pending_uploads,
            sample.queued_uploads,
            sample.upload_wait_ms,
            sample.upload_time_ms
        )?;
    }
    Ok(())
}
