//! A plan, a schema and changes of stored data as text.
use std::io::{self, Write};

use tl_api::{Change, PlanSummary, ProjectSchema, Volume};

pub(crate) fn plan(out: &mut dyn Write, plan: &PlanSummary) -> io::Result<()> {
    writeln!(out, "Branch {}   Seed {}", plan.branch, plan.seed.as_deref().unwrap_or("empty"))?;
    for node in &plan.nodes {
        write!(out, "{}  {}  {}", node.state, node.name, node.persistence)?;
        if !node.outputs.is_empty() {
            write!(out, "  outputs {}", node.outputs.join(", "))?;
        }
        if !node.reasons.is_empty() {
            write!(out, "  {}", node.reasons.join(", "))?;
        }
        if node.pending {
            write!(out, "  pending observations")?;
        }
        if node.pruned {
            write!(out, "  pruned")?;
        }
        writeln!(out)?;
    }
    for stage in &plan.stages {
        write!(out, "{}  {}  ", stage.name, stage.work)?;
        match &stage.volume {
            Volume::Exact { chunks, rows_upper_bound } => {
                writeln!(out, "{chunks} chunks, at most {rows_upper_bound} input rows")?
            }
            Volume::Dynamic { blocked_by } if blocked_by.is_empty() => writeln!(out, "dynamic")?,
            Volume::Dynamic { blocked_by } => writeln!(out, "dynamic, blocked by {}", blocked_by.join(", "))?,
        }
    }
    writeln!(out, "{} cached, {} stages", plan.cached, plan.stages.len())?;
    if let Some(time) = plan.est_worker_s {
        writeln!(out, "Estimated worker time {time:.3} s")?;
    }
    if let Some(cost) = plan.est_usd {
        writeln!(out, "Estimated cost USD {cost}")?;
    }
    for warning in &plan.warnings {
        writeln!(out, "Warning  {warning}")?;
    }
    if let Some(reason) = &plan.refused {
        writeln!(out, "Refused  {reason}")?;
    }
    writeln!(out, "plan_hash {}", plan.plan_hash)
}

pub(crate) fn schema(out: &mut dyn Write, schema: &ProjectSchema) -> io::Result<()> {
    writeln!(out, "Branch {}  Commit {}", schema.branch, schema.commit.as_deref().unwrap_or("empty"))?;
    if !schema.branches.is_empty() {
        writeln!(out, "Branches  {}", schema.branches.join(", "))?;
    }
    for table in &schema.tables {
        let kind = if table.external { "external" } else { "table" };
        writeln!(out, "{kind}  {}", table.target)?;
        for col in &table.columns {
            let mut tags = Vec::new();
            if col.is_key {
                tags.push("key");
            }
            if col.is_media {
                tags.push("media");
            }
            if col.nullable {
                tags.push("nullable");
            }
            let suffix = if tags.is_empty() { String::new() } else { format!("  [{}]", tags.join(", ")) };
            writeln!(out, "  {}  {}{suffix}", col.name, col.ty)?;
        }
    }
    for actor in &schema.actors {
        writeln!(out, "actor  {}  methods {}", actor.target, actor.methods.join(", "))?;
    }
    for app in &schema.apps {
        writeln!(
            out,
            "app  {}  entry {}  read {}  write {}  actors {}  secrets {}",
            app.name,
            app.entry.as_deref().unwrap_or("-"),
            app.read.len(),
            app.write.len(),
            app.actors.len(),
            app.secrets.len()
        )?;
    }
    Ok(())
}

fn short(id: &Option<String>) -> &str {
    id.as_deref().map_or("none", |id| id.get(..12).unwrap_or(id))
}

/// One change in a line. What has no short form is printed as JSON.
pub(crate) fn change(change: &Change) -> String {
    match change {
        Change::Source(text) => format!("source  {text}"),
        Change::Operation { lineage, before, after } => {
            format!("operation  {lineage}  {} -> {}", short(before), short(after))
        }
        Change::Output { port, before, after, .. } => {
            format!("{port}  {} -> {}", short(before), short(after))
        }
        Change::Pin { kind, id, path, commit, .. } => format!("{id}  {kind}  {commit}  {path}"),
        Change::Collection { target: Some(table), dry_run, reclaimable_bytes, .. } => {
            let done = if *dry_run { "Would withdraw" } else { "Withdrew" };
            format!("{done} {table}, {reclaimable_bytes} bytes")
        }
        Change::Collection {
            dry_run,
            selected,
            selected_bytes,
            evicted_commits,
            expired_failures,
            compacted_packs,
            ..
        } => {
            let done = if *dry_run { "Would delete" } else { "Deleted" };
            let mut text = format!("{done} {selected} objects, {selected_bytes} bytes");
            let parts = [
                (evicted_commits, "old versions"),
                (expired_failures, "failed runs"),
                (compacted_packs, "packs compacted"),
            ];
            for (count, what) in parts.into_iter().filter(|(count, _)| **count > 0) {
                text += &format!(", {count} {what}");
            }
            text
        }
        other @ (Change::Policy(_) | Change::Candidate { .. } | Change::Metrics { .. }) => {
            serde_json::to_string(other).unwrap_or_else(|error| error.to_string())
        }
    }
}
