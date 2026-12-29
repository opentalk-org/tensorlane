//! How each value enters an admission hash: tagged where kinds differ, and with
//! a length wherever a list could run into what follows it.
use crate::{CacheRule, FailedAssignment};
use tl_core::{Digest, Hash, Map};
use tl_graph::{OpKind, OpNode, PersistMode};
use tl_run::{CostPricing, WorkerPricing};
use tl_types::{MaskSpec, SliceAction};

pub(super) struct Fields(Digest);

impl Fields {
    pub(super) fn new(domain: &str) -> Self {
        Self(Digest::new(domain))
    }

    pub(super) fn finish(self) -> Hash {
        self.0.finish()
    }

    pub(super) fn push(&mut self, value: &str) {
        self.0.add(value.as_bytes());
    }

    pub(super) fn number(&mut self, value: u64) {
        self.0.add(&value.to_le_bytes());
    }

    pub(super) fn flag(&mut self, value: bool) {
        self.push(if value { "true" } else { "false" });
    }

    pub(super) fn option(&mut self, value: Option<&String>) {
        self.flag(value.is_some());
        if let Some(value) = value {
            self.push(value);
        }
    }

    /// Absent and every present value stay distinct.
    pub(super) fn float(&mut self, value: Option<f64>) {
        self.flag(value.is_some());
        self.number(value.unwrap_or_default().to_bits());
    }

    pub(super) fn list(&mut self, values: &[String]) {
        self.number(values.len() as u64);
        for value in values {
            self.push(value);
        }
    }

    pub(super) fn strings(&mut self, map: &Map<String, String>) {
        self.number(map.len() as u64);
        for (key, value) in map {
            self.push(key);
            self.push(value);
        }
    }

    // A loop's lineage captures logical dependencies. Check execution
    // settings at each depth as well, so an old preview cannot silently
    // authorize a changed worker profile, batch width or retry policy.
    pub(super) fn execution(&mut self, node: &OpNode) {
        self.push(match node.persist {
            PersistMode::Disk => "disk",
            PersistMode::Stored => "stored",
            PersistMode::Auto => "auto",
            PersistMode::Ephemeral => "temp",
        });
        self.strings(&node.hints);
        if let OpKind::Loop { body, .. } = &node.kind {
            self.push("loop-body");
            self.number(body.nodes.len() as u64);
            for (id, child) in &body.nodes {
                self.push(&id.0);
                self.push(&child.op_hash);
                self.execution(child);
            }
        }
    }

    pub(super) fn rule(&mut self, rule: &CacheRule) {
        match rule {
            CacheRule::Keep { node, base, wildcard } => {
                self.push("keep");
                self.push(&node.0);
                self.push(&base.0);
                self.flag(*wildcard);
            }
            CacheRule::Unkeep(hash) => {
                self.push("unkeep");
                self.push(hash);
            }
            CacheRule::Refresh(id, sql) | CacheRule::Unrefresh(id, sql) => {
                self.push(if matches!(rule, CacheRule::Refresh(..)) { "refresh" } else { "unrefresh" });
                self.push(&id.0);
                self.option(sql.as_ref());
            }
            CacheRule::Port { node, port, predicate, fields, undo } => {
                self.push("port");
                self.push(&node.0);
                self.predicate(port, predicate, fields, *undo);
            }
            CacheRule::UnrefreshAll => self.push("clear"),
        }
    }

    pub(super) fn predicate(&mut self, port: &str, sql: &str, fields: &Map<String, usize>, undo: bool) {
        self.push(port);
        self.push(sql);
        self.number(fields.len() as u64);
        for (field, column) in fields {
            self.push(field);
            self.number(*column as u64);
        }
        self.flag(undo);
    }

    /// Individual positions are resolved only after admission. The index root
    /// commits to logical membership independently of paging.
    pub(super) fn mask(&mut self, mask: &MaskSpec) {
        match mask {
            MaskSpec::None => self.push("all"),
            MaskSpec::Pages(index) => {
                self.push("selection");
                self.push(&index.root);
                self.number(index.generation);
            }
            MaskSpec::PushdownSql(actions) => {
                self.push("pushdown");
                self.number(actions.len() as u64);
                for action in actions {
                    match action {
                        SliceAction::Refresh(sql) | SliceAction::Unrefresh(sql) => {
                            self.push(if action.undo() { "unrefresh" } else { "refresh" });
                            self.push(sql);
                        }
                        SliceAction::Port { port, predicate, fields, undo } => {
                            self.push("port");
                            self.predicate(port, predicate, fields, *undo);
                        }
                        SliceAction::Whole { undo } => {
                            self.push("whole");
                            self.flag(*undo);
                        }
                    }
                }
            }
        }
    }

    pub(super) fn pricing(&mut self, price: &CostPricing) {
        // Every field, so that a new one can not be left out unnoticed.
        let CostPricing {
            storage_usd_per_gb_day,
            worker_usd_per_s,
            upload_usd_per_gb,
            egress_usd_per_gb,
            upload_mb_per_s,
            input_usd,
            expected_reuses,
            recovery_savings_usd,
            restore_usd,
            write_usd,
            retention_days,
            maintenance_usd,
            min_break_even_days,
            workers,
        } = price;
        for value in [
            storage_usd_per_gb_day,
            worker_usd_per_s,
            upload_usd_per_gb,
            egress_usd_per_gb,
            upload_mb_per_s,
            input_usd,
            expected_reuses,
            recovery_savings_usd,
            restore_usd,
            write_usd,
            retention_days,
            maintenance_usd,
            min_break_even_days,
        ] {
            self.float(Some(*value));
        }
        self.number(workers.len() as u64);
        for (worker, price) in workers {
            let WorkerPricing { worker_usd_per_s, upload_mb_per_s, upload_usd_per_gb, egress_usd_per_gb } =
                price;
            self.push(worker);
            for value in [worker_usd_per_s, upload_mb_per_s, upload_usd_per_gb, egress_usd_per_gb] {
                self.float(*value);
            }
        }
    }

    pub(super) fn saved(&mut self, failed: &FailedAssignment) {
        self.push(&failed.message);
        self.number(failed.rows().count() as u64);
        for saved in failed.rows() {
            self.flag(saved.consumed.is_some());
            if let Some(slots) = &saved.consumed {
                self.number(slots.len() as u64);
                for (slot, (count, eof)) in slots {
                    self.push(slot);
                    self.number(*count);
                    self.flag(*eof);
                }
            }
            self.positions(&saved.parent_offsets);
            self.flag(saved.omitted.is_some());
            if let Some((omitted, message)) = &saved.omitted {
                self.positions(omitted);
                self.push(message);
            }
            self.flag(saved.part.is_some());
            if let Some(part) = &saved.part {
                self.push(&part.block);
                self.push(&part.positions);
                self.push(&part.base);
            }
            self.push(&saved.root.content);
            self.positions(&saved.missing);
            self.list(&saved.ids);
            self.list(&saved.messages);
        }
        self.flag(failed.prefix.is_some());
        if let Some(prefix) = &failed.prefix {
            self.push(&prefix.index);
            self.number(prefix.consumed);
            self.push(&prefix.root.content);
        }
    }

    pub(super) fn positions(&mut self, rows: &[u64]) {
        self.number(rows.len() as u64);
        for &row in rows {
            self.number(row);
        }
    }
}
