//! Validate coverage against the closed scope of the exact lease.
use super::*;

impl Execution {
    pub fn has_output(&self, target: &TargetPort) -> bool {
        target.node == self.stage.node_id
            && target.port.as_deref() != Some("")
            && self.operation.outputs.contains_key(target.port.as_deref().unwrap_or_default())
    }

    pub(super) fn validate_auto_pricing(&self) -> Result<()> {
        let Some(price) = &self.auto_pricing else { return Ok(()) };
        let op = &self.operation;
        if op.persist != PersistMode::Auto
            || !op.scalar_map()
            || op.has_side_inputs()
            || !matches!(self.stage.mask, MaskSpec::None)
            || !matches!(self.stage.row_filter, tl_work::RowFilter::All)
            || !self.stage.checkpoints.is_empty()
            || !price.valid()
            || price.storage_usd_per_gb_day <= 0.0
        {
            return Err(invalid("invalid cold-start auto pricing authorization"));
        }
        Ok(())
    }

    pub(super) fn accepts_receipt(&self, receipt: &UnitReceipt, attempt: u64) -> bool {
        if self.execution != receipt.execution
            || self.dependencies != receipt.dependencies
            || !self.units.contains(&receipt.unit)
            || !receipt.matches(&self.operation, attempt)
        {
            return false;
        }
        let scopes = receipt.coverage.scopes;
        if let (OpKind::Sql(spec), MaskSpec::Changes(units)) = (&self.operation.kind, &self.stage.mask) {
            return receipt.ports.get("").is_some_and(|p| p.rows == scopes)
                && units.iter().any(|u| {
                    u.unit == receipt.unit && (u.rows == scopes || spec.filtered() && scopes < u.rows)
                });
        }
        let OpKind::Compute { call, .. } = &self.operation.kind else { return true };
        match (&self.stage.mask, &self.stage.work, &receipt.unit) {
            (MaskSpec::Changes(units), _, key) if call.scope == InvocationScope::Row => {
                units.iter().any(|u| &u.unit == key && u.rows == scopes)
            }
            (MaskSpec::PushdownSql(_), WorkKind::Chunked(chunks), UnitKey::Chunk(key)) => {
                chunks.iter().any(|c| &c.hash == key && scopes <= c.rows)
            }
            (_, WorkKind::Chunked(chunks), UnitKey::Chunk(key)) => {
                chunks.iter().any(|c| &c.hash == key && c.rows == scopes)
            }
            (MaskSpec::None, WorkKind::Bucketed, UnitKey::Bucket(_)) => {
                let WorkVolume::Exact { rows_upper_bound: rows, .. } = self.stage.volume else {
                    return false;
                };
                // A dense assignment closes every rank, even on empty input.
                // For keyed domains only bounds are knowable without payloads.
                match call.scope {
                    InvocationScope::Ranks { count, .. } => scopes == u64::from(count),
                    InvocationScope::Window { keys, count } => {
                        let windows = rows.div_ceil(u64::from(count));
                        if keys == 0 { scopes == windows } else { (windows..=rows).contains(&scopes) }
                    }
                    InvocationScope::Keyed { .. } => scopes <= rows && (scopes == 0) == (rows == 0),
                    _ => false,
                }
            }
            (MaskSpec::None, WorkKind::Dynamic, UnitKey::Chunk(_)) => {
                matches!(self.stage.volume,WorkVolume::Exact {chunks:1,rows_upper_bound} if rows_upper_bound==scopes)
            }
            _ => call.scope != InvocationScope::Row,
        }
    }
}
