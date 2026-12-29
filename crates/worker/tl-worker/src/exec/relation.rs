//! Stages without user code: SQL, unions, stop conditions, inline tables and files.
use std::sync::Arc;

use tl_core::{Map, Result, Set, invalid, runtime};
use tl_exec::{Emission, Output, literal, relational};
use tl_graph::{Field, InputSpec, OpKind, OpNode, SlotKey, SqlSpec};
use tl_sql::{DataFusion, RowProvenance, View};
use tl_types::TargetKey;

use super::budget::Budget;
use super::input::Inputs;
use super::sink::UnitSink;
use super::{Ran, StageRun};

/// Whether a query reads several inputs, whose rows have different places.
pub(super) fn joins(op: &OpNode) -> bool {
    let roots: Set<_> =
        op.inputs.keys().map(|slot| slot.split_once('.').map_or(&**slot, |(root, _)| root)).collect();
    !matches!(op.kind, OpKind::Compute { .. }) && roots.len() > 1
}

impl StageRun {
    /// SQL, a union, a stop condition, an inline table or a file.
    pub(super) async fn relation(&self, inputs: &Inputs<'_>, sink: &mut UnitSink) -> Result<Ran> {
        let units = [self.spec.assigned(&self.unit)?];
        let task = self.task(&units);
        let op = task.operation;
        if let OpKind::Input(InputSpec::Inline(_)) = &op.kind {
            literal(task, inputs).await?;
            for batch in inputs.take_literal().await {
                sink.emit(Emission { group: None, parent: None, port: None, batch }).await?;
            }
            return Ok(Ran { scopes: 1, failure: None, journal: None });
        }
        if let OpKind::Input(InputSpec::External { format, uri }) = &op.kind {
            return self.file(format, uri, sink).await;
        }
        let Budget { query, reserved, .. } = self.budget;
        let threads = (reserved.cpu_millis as usize).div_ceil(1000).max(1);
        let engine =
            DataFusion::with_spill(usize::try_from(query.ram).map_err(runtime)?, threads, query.disk)?;
        let engine = engine.with_provenance(self.provenance(op)?);
        let fields = self.fields(op)?;
        let view = |spec: &SqlSpec, tables| {
            // Only a filter can name the input row of each result.
            if spec.filtered() { engine.filtered(spec, tables) } else { engine.view(spec, tables) }
        };
        relational(task, inputs, &fields, view, sink).await?;
        Ok(Ran { scopes: inputs.driving_rows(), failure: None, journal: None })
    }

    /// Where the rows of each input come from whose system columns the query reads.
    fn provenance(&self, op: &OpNode) -> Result<Map<SlotKey, Arc<RowProvenance>>> {
        let OpKind::Sql(spec) = &op.kind else { return Ok(Map::new()) };
        let known = |slot: &SlotKey| {
            let table =
                op.inputs.get(slot).and_then(|row| self.spec.inputs.get(&TargetKey::from(row.target())));
            let provenance = table.and_then(|table| table.provenance.as_ref());
            let provenance = provenance
                .ok_or_else(|| invalid(format!("the query reads the identity of the rows of {slot}")))?;
            Ok((slot.clone(), provenance.rows.clone()))
        };
        spec.system_inputs.iter().map(known).collect()
    }

    /// Declared type of every projected slot.
    fn fields(&self, op: &OpNode) -> Result<Map<SlotKey, Field>> {
        let slots = op.value_slots().filter_map(|slot| Some((slot, op.inputs[slot].column?)));
        let field = |(slot, column): (&SlotKey, usize)| {
            let target = TargetKey::from(op.inputs[slot].target());
            let schema = self.spec.inputs.get(&target).map(|table| &table.schema);
            let schema = schema.or(self.spec.upstream_schema.as_ref());
            let field = schema.and_then(|schema| schema.get(column)).cloned();
            Ok((slot.clone(), field.ok_or_else(|| invalid(format!("the input {slot} has no such column")))?))
        };
        slots.map(field).collect()
    }
}
