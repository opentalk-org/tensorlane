//! Assemble physical frames into immutable logical blocks for a single port.
use super::{Alignment, Layout, Store, Table, WriteUnit};
use crate::{
    data::{
        BLOCK, codec,
        filter::{Filter, positions},
    },
    payload::MIB,
};
use arrow_array::RecordBatch;
use tl_core::{Error, Result, invalid};
use tl_graph::{LineageId, Schema};
use tl_storage::ObjectStore;

pub(super) struct Buffer {
    table: Table,
    filter: Option<Filter>,
    alignment: Option<Alignment>,
    page: Option<crate::data::positions::Page>,
    page_index: u64,
    parts: Vec<RecordBatch>,
    pub(super) bytes: usize,
    rows: usize,
    pub(super) total: u64,
}

impl Buffer {
    pub(super) fn open<S>(
        unit: &WriteUnit,
        store: &Store<S>,
        namespace: &LineageId,
        schema: &Schema,
    ) -> Result<Self> {
        let mut table = match &unit.layout {
            Layout::Patch(patch) => patch.open(store, schema)?,
            _ => Table::new(namespace, schema)?,
        };
        let filter = match &unit.layout {
            Layout::Filtered(parent) => Some(Filter::open(store, parent, &mut table)?),
            Layout::Live { filtered: true, .. } => Some(Filter::pending()),
            _ => None,
        };
        let alignment = if let Layout::Aligned(parent) | Layout::Transient(Some(parent)) = &unit.layout {
            Some(Alignment::open(store, &mut table, parent, unit.transient())?)
        } else {
            None
        };
        Ok(Self {
            table,
            filter,
            alignment,
            page: None,
            page_index: 0,
            parts: Vec::new(),
            bytes: 0,
            rows: 0,
            total: 0,
        })
    }

    pub(super) async fn push<S: ObjectStore>(
        &mut self,
        unit: &WriteUnit,
        store: &Store<S>,
        frame: RecordBatch,
        expected: Option<u64>,
    ) -> Result<()> {
        let schema = &self.table.schema;
        if (self.filter.is_some() || unit.filtered_patch())
            && (frame.num_rows() != 0 || frame.num_columns() != schema.len())
        {
            positions(&frame, schema.len())?;
            codec::validate_prefix(schema, &frame)?;
        } else if !unit.is_literal() {
            codec::validate(schema, &frame)?;
        }
        self.total = self.total.checked_add(frame.num_rows() as u64).ok_or(Error::PlanStale)?;
        if expected.is_some_and(|n| self.total > n) {
            return Err(invalid("too many dense results"));
        }
        let mut offset = 0;
        while offset < frame.num_rows() || self.alignment.as_ref().and_then(Alignment::width) == Some(0) {
            let width = if let Layout::Patch(patch) = &unit.layout
                && let Some(pages) = &patch.refresh
            {
                if self.page.is_none() {
                    self.page = pages.load(store, self.page_index)?;
                    self.page_index += 1;
                }
                self.page.as_ref().ok_or(Error::PlanStale)?.1.len()
            } else {
                self.alignment.as_ref().and_then(Alignment::width).unwrap_or(BLOCK)
            };
            let len = (width - self.rows).min(frame.num_rows() - offset);
            let slice =
                if len == 0 { RecordBatch::new_empty(frame.schema()) } else { frame.slice(offset, len) };
            self.bytes = self.bytes.saturating_add(slice.get_array_memory_size());
            if self.bytes > 128 * MIB {
                return Err(invalid("dense frame exceeds buffer budget"));
            }
            self.parts.push(slice);
            self.rows += len;
            offset += len;
            if self.rows == width && (self.page.is_some() || !matches!(&unit.layout, Layout::Patch(_))) {
                unit.flush(
                    store,
                    &mut self.table,
                    &mut self.parts,
                    self.filter.as_mut(),
                    self.alignment.as_mut(),
                    self.page.take().as_ref(),
                )
                .await?;
                self.bytes = 0;
                self.rows = 0;
            }
        }
        Ok(())
    }

    pub(super) async fn finish<S: ObjectStore>(
        mut self,
        unit: &WriteUnit,
        store: &Store<S>,
    ) -> Result<(Table, super::Delta)> {
        if self.page.is_some() {
            return Err(invalid("incomplete predicate block"));
        }
        if let Layout::Patch(patch) = &unit.layout
            && let Some(filter) = &patch.filter
        {
            let delta = filter.apply(store, unit, patch, &mut self.table, self.parts).await?;
            return Ok((self.table, delta));
        }
        let changed = unit
            .flush(
                store,
                &mut self.table,
                &mut self.parts,
                self.filter.as_mut(),
                self.alignment.as_mut(),
                None,
            )
            .await?;
        if let Some(alignment) = self.alignment {
            unit.live(store)?;
            alignment.finish(store, &mut self.table).await?;
        }
        if let Layout::Live { parent, .. } = &unit.layout {
            // The producer may close early when the optimizer needs no input.
            // Even then require a complete, grant-issued parent root.
            let mut parent = parent.clone();
            let root = parent
                .wait_for(Option::is_some)
                .await
                .map_err(|_| Error::PlanStale)?
                .clone()
                .ok_or(Error::PlanStale)?;
            unit.live(store)?;
            Filter::bind_live(store, &root, &mut self.table, self.filter)?;
        }
        Ok((self.table, super::Delta::Projected(changed)))
    }
}
