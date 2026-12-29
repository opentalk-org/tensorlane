//! Value reuse for tuple maps. Every port holds one value per input row, so
//! the ports of a row are one value: `join` puts their columns side by side
//! on the way in and `split` takes them apart on the way out.
use crate::{Emission, Output};
use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use std::collections::VecDeque;
use std::sync::Arc;
use tl_core::{Error, Result, runtime};
use tl_graph::{OpNode, PortId};

pub(super) struct Legs {
    ports: Vec<(PortId, SchemaRef)>,
    row: SchemaRef,
}

impl Legs {
    pub(super) fn new(operation: &OpNode) -> Result<Arc<Self>> {
        let (mut ports, mut row) = (Vec::new(), Vec::new());
        for (port, schema) in &operation.outputs {
            let fields = crate::worker_fields(schema)?;
            let named = |f: &Arc<arrow_schema::Field>| {
                Arc::new(f.as_ref().clone().with_name(format!("{port}:{}", f.name())))
            };
            row.extend(fields.iter().map(named));
            ports.push((port.clone(), Arc::new(Schema::new(fields))));
        }
        Ok(Arc::new(Self { ports, row: Arc::new(Schema::new(row)) }))
    }

    /// One value of the index: the columns of every port side by side.
    pub(super) fn row(&self) -> SchemaRef {
        self.row.clone()
    }
}

/// Forward whole rows once every port has emitted them.
pub(super) struct Join<'a, O> {
    legs: Option<Arc<Legs>>,
    waiting: Vec<VecDeque<RecordBatch>>,
    inner: &'a mut O,
}

pub(super) fn join<'a, O>(legs: &Option<Arc<Legs>>, inner: &'a mut O) -> Join<'a, O> {
    let waiting = legs.iter().flat_map(|l| &l.ports).map(|_| VecDeque::new()).collect();
    Join { legs: legs.clone(), waiting, inner }
}

impl<O: Output> Output for Join<'_, O> {
    fn consumed(&mut self) -> Option<&mut Option<crate::IteratorPositions>> {
        self.inner.consumed()
    }
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.inner.missing()
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        let Some(legs) = &self.legs else { return self.inner.emit(item).await };
        if item.batch.num_rows() == 0 {
            return Ok(());
        }
        let port = item.port.ok_or(Error::PlanStale)?;
        let i = legs.ports.iter().position(|(name, _)| *name == port).ok_or(Error::PlanStale)?;
        self.waiting[i].push_back(item.batch);
        while let Some(rows) = self.waiting.iter().map(|w| w.front().map_or(0, RecordBatch::num_rows)).min()
            && rows > 0
        {
            let mut columns = Vec::with_capacity(legs.row.fields.len());
            for waiting in &mut self.waiting {
                let batch = waiting.pop_front().ok_or(Error::PlanStale)?;
                columns.extend(batch.slice(0, rows).columns().iter().cloned());
                if batch.num_rows() > rows {
                    waiting.push_front(batch.slice(rows, batch.num_rows() - rows));
                }
            }
            let batch = RecordBatch::try_new(legs.row.clone(), columns).map_err(runtime)?;
            self.inner.emit(Emission { group: None, port: None, parent: None, batch }).await?;
        }
        Ok(())
    }
}

/// Emit the columns of each port on their own.
pub(super) struct Split<'a, O> {
    legs: Option<Arc<Legs>>,
    inner: &'a mut O,
}

pub(super) fn split<'a, O>(legs: &Option<Arc<Legs>>, inner: &'a mut O) -> Split<'a, O> {
    Split { legs: legs.clone(), inner }
}

impl<O: Output> Output for Split<'_, O> {
    /// The sink counts the rows of every port.
    fn reused(&mut self, rows: u64) {
        self.inner.reused(rows * self.legs.as_ref().map_or(1, |l| l.ports.len() as u64));
    }
    fn consumed(&mut self) -> Option<&mut Option<crate::IteratorPositions>> {
        self.inner.consumed()
    }
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.inner.missing()
    }
    fn retains(&mut self, bytes: usize) -> bool {
        self.inner.retains(bytes)
    }
    async fn emit(&mut self, item: Emission) -> Result<()> {
        let Some(legs) = &self.legs else { return self.inner.emit(item).await };
        let mut columns = item.batch.columns();
        for (port, schema) in &legs.ports {
            let (own, rest) = columns.split_at_checked(schema.fields.len()).ok_or(Error::PlanStale)?;
            columns = rest;
            let batch = RecordBatch::try_new(schema.clone(), own.to_vec()).map_err(runtime)?;
            self.inner.emit(Emission { group: None, port: Some(port.clone()), parent: None, batch }).await?;
        }
        Ok(())
    }
}
