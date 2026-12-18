//! A logical extension is split across immutable ports with the same block
//! membership. Group the optimized projection by producer before opening any
//! reader. Each reader owns at most one current batch here.
use super::{
    InputSchema,
    input::{Input, Reader},
};
use arrow_array::RecordBatch;
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use futures::{StreamExt, TryStreamExt, future::try_join_all, stream};
use std::sync::Arc;
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::Schema;
use tl_work::Scan;

pub(super) struct Aligned {
    rows: u64,
    sources: Vec<(Hash, Schema)>,
    columns: Vec<Option<(usize, usize)>>,
}

impl InputSchema {
    /// Source zero supplies row metadata and count. A missing physical
    /// column is unavailable, never a request to substitute its parent.
    pub fn with_extensions(
        mut self,
        rows: u64,
        sources: Vec<(Hash, Schema)>,
        columns: Vec<Option<(usize, usize)>>,
    ) -> Result<Self> {
        if sources.is_empty()
            || columns.len() != self.fields.len()
            || sources.iter().any(|(root, _)| root.is_empty())
        {
            return Err(invalid("invalid extended SQL binding"));
        }
        self.aligned = Some(Arc::new(Aligned { rows, sources, columns }));
        Ok(self)
    }
}

impl Aligned {
    pub(super) fn root(&self) -> &Hash {
        &self.sources[0].0
    }

    pub(super) fn open(&self, schema: &SchemaRef, requested: &[usize], read: &Reader) -> Result<Input> {
        if requested.is_empty() {
            return Ok(read(Scan { root: self.root(), schema: &self.sources[0].1, projection: &[] }));
        }
        let mut groups = Map::new();
        let mut selectors = Map::new();
        let mut inputs = Vec::<(usize, Vec<usize>)>::new();
        let mut projected = Vec::new();
        for (i, &logical) in requested.iter().enumerate() {
            let (source, column) = self.columns.get(logical).copied().flatten().ok_or_else(|| {
                Error::VersionGone(format!("unavailable column {}", schema.field(i).name()))
            })?;
            let physical = self
                .sources
                .get(source)
                .and_then(|(_, fields)| fields.get(column))
                .ok_or(Error::PlanStale)?;
            let slot = *groups.entry(source).or_insert_with(|| {
                inputs.push((source, Vec::new()));
                inputs.len() - 1
            });
            let projection = &mut inputs[slot].1;
            let index = *selectors.entry((source, column)).or_insert_with(|| {
                projection.push(column);
                projection.len() - 1
            });
            projected.push((slot, index, physical.name.clone(), schema.field(i).name().clone()));
        }
        let streams = inputs
            .iter()
            .map(|(index, projection)| {
                let (root, fields) = &self.sources[*index];
                (read(Scan { root, schema: fields, projection }), projection.len())
            })
            .collect::<Vec<_>>();
        Ok(stream::try_unfold(
            (streams, self.rows, projected),
            |(mut streams, remaining, projected)| async move {
                let batches = try_join_all(streams.iter_mut().map(|(s, width)| async move {
                    let batch = s.try_next().await?;
                    if batch.as_ref().is_some_and(|b| b.num_columns() != *width) {
                        return Err(Error::PlanStale);
                    }
                    Ok(batch)
                }))
                .await?;
                if batches.iter().all(Option::is_none) && remaining == 0 {
                    return Ok(None);
                }
                let batches = batches.into_iter().collect::<Option<Vec<_>>>().ok_or(Error::PlanStale)?;
                let n = batches[0].num_rows();
                if n == 0 || batches.iter().any(|b| b.num_rows() != n) {
                    return Err(Error::PlanStale);
                }
                let remaining = remaining.checked_sub(n as u64).ok_or(Error::PlanStale)?;
                let mut fields = Vec::with_capacity(projected.len());
                let mut arrays = Vec::with_capacity(projected.len());
                for (slot, index, name, alias) in projected.iter() {
                    let b = &batches[*slot];
                    let field = b
                        .schema_ref()
                        .fields()
                        .get(*index)
                        .filter(|f| f.name() == name)
                        .ok_or(Error::PlanStale)?;
                    fields.push(field.as_ref().clone().with_name(alias));
                    arrays.push(b.column(*index).clone());
                }
                let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays)
                    .map_err(|e| Error::Schema(e.to_string()))?;
                Ok(Some((batch, (streams, remaining, projected))))
            },
        )
        .boxed())
    }
}
