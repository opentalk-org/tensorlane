//! A logical extension is split across immutable ports with the same block
//! membership. Group the optimized projection by producer before opening any
//! reader. Each reader owns at most one current batch here.
use super::{Input, Reader};
use crate::{InputSchema, RowProvenance, Scan, schema::types};
use arrow_array::RecordBatch;
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use futures::{StreamExt, TryStreamExt, future::try_join_all, stream};
use std::sync::Arc;
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::Schema;

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct Aligned {
    rows: u64,
    provenance: Option<Arc<RowProvenance>>,
    sources: Vec<(Hash, Schema)>,
    columns: Vec<Option<(usize, usize)>>,
    // Set only when the reader omits whole blocks in lockstep across every
    // source. Each scan then yields at most `rows`, never exactly.
    #[serde(default)]
    subset: bool,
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
        self.aligned = Some(Arc::new(Aligned { rows, sources, columns, provenance: None, subset: false }));
        Ok(self)
    }

    /// Expose the virtual writer and parent columns of a stored table. They
    /// consume the same base positions as an explicit `_pos`. No display name
    /// is embedded in an artifact. `rows` counts the visible rows of `root`.
    pub fn with_provenance(
        mut self,
        root: &Hash,
        rows: u64,
        proof: impl Into<Arc<RowProvenance>>,
    ) -> Result<Self> {
        let proof = proof.into();
        if self.aligned.is_none() {
            let columns = (0..self.fields.len()).map(|i| Some((0, i))).collect();
            let source = vec![(root.clone(), self.fields.clone())];
            self = self.with_extensions(rows, source, columns)?;
        }
        let layout = self.aligned.as_mut().and_then(Arc::get_mut).ok_or(Error::PlanStale)?;
        if layout.root() != root || layout.rows != rows || layout.provenance.is_some() {
            return Err(Error::PlanStale);
        }
        let pos = proof.position(&layout.sources[0].1)?;
        let virtuals = proof.columns();
        for field in &virtuals {
            layout.columns.push(Some((0, pos + proof.input(&field.name))));
        }
        if let Some(physical) = &mut self.physical {
            let mut fields = physical.fields.to_vec();
            fields.extend(types::arrow(&virtuals)?.fields.iter().cloned());
            *physical = Arc::new(ArrowSchema::new_with_metadata(fields, physical.metadata.clone()));
        }
        self.fields.extend(virtuals);
        layout.provenance = Some(proof);
        Ok(self)
    }
}

impl Aligned {
    pub(crate) fn root(&self) -> &Hash {
        &self.sources[0].0
    }

    /// The producer and physical user column behind a logical column.
    pub(crate) fn physical(&self, logical: usize) -> Option<(&Hash, usize)> {
        let (source, column) = self.columns.get(logical).copied().flatten()?;
        let (root, fields) = self.sources.get(source)?;
        let field = fields.get(column)?;
        tl_graph::system_type(&field.name).is_none().then_some((root, column))
    }

    pub(crate) fn allow_subset(&mut self) {
        self.subset = true;
    }

    pub(crate) fn sources(&self) -> impl Iterator<Item = &Hash> {
        self.sources.iter().map(|(root, _)| root)
    }

    pub(crate) fn open(&self, schema: &SchemaRef, requested: &[usize], read: &Reader) -> Result<Input> {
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
        let subset = self.subset;
        Ok(stream::try_unfold(
            (streams, self.rows, projected, self.provenance.clone()),
            move |(mut streams, remaining, projected, provenance)| async move {
                let batches = try_join_all(streams.iter_mut().map(|(s, width)| async move {
                    let batch = s.try_next().await?;
                    if batch.as_ref().is_some_and(|b| b.num_columns() != *width) {
                        return Err(Error::PlanStale);
                    }
                    Ok(batch)
                }))
                .await?;
                if batches.iter().all(Option::is_none) && (remaining == 0 || subset) {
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
                    if let Some(proof) = &provenance
                        && let Some((field, data)) = proof.labels(alias, b.column(*index))?
                    {
                        fields.push(field);
                        arrays.push(data);
                        continue;
                    }
                    fields.push(field.as_ref().clone().with_name(alias));
                    arrays.push(b.column(*index).clone());
                }
                let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays)
                    .map_err(|e| Error::Schema(e.to_string()))?;
                Ok(Some((batch, (streams, remaining, projected, provenance))))
            },
        )
        .boxed())
    }
}
