//! A logical extension is split across immutable ports with the same block
//! membership. Group the optimized projection by producer before opening any
//! reader. Each reader owns at most one current batch here.
use super::{
    InputSchema,
    input::{Input, Reader},
};
use arrow_array::{Int64Array, RecordBatch, builder::StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use futures::{StreamExt, TryStreamExt, future::try_join_all, stream};
use std::sync::Arc;
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_graph::Schema;
use tl_work::{RowParents, RowProvenance, Scan, Writer};

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Aligned {
    rows: u64,
    writers: Option<Arc<Vec<Writer>>>,
    parents: Option<Arc<RowParents>>,
    sources: Vec<(Hash, Schema)>,
    columns: Vec<Option<(usize, usize)>>,
    // Set only when the grant omits whole blocks in lockstep across every
    // source. Each scan then yields at most `rows`, never exactly.
    #[serde(default)]
    subset: bool,
}

impl InputSchema {
    /// A foreign binding must resolve every producer in its own assignment.
    pub fn scope_roots(&mut self, mut scope: impl FnMut(&mut Hash) -> Result<()>) -> Result<()> {
        if let Some(aligned) = &mut self.aligned {
            let layout = Arc::get_mut(aligned).ok_or(Error::PlanStale)?;
            for (root, _) in &mut layout.sources {
                scope(root)?;
            }
        }
        Ok(())
    }

    pub fn bind(binding: tl_work::ReadBinding, visible: Option<u64>) -> Result<(Hash, Self)> {
        let mut schema = Self::stored(binding.fields, binding.rows, &binding.inline)?;
        if !binding.sources.is_empty() {
            schema =
                schema.with_extensions(visible.unwrap_or(binding.rows), binding.sources, binding.columns)?;
        }
        Ok((binding.root, schema))
    }

    /// The virtual writer field consumes the same base positions as an
    /// explicit _pos. No display name is embedded in an artifact.
    pub fn bind_writers(
        mut binding: tl_work::ReadBinding,
        visible: u64,
        writers: Vec<Writer>,
        parents: Option<RowParents>,
    ) -> Result<(Hash, Self)> {
        if binding.sources.is_empty() {
            binding.sources.push((binding.root.clone(), binding.fields.clone()));
            binding.columns.extend((0..binding.fields.len()).map(|i| Some((0, i))));
        }
        let pos = binding.sources[0].1.iter().position(|f| f.name == "_pos").ok_or(Error::PlanStale)?;
        for field in writer_fields(parents.is_some()) {
            let from_id = field.name == "_parent" && matches!(parents, Some(RowParents::Inherited));
            binding.columns.push(Some((0, pos + usize::from(from_id))));
            binding.fields.push(field);
        }
        let (root, mut schema) = Self::bind(binding, Some(visible))?;
        let layout = schema.aligned.as_mut().and_then(Arc::get_mut).ok_or(Error::PlanStale)?;
        layout.writers = Some(Arc::new(writers));
        layout.parents = parents.map(Arc::new);
        Ok((root, schema))
    }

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
        self.aligned =
            Some(Arc::new(Aligned { rows, sources, columns, writers: None, parents: None, subset: false }));
        Ok(self)
    }
}

impl Aligned {
    pub(super) fn root(&self) -> &Hash {
        &self.sources[0].0
    }

    /// The producer and physical user column behind a logical column.
    pub(super) fn physical(&self, logical: usize) -> Option<(&Hash, usize)> {
        let (source, column) = self.columns.get(logical).copied().flatten()?;
        let (root, fields) = self.sources.get(source)?;
        let field = fields.get(column)?;
        tl_graph::system_type(&field.name).is_none().then_some((root, column))
    }

    pub(super) fn allow_subset(&mut self) {
        self.subset = true;
    }

    pub(super) fn sources(&self) -> impl Iterator<Item = &Hash> {
        self.sources.iter().map(|(root, _)| root)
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
        let subset = self.subset;
        Ok(stream::try_unfold(
            (streams, self.rows, projected, self.writers.clone(), self.parents.clone()),
            move |(mut streams, remaining, projected, writers, parents)| async move {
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
                    if let Some(ranges) = &writers
                        && let Some(data) = labels(alias, b.column(*index), ranges, parents.as_deref())?
                    {
                        fields.push(Field::new(alias, DataType::Utf8, alias != "_source"));
                        arrays.push(data);
                        continue;
                    }
                    fields.push(field.as_ref().clone().with_name(alias));
                    arrays.push(b.column(*index).clone());
                }
                let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays)
                    .map_err(|e| Error::Schema(e.to_string()))?;
                Ok(Some((batch, (streams, remaining, projected, writers, parents))))
            },
        )
        .boxed())
    }
}

fn writer_fields(parents: bool) -> Schema {
    let mut fields = Vec::new();
    for name in
        ["_source", "_job", "_call", "_parent", "_cursor"].into_iter().take(if parents { 5 } else { 3 })
    {
        let ty = if name == "_source" {
            tl_graph::TypeSpec::Str
        } else {
            tl_graph::TypeSpec::Nullable(Box::new(tl_graph::TypeSpec::Str))
        };
        fields.push(tl_graph::Field::new(name, ty));
    }
    fields
}

fn labels(
    alias: &str,
    values: &arrow_array::ArrayRef,
    ranges: &[Writer],
    parents: Option<&RowParents>,
) -> Result<Option<arrow_array::ArrayRef>> {
    if !matches!(alias, "_source" | "_job" | "_call" | "_parent" | "_cursor") {
        return Ok(None);
    }
    if alias == "_parent" && matches!(parents, Some(RowParents::Inherited)) {
        return Ok(Some(values.clone()));
    }
    let positions = values.as_any().downcast_ref::<Int64Array>().ok_or(Error::PlanStale)?;
    let mut labels = StringBuilder::new();
    let mut bytes = 16usize << 20;
    for pos in positions {
        let pos = pos.ok_or(Error::PlanStale)? as u64;
        let ordinal;
        let label = match alias {
            "_parent" | "_cursor" => match parents.ok_or(Error::PlanStale)? {
                RowParents::Union(ids) if alias == "_parent" => {
                    Some(ids.get(pos as usize).ok_or(Error::PlanStale)?)
                }
                RowParents::Emitted(ends) => {
                    let i = ends.partition_point(|(end, _)| *end <= pos);
                    let (_, id) = ends.get(i).ok_or(Error::PlanStale)?;
                    if alias == "_parent" {
                        Some(id)
                    } else {
                        let start = if i == 0 { 0 } else { ends[i - 1].0 };
                        ordinal = (pos - start).to_string();
                        Some(&ordinal)
                    }
                }
                _ => None,
            },
            _ => {
                let i = ranges.partition_point(|(end, ..)| *end <= pos);
                let (_, source, job, call) = ranges.get(i).ok_or(Error::PlanStale)?;
                match alias {
                    "_job" => job.as_ref(),
                    "_call" => call.as_ref(),
                    _ => Some(source),
                }
            }
        };
        if let Some(label) = label {
            bytes = bytes
                .checked_sub(label.len())
                .ok_or_else(|| invalid("SQL writer labels exceed batch budget"))?;
            labels.append_value(label);
        } else {
            labels.append_null();
        }
    }
    Ok(Some(Arc::new(labels.finish())))
}

pub(super) fn pipeline(
    mut fields: InputSchema,
    stream: Input,
    proof: RowProvenance,
) -> Result<(InputSchema, Input)> {
    let pos = fields.fields.iter().position(|f| f.name == "_pos").ok_or(Error::PlanStale)?;
    let start = pos + 2; // Insert before a private filter ordinal, if present.
    if fields.fields.get(pos + 1).is_none_or(|f| f.name != "_id") {
        return Err(Error::PlanStale);
    }
    let virtuals = writer_fields(proof.parents.is_some());
    let bound = super::types::bound(&fields)?;
    let mut physical = bound.fields.to_vec();
    physical.splice(start..start, super::types::arrow(&virtuals)?.fields.iter().cloned());
    let target = Arc::new(ArrowSchema::new(physical));
    fields.physical = Some(target.clone());
    fields.fields.splice(start..start, virtuals.iter().cloned());
    let stream = stream
        .map_ok(move |batch| {
            let mut columns = batch.columns().to_vec();
            if columns.len() != bound.fields.len() {
                return Err(Error::PlanStale);
            }
            for (i, field) in virtuals.iter().enumerate() {
                let from_id = field.name == "_parent" && matches!(proof.parents, Some(RowParents::Inherited));
                let input = batch.column(pos + usize::from(from_id));
                let data = labels(&field.name, input, &proof.writers, proof.parents.as_ref())?
                    .ok_or(Error::PlanStale)?;
                columns.insert(start + i, data);
            }
            RecordBatch::try_new(target.clone(), columns).map_err(tl_core::runtime)
        })
        .map(|result| result.and_then(|page| page))
        .boxed();
    Ok((fields, stream))
}
