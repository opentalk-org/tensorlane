//! Render the virtual system columns of an input from its writer lineage.
use crate::{InputSchema, RowParents, RowProvenance, schema::types};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, builder::StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field as Column, Schema as ArrowSchema};
use std::sync::Arc;
use tl_core::{Error, Result, invalid, runtime};
use tl_graph::{Field, Schema, TypeSpec};

/// The most label text that one batch can add.
const LABELS: usize = 16 << 20;

impl RowProvenance {
    /// The columns that this evidence can answer.
    pub(super) fn columns(&self) -> Schema {
        let names = ["_source", "_job", "_call", "_parent", "_cursor"];
        let known = if self.parents.is_some() { 5 } else { 3 };
        let field = |name| match name {
            "_source" => Field::new(name, TypeSpec::Str),
            name => Field::new(name, TypeSpec::Nullable(Box::new(TypeSpec::Str))),
        };
        names.into_iter().take(known).map(field).collect()
    }

    /// The stored column a label is computed from: 0 for `_pos`, 1 for the
    /// `_id` that follows it.
    pub(super) fn input(&self, name: &str) -> usize {
        usize::from(name == "_parent" && matches!(self.parents, Some(RowParents::Inherited)))
    }

    /// A virtual column, or None for any other name.
    pub(super) fn labels(&self, name: &str, values: &ArrayRef) -> Result<Option<(Column, ArrayRef)>> {
        if !matches!(name, "_source" | "_job" | "_call" | "_parent" | "_cursor") {
            return Ok(None);
        }
        if self.input(name) == 1 {
            return Ok(Some((Column::new(name, DataType::Utf8, true), values.clone())));
        }
        let positions = values.as_any().downcast_ref::<Int64Array>().ok_or(Error::PlanStale)?;
        let mut labels = StringBuilder::new();
        let mut bytes = LABELS;
        for pos in positions {
            let pos = u64::try_from(pos.ok_or(Error::PlanStale)?).map_err(|_| Error::PlanStale)?;
            let ordinal;
            let label = match name {
                "_parent" | "_cursor" => match self.parents.as_ref().ok_or(Error::PlanStale)? {
                    RowParents::Union(ids) if name == "_parent" => {
                        let row = usize::try_from(pos).map_err(runtime)?;
                        Some(ids.get(row).ok_or(Error::PlanStale)?)
                    }
                    RowParents::Emitted(ends) => {
                        let i = ends.partition_point(|(end, _)| *end <= pos);
                        let (_, id) = ends.get(i).ok_or(Error::PlanStale)?;
                        if name == "_parent" {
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
                    let i = self.writers.partition_point(|(end, ..)| *end <= pos);
                    let (_, source, job, call) = self.writers.get(i).ok_or(Error::PlanStale)?;
                    match name {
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
        let field = Column::new(name, DataType::Utf8, name != "_source");
        Ok(Some((field, Arc::new(labels.finish()))))
    }

    /// Where `_pos` is. An inherited parent reads the `_id` right behind it.
    pub(super) fn position(&self, fields: &[Field]) -> Result<usize> {
        let pos = fields.iter().position(|f| f.name == "_pos").ok_or(Error::PlanStale)?;
        let inherited = matches!(self.parents, Some(RowParents::Inherited));
        if inherited && fields.get(pos + 1).is_none_or(|f| f.name != "_id") {
            return Err(Error::PlanStale);
        }
        Ok(pos)
    }
}

/// The virtual columns of an ordered pipeline input. Only a scan that
/// projects one renders it, from the stored column behind it.
pub(crate) struct Virtuals {
    proof: Arc<RowProvenance>,
    pos: usize,
    first: usize,
    names: Vec<String>,
}

impl Virtuals {
    /// Declare the columns that `proof` answers. They follow `_pos` and `_id`,
    /// before a private filter ordinal if there is one.
    pub fn declare(proof: Arc<RowProvenance>, fields: &mut InputSchema) -> Result<Self> {
        let pos = proof.position(&fields.fields)?;
        let first = pos + 2;
        if fields.fields.get(pos + 1).is_none_or(|f| f.name != "_id") {
            return Err(Error::PlanStale);
        }
        let virtuals = proof.columns();
        let mut physical = types::bound(fields)?.fields.to_vec();
        physical.splice(first..first, types::arrow(&virtuals)?.fields.iter().cloned());
        fields.physical = Some(Arc::new(ArrowSchema::new(physical)));
        fields.fields.splice(first..first, virtuals.iter().cloned());
        Ok(Self { proof, pos, first, names: virtuals.into_iter().map(|f| f.name).collect() })
    }

    fn name(&self, column: usize) -> Option<&String> {
        self.names.get(column.checked_sub(self.first)?)
    }

    /// The column of the stream that a column of the table is computed from.
    pub fn source(&self, column: usize) -> usize {
        match self.name(column) {
            Some(name) => self.pos + self.proof.input(name),
            None if column < self.first => column,
            None => column - self.names.len(),
        }
    }

    /// The table's `columns` from a page that holds the source of each at `inputs`.
    pub fn page(&self, page: &RecordBatch, columns: &[usize], inputs: &[usize]) -> Result<RecordBatch> {
        let mut fields = Vec::with_capacity(columns.len());
        let mut arrays = Vec::with_capacity(columns.len());
        for (&column, &input) in columns.iter().zip(inputs) {
            let values = page.columns().get(input).ok_or(Error::PlanStale)?;
            let (field, array) = match self.name(column) {
                Some(name) => self.proof.labels(name, values)?.ok_or(Error::PlanStale)?,
                None => (page.schema_ref().field(input).clone(), values.clone()),
            };
            fields.push(field);
            arrays.push(array);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(page.num_rows()));
        RecordBatch::try_new_with_options(Arc::new(ArrowSchema::new(fields)), arrays, &options)
            .map_err(runtime)
    }
}
