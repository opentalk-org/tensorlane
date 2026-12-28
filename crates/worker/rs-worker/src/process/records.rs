//! Struct cells use the generated record's field order on both sides.
//! The derive keeps the field types generic so ordinary Record conversions
//! remain available even for records containing non-worker Rust types.
use super::{Call, Columns, Encoding, Value};
use crate::{Input, Record, input::Source};
use arrow_array::{Array, ArrayRef, StructArray};
use arrow_buffer::NullBufferBuilder;
use std::io::{Error, Result};
use std::sync::Arc;

pub enum Row<'a> {
    Nested(&'a StructArray, usize),
    Projected(&'a Input, usize),
    Constructed(&'a std::collections::HashMap<String, Source>, &'static [&'static str], usize),
}
impl Row<'_> {
    pub fn field<T: Value>(&self, column: usize) -> Result<T> {
        match self {
            Self::Nested(data, i) => T::read(data.column(column), *i),
            Self::Projected(input, i) => input.get(column, *i),
            Self::Constructed(fields, names, i) => {
                fields.get(names[column]).ok_or_else(|| Error::other("missing field"))?.read(*i)
            }
        }
    }
}

pub trait Borrow<'a, Fields> {
    fn borrow_fields(&'a self) -> Fields;
}

pub trait Nested<Fields>: Record {
    fn read_record(row: Row<'_>) -> Result<Self>;
    fn write_records(rows: impl ExactSizeIterator<Item = Option<Self>>, out: &mut Columns) -> Result<()>;
    fn record_bytes(&self) -> usize;
}

impl Columns<'_> {
    pub fn record<R: Nested<<R as Record>::Fields>>(&mut self, rows: Vec<R>) -> Result<()> {
        R::write_records(rows.into_iter().map(Some), self)
    }

    pub fn hidden<T: Value>(&self, column: usize, rows: usize) -> Result<T> {
        T::hidden(&self.output[column], rows)
    }
}

fn encode<R: Nested<<R as Record>::Fields>>(
    rows: impl ExactSizeIterator<Item = Option<R>>,
    ty: &Encoding,
) -> Result<ArrayRef> {
    let Encoding::Record { columns, keys } = ty else { return Err(Error::other("expected a Rust record")) };
    if R::FIELD_NAMES.len() != columns.len() {
        return Err(Error::other("wrong Rust record width"));
    }
    let mut valid = NullBufferBuilder::new(rows.len());
    let mut output = Columns::new(columns);
    R::write_records(rows.inspect(|row| valid.append(row.is_some())), &mut output)?;
    for (field, key) in output.fields.iter_mut().zip(keys) {
        if *key {
            field.metadata_mut().insert("tl.key".into(), "true".into());
        }
    }
    let data =
        StructArray::try_new(output.fields.into(), output.arrays, valid.finish()).map_err(Error::other)?;
    Ok(Arc::new(data))
}

impl<R: Nested<<R as Record>::Fields>> Value for R {
    const NULLABLE: bool = false;

    fn construct(source: &Source, row: usize) -> Result<Self> {
        let Source::Record(fields) = source else { return Err(Error::other("expected Rust record")) };
        R::read_record(Row::Constructed(fields, R::FIELD_NAMES, row))
    }
    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        let data = array
            .as_any()
            .downcast_ref::<StructArray>()
            .filter(|data| data.is_valid(i) && data.num_columns() == R::FIELD_NAMES.len())
            .ok_or_else(|| Error::other("invalid Rust record input"))?;
        R::read_record(Row::Nested(data, i))
    }
    fn array(rows: Vec<Self>, ty: &Encoding) -> Result<ArrayRef> {
        encode(rows.into_iter().map(Some), ty)
    }
    fn nullable(rows: Vec<Option<Self>>, ty: &Encoding) -> Result<ArrayRef> {
        encode(rows.into_iter(), ty)
    }
    fn heap_bytes(&self) -> usize {
        self.record_bytes()
    }
}

impl Input {
    pub fn record<R: Nested<<R as Record>::Fields>>(&self, index: usize) -> Result<R> {
        if self.projected_record() { R::read_record(Row::Projected(self, index)) } else { self.get(0, index) }
    }
}

pub trait Route: Sized {
    fn read(input: &Input, index: usize) -> Result<Self>;
    fn bytes(&self) -> usize;
    fn emit(row: Option<Self>, call: &mut Call<'_>, index: usize) -> Result<()>;
}

impl Call<'_> {
    pub fn route<R: Nested<<R as Record>::Fields>>(
        &mut self,
        index: usize,
        name: &str,
        row: Option<R>,
    ) -> Result<()> {
        let port =
            self.ports.iter().position(|p| p == name).ok_or_else(|| Error::other("unknown Rust port"))?;
        self.leg(index, port, row.into_iter(), Value::heap_bytes, |cols, rows| cols[0].record(rows))
    }

    // One empty leg closes an empty expansion. Nonempty expansions keep
    // declaration-independent emission order across port changes.
    pub fn routes<R: Route>(
        &mut self,
        index: usize,
        values: impl IntoIterator<Item = Result<R>>,
    ) -> Result<()> {
        let mut empty = true;
        for value in values {
            R::emit(Some(value?), self, index)?;
            empty = false;
        }
        if empty {
            R::emit(None, self, index)?;
        }
        Ok(())
    }
}
