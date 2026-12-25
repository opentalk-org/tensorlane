//! A projected Rust argument may read a finite ordered selection or pull
//! independent Arrow pages. A record's columns always advance together.
use crate::{
    Value,
    groups::{Layout, Members},
    ipc,
};
use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use serde_json::Value as Json;
use std::collections::{BTreeMap, HashMap};
use std::io::{Error, Result};
use std::ops::Range;
use std::os::unix::net::UnixStream;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

pub(super) struct Link {
    pub socket: Mutex<UnixStream>,
    pub failed: AtomicBool,
    /// Rows the call took from each pulled input, and whether it saw the end.
    /// Only a call that can be repeated reports them.
    pub positions: Mutex<BTreeMap<String, (usize, bool)>>,
}

impl Link {
    /// Tell the node what the call consumed. A terminal follows.
    pub fn report(&self) -> Result<()> {
        let positions = std::mem::take(&mut *self.positions.lock().unwrap_or_else(|e| e.into_inner()));
        if positions.is_empty() {
            return Ok(());
        }
        let rows = serde_json::to_vec(&positions.into_iter().collect::<Vec<_>>())?;
        ipc::reply(&mut self.socket.lock().unwrap_or_else(|e| e.into_inner()), b'K', &rows)
    }
}

#[derive(Clone)]
pub struct Input {
    names: Vec<String>,
    variant: String,
    columns: Vec<Source>,
    cell: bool,
    members: Members,
    pull: Option<String>,
    link: Arc<Link>,
}

fn missing() -> Error {
    Error::other("missing projected Rust input")
}

// Bind constants and inline list/record constructors once. A constructor
// can combine shared values with columns from the current input row.
#[derive(Clone)]
pub enum Source {
    Column(ArrayRef, bool, Option<Vec<usize>>),
    Null,
    List(Vec<Source>),
    Record(HashMap<String, Source>),
}

pub(super) fn tensor_shape(metadata: &str) -> Result<Vec<usize>> {
    serde_json::from_str::<Vec<String>>(metadata)?
        .iter()
        .skip(1)
        .map(|n| n.parse().map_err(Error::other))
        .collect()
}

// SQL preserves shape on the logical type tag. Stored and generated
// worker fields expose the same dimensions directly.
pub(super) fn field_shape(field: &arrow_schema::Field) -> Result<Option<Vec<usize>>> {
    if let Some(shape) = field.metadata().get("tl.tensor") {
        return tensor_shape(shape).map(Some);
    }
    let Some(tag) = field.metadata().get("tensorlane.type") else { return Ok(None) };
    let ty: Json = serde_json::from_str(tag)?;
    ty.get("Tensor").map(|shape| tensor_shape(&shape.to_string())).transpose()
}

impl Source {
    fn column(name: &str, batch: &RecordBatch, shared: bool) -> Result<Self> {
        let index = batch.schema_ref().index_of(name).map_err(Error::other)?;
        let field = batch.schema_ref().field(index);
        let dims = field_shape(field)?;
        Ok(Self::Column(batch.column(index).clone(), shared, dims))
    }

    fn bind(arg: &Json, batch: &RecordBatch) -> Result<Self> {
        if let Some(tensor) = arg.get("Tensor") {
            return Self::tensor(tensor);
        }
        if let Some(literal) = arg["Literal"].as_str() {
            let array: ArrayRef = match serde_json::from_str(literal).map_err(|_| missing())? {
                Json::Null => return Ok(Self::Null),
                Json::Bool(v) => Arc::new(BooleanArray::from(vec![v])),
                Json::String(v) => Arc::new(StringArray::from(vec![v])),
                Json::Number(v) => {
                    if let Some(x) = v.as_i64() {
                        Arc::new(Int64Array::from(vec![x]))
                    } else {
                        Arc::new(Float64Array::from(vec![v.as_f64().ok_or_else(missing)?]))
                    }
                }
                _ => return Err(missing()),
            };
            return Ok(Self::Column(array, true, None));
        }
        if let Some(items) = arg["List"].as_array() {
            return Ok(Self::List(items.iter().map(|item| Self::bind(item, batch)).collect::<Result<_>>()?));
        }
        let input = &arg["Input"];
        let value = &input["value"];
        let shared = input["delivery"] == "Value";
        let column = |slot: &Json| Self::column(slot.as_str().ok_or_else(missing)?, batch, shared);
        if let Some(slot) = value.get("Slot") {
            return column(slot);
        }
        let fields = arg.get("Record").unwrap_or(&value["Record"])[1].as_object().ok_or_else(missing)?;
        Ok(Self::Record(
            fields
                .iter()
                .map(|(name, item)| {
                    let source = if item.is_string() { column(item)? } else { Self::bind(item, batch)? };
                    Ok((name.clone(), source))
                })
                .collect::<Result<_>>()?,
        ))
    }

    pub(super) fn read<T: Value>(&self, row: usize) -> Result<T> {
        let Self::Column(array, shared, dims) = self else { return T::construct(self, row) };
        let i = if *shared { 0 } else { row };
        if i >= array.len() {
            return Err(Error::other("incomplete input"));
        }
        T::read_field(array, i, dims.as_deref())
    }
}

fn bind(names: &[String], batch: &RecordBatch, shared: bool) -> Result<Vec<Source>> {
    names.iter().map(|name| Source::column(name, batch, shared)).collect()
}

impl Input {
    pub(super) fn open(
        arg: &Json,
        batch: &RecordBatch,
        layout: &Layout,
        link: &Arc<Link>,
        slot: String,
        variants: &[(&str, &[&str])],
    ) -> Result<Self> {
        let Some(input) = arg.get("Input") else {
            return Ok(Self {
                names: Vec::new(),
                variant: arg["Record"][0].as_str().unwrap_or_default().into(),
                columns: vec![Source::bind(arg, batch)?],
                cell: true,
                members: Members::Batch,
                pull: None,
                link: link.clone(),
            });
        };
        let value = &input["value"];
        let variant = value["Record"][0].as_str().unwrap_or_default();
        let cell = matches!(input["delivery"].as_str(), Some("Row" | "Value" | "Latest"));
        let names = if value.get("Slot").is_some() {
            vec![value["Slot"].as_str().ok_or_else(missing)?.to_owned()]
        } else {
            let (_, fields) = variants.iter().find(|(name, _)| *name == variant).ok_or_else(missing)?;
            fields
                .iter()
                .map(|field| value["Record"][1][*field].as_str().map(str::to_string).ok_or_else(missing))
                .collect::<Result<_>>()?
        };
        let pull = layout.live.contains(&slot).then_some(slot);
        Ok(Self {
            columns: bind(&names, batch, matches!(input["delivery"].as_str(), Some("Value" | "Latest")))?,
            names,
            variant: variant.to_owned(),
            cell,
            members: if pull.is_some() { Members::All(0) } else { layout.members(input)? },
            pull,
            link: link.clone(),
        })
    }

    pub(super) fn projected_record(&self) -> bool {
        !self.names.is_empty() && !self.variant.is_empty()
    }

    pub fn variant(&self) -> &str {
        &self.variant
    }

    pub fn get<T: Value>(&self, column: usize, row: usize) -> Result<T> {
        self.columns.get(column).ok_or_else(missing)?.read(row)
    }

    pub fn list<T: Value>(&self, rows: Range<usize>) -> Result<Vec<T>> {
        self.record_list(rows, |input, index| input.get(0, index))
    }

    pub fn record_list<T: Value>(
        &self,
        rows: Range<usize>,
        read: impl FnMut(&Self, usize) -> Result<T>,
    ) -> Result<Vec<T>> {
        if self.cell {
            return self.get(0, rows.start);
        }
        self.group(rows, read)
    }

    pub fn group<T>(
        &self,
        rows: Range<usize>,
        mut read: impl FnMut(&Self, usize) -> Result<T>,
    ) -> Result<Vec<T>> {
        self.members.positions(rows).map(|row| read(self, row)).collect()
    }

    fn advance(&mut self, slot: &str) -> Result<Range<usize>> {
        let mut socket = self.link.socket.lock().map_err(|_| missing())?;
        ipc::reply(&mut socket, b'I', slot.as_bytes())?;
        let (page, _) = ipc::batch(&mut socket)?;
        let more = page.schema_ref().metadata().contains_key("tl.more");
        self.columns = bind(&self.names, &page, false)?;
        if more {
            self.pull = Some(slot.to_owned());
        } else if page.num_rows() != 0 {
            return Err(Error::other("missing final empty iterator page"));
        }
        Ok(0..page.num_rows())
    }

    pub fn iter<T, F: FnMut(&Self, usize) -> Result<T>>(
        &self,
        rows: Range<usize>,
        mut read: F,
    ) -> impl Iterator<Item = T> + use<T, F> {
        let mut input = self.clone();
        let mut initial = self.members.positions(rows);
        let mut page = 0..0;
        let mut next = move || -> Result<Option<T>> {
            loop {
                if let Some(i) = initial.next().or_else(|| page.next()) {
                    // Send iterators can be pulled on a user thread.
                    return crate::blob::invoke(&input.link, || read(&input, i)).map(Some);
                }
                let Some(slot) = input.pull.take() else { return Ok(None) };
                page = input.advance(&slot)?;
            }
        };
        let (link, slot) = (self.link.clone(), self.pull.clone());
        std::iter::from_fn(move || {
            let value = next().unwrap_or_else(|_| {
                // The declared iterator yields T, with no error variant. A caught
                // panic cannot turn a failed input into a successful terminal.
                link.failed.store(true, Ordering::Relaxed);
                panic!("Rust worker iterator input failed")
            });
            if let Some(slot) = &slot
                && let Some((rows, ended)) = link.positions.lock().unwrap().get_mut(slot)
            {
                *rows += usize::from(value.is_some());
                *ended = value.is_none();
            }
            value
        })
    }
}
