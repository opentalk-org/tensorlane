//! Only the generated main uses this API. Binding and closure stay in the
//! adapter, so user functions receive their ordinary Rust values.
use crate::{Input, groups::Layout, input::Link, ipc};
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use serde_json::{Value as Json, json};
use std::io::{self, Error, Result};
use std::ops::Range;
use std::os::unix::net::UnixStream;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub trait Value: Sized {
    const NULLABLE: bool;
    fn read(array: &dyn Array, i: usize) -> Result<Self>;
    fn array(rows: Vec<Self>) -> ArrayRef;
    fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

macro_rules! values {
    ($ty:ty, $array:ty $(,$size:expr)?) => {
        impl Value for $ty {
            const NULLABLE: bool = false;
            $(fn bytes(&self)->usize { $size(self) })?
            fn read(array: &dyn Array, i: usize) -> Result<Self> {
                let col = array
                    .as_any()
                    .downcast_ref::<$array>()
                    .ok_or_else(|| Error::other("unexpected input type"))?;
                if col.is_null(i) {
                    return Err(Error::other("unexpected null input"));
                }
                Ok(col.value(i).to_owned())
            }
            fn array(rows: Vec<Self>) -> ArrayRef {
                Arc::new(<$array>::from(rows))
            }
        }
        impl Value for Option<$ty> {
            const NULLABLE: bool = true;
            fn read(array: &dyn Array, i: usize) -> Result<Self> {
                if array.is_null(i) { Ok(None) } else { <$ty>::read(array, i).map(Some) }
            }
            fn array(rows: Vec<Self>) -> ArrayRef {
                Arc::new(<$array>::from(rows))
            }
            fn bytes(&self) -> usize {
                self.as_ref().map_or(1, Value::bytes)
            }
        }
    };
}
values!(i64, Int64Array);
values!(bool, BooleanArray);
values!(f64, Float64Array);
values!(String, StringArray, String::len);

impl<T: Value> Value for Vec<T> {
    const NULLABLE: bool = false;
    fn read(array: &dyn Array, i: usize) -> Result<Self> {
        let array = array
            .as_any()
            .downcast_ref::<arrow_array::ListArray>()
            .ok_or_else(|| Error::other("expected list cell"))?;
        if array.is_null(i) {
            return Err(Error::other("unexpected null list"));
        }
        let items = array.value(i);
        (0..items.len()).map(|j| T::read(&items, j)).collect()
    }
    fn array(rows: Vec<Self>) -> ArrayRef {
        let offsets = arrow_buffer::OffsetBuffer::from_lengths(rows.iter().map(Vec::len));
        let items = T::array(rows.into_iter().flatten().collect());
        let field = Arc::new(Field::new("item", items.data_type().clone(), T::NULLABLE));
        Arc::new(arrow_array::ListArray::new(field, offsets, items, None))
    }
    fn bytes(&self) -> usize {
        4 + self.iter().map(Value::bytes).sum::<usize>()
    }
}

pub struct Call<'a> {
    control: &'a Json,
    batch: RecordBatch,
    link: &'a Arc<Link>,
    shared: bool,
    layout: Layout,
    sent: Vec<usize>,
    ports: Vec<String>,
}

/// Ordered output fields collected once per frame.
#[derive(Default)]
pub struct Columns {
    fields: Vec<Field>,
    arrays: Vec<ArrayRef>,
}
impl Columns {
    pub fn column<T: Value>(&mut self, name: &str, values: Vec<T>) {
        let array = T::array(values);
        self.fields.push(Field::new(name, array.data_type().clone(), T::NULLABLE));
        self.arrays.push(array);
    }
}

impl Call<'_> {
    pub fn input(&self, position: usize, name: &str, fields: &[&str]) -> Result<Input> {
        Input::open(
            &self.control["kind"]["Compute"]["call"]["args"],
            &self.batch,
            &self.layout,
            self.link,
            position,
            name,
            fields,
        )
    }

    pub fn scalar<T>(
        &mut self,
        mut row: impl FnMut(Range<usize>) -> Result<T>,
        bytes: impl Fn(&T) -> usize,
        pack: impl Fn(&mut [Columns], Vec<T>),
    ) -> Result<()> {
        if self.layout.scoped {
            for i in 0..self.layout.scopes {
                self.flush(0..self.sent.len(), Some(i), vec![row(i..i + 1)?], &pack)?;
            }
            return Ok(());
        }
        let rows = (0..self.layout.scopes).map(|i| row(i..i + 1));
        self.emit(0..self.sent.len(), None, rows, &bytes, &pack)
    }

    pub fn sequence<T, I: IntoIterator<Item = T>>(
        &mut self,
        mut call: impl FnMut(Range<usize>) -> Result<I>,
        bytes: impl Fn(&T) -> usize,
        pack: impl Fn(&mut [Columns], Vec<T>),
    ) -> Result<()> {
        let width = self.layout.width.unwrap_or(1);
        for i in (0..self.layout.scopes).step_by(width) {
            let r = i..self.layout.scopes.min(i.saturating_add(width));
            let out = call(r.clone())?;
            let parent = self.layout.scoped.then_some(i);
            let before = self.sent[0];
            self.emit(0..self.sent.len(), parent, out.into_iter().map(Ok), &bytes, &pack)?;
            if self.layout.width.is_some() && self.sent[0] - before != r.len() {
                return Err(Error::other("expected exactly one result per input"));
            }
        }
        Ok(())
    }

    pub fn independent(&mut self, mut call: impl FnMut(&mut Self, Range<usize>) -> Result<()>) -> Result<()> {
        for i in 0..self.layout.scopes {
            call(self, i..i + 1)?;
        }
        Ok(())
    }

    pub fn leg<T>(
        &mut self,
        index: usize,
        port: usize,
        values: impl Iterator<Item = T>,
        size: impl Fn(&T) -> usize,
        pack: impl Fn(&mut [Columns], Vec<T>),
    ) -> Result<()> {
        self.emit(port..port + 1, self.layout.scoped.then_some(index), values.map(Ok), &size, &pack)
    }

    fn emit<T>(
        &mut self,
        ports: Range<usize>,
        parent: Option<usize>,
        rows: impl Iterator<Item = Result<T>>,
        size: &impl Fn(&T) -> usize,
        pack: &impl Fn(&mut [Columns], Vec<T>),
    ) -> Result<()> {
        let before = self.sent[ports.start];
        // The next user iterator pull may block on a downstream observer.
        let immediate = self.control["kind"]["Compute"]["call"]["output"] == "Iterator";
        let mut pending = Vec::new();
        let mut bytes = 0;
        for row in rows {
            let value = row?;
            bytes += size(&value);
            pending.push(value);
            if immediate || pending.len() == 1024 || bytes >= 8 << 20 {
                self.flush(ports.clone(), parent, std::mem::take(&mut pending), pack)?;
                bytes = 0;
            }
        }
        if !pending.is_empty() || parent.is_some() && self.sent[ports.start] == before {
            self.flush(ports, parent, pending, pack)?
        }
        Ok(())
    }

    fn flush<T>(
        &mut self,
        ports: Range<usize>,
        parent: Option<usize>,
        rows: Vec<T>,
        pack: &impl Fn(&mut [Columns], Vec<T>),
    ) -> Result<()> {
        let mut columns = Vec::with_capacity(ports.len());
        let prefix = match parent {
            Some(parent) => self.layout.prefix(parent, rows.len())?,
            None => Vec::new(),
        };
        for port in ports.clone() {
            let output = &self.control["outputs"][&self.ports[port]];
            let mut leg = Columns::default();
            for (i, key) in prefix.iter().enumerate() {
                let name = output[i]["name"].as_str().ok_or_else(|| Error::other("missing key field"))?;
                leg.fields.push(Field::new(name, key.data_type().clone(), false));
                leg.arrays.push(key.clone());
            }
            columns.push(leg);
        }
        pack(&mut columns, rows);
        for (port, leg) in ports.zip(columns) {
            self.send(port, parent, leg)?;
        }
        Ok(())
    }

    fn send(&mut self, port: usize, parent: Option<usize>, mut columns: Columns) -> Result<()> {
        let name = &self.ports[port];
        let mut metadata = std::collections::HashMap::from([("tl.port".into(), name.clone())]);
        if let Some(parent) = parent {
            metadata.insert("tl.parent".into(), parent.to_string());
            if columns.arrays[0].is_empty() {
                metadata.insert("tl.done".into(), "1".into());
            }
        }
        let output = &self.control["outputs"][name];
        for (i, field) in columns.fields.iter_mut().enumerate() {
            if output[i]["key"] == true {
                field.metadata_mut().insert("tl.key".into(), "true".into());
            }
        }
        let schema = Schema::new_with_metadata(columns.fields, metadata);
        let batch = RecordBatch::try_new(Arc::new(schema), columns.arrays).map_err(Error::other)?;
        ipc::send(&mut self.link.socket.lock().unwrap(), self.shared, &batch)?;
        self.sent[port] += batch.num_rows();
        Ok(())
    }
}

fn next(link: &Arc<Link>, entry: &str, invoke: &impl Fn(&str, &mut Call<'_>) -> Result<()>) -> Result<bool> {
    let Some(op) = ipc::control(&mut link.socket.lock().unwrap())? else { return Ok(false) };
    let compute = &op["kind"]["Compute"];
    let spec = &compute["call"];
    if compute["runtime"] != "Rust" || spec["file"] != entry {
        return Err(Error::other("unexpected Rust operator"));
    }
    let symbol = spec["symbol"].as_str().ok_or_else(|| Error::other("missing Rust symbol"))?;
    let (batch, shared) = ipc::batch(&mut link.socket.lock().unwrap())?;
    let layout = Layout::new(&op, &batch)?;
    let scopes = layout.scopes;
    let names = op["outputs"].as_object().ok_or_else(|| Error::other("missing Rust output ports"))?;
    let ports = if names.contains_key("") {
        vec![String::new()]
    } else {
        (0..names.len()).map(|i| i.to_string()).collect()
    };
    let sent = vec![0; ports.len()];
    let mut call = Call { control: &op, batch, link, shared, layout, sent, ports };
    invoke(symbol, &mut call)?;
    if link.failed.load(Ordering::Relaxed) {
        return Err(Error::other("Rust iterator failure"));
    }
    let rows = call.ports.into_iter().zip(call.sent).collect::<std::collections::HashMap<_, _>>();
    let data = json!({"scopes":scopes,"rows":rows}).to_string();
    ipc::reply(&mut link.socket.lock().unwrap(), b'D', data.as_bytes())?;
    Ok(true)
}

pub fn serve(entry: &str, invoke: impl Fn(&str, &mut Call<'_>) -> Result<()>) -> Result<()> {
    let link = Arc::new(Link {
        socket: std::sync::Mutex::new(UnixStream::from(rustix::io::dup(io::stdin())?)),
        failed: false.into(),
    });
    std::panic::set_hook(Box::new(|_| {}));
    loop {
        let message = match catch_unwind(AssertUnwindSafe(|| next(&link, entry, &invoke))) {
            Ok(Ok(true)) => continue,
            Ok(Ok(false)) => return Ok(()),
            Ok(Err(err)) => err.to_string(),
            Err(err) => err.downcast_ref::<&str>().copied().unwrap_or("Rust worker panic").to_owned(),
        };
        let end = message.floor_char_boundary(message.len().min(32768));
        return ipc::reply(
            &mut link.socket.lock().unwrap_or_else(|e| e.into_inner()),
            b'E',
            &message.as_bytes()[..end],
        );
    }
}
