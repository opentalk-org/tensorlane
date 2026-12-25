//! Only the generated main uses this API. Binding and closure stay in the
//! adapter, so user functions receive their ordinary Rust values.
mod batches;
pub(crate) mod columns;
mod failures;
pub(super) mod records;
mod tensor;
mod time;
use columns::Encoding;
pub use columns::{Columns, Value};
#[cfg(test)]
#[path = "process/tests/session.rs"]
mod session;
#[cfg(test)]
#[path = "process/tests/tensors.rs"]
mod tensors;
use crate::{Input, groups::Layout, input::Link, ipc};
use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use serde_json::{Value as Json, json};
use std::io::{self, Error, Result};
use std::ops::Range;
use std::os::unix::net::UnixStream;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub struct Call<'a> {
    transport: Option<std::time::Duration>,
    control: &'a Json,
    batch: RecordBatch,
    link: &'a Arc<Link>,
    shared: bool,
    layout: Layout,
    sent: Vec<usize>,
    failures: failures::Failures,
    ports: &'a [String],
    encodings: &'a [Vec<Encoding>],
}

impl Call<'_> {
    pub fn input(
        &self,
        position: usize,
        name: &str,
        path: &[usize],
        fields: &[(&str, &[&str])],
    ) -> Result<Input> {
        let args = &self.control["kind"]["Compute"]["call"]["args"];
        let mut slot = format!("pos:{position}");
        if args.get(&slot).is_none() {
            slot = format!("kw:{name}");
        }
        let mut arg = &args[&slot];
        for &i in path {
            arg = &arg["Tuple"][i];
        }
        Input::open(arg, &self.batch, &self.layout, self.link, slot, fields)
    }

    pub fn scalar<T>(
        &mut self,
        mut row: impl FnMut(Range<usize>) -> Result<T>,
        bytes: impl Fn(&T) -> usize,
        pack: impl Fn(&mut [Columns], Vec<T>) -> Result<()>,
    ) -> Result<()> {
        if self.layout.scoped {
            for i in 0..self.layout.scopes {
                self.flush(0..self.sent.len(), Some(i), vec![row(i..i + 1)?], &pack)?;
            }
            return Ok(());
        }
        let scopes = 0..self.layout.scopes;
        if self.retains() {
            let mut failures = std::mem::take(&mut self.failures);
            let rows = scopes.filter_map(|i| failures.row(&mut row, i));
            self.emit(0..self.sent.len(), None, rows, &bytes, &pack)?;
            self.failures = failures;
            return Ok(());
        }
        self.emit(0..self.sent.len(), None, scopes.map(|i| row(i..i + 1)), &bytes, &pack)
    }

    pub fn sequence<T, I: IntoIterator<Item = T>>(
        &mut self,
        mut call: impl FnMut(Range<usize>) -> Result<I>,
        bytes: impl Fn(&T) -> usize,
        pack: impl Fn(&mut [Columns], Vec<T>) -> Result<()>,
    ) -> Result<()> {
        for r in self.vectors() {
            if self.retains() {
                let mut failures = std::mem::take(&mut self.failures);
                let values = failures.vector(&mut call, r)?;
                self.failures = failures;
                self.emit(0..self.sent.len(), None, values.into_iter().map(Ok), &bytes, &pack)?;
                continue;
            }
            let i = r.start;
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
        pack: impl Fn(&mut [Columns], Vec<T>) -> Result<()>,
    ) -> Result<()> {
        self.emit(port..port + 1, self.layout.scoped.then_some(index), values.map(Ok), &size, &pack)
    }

    fn emit<T>(
        &mut self,
        ports: Range<usize>,
        parent: Option<usize>,
        rows: impl Iterator<Item = Result<T>>,
        size: &impl Fn(&T) -> usize,
        pack: &impl Fn(&mut [Columns], Vec<T>) -> Result<()>,
    ) -> Result<()> {
        let before = self.sent[ports.start];
        // The next user iterator pull may block on a downstream observer.
        let immediate = self.control["kind"]["Compute"]["call"]["output"] == "Iterator";
        let mut pending = Vec::new();
        let mut bytes = 0;
        for row in rows {
            let value = row?;
            bytes += size_of::<T>() + size(&value);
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
        pack: &impl Fn(&mut [Columns], Vec<T>) -> Result<()>,
    ) -> Result<()> {
        let mut columns = Vec::with_capacity(ports.len());
        let prefix = match parent {
            Some(parent) => self.layout.prefix(parent, rows.len())?,
            None => Vec::new(),
        };
        for port in ports.clone() {
            let output = &self.control["outputs"][&self.ports[port]];
            let mut leg = Columns::new(&self.encodings[port]);
            for (i, key) in prefix.iter().enumerate() {
                let name = output[i]["name"].as_str().ok_or_else(|| Error::other("missing key field"))?;
                leg.fields.push(Field::new(name, key.data_type().clone(), false));
                leg.arrays.push(key.clone());
            }
            columns.push(leg);
        }
        pack(&mut columns, rows)?;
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
        let started = self.transport.map(|_| std::time::Instant::now());
        ipc::send(&mut self.link.socket.lock().unwrap(), self.shared, &batch)?;
        if let (Some(t), Some(total)) = (started, &mut self.transport) {
            *total += t.elapsed();
        }
        self.sent[port] += batch.num_rows();
        Ok(())
    }
}

fn link(socket: UnixStream) -> Arc<Link> {
    Arc::new(Link {
        socket: std::sync::Mutex::new(socket),
        failed: false.into(),
        positions: Default::default(),
    })
}

fn checked(link: &Link, step: impl FnOnce() -> Result<bool>) -> Result<bool> {
    let message = match catch_unwind(AssertUnwindSafe(step)) {
        Ok(Ok(more)) => return Ok(more),
        Ok(Err(err)) => err.to_string(),
        Err(panic) => failures::message(&*panic),
    };
    link.report()?;
    let end = message.floor_char_boundary(message.len().min(32768));
    ipc::reply(&mut link.socket.lock().unwrap_or_else(|e| e.into_inner()), b'E', &message.as_bytes()[..end])?;
    Ok(false)
}

fn run(
    socket: UnixStream,
    entry: &str,
    session: bool,
    invoke: impl Fn(&str, &mut Call<'_>) -> Result<()>,
) -> Result<()> {
    let control = link(socket);
    while checked(&control, || {
        let Some(op) = ipc::control(&mut control.socket.lock().unwrap())? else {
            if session {
                return Err(Error::other("missing worker session control"));
            }
            return Ok(false);
        };
        let compute = &op["kind"]["Compute"];
        let spec = &compute["call"];
        if compute["runtime"] != "Rust" || spec["file"] != entry {
            return Err(Error::other("unexpected Rust operator"));
        }
        let symbol = spec["symbol"].as_str().ok_or_else(|| Error::other("missing Rust symbol"))?;
        let names = op["outputs"].as_object().ok_or_else(|| Error::other("missing Rust output ports"))?;
        let ports: Vec<_> = if names.contains_key("0") {
            (0..names.len()).map(|i| i.to_string()).collect()
        } else {
            names.keys().cloned().collect()
        };
        let encodings = ports
            .iter()
            .map(|name| {
                let fields = op["outputs"][name]
                    .as_array()
                    .ok_or_else(|| Error::other("missing Rust output fields"))?;
                fields.iter().map(|field| Encoding::new(&field["ty"])).collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let turn = |link: &Arc<Link>| {
            let (batch, shared) = ipc::batch(&mut link.socket.lock().unwrap())?;
            let layout = Layout::new(&op, &batch)?;
            let scopes = layout.scopes;
            *link.positions.lock().unwrap() = if batch.schema_ref().metadata().contains_key("tl.replay") {
                layout.live.iter().map(|slot| (slot.clone(), (0, false))).collect()
            } else {
                Default::default()
            };
            // Map and expansion requests contain a single batch. Live
            // iterator pulls instead keep the request open through D.
            let pulls = !layout.live.is_empty() || batch.schema_ref().metadata().contains_key("tl.blobs");
            if session && !pulls {
                ipc::eof(&mut link.socket.lock().unwrap())?;
            }
            let sent = vec![0; ports.len()];
            let started =
                batch.schema_ref().metadata().contains_key("tl.sample").then(std::time::Instant::now);
            let mut call = Call {
                transport: started.map(|_| std::time::Duration::ZERO),
                control: &op,
                batch,
                link,
                shared,
                layout,
                sent,
                failures: Default::default(),
                ports: &ports,
                encodings: &encodings,
            };
            crate::blob::invoke(link, || invoke(symbol, &mut call))?;
            if link.failed.load(Ordering::Relaxed) {
                return Err(Error::other("Rust iterator failure"));
            }
            if session && Arc::strong_count(link) != 1 {
                return Err(Error::other("Rust input retained beyond invocation"));
            }
            if let Some(report) = call.failures.report()? {
                let mut socket = link.socket.lock().unwrap();
                ipc::reply(&mut socket, b'H', &report)?;
                if session && pulls {
                    ipc::eof(&mut socket)?;
                }
                return Ok(true);
            }
            let rows = ports.iter().zip(call.sent).collect::<std::collections::HashMap<_, _>>();
            let mut totals = json!({"scopes":scopes,"rows":rows});
            if let (Some(t), Some(ipc)) = (started, call.transport) {
                totals["compute_ns"] = json!(t.elapsed().saturating_sub(ipc).as_nanos() as u64);
            }
            link.report()?;
            let data = totals.to_string();
            let mut socket = link.socket.lock().unwrap();
            ipc::reply(&mut socket, b'D', data.as_bytes())?;
            if session && pulls {
                ipc::eof(&mut socket)?;
            }
            Ok(true)
        };
        if !session {
            return turn(&control);
        }
        // Only the pinned operation survives. A retained input cannot read from
        // a later endpoint, and the node sees EOF after every successful turn.
        while let Some(endpoint) = ipc::turn(&control.socket.lock().unwrap())? {
            let current = link(endpoint);
            if !checked(&current, || turn(&current))? {
                break;
            }
        }
        Ok(false)
    })? {}
    Ok(())
}

pub fn serve(entry: &str, invoke: impl Fn(&str, &mut Call<'_>) -> Result<()>) -> Result<()> {
    std::panic::set_hook(Box::new(|_| {}));
    let session = std::env::args_os().nth(1).is_some_and(|arg| arg == "--session");
    run(UnixStream::from(rustix::io::dup(io::stdin())?), entry, session, invoke)
}
