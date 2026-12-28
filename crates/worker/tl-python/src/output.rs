//! One schema plan per dispatch, one writer per invocation or vector.
use super::{
    FRAME_ROWS,
    frame::Frame,
    invalid,
    keys::Identities,
    values::{self, Budget, Columns},
};
use arrow_array::RecordBatch;
use arrow_pyarrow::FromPyArrow;
use arrow_schema::Schema;
use indexmap::IndexMap;
use pyo3::{
    exceptions::PyTypeError,
    prelude::*,
    types::{PyBytes, PyDict, PyInt, PyIterator, PyList, PyTuple},
};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

struct Port {
    schema: Arc<Schema>,
    identity: Vec<usize>,
}
struct Plan {
    ports: IndexMap<String, Port>,
    keys: usize,
    publish: Py<PyAny>,
    variants: bool,
}
#[pyclass(frozen)]
pub struct Output(Arc<Plan>);

type Meta = HashMap<String, String>;
fn metadata(dict: &Bound<'_, PyDict>) -> PyResult<Meta> {
    fn text(v: &Bound<'_, PyAny>) -> PyResult<String> {
        Ok(std::str::from_utf8(v.cast::<PyBytes>()?.as_bytes()).map_err(invalid)?.to_owned())
    }
    dict.iter().map(|(k, v)| Ok((text(&k)?, text(&v)?))).collect()
}

#[pymethods]
impl Output {
    #[new]
    fn new(
        schemas: &Bound<'_, PyDict>,
        keys: usize,
        identity: Vec<String>,
        publish: Py<PyAny>,
    ) -> PyResult<Self> {
        let mut ports = IndexMap::new();
        for (port, schema) in schemas.iter() {
            let name = port.extract::<String>()?;
            let schema = Schema::from_pyarrow_bound(&schema)?;
            for f in &schema.fields {
                values::validate(f)?;
            }
            let identity =
                identity.iter().map(|n| schema.index_of(n)).collect::<Result<_, _>>().map_err(invalid)?;
            ports.insert(name, Port { schema: Arc::new(schema), identity });
        }
        if ports.is_empty() || ports.contains_key("") && ports.len() != 1 {
            return Err(invalid("invalid output ports"));
        }
        let variants = !ports.contains_key("") && !ports.contains_key("0");
        if ports.contains_key("0") {
            ports.sort_by_cached_key(|k, _| k.parse::<usize>().unwrap_or(usize::MAX));
            if ports.keys().enumerate().any(|(i, k)| i.to_string() != *k) {
                return Err(invalid("invalid positional outputs"));
            }
        }
        Ok(Self(Arc::new(Plan { ports, keys, publish, variants })))
    }

    #[getter]
    fn alternatives(&self) -> bool {
        self.0.variants
    }
    #[getter]
    fn ports(&self) -> usize {
        self.0.ports.len()
    }

    #[pyo3(signature = (keys, meta, vector=None))]
    fn writer(
        &self,
        keys: Vec<Py<PyAny>>,
        meta: &Bound<'_, PyDict>,
        vector: Option<(usize, usize)>,
    ) -> PyResult<Writer> {
        if keys.len() != self.0.keys {
            return Err(invalid("missing grouping keys"));
        }
        if self.0.ports.values().any(|p| p.schema.fields.len() <= keys.len()) {
            return Err(invalid("output has no value fields"));
        }
        Ok(Writer {
            plan: self.0.clone(),
            keys,
            meta: metadata(meta)?,
            vector,
            seen: HashSet::new(),
            identities: Identities::default(),
            pending: IndexMap::new(),
            rows: 0,
            budget: Budget::default(),
        })
    }

    fn empty(&self, meta: &Bound<'_, PyDict>) -> PyResult<Vec<Frame>> {
        let meta = metadata(meta)?;
        let mut frames = Vec::new();
        for port in self.0.ports.values() {
            let mut schema = (*port.schema).clone();
            schema.metadata.extend(meta.clone());
            frames.push(Frame { batch: RecordBatch::new_empty(Arc::new(schema)) });
            if meta.contains_key("tl.state") {
                break;
            }
        }
        Ok(frames)
    }
}

#[pyclass]
pub struct Writer {
    plan: Arc<Plan>,
    keys: Vec<Py<PyAny>>,
    meta: Meta,
    vector: Option<(usize, usize)>,
    seen: HashSet<usize>,
    identities: Identities,
    pending: IndexMap<(Option<usize>, usize), Columns>,
    rows: usize,
    budget: Budget,
}

impl Writer {
    fn columns(&mut self, py: Python<'_>, parent: Option<usize>, port: usize) -> &mut Columns {
        self.pending
            .entry((parent, port))
            .or_insert_with(|| Columns::new(py, &self.plan.ports[port].schema.fields, self.plan.keys))
    }

    fn append(&mut self, parent: Option<usize>, port: usize, v: &Bound<'_, PyAny>) -> PyResult<()> {
        let plan = &self.plan;
        let fields = &plan.ports[port].schema.fields;
        // The common case has one destination. Skip a hash lookup per value.
        let destination = (parent, port);
        let cols = if self.pending.first().is_some_and(|(key, _)| *key == destination) {
            &mut self.pending[0]
        } else {
            self.pending.entry(destination).or_insert_with(|| Columns::new(v.py(), fields, plan.keys))
        };
        cols.push(fields, &self.keys, v, &plan.publish, plan.variants, &mut self.budget)
    }

    fn route(&mut self, parent: Option<usize>, v: &Bound<'_, PyAny>) -> PyResult<()> {
        if self.plan.variants {
            let name = v.get_type().name()?;
            let port = self
                .plan
                .ports
                .get_index_of(name.to_str()?)
                .ok_or_else(|| PyTypeError::new_err("output does not match declared ports"))?;
            self.append(parent, port, v)
        } else if self.plan.ports.len() == 1 {
            self.append(parent, 0, v)
        } else {
            let pair = v
                .cast::<PyTuple>()
                .ok()
                .filter(|p| p.len() == self.plan.ports.len())
                .ok_or_else(|| PyTypeError::new_err("expected a tuple matching the declared ports"))?;
            for (i, item) in pair.iter().enumerate() {
                self.append(parent, i, &item)?;
            }
            Ok(())
        }
    }

    fn add(&mut self, v: &Bound<'_, PyAny>) -> PyResult<()> {
        if self.rows == FRAME_ROWS {
            return Err(invalid("output frame full"));
        }
        if let Some((start, end)) = self.vector {
            let pair = v
                .cast::<PyTuple>()
                .ok()
                .filter(|p| p.len() == 2)
                .ok_or_else(|| invalid("expected (parent_index, child)"))?;
            let idx = pair.get_item(0)?;
            let index = idx
                .cast_exact::<PyInt>()
                .ok()
                .and_then(|i| i.extract::<usize>().ok())
                .and_then(|i| start.checked_add(i))
                .filter(|&i| i < end)
                .ok_or_else(|| invalid("invalid emitted parent index"))?;
            self.route(Some(index), &pair.get_item(1)?)?;
            self.seen.insert(index);
        } else {
            self.route(None, v)?;
        }
        self.rows += 1;
        Ok(())
    }
}

#[pymethods]
impl Writer {
    pub(super) fn push(&mut self, value: &Bound<'_, PyAny>) -> PyResult<bool> {
        let result = self.add(value);
        if result.is_err() {
            self.pending.clear();
            self.rows = 0;
            self.budget = Budget::default();
        }
        result.map(|()| self.rows == FRAME_ROWS || self.budget.full())
    }

    /// Never borrow the writer across next(). A generator may pull a page
    /// (flushing synchronously) or block with the GIL released (timer flush).
    fn pull(
        slf: &Bound<'_, Self>,
        iterator: &Bound<'_, PyIterator>,
        count: usize,
        flush: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let mut n = 0;
        for value in iterator.clone().take(count.min(FRAME_ROWS)) {
            let item = value?;
            let full = slf.try_borrow_mut()?.push(&item)?;
            n += 1;
            if full && n < count {
                flush.call0()?;
            }
        }
        Ok(n)
    }

    /// Keep a materialized list or independent leg in bounded frames. Retain
    /// an explicit empty leg even when its sibling emitted many frames.
    #[pyo3(signature=(values, emit, port=None))]
    fn load(
        slf: &Bound<'_, Self>,
        values: &Bound<'_, PyList>,
        emit: &Bound<'_, PyAny>,
        port: Option<usize>,
    ) -> PyResult<()> {
        if let Some(i) = port {
            if i >= slf.try_borrow()?.plan.ports.len() {
                return Err(invalid("invalid port"));
            }
            if values.is_empty() {
                slf.try_borrow_mut()?.columns(values.py(), None, i);
                emit.call1((slf,))?;
                return Ok(());
            }
        }
        for item in values.iter() {
            let full = {
                let mut writer = slf.try_borrow_mut()?;
                if let Some(i) = port {
                    if let Err(err) = writer.append(None, i, &item) {
                        writer.pending.clear();
                        return Err(err);
                    }
                    writer.rows += 1;
                    writer.rows == FRAME_ROWS || writer.budget.full()
                } else {
                    writer.push(&item)?
                }
            };
            if full {
                emit.call1((slf,))?;
            }
        }
        if slf.try_borrow()?.rows > 0 {
            emit.call1((slf,))?;
        }
        Ok(())
    }

    fn missing(&self) -> Vec<usize> {
        let (start, end) = self.vector.unwrap_or_default();
        (start..end).filter(|i| !self.seen.contains(i)).collect()
    }

    /// If a blob RPC is still filling a row the timer must retry later.
    fn take(slf: &Bound<'_, Self>) -> PyResult<Frames> {
        let Ok(mut writer) = slf.try_borrow_mut() else {
            return Ok(Frames::default());
        };
        let mut frames = Frames::default();
        let this = &mut *writer;
        this.rows = 0;
        this.budget = Budget::default();
        for ((parent, port), mut columns) in this.pending.drain(..) {
            let mut schema = this.plan.ports[port].schema.clone();
            if !this.meta.is_empty() || parent.is_some() {
                let meta = &mut Arc::make_mut(&mut schema).metadata;
                meta.extend(this.meta.clone());
                if let Some(i) = parent {
                    meta.insert("tl.parent".into(), i.to_string());
                }
            }
            let arrays = columns.builders.iter_mut().map(|b| b.finish()).collect();
            let batch = RecordBatch::try_new(schema, arrays).map_err(invalid)?;
            let identity = &this.plan.ports[port].identity;
            if let Err(e) = this.identities.check(parent, port, &batch, identity) {
                frames.error = Some(e);
                break;
            }
            frames.ready.push_back(Frame { batch });
        }
        Ok(frames)
    }
}

// Release the writer before socket I/O. A valid earlier port is still
// delivered if a later port failed validation in the same drain.
#[pyclass]
#[derive(Default)]
struct Frames {
    ready: std::collections::VecDeque<Frame>,
    error: Option<PyErr>,
}

#[pymethods]
impl Frames {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self) -> PyResult<Option<Frame>> {
        if let Some(frame) = self.ready.pop_front() {
            return Ok(Some(frame));
        }
        if let Some(error) = self.error.take() {
            return Err(error);
        }
        Ok(None)
    }
}
