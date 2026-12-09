//! A row op's call over its rows, so the worker's Python only calls the user's function: the loop,
//! each row's seed, a failing row's error, the rows finished so far sent every `quick` while a row
//! still runs, and the rows after a row running past `slow` given up (`gave`) for the node to call
//! elsewhere. One thread watches both, and holds the GIL only to reply or give up.

use pyo3::exceptions::{PyException, PyMemoryError};
use pyo3::prelude::*;
use pyo3::sync::MutexExt;
use pyo3::types::{PyDict, PyList, PyString};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// The values and errors (None or the error's JSON) of the rows finished so far, and how many
/// of them have been sent. `errors` stays empty until a row raises.
#[derive(Default)]
struct Finished {
    values: Vec<Py<PyAny>>,
    errors: Vec<Py<PyAny>>,
    sent: usize,
}

impl Finished {
    fn push(&mut self, py: Python<'_>, value: Py<PyAny>, error: Option<Py<PyAny>>) {
        if let Some(err) = error {
            if self.errors.is_empty() {
                self.errors.resize_with(self.values.len(), || py.None());
            }
            self.errors.push(err);
        } else if !self.errors.is_empty() {
            self.errors.push(py.None());
        }
        self.values.push(value);
    }
}

/// What the watcher reads: the row running (`at`, since `since` ns after `start`), the rows still
/// the call's own (`n`), and whether the loop ended.
struct Watch {
    start: Instant,
    at: AtomicUsize,
    since: AtomicU64,
    n: AtomicUsize,
    done: AtomicBool,
}

/// Runs `fun` over the rows of `columns` (named `names`), seeding each row from `seeds` into
/// `slots` (a list's item 0 is set; any other slot is called with the seed). A row that raises
/// gets `error(exception)` as its error and None as its value, unless the call has one row or the
/// error is a `MemoryError`: then the call raises. `reply(values, errors)` sends finished rows in
/// order: every `quick` seconds while rows run, and the rest at the end (an empty call replies
/// once). A row running past `slow` calls `gave(k)`: rows from k on are no longer the call's.
#[pyfunction]
#[pyo3(signature = (fun, names, columns, seeds, slots, error, reply, gave, quick, slow, positional=false))]
#[expect(clippy::too_many_arguments, reason = "the worker's one call into its row loop")]
pub(crate) fn call_rows(
    py: Python<'_>,
    fun: Bound<'_, PyAny>,
    names: Vec<Bound<'_, PyString>>,
    columns: Vec<Bound<'_, PyList>>,
    seeds: Option<Vec<u64>>,
    slots: Bound<'_, PyList>,
    error: Bound<'_, PyAny>,
    reply: Bound<'_, PyAny>,
    gave: Bound<'_, PyAny>,
    quick: f64,
    slow: f64,
    positional: bool,
) -> PyResult<()> {
    let n = columns.first().map_or(1, |c| c.len());
    let w = Watch {
        start: Instant::now(),
        at: AtomicUsize::new(0),
        since: 0.into(),
        n: n.into(),
        done: false.into(),
    };
    let (finished, order) = (Mutex::new(Finished::default()), Mutex::new(()));
    let (reply, gave, empty) = (reply.unbind(), gave.unbind(), n == 0);
    // In order, one sender at a time; the order lock is taken without the GIL, so a sender that
    // releases it in its native send never blocks the loop.
    let flush = |py: Python<'_>| -> PyResult<()> {
        let _turn = order.lock_py_attached(py).unwrap();
        let (values, errors) = {
            let mut f = finished.lock().unwrap();
            let (from, to) = (f.sent, f.values.len());
            f.sent = to;
            if from == 0 && w.done.load(Relaxed) {
                let vs = std::mem::take(&mut f.values);
                let es = (!f.errors.is_empty()).then(|| std::mem::take(&mut f.errors));
                (vs, es)
            } else {
                let take = |v: &[Py<PyAny>]| v[from..to].iter().map(|x| x.clone_ref(py)).collect::<Vec<_>>();
                (take(&f.values), (!f.errors.is_empty()).then(|| take(&f.errors)))
            }
        };
        match values.is_empty() && !empty {
            true => Ok(()),
            false => reply.call1(py, (values, errors)).map(drop),
        }
    };
    let (quick, slow) = (Duration::from_secs_f64(quick), Duration::from_secs_f64(slow));
    std::thread::scope(|scope| {
        let watcher = (n > 1).then(|| scope.spawn(|| watch(&w, &gave, quick, slow, &finished, &flush)));
        let ran =
            run(py, (&fun, &names, &columns, positional), (seeds.as_deref(), &slots, &error), &w, &finished);
        w.done.store(true, Relaxed);
        if let Some(watcher) = watcher {
            watcher.thread().unpark();
            py.detach(|| watcher.join()).expect("the watcher does not panic"); // it may wait for the GIL
        }
        ran
    })?;
    flush(py)
}

type Target<'a, 'py> = (&'a Bound<'py, PyAny>, &'a [Bound<'py, PyString>], &'a [Bound<'py, PyList>], bool);

/// The loop: each row's seed and call, its value or error appended in order.
fn run<'py>(
    py: Python<'py>,
    (fun, names, columns, positional): Target<'_, 'py>,
    (seeds, slots, error): (Option<&[u64]>, &Bound<'py, PyList>, &Bound<'py, PyAny>),
    w: &Watch,
    finished: &Mutex<Finished>,
) -> PyResult<()> {
    let n = columns.first().map_or(1, |c| c.len());
    let (mut lists, mut fns, mut synced) = (vec![], vec![], 0usize);
    let kwargs = (!positional || columns.len() > 2).then(|| PyDict::new(py));
    let mut local: Vec<(Py<PyAny>, Option<Py<PyAny>>)> = Vec::with_capacity(n.min(256));
    let flush = |py: Python<'py>, local: &mut Vec<(Py<PyAny>, Option<Py<PyAny>>)>| {
        if !local.is_empty() {
            let mut g = finished.lock().unwrap();
            for (v, e) in local.drain(..) {
                g.push(py, v, e);
            }
        }
    };
    for i in 0..n {
        if i >= w.n.load(Relaxed) {
            break; // given up: the node calls the rest elsewhere
        }
        if i & 63 == 0 {
            w.since.store(w.start.elapsed().as_nanos() as u64, Relaxed);
        }
        w.at.store(i, Relaxed);
        if let Some(seed) = seeds.map(|s| s[i]) {
            if slots.len() != synced {
                for slot in slots.iter().skip(synced) {
                    match slot.cast_into::<PyList>() {
                        Ok(list) => lists.push(list),
                        Err(err) => fns.push(err.into_inner()),
                    }
                }
                synced = slots.len();
            }
            for list in &lists {
                list.set_item(0, seed)?;
            }
            for f in &fns {
                f.call1((seed,))?;
            }
        }
        let call = if positional && columns.len() == 1 {
            fun.call1((columns[0].get_item(i)?,))
        } else if positional && columns.len() == 2 {
            fun.call1((columns[0].get_item(i)?, columns[1].get_item(i)?))
        } else {
            let kw = kwargs.as_ref().expect("allocated");
            for (name, column) in names.iter().zip(columns) {
                kw.set_item(name, column.get_item(i)?)?;
            }
            fun.call((), Some(kw))
        };
        let (value, err) = match call {
            Ok(v) => (v.unbind(), None),
            Err(e)
                if n == 1
                    || e.is_instance_of::<PyMemoryError>(py)
                    || !e.is_instance_of::<PyException>(py) =>
            {
                flush(py, &mut local);
                return Err(e);
            }
            Err(e) => (py.None(), Some(error.call1((e.into_value(py),))?.unbind())),
        };
        local.push((value, err));
        if local.len() >= 256 {
            flush(py, &mut local);
        }
    }
    flush(py, &mut local);
    Ok(())
}

/// Every `quick` until the loop ends: the rows finished so far go out, and a row running past
/// `slow` gives up the rows after it.
fn watch(
    w: &Watch,
    gave: &Py<PyAny>,
    quick: Duration,
    slow: Duration,
    finished: &Mutex<Finished>,
    flush: &(dyn Fn(Python<'_>) -> PyResult<()> + Sync),
) {
    while !w.done.load(Relaxed) {
        std::thread::park_timeout(quick); // the loop's end unparks it
        if w.done.load(Relaxed) {
            return;
        }
        let (at, n) = (w.at.load(Relaxed), w.n.load(Relaxed));
        let running = w.start.elapsed().saturating_sub(Duration::from_nanos(w.since.load(Relaxed)));
        if at + 1 < n && running > slow {
            w.n.store(at + 1, Relaxed);
            if Python::attach(|py| gave.call1(py, (at + 1,)).map(drop)).is_err() {
                return;
            }
        }
        let behind = { finished.lock().map(|f| f.values.len() > f.sent).unwrap() };
        if behind && Python::attach(flush).is_err() {
            return;
        }
    }
}

enum Col {
    I64(arrow_array::builder::Int64Builder),
    F64(arrow_array::builder::Float64Builder),
    Str(arrow_array::builder::StringBuilder),
    Bool(arrow_array::builder::BooleanBuilder),
    Bin(arrow_array::builder::BinaryBuilder),
}

impl Col {
    fn from_val(v: &Bound<'_, PyAny>, cap: usize) -> Option<Self> {
        use arrow_array::builder::*;
        use pyo3::types::{PyBool, PyBytes, PyFloat, PyInt};
        if v.is_exact_instance_of::<PyBool>() {
            Some(Col::Bool(BooleanBuilder::with_capacity(cap)))
        } else if v.is_exact_instance_of::<PyInt>() {
            Some(Col::I64(Int64Builder::with_capacity(cap)))
        } else if v.is_exact_instance_of::<PyFloat>() {
            Some(Col::F64(Float64Builder::with_capacity(cap)))
        } else if v.is_exact_instance_of::<PyString>() {
            Some(Col::Str(StringBuilder::with_capacity(cap, cap * 12)))
        } else if v.is_exact_instance_of::<PyBytes>() {
            Some(Col::Bin(BinaryBuilder::with_capacity(cap, cap * 32)))
        } else {
            None
        }
    }
    fn push(&mut self, v: &Bound<'_, PyAny>) -> bool {
        use pyo3::types::{PyBool, PyBytes, PyFloat, PyInt};
        if v.is_none() {
            match self {
                Col::I64(b) => b.append_null(),
                Col::F64(b) => b.append_null(),
                Col::Str(b) => b.append_null(),
                Col::Bool(b) => b.append_null(),
                Col::Bin(b) => b.append_null(),
            }
            return true;
        }
        match self {
            Col::I64(b) if v.is_exact_instance_of::<PyInt>() => {
                v.extract::<i64>().map(|x| b.append_value(x)).is_ok()
            }
            Col::F64(b) if v.is_exact_instance_of::<PyFloat>() => {
                v.extract::<f64>().map(|x| b.append_value(x)).is_ok()
            }
            Col::Str(b) if v.is_exact_instance_of::<PyString>() => {
                v.cast::<PyString>().ok().and_then(|s| s.to_str().ok()).map(|s| b.append_value(s)).is_some()
            }
            Col::Bool(b) if v.is_exact_instance_of::<PyBool>() => {
                v.extract::<bool>().map(|x| b.append_value(x)).is_ok()
            }
            Col::Bin(b) if v.is_exact_instance_of::<PyBytes>() => {
                v.cast::<PyBytes>().ok().map(|x| b.append_value(x.as_bytes())).is_some()
            }
            _ => false,
        }
    }
    fn finish(self) -> (arrow_schema::DataType, arrow_array::ArrayRef) {
        use arrow_schema::DataType;
        use std::sync::Arc;
        match self {
            Col::I64(mut b) => (DataType::Int64, Arc::new(b.finish())),
            Col::F64(mut b) => (DataType::Float64, Arc::new(b.finish())),
            Col::Str(mut b) => (DataType::Utf8, Arc::new(b.finish())),
            Col::Bool(mut b) => (DataType::Boolean, Arc::new(b.finish())),
            Col::Bin(mut b) => (DataType::Binary, Arc::new(b.finish())),
        }
    }
}

/// Fast path for homogeneous `list[dict]` with scalar values (`int|float|str|bool|bytes|None`).
/// Returns `None` on any complex/heterogeneous value so Python falls back to `codec.encode`.
#[pyfunction]
#[pyo3(signature = (rows, tag=None))]
pub(crate) fn encode_dicts(
    rows: &Bound<'_, PyList>,
    tag: Option<&str>,
) -> PyResult<Option<arrow_pyarrow::PyArrowType<arrow_array::RecordBatch>>> {
    let n = rows.len();
    if n == 0 {
        return Ok(None);
    }
    let Ok(first) = rows.get_item(0)?.cast_into::<PyDict>() else { return Ok(None) };
    let ncols = first.len();
    if ncols == 0 {
        return Ok(None);
    }
    let mut keys: Vec<(String, Bound<'_, PyString>)> = Vec::with_capacity(ncols);
    let mut cols: Vec<Option<Col>> = Vec::with_capacity(ncols);
    for (k, v) in first.iter() {
        let Ok(ks) = k.cast_into::<PyString>() else { return Ok(None) };
        let Ok(name) = ks.to_str() else { return Ok(None) };
        let col = if v.is_none() {
            None
        } else {
            Some(match Col::from_val(&v, n) {
                Some(c) => c,
                None => return Ok(None),
            })
        };
        keys.push((name.to_owned(), ks));
        cols.push(col);
    }
    for (i, item) in rows.iter().enumerate() {
        let Ok(d) = item.cast_into::<PyDict>() else { return Ok(None) };
        if d.len() != ncols {
            return Ok(None);
        }
        for (c, (_, ks)) in keys.iter().enumerate() {
            let Some(v) = d.get_item(ks)? else { return Ok(None) };
            if cols[c].is_none() && !v.is_none() {
                let Some(mut col) = Col::from_val(&v, n) else { return Ok(None) };
                for _ in 0..i {
                    col.push(&v.py().None().into_bound(v.py()));
                }
                cols[c] = Some(col);
            }
            if let Some(col) = &mut cols[c]
                && !col.push(&v)
            {
                return Ok(None);
            }
        }
    }
    if cols.iter().any(Option::is_none) {
        return Ok(None);
    }
    let (mut fields, mut arrays) = (Vec::with_capacity(ncols), Vec::with_capacity(ncols));
    for ((name, _), col) in keys.into_iter().zip(cols) {
        let (dt, arr) = col.unwrap().finish();
        fields.push(arrow_schema::Field::new(name, dt, true));
        arrays.push(arr);
    }
    let meta = tag
        .map(|t| std::collections::HashMap::from([("fg.type".to_owned(), t.to_owned())]))
        .unwrap_or_default();
    let schema = std::sync::Arc::new(arrow_schema::Schema::new_with_metadata(fields, meta));
    let batch = arrow_array::RecordBatch::try_new(schema, arrays)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    Ok(Some(arrow_pyarrow::PyArrowType(batch)))
}
