//! A row op's call over its rows, so the worker's Python only calls the user's function: the loop,
//! each row's seed, a failing row's error, the rows finished so far sent every `quick` while a row
//! still runs, and the rows after a row running past `slow` given up (`gave`) for the node to call
//! elsewhere. One thread watches both, and holds the GIL only to reply or give up.

use pyo3::exceptions::PyMemoryError;
use pyo3::prelude::*;
use pyo3::sync::MutexExt;
use pyo3::types::{PyDict, PyList, PyString};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// The values and errors (None or the error's JSON) of the rows finished so far, and how many
/// of them have been sent.
#[derive(Default)]
struct Finished {
    values: Vec<Py<PyAny>>,
    errors: Vec<Py<PyAny>>,
    sent: usize,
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
#[pyo3(signature = (fun, names, columns, seeds, slots, error, reply, gave, quick, slow))]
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
            let take = |v: &[Py<PyAny>]| v[from..to].iter().map(|x| x.clone_ref(py)).collect::<Vec<_>>();
            (take(&f.values), take(&f.errors))
        };
        match values.is_empty() && !empty {
            true => Ok(()),
            false => reply.call1(py, (values, errors)).map(drop),
        }
    };
    let (quick, slow) = (Duration::from_secs_f64(quick), Duration::from_secs_f64(slow));
    std::thread::scope(|scope| {
        let watcher = (n > 1).then(|| scope.spawn(|| watch(&w, &gave, quick, slow, &finished, &flush)));
        let ran = run(py, (&fun, &names, &columns), (seeds.as_deref(), &slots, &error), &w, &finished);
        w.done.store(true, Relaxed);
        if let Some(watcher) = watcher {
            watcher.thread().unpark();
            py.detach(|| watcher.join()).expect("the watcher does not panic"); // it may wait for the GIL
        }
        ran
    })?;
    flush(py)
}

/// The loop: each row's seed and call, its value or error appended in order.
fn run(
    py: Python<'_>,
    (fun, names, columns): (&Bound<'_, PyAny>, &[Bound<'_, PyString>], &[Bound<'_, PyList>]),
    (seeds, slots, error): (Option<&[u64]>, &Bound<'_, PyList>, &Bound<'_, PyAny>),
    w: &Watch,
    finished: &Mutex<Finished>,
) -> PyResult<()> {
    let n = columns.first().map_or(1, |c| c.len());
    for i in 0..n {
        if i >= w.n.load(Relaxed) {
            break; // given up: the node calls the rest elsewhere
        }
        w.since.store(w.start.elapsed().as_nanos() as u64, Relaxed);
        w.at.store(i, Relaxed);
        if let Some(seed) = seeds.map(|s| s[i]) {
            for slot in slots.iter() {
                match slot.cast::<PyList>() {
                    Ok(list) => list.set_item(0, seed)?,
                    Err(_) => drop(slot.call1((seed,))?),
                }
            }
        }
        let kwargs = PyDict::new(py);
        for (name, column) in names.iter().zip(columns) {
            kwargs.set_item(name, column.get_item(i)?)?;
        }
        let (value, err) = match fun.call((), Some(&kwargs)) {
            Ok(v) => (v.unbind(), py.None()),
            Err(e) if n == 1 || e.is_instance_of::<PyMemoryError>(py) => return Err(e),
            Err(e) => (py.None(), error.call1((e.into_value(py),))?.unbind()),
        };
        let mut f = finished.lock().unwrap();
        f.errors.push(err);
        f.values.push(value);
    }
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
