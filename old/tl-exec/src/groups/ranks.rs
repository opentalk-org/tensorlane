//! Assign ordinals exactly once while reading the aligned live input.
//! A later rank may begin before an earlier rank has consumed its suffix.
use super::{Binding, Output, Streams, Task, WorkerCall, keyed};
use crate::{
    Lag, Projection,
    cursors::{self, Partition},
};
use arrow_array::RecordBatch;
use futures_core::Stream;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use tl_core::{Result, invalid, runtime};
use tl_graph::{CallSpec, Delivery};

struct Ranks<S> {
    input: Projection<S>,
    fields: Vec<Range<usize>>,
    count: usize,
    active: usize,
    total: u64,
    eof: bool,
    lag: Box<dyn Lag>,
}

impl<S: Stream<Item = Result<RecordBatch>> + Send + 'static> Partition for Ranks<S> {
    async fn next(&mut self, index: usize) -> Result<Option<RecordBatch>> {
        let slot = self.active * self.fields.len() + index;
        if let Some(page) = self.lag.pop(slot).await? {
            return Ok(Some(page));
        }
        while !self.eof {
            let Some(input) = self.input.next().await? else {
                self.eof = true;
                break;
            };
            let n = input[0].num_rows();
            let first = (self.total % self.count as u64) as usize;
            self.total = self.total.checked_add(n as u64).ok_or_else(|| invalid("rank length overflow"))?;
            let mut result = None;
            for rank in self.active..self.count {
                let start = (rank + self.count - first) % self.count;
                if start >= n {
                    continue;
                }
                let positions = (start..n).step_by(self.count).map(|i| i as u64).collect();
                let values = keyed::select(&input, positions)?;
                for (i, fields) in self.fields.iter().enumerate() {
                    let page = cursors::batch(values[fields.clone()].to_vec())?;
                    let target = rank * self.fields.len() + i;
                    if slot == target {
                        result = Some(page);
                    } else {
                        self.lag.push(target, page).await?;
                    }
                }
            }
            if result.is_some() {
                return Ok(result);
            }
        }
        Ok(None)
    }
}

pub(super) async fn execute(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
    call: &CallSpec,
    count: usize,
) -> Result<u64> {
    let args = cursors::collections(call).collect::<Vec<_>>();
    let domain = args.first().ok_or_else(|| invalid("rank without driving input"))?.1;
    let sides = task.operation.inputs.keys().filter(|s| task.operation.side_slot(s));
    let (mut header, charge) = super::read(task, inputs, sides).await?;
    super::check_sides(call, &header)?;
    header.insert(domain.clone(), super::empty(domain, false));
    let mut names = Vec::new();
    let mut fields = Vec::new();
    for (_, selected, _, columns) in &args {
        if *selected != domain || columns.is_empty() {
            return Err(invalid("expected a single rank domain"));
        }
        let start = names.len();
        names.extend_from_slice(columns);
        fields.push(start..names.len());
    }
    let unit = task.units.first().ok_or_else(|| invalid("missing rank assignment"))?;
    let mut state = Ranks {
        input: Projection::open(task, inputs, unit, &names).await?,
        fields,
        count,
        active: 0,
        total: 0,
        eof: false,
        lag: inputs.spool(1)?,
    };
    let binding = Binding::new(task.operation)?;
    for rank in 0..count {
        state.active = rank;
        let mut pages = header.clone();
        // Lists close at EOF but only the current rank's lists belong in
        // its call frame. Iterator siblings continue to pull on demand.
        let mut length = None;
        let mut used = charge;
        for (index, (_, _, mode, names)) in args.iter().enumerate() {
            if *mode != Delivery::List {
                continue;
            }
            let mut list = super::Pending::new(inputs.join());
            while let Some(page) = state.next(index).await? {
                let columns = (0..page.num_columns())
                    .map(|i| page.project(&[i]).map_err(runtime))
                    .collect::<Result<Vec<_>>>()?;
                list.append(names, &columns, 0, page.num_rows(), used)?;
            }
            used = used.saturating_add(list.bytes);
            if length.replace(list.rows).is_some_and(|n| n != list.rows) {
                return Err(invalid("misaligned rank lists"));
            }
            keyed::finish(&mut list, domain, names, &mut pages)?;
        }
        let reader = Arc::new(Mutex::new(Some(state)));
        let mut cursors = cursors::Cursors::default();
        for (index, (slot, _, mode, names)) in args.iter().enumerate() {
            if *mode != Delivery::Iterator {
                continue;
            }
            let stream = cursors::projection(reader.clone(), index);
            cursors.insert(&mut pages, slot, names.clone(), stream, length.map(|n| n as u64));
        }
        let mut call = binding.projected(pages);
        call.cursors = cursors;
        call.checked(worker, output, rank as u64, 1, super::Groups::default()).await?;
        state = cursors::release(reader)?;
        for index in 0..args.len() {
            state.lag.discard(rank * args.len() + index);
        }
    }
    // A worker can return early. Count the unconsumed suffix exactly once.
    while !state.eof {
        let Some(input) = state.input.next().await? else { break };
        state.total = state
            .total
            .checked_add(input[0].num_rows() as u64)
            .ok_or_else(|| invalid("rank length overflow"))?;
    }
    super::verify(task, state.total)?;
    Ok(count as u64)
}
