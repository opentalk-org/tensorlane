//! Keep the results of the groups or windows that did not change and call
//! only the others. An edited source names its changed groups, and then clean
//! or delete-only replays never load payload columns. For any other input the
//! rows of the earlier result are compared with the current ones.
use super::{scopes::Scopes, *};
use crate::{Cursors, Emission, driver};
use arrow_array::UInt32Array;
use tl_core::Error;
use tl_graph::PortId;

/// An earlier result and, for a comparison, the input that it read.
pub struct Earlier {
    pub ports: Map<PortId, EarlierPort>,
    pub inputs: Option<Map<SlotKey, Vec<RecordBatch>>>,
}

/// The stored pages of one output.
pub struct EarlierPort {
    pub pages: Vec<RecordBatch>,
    /// Where the rows of each scope end. Without it every scope has one row.
    pub ends: Option<Vec<u64>>,
}

type Kept = Vec<Option<Vec<(Option<PortId>, RecordBatch)>>>;

struct Merge<'a, O> {
    output: &'a mut O,
    groups: Groups,
    kept: Kept,
    next: usize,
    /// The called scope that is being delivered, as the worker counts them.
    open: Option<u64>,
}

impl<O: Output> Merge<'_, O> {
    async fn restore(&mut self) -> Result<()> {
        while let Some(Some(frames)) = self.kept.get_mut(self.next).map(Option::take) {
            let parent = self.next as u64;
            let mut group = self.groups.identity(parent);
            for (port, batch) in frames {
                self.output.reused(batch.num_rows() as u64);
                self.output.emit(Emission { parent: Some(parent), group: group.take(), port, batch }).await?;
            }
            self.next += 1;
        }
        Ok(())
    }
}

impl<O: Output> Output for Merge<'_, O> {
    async fn emit(&mut self, mut item: Emission) -> Result<()> {
        if self.open != item.parent {
            self.restore().await?;
            self.open = item.parent;
            self.next += 1;
            // The worker numbers windows among the rows that it was given.
            item.group = self.groups.identity(self.next as u64 - 1);
        }
        let parent = (self.next as u64).checked_sub(1).ok_or(Error::PlanStale)?;
        self.groups.check(parent, &item.batch)?;
        item.parent = Some(parent);
        self.output.emit(item).await
    }
}

fn collection_domains<'a>(call: &'a CallSpec, order: Option<&[&'a SlotKey]>) -> Result<Vec<&'a SlotKey>> {
    let mut domains = Vec::new();
    for domain in call.participants() {
        if order.is_none() && !domains.contains(&domain) {
            domains.push(domain);
        }
    }
    let resolved = order.map_or(domains, |list| list.to_vec());
    if resolved.is_empty() {
        return Err(invalid("no collection inputs"));
    }
    Ok(resolved)
}

/// The groups of the key columns alone, before any payload is read.
fn index_keys(
    domains: &[&SlotKey],
    fields: usize,
    batches: &Pages,
) -> Result<(Groups, Map<SlotKey, Vec<u32>>)> {
    let mut positions = HashMap::<Arc<[u8]>, usize>::new();
    let mut ordered = Vec::<(Arc<[u8]>, u64)>::new();
    let mut memberships = Map::<SlotKey, Vec<u32>>::new();
    let mut buffer = Vec::new();
    for &domain in domains {
        let n = rows(batches, domain)?;
        let columns = (0..fields)
            .map(|k| {
                batches
                    .get(&CallSpec::group_slot(domain, k))
                    .filter(|b| b.num_columns() == 1 && b.num_rows() == n)
                    .map(|b| b.column(0).clone())
                    .ok_or_else(|| invalid("missing group key"))
            })
            .collect::<Result<Vec<_>>>()?;
        let ids = memberships.entry(domain.clone()).or_default();
        ids.reserve(n);
        for i in 0..n {
            key(&columns, i, &mut buffer)?;
            let j = match positions.get(buffer.as_slice()) {
                Some(&j) => j,
                None => {
                    let j = ordered.len();
                    let bytes = Arc::<[u8]>::from(buffer.as_slice());
                    positions.insert(bytes.clone(), j);
                    ordered.push((bytes, 0));
                    j
                }
            };
            ordered[j].1 += 1;
            ids.push(u32::try_from(j).map_err(runtime)?);
        }
    }
    let keys = ordered.into_iter().map(|(k, _)| (k, 0)).collect();
    Ok((Groups { fields, keys }, memberships))
}

/// Stored pages under the field names and metadata of a worker's output.
fn described(op: &tl_graph::OpNode, port: &PortId, pages: &mut [RecordBatch]) -> Result<()> {
    let fields = crate::worker_fields(op.outputs.get(port).ok_or(Error::PlanStale)?)?;
    for page in pages {
        // Large byte values inside lists and records stay behind descriptors.
        let fields = fields
            .iter()
            .zip(page.columns())
            .map(|(field, column)| field.as_ref().clone().with_data_type(column.data_type().clone()));
        let schema = Schema::new(fields.collect::<Vec<_>>());
        *page = RecordBatch::try_new(Arc::new(schema), page.columns().to_vec()).map_err(runtime)?;
    }
    Ok(())
}

fn named(port: &PortId) -> Option<PortId> {
    (!port.is_empty()).then(|| port.clone())
}

/// The kept row of each group whose key is still among `pages`.
fn by_key(groups: &Groups, keys: usize, pages: &[RecordBatch]) -> Result<Kept> {
    let mut previous = HashMap::new();
    let mut buffer = Vec::new();
    for page in pages {
        let columns = page.columns().get(..keys).ok_or(Error::PlanStale)?;
        for row in 0..page.num_rows() {
            key(columns, row, &mut buffer)?;
            if previous.insert(buffer.clone(), page.slice(row, 1)).is_some() {
                return Err(Error::PlanStale);
            }
        }
    }
    Ok(groups.keys.iter().map(|(key, _)| Some(vec![(None, previous.remove(key.as_ref())?)])).collect())
}

/// The rows of one earlier scope. Pages can hold the same values in different
/// layouts, which only the host can join.
fn stored(port: &EarlierPort, scope: usize, starts: &[u64], join: Option<&Join>) -> Result<RecordBatch> {
    let (start, end) = match &port.ends {
        None => (scope as u64, scope as u64 + 1),
        Some(ends) => (if scope == 0 { 0 } else { ends[scope - 1] }, ends[scope]),
    };
    let mut parts = Vec::new();
    let mut page = starts.partition_point(|&first| first <= start).saturating_sub(1);
    let mut next = start;
    while next < end {
        let batch = port.pages.get(page).ok_or(Error::PlanStale)?;
        let offset = next - starts[page];
        let count = (batch.num_rows() as u64 - offset).min(end - next);
        parts.push(batch.slice(offset as usize, count as usize));
        next += count;
        page += 1;
    }
    match parts.as_slice() {
        [] => Ok(port.pages.first().ok_or(Error::PlanStale)?.slice(0, 0)),
        [part] => Ok(part.clone()),
        parts => pending::join(parts, join),
    }
}

/// Earlier input columns in the form of the current ones.
fn joined(call: &CallSpec, inputs: &Map<SlotKey, Vec<RecordBatch>>, join: Option<&Join>) -> Result<Pages> {
    let mut batches = Pages::new();
    for (domain, slots) in call.collected() {
        let mut length = None;
        for slot in slots {
            let batch = match inputs.get(&slot).ok_or(Error::PlanStale)?.as_slice() {
                [] => empty(&slot, true),
                [page] => page.clone(),
                pages => pending::join(pages, join)?,
            };
            if *length.get_or_insert(batch.num_rows()) != batch.num_rows() {
                return Err(invalid("misaligned earlier input"));
            }
            batches.insert(slot, batch);
        }
        let options = RecordBatchOptions::new().with_row_count(length);
        let rows = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), Vec::new(), &options);
        batches.insert(domain.clone(), rows.map_err(runtime)?);
    }
    Ok(batches)
}

/// The earlier results of the scopes that read the same rows as now.
fn unchanged(
    call: &CallSpec,
    domains: &[&SlotKey],
    batches: &Pages,
    groups: &Groups,
    count: u64,
    earlier: &Earlier,
    join: Option<&Join>,
) -> Result<Kept> {
    let inputs = earlier.inputs.as_ref().ok_or(Error::PlanStale)?;
    let before = Scopes::of(call, domains, &joined(call, inputs, join)?)?;
    let now = Scopes::of(call, domains, batches)?;
    let ordinals = before.ordinals();
    let mut starts = Vec::with_capacity(earlier.ports.len());
    for port in earlier.ports.values() {
        let mut rows = 0;
        starts.push(
            port.pages
                .iter()
                .map(|page| {
                    rows += page.num_rows() as u64;
                    rows - page.num_rows() as u64
                })
                .collect::<Vec<_>>(),
        );
        let scopes = port.ends.as_ref().map_or(rows, |ends| ends.len() as u64);
        if scopes != ordinals.len() as u64 || port.ends.as_ref().is_some_and(|e| e.last() != Some(&rows)) {
            return Err(invalid("an earlier result does not cover its input"));
        }
    }
    let empty = Arc::<[u8]>::default();
    let mut kept = Kept::with_capacity(count as usize);
    for parent in 0..count {
        // Windows over all rows have no key and are numbered through.
        let (key, window) = groups.keys.get(parent as usize).map_or((&empty, parent), |(key, w)| (key, *w));
        let Some(&scope) = ordinals.get(&(key.as_ref(), window)).filter(|_| now.same(&before, key, window))
        else {
            kept.push(None);
            continue;
        };
        let mut frames = Vec::with_capacity(starts.len());
        for ((name, port), starts) in earlier.ports.iter().zip(&starts) {
            let batch = stored(port, scope, starts, join)?;
            groups.check(parent, &batch)?;
            frames.push((named(name), batch));
        }
        kept.push(Some(frames));
    }
    Ok(kept)
}

/// Leave only the rows of the scopes that are called again. Each domain of a
/// cogroup has its own row count and encounter order.
fn narrow(
    call: &CallSpec,
    batches: &mut Pages,
    memberships: &Map<SlotKey, Vec<u32>>,
    kept: &Kept,
) -> Result<()> {
    for (domain, slots) in call.collected() {
        let ids = memberships.get(domain).ok_or(Error::PlanStale)?;
        let mut changed =
            (0..ids.len() as u32).filter(|&i| kept[ids[i as usize] as usize].is_none()).collect::<Vec<_>>();
        // A later window of a key no longer follows the row that placed the
        // key. In scope order the worker still meets the keys as they appear.
        changed.sort_by_key(|&i| ids[i as usize]);
        let selected = UInt32Array::from(changed);
        for slot in slots.into_iter().collect::<Set<_>>() {
            let batch = batches.get_mut(&slot).ok_or(Error::PlanStale)?;
            *batch = arrow_select::take::take_record_batch(batch, &selected).map_err(runtime)?;
        }
        let rows_slot = batches.get_mut(domain).ok_or(Error::PlanStale)?;
        *rows_slot = rows_slot.slice(0, selected.len());
    }
    Ok(())
}

pub async fn replay_groups(
    task: Task<'_>,
    inputs: &impl Streams,
    worker: &mut impl WorkerCall,
    output: &mut impl Output,
    mut earlier: Earlier,
) -> Result<u64> {
    driver::check(task)?;
    driver::active(worker)?;
    let op = task.operation;
    let OpKind::Compute { call, .. } = &op.kind else { return Err(Error::PlanStale) };
    if !matches!(task.stage.work, tl_work::WorkKind::Bucketed) || !op.keeps_scopes() || task.units.len() != 1
    {
        return Err(Error::PlanStale);
    }
    for (name, port) in &mut earlier.ports {
        described(op, name, &mut port.pages)?;
    }
    let binding = Binding::new(op)?;
    let domains = collection_domains(call, binding.domains.as_deref())?;
    // The earlier rows only save work. An input too large to hold here is
    // grouped again in full, with the bounded memory of a first run.
    let (mut batches, groups, ids, kept) = if earlier.inputs.is_some() {
        let mut batches = match read(task, inputs, op.value_slots()).await {
            Err(error) if overflowed(&error) => return driver::execute(task, inputs, worker, output).await,
            read => read?.0,
        };
        let mut ids = Map::new();
        let order = binding.domains.as_deref();
        let (count, groups) =
            Groups::expected(call, &mut batches, &Cursors::default(), order, None, Some(&mut ids))?;
        if let InvocationScope::Window { keys: 0, count } = call.scope {
            let rows = u32::try_from(rows(&batches, domains[0])?).map_err(runtime)?;
            ids.insert(domains[0].clone(), (0..rows).map(|row| row / count).collect());
        }
        let join = inputs.join();
        // Without a proof every scope is called, as on a first run.
        let kept = unchanged(call, &domains, &batches, &groups, count, &earlier, join.as_ref())
            .unwrap_or_else(|_| vec![None; count as usize]);
        (batches, groups, ids, kept)
    } else {
        let InvocationScope::Keyed { keys } = call.scope else { return Err(Error::PlanStale) };
        let mut key_slots = Set::new();
        for &domain in &domains {
            key_slots.insert(domain.clone());
            key_slots.extend((0..keys as usize).map(|k| CallSpec::group_slot(domain, k)));
        }
        let (mut batches, held) = match read(task, inputs, key_slots.iter()).await {
            Err(error) if overflowed(&error) => return driver::execute(task, inputs, worker, output).await,
            read => read?,
        };
        let (groups, ids) = index_keys(&domains, keys as usize, &batches)?;
        let port = earlier.ports.get("").filter(|port| port.ends.is_none()).ok_or(Error::PlanStale)?;
        let kept = by_key(&groups, keys as usize, &port.pages)?;
        // Payload and side columns are needed only when a group changed.
        if kept.iter().any(Option::is_none) {
            let payload = op.inputs.keys().filter(|s| !key_slots.contains(*s)).collect::<Vec<_>>();
            match read(task, inputs, payload.into_iter()).await {
                Ok((payloads, bytes)) if held.saturating_add(bytes) <= INPUT_BYTES => {
                    batches.extend(payloads)
                }
                Err(error) if !overflowed(&error) => return Err(error),
                _ => {
                    drop(batches);
                    return driver::execute(task, inputs, worker, output).await;
                }
            }
            for arg in call.args.values() {
                let Arg::Input { domain, delivery, value } = arg else { continue };
                if matches!(delivery, Delivery::List | Delivery::Iterator) {
                    aligned(value, rows(&batches, domain)?, &batches)?;
                }
            }
        }
        (batches, groups, ids, kept)
    };
    verify(task, ids.values().map(|m| m.len() as u64).sum())?;
    let count = kept.len();
    let changed = kept.iter().any(Option::is_none);
    if changed {
        check_sides(call, &batches)?;
        narrow(call, &mut batches, &ids, &kept)?;
    }
    let mut merge = Merge { output, groups, kept, next: 0, open: None };
    if changed {
        binding.projected(batches).invoke_at(worker, &mut merge, 0).await?;
    }
    merge.restore().await?;
    if merge.next != count {
        return Err(Error::PlanStale);
    }
    Ok(count as u64)
}
