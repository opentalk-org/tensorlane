//! Closed SQL inputs borrow the captured columns or the current iteration's
//! immutable results. Only the assigned host can execute a view.
use super::*;
use arrow_array::{Array, Int64Array, UInt64Array};
use arrow_select::take::{TakeOptions, take};
use futures_util::{TryStreamExt, stream};

/// A filter carries dense ordinals within one iteration. Captured rows
/// use immutable positions resolved once per pair of outer domains.
#[derive(Default)]
pub(super) struct Domains {
    aliases: Map<InputRef, InputRef>,
    masks: Map<InputRef, (InputRef, UInt64Array)>,
    captures: Map<(InputRef, InputRef), Option<UInt64Array>>,
    bytes: usize,
}

impl Domains {
    fn root<'a>(&'a self, row: &'a InputRef) -> &'a InputRef {
        self.aliases.get(row).unwrap_or(row)
    }

    pub(super) fn prepare(
        outer: &OpNode,
        order: &[&OpNode],
        resolve: impl Fn(&str, &str, usize) -> Result<Option<Vec<u64>>>,
    ) -> Result<Self> {
        let mut domains = Self::default();
        let mut inputs = Map::new();
        for (slot, r) in &outer.inputs {
            inputs.entry(InputRef { column: None, ..r.clone() }).or_insert(slot);
        }
        let mut filters = Map::new();
        for op in order {
            let row = InputRef { node: op.id.clone(), ..InputRef::default() };
            if let Some(slot) = op.projection_slot() {
                let source = op.inputs.get(slot).ok_or(Error::PlanStale)?;
                domains.aliases.insert(row, domains.root(source).clone());
            } else if matches!(&op.kind, OpKind::Sql(spec) if spec.filtered()) {
                let parent = op.inputs.get("$in0").ok_or(Error::PlanStale)?;
                filters.insert(row, domains.root(parent).clone());
            }
            let Some(driver) = op.inputs.get("row") else { continue };
            let mut base = domains.root(driver);
            while let Some(parent) = filters.get(base) {
                base = parent;
            }
            let Some((base, left)) = inputs.get_key_value(base) else { continue };
            for (slot, r) in &op.inputs {
                if !matches!(op.input_delivery(slot), Some(Delivery::Row | Delivery::Batch)) {
                    continue;
                }
                let origin = InputRef { column: None, ..r.clone() };
                let target = domains.root(&origin);
                if target == base {
                    continue;
                }
                let Some(right) = inputs.get(target) else { continue };
                let pair = (base.clone(), target.clone());
                if let std::collections::btree_map::Entry::Vacant(slot) = domains.captures.entry(pair) {
                    let selected = resolve(left, right, FRAME_LIMIT - domains.bytes)?;
                    if let Some(indices) = &selected {
                        domains.bytes = domains
                            .bytes
                            .checked_add(indices.len() * size_of::<u64>())
                            .filter(|n| *n <= FRAME_LIMIT)
                            .ok_or(Error::PlanStale)?;
                    }
                    slot.insert(selected.map(UInt64Array::from));
                }
            }
        }
        Ok(domains)
    }

    pub(super) fn begin(&mut self) -> usize {
        self.masks.clear();
        FRAME_LIMIT - self.bytes
    }

    pub(super) fn gather(
        &self,
        driver: &InputRef,
        column: &InputRef,
        array: &ArrayRef,
        rows: usize,
        remaining: &mut usize,
    ) -> Result<ArrayRef> {
        if rows == array.len() {
            return Ok(array.clone());
        }
        let origin = InputRef { column: None, ..column.clone() };
        let target = self.root(&origin);
        let mut input = self.root(driver);
        let mut indices = None;
        while input != target {
            let (parent, positions) = match self.masks.get(input) {
                Some((parent, positions)) => (parent, positions),
                None => match self.captures.get(&(input.clone(), target.clone())) {
                    Some(Some(positions)) => (target, positions),
                    Some(None) => break,
                    None => return Err(invalid("missing loop filter ancestry")),
                },
            };
            indices = Some(match indices {
                None => positions.clone(),
                Some(selected) => take(positions, &selected, Some(TakeOptions { check_bounds: true }))
                    .map_err(runtime)?
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or(Error::PlanStale)?
                    .clone(),
            });
            input = parent;
        }
        let selected = indices.ok_or(Error::PlanStale)?;
        if selected.len() != rows || selected.values().last().is_some_and(|&n| n >= array.len() as u64) {
            return Err(invalid("loop filter outside projected column"));
        }
        let result = take(array.as_ref(), &selected, None).map_err(runtime)?;
        *remaining = remaining
            .checked_sub(result.get_array_memory_size())
            .ok_or_else(|| runtime("loop gather exceeds capacity"))?;
        Ok(result)
    }

    pub(super) async fn evaluate<B: Stream<Item = Result<RecordBatch>> + Send>(
        &mut self,
        op: &OpNode,
        spec: &SqlSpec,
        data: &Slots,
        frames: &mut Collected<'_>,
        view: impl FnOnce(&SqlSpec, Vec<(Schema, BoxStream<'static, Result<RecordBatch>>)>) -> Result<B> + Send,
    ) -> Result<()> {
        let mut tables = Vec::new();
        for source in relations(op, data)? {
            let rows = length(data, &op.inputs[&source.names[0]])?;
            let values = source
                .names
                .iter()
                .skip(1)
                .map(|name| column(data, &op.inputs[name]))
                .collect::<Result<_>>()?;
            let batch = table(&source.fields, values, rows)?;
            let pages: BoxStream<'static, _> = Box::pin(stream::iter([Ok(batch)]));
            tables.push((source.fields, pages));
        }
        let schema = op.outputs.get("").ok_or(Error::PlanStale)?;
        let target = ArrowSchema::new(worker_fields(schema)?);
        let mut pages = std::pin::pin!(view(spec, tables)?);
        let mut selected = Vec::new();
        while let Some(mut page) = pages.try_next().await? {
            relational::validate(&page, &target, spec)?;
            charge(frames.remaining, &page)?;
            if spec.filtered() {
                let positions = page.remove_column(schema.len());
                let positions = positions
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .filter(|a| a.null_count() == 0)
                    .ok_or_else(|| invalid("missing loop filter ordinals"))?;
                for &n in positions.values() {
                    let at = u64::try_from(n).map_err(runtime)?;
                    if selected.last().is_some_and(|&before| at <= before) {
                        return Err(invalid("unordered loop filter ordinals"));
                    }
                    selected.push(at);
                }
            }
            frames.pages.entry(String::new()).or_default().push(page);
        }
        if spec.filtered() {
            let parent = op.inputs.get("$in0").ok_or(Error::PlanStale)?;
            let rows = length(data, parent)?;
            if selected.last().is_some_and(|&n| n >= rows as u64) {
                return Err(invalid("loop filter outside input"));
            }
            let row = InputRef { node: op.id.clone(), ..InputRef::default() };
            self.masks.insert(row, (self.root(parent).clone(), UInt64Array::from(selected)));
        }
        Ok(())
    }
}
