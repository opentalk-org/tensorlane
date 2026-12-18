//! Stored reads and live subscriptions share revocation and range checks.
use super::*;

impl<S> JobAccess<S> {
    /// Only slots in this live loop grant may participate in a capture join.
    pub fn capture_positions(&self, driver: &str, source: &str, limit: usize) -> Result<Option<Vec<u64>>> {
        current(&self.state)?;
        self.feedback()?;
        self.write.live(&self.store)?;
        let root = |key: &str| self.slots.get(key).map(|s| &s.root).ok_or(Error::PlanStale);
        self.store.ancestor_positions(root(driver)?, root(source)?, limit)
    }

    pub fn fields(&self) -> Result<Map<SlotKey, Field>> {
        if let Some(peer) = &self.peer {
            return Ok(peer.fields.clone());
        }
        self.slots
            .iter()
            .filter_map(|(slot, input)| {
                let &index = input.projection.first()?;
                Some(
                    input
                        .schema
                        .get(index)
                        .cloned()
                        .map(|field| (slot.clone(), field))
                        .ok_or(Error::PlanStale),
                )
            })
            .collect()
    }
}
impl<S: ObjectStore + Clone + 'static> JobAccess<S> {
    pub(super) fn open_input(
        &self,
        slot: &str,
        unit: &UnitKey,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        current(&self.state)?;
        self.write.live(&self.store)?;
        if let Some(peer) = &self.peer {
            if unit != &self.unit {
                return Err(Error::PlanStale);
            }
            return self.guard(peer.open(slot)?);
        }
        let input = self
            .slots
            .get(slot)
            .filter(|_| unit == &self.unit)
            .ok_or_else(|| invalid("input outside job grant"))?;
        let mut schema = input.schema.clone();
        if let Some(&field) = input.projection.first() {
            schema.get_mut(field).ok_or(Error::PlanStale)?.name = slot.into();
        }
        let scan = Scan { root: &input.root.content, schema: &schema, projection: &input.projection };
        let selected = if input.delivery == Some(Delivery::Latest) {
            Some(super::super::gather::Gather::Last)
        } else {
            self.write.gather(&self.store, &input.root, input.shared())?
        };
        let frames = match selected {
            Some(selection) => self.store.gather(scan, selection)?,
            None => self.store.scan(scan),
        };
        self.guard(frames)
    }
}
