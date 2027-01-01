//! Units of one run that wait for a peer.
use std::collections::VecDeque;

use tl_types::{StageId, WorkUnit};

/// A lane per stage, in the order in which the stages came. All units of a stage need the same, so whoever cannot
/// place the first one skips the whole lane. No lane is empty.
#[derive(Default)]
pub(super) struct Queue {
    lanes: VecDeque<(StageId, VecDeque<WorkUnit>)>,
}

impl Queue {
    pub fn len(&self) -> usize {
        self.lanes.iter().map(|(_, units)| units.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.lanes.is_empty()
    }

    pub fn clear(&mut self) {
        self.lanes.clear();
    }

    pub fn push_back(&mut self, unit: WorkUnit) {
        // Units of one stage come together, so it is most often the last.
        match self.lanes.iter_mut().rev().find(|(stage, _)| *stage == unit.stage) {
            Some((_, units)) => units.push_back(unit),
            None => self.lanes.push_back((unit.stage.clone(), [unit].into())),
        }
    }

    /// Put a unit before all others, and its stage with it.
    pub fn push_front(&mut self, unit: WorkUnit) {
        let known = self.lanes.iter().position(|(stage, _)| *stage == unit.stage);
        let (stage, mut units) = known
            .and_then(|lane| self.lanes.remove(lane))
            .unwrap_or_else(|| (unit.stage.clone(), VecDeque::new()));
        units.push_front(unit);
        self.lanes.push_front((stage, units));
    }

    pub fn lanes(&self) -> impl Iterator<Item = (&StageId, &VecDeque<WorkUnit>)> {
        self.lanes.iter().map(|(stage, units)| (stage, units))
    }

    /// The first unit of a lane.
    pub fn first(&self, lane: usize) -> Option<&WorkUnit> {
        self.lanes.get(lane)?.1.front()
    }

    /// Take the first unit of a lane. Without any other, the next lane takes its place.
    pub fn take(&mut self, lane: usize) -> Option<WorkUnit> {
        let (_, units) = self.lanes.get_mut(lane)?;
        let unit = units.pop_front();
        if units.is_empty() {
            self.lanes.remove(lane);
        }
        unit
    }

    /// Drop the units of a stage that `keep` does not want.
    pub fn retain(&mut self, stage: &str, keep: impl Fn(&WorkUnit) -> bool) {
        let Some(lane) = self.lanes.iter().position(|(known, _)| known == stage) else { return };
        let (_, units) = &mut self.lanes[lane];
        units.retain(keep);
        if units.is_empty() {
            self.lanes.remove(lane);
        }
    }
}
