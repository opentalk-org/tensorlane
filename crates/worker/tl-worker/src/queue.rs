//! How a chain of stages waits for its resources: with the idle processes that it can use, and with its first
//! inputs already on their way.
use tl_core::{Error, Result};
use tl_types::WorkUnit;

use crate::AdmissionBudget;
use crate::admission::{AdmissionGuard, missing};
use crate::background::Background;
use crate::exec::{Budget, Prefetched, prefetch, prefetchable};
use crate::process::Warm;
use crate::stage::{Operator, StageSpec};
use crate::worker::LocalWorker;

/// One stage before it starts.
pub(crate) struct Planned {
    pub unit: WorkUnit,
    pub spec: StageSpec,
    pub budget: Budget,
}

/// Everything that a chain waited for.
pub(crate) struct Admitted {
    pub guard: AdmissionGuard,
    /// Idle processes of the stages, which are a part of the reservation now.
    pub warm: Vec<Option<Warm>>,
    pub reading: Option<Background<Result<Prefetched>>>,
}

impl LocalWorker {
    /// Reserve what a chain needs, whose stages all run at the same time. While it waits, it already fetches its
    /// first inputs if they fit in RAM.
    pub(crate) async fn admit_chain(&self, planned: &[Planned]) -> Result<Admitted> {
        let sum = |sum: AdmissionBudget, stage: &Planned| sum.checked_add(&stage.budget.reserved);
        let required = planned.iter().try_fold(AdmissionBudget::default(), sum)?;
        self.admission.check(&required)?;
        let _place = self.window.enter().await?;
        let (mut held, mut reading, mut prepared) = (Vec::new(), None, false);
        let mut freed = std::pin::pin!(self.admission.freed());
        loop {
            // Register before looking, so that a release in between still wakes this unit.
            freed.as_mut().enable();
            if let Some((guard, warm)) = self.claim(planned, &required, &mut held) {
                return Ok(Admitted { guard, warm, reading });
            }
            if !std::mem::replace(&mut prepared, true) {
                let Planned { unit, spec, .. } = planned.first().ok_or(Error::PlanStale)?;
                reading = self.prepare(unit, spec, &required, &mut held)?;
            }
            let again = self.admission.evict_for(&missing(&required, &held)).await;
            if !again && self.admission.is_idle() && !held.is_empty() {
                // Only inputs of waiting units take the rest, so somebody has to give in.
                reading = None;
                held.clear();
            } else if !again {
                freed.as_mut().await;
            }
            freed.set(self.admission.freed());
        }
    }

    /// Fetch the first inputs of a unit that has to wait.
    fn prepare(
        &self,
        unit: &WorkUnit,
        spec: &StageSpec,
        required: &AdmissionBudget,
        held: &mut Vec<AdmissionGuard>,
    ) -> Result<Option<Background<Result<Prefetched>>>> {
        let picks = prefetchable(unit, spec);
        let bytes = picks.iter().try_fold(0_u64, |sum, &index| sum.checked_add(unit.inputs[index].len));
        let bytes = bytes.ok_or_else(|| Error::Planning("the sizes of the inputs overflow".into()))?;
        if picks.is_empty() || bytes > required.ram_bytes {
            return Ok(None);
        }
        let Some(guard) = self.window.reserve(bytes) else { return Ok(None) };
        held.push(guard);
        Ok(Some(Background::spawn(prefetch(self.host.clone(), unit.inputs.clone(), picks))))
    }

    /// Reserve `required` now, together with the idle processes that the chain can use. On failure nothing changes.
    fn claim(
        &self,
        planned: &[Planned],
        required: &AdmissionBudget,
        held: &mut Vec<AdmissionGuard>,
    ) -> Option<(AdmissionGuard, Vec<Option<Warm>>)> {
        let process = |stage: &Planned| match &stage.spec.operator {
            Some(Operator::Process(process)) => Some(process.clone()),
            _ => None,
        };
        let mut warm = Vec::with_capacity(planned.len());
        for stage in planned {
            let claimed = process(stage).and_then(|process| process.claim(&self.admission));
            warm.push(claimed.map(|(warm, guard)| {
                held.push(guard);
                warm
            }));
        }
        if let Some(guard) = self.admission.extend(required, held) {
            return Some((guard, warm));
        }
        for (stage, warm) in planned.iter().zip(warm).rev() {
            if let (Some(process), Some(warm)) = (process(stage), warm)
                && let Some(guard) = held.pop()
            {
                process.unclaim(warm, guard);
            }
        }
        None
    }
}
