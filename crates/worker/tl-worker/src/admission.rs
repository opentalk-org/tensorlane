//! Resources of this node, shared by the units of every run owner. A reservation ends when its guard drops,
//! however the work ended.
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use futures_util::future::BoxFuture;
use tl_core::{Error, Result, runtime};
use tokio::sync::futures::Notified;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

/// Resource reservation enforced locally per worker process across concurrent per-run owners.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AdmissionBudget {
    pub cpu_millis: u32,
    pub ram_bytes: u64,
    pub gpu_millis: u32,
    pub vram_bytes: u64,
    pub disk_bytes: u64,
}

impl AdmissionBudget {
    pub fn fits_within(&self, available: &Self) -> bool {
        self.cpu_millis <= available.cpu_millis
            && self.ram_bytes <= available.ram_bytes
            && self.gpu_millis <= available.gpu_millis
            && self.vram_bytes <= available.vram_bytes
            && self.disk_bytes <= available.disk_bytes
    }

    fn checked_sub(&self, other: &Self) -> Option<Self> {
        Some(Self {
            cpu_millis: self.cpu_millis.checked_sub(other.cpu_millis)?,
            ram_bytes: self.ram_bytes.checked_sub(other.ram_bytes)?,
            gpu_millis: self.gpu_millis.checked_sub(other.gpu_millis)?,
            vram_bytes: self.vram_bytes.checked_sub(other.vram_bytes)?,
            disk_bytes: self.disk_bytes.checked_sub(other.disk_bytes)?,
        })
    }

    /// The sum, or an error that no work needs so much.
    pub(crate) fn checked_add(&self, other: &Self) -> Result<Self> {
        let sum = || {
            Some(Self {
                cpu_millis: self.cpu_millis.checked_add(other.cpu_millis)?,
                ram_bytes: self.ram_bytes.checked_add(other.ram_bytes)?,
                gpu_millis: self.gpu_millis.checked_add(other.gpu_millis)?,
                vram_bytes: self.vram_bytes.checked_add(other.vram_bytes)?,
                disk_bytes: self.disk_bytes.checked_add(other.disk_bytes)?,
            })
        };
        sum().ok_or_else(|| Error::Planning(format!("the reservations {self:?} and {other:?} overflow")))
    }

    /// What is left to reserve besides `held`.
    fn without(&self, held: &Self) -> Self {
        Self {
            cpu_millis: self.cpu_millis.saturating_sub(held.cpu_millis),
            ram_bytes: self.ram_bytes.saturating_sub(held.ram_bytes),
            gpu_millis: self.gpu_millis.saturating_sub(held.gpu_millis),
            vram_bytes: self.vram_bytes.saturating_sub(held.vram_bytes),
            disk_bytes: self.disk_bytes.saturating_sub(held.disk_bytes),
        }
    }
}

/// What `required` needs besides `held`.
pub(crate) fn missing(required: &AdmissionBudget, held: &[AdmissionGuard]) -> AdmissionBudget {
    held.iter().fold(*required, |rest, guard| rest.without(&guard.held()))
}

/// An idle process that keeps its memory reserved until somebody needs it.
pub(crate) trait Idle: Send + Sync {
    /// Reserved memory, or 0 without a process.
    fn held(&self) -> u64;
    /// End the process. Its memory is free again when the future is done, or a little later if that is dropped.
    fn evict(&self) -> BoxFuture<'static, ()>;
}

struct State {
    available: AdmissionBudget,
    /// Guards of running work. Those of prefetched inputs do not count.
    running: usize,
    /// Where idle processes may be, in the order in which they became idle.
    idle: Vec<Weak<dyn Idle>>,
}

impl State {
    fn idle(&mut self) -> Vec<Arc<dyn Idle>> {
        self.idle.retain(|slot| slot.strong_count() > 0);
        self.idle.iter().filter_map(Weak::upgrade).collect()
    }
}

struct Shared {
    total: AdmissionBudget,
    state: Mutex<State>,
    freed: Notify,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Decides which work may start. Clones share the budget.
#[derive(Clone)]
pub struct AdmissionController(Arc<Shared>);

impl AdmissionController {
    pub fn new(total: AdmissionBudget) -> Self {
        let state = Mutex::new(State { available: total, running: 0, idle: Vec::new() });
        Self(Arc::new(Shared { total, state, freed: Notify::new() }))
    }

    pub fn total(&self) -> AdmissionBudget {
        self.0.total
    }

    pub fn available(&self) -> AdmissionBudget {
        self.0.state().available
    }

    /// Reserve `required` now, or nothing.
    pub fn try_admit(&self, required: &AdmissionBudget) -> Option<AdmissionGuard> {
        self.take(required, true)
    }

    fn take(&self, required: &AdmissionBudget, running: bool) -> Option<AdmissionGuard> {
        let mut state = self.0.state();
        state.available = state.available.checked_sub(required)?;
        state.running += usize::from(running);
        Some(AdmissionGuard { shared: self.0.clone(), held: Mutex::new(*required), running })
    }

    /// Reserve `required` as soon as it is free. Smaller work may pass a request that has to wait, so that
    /// unrelated work never blocks. More than the whole node has is an error.
    pub async fn admit(&self, required: &AdmissionBudget) -> Result<AdmissionGuard> {
        self.check(required)?;
        let mut freed = std::pin::pin!(self.freed());
        loop {
            // Register before looking, so that a release in between still wakes this unit.
            freed.as_mut().enable();
            if let Some(guard) = self.try_admit(required) {
                return Ok(guard);
            }
            if !self.evict_for(required).await {
                freed.as_mut().await;
            }
            freed.set(self.freed());
        }
    }

    pub(crate) fn is_same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Resolves at the next release.
    pub(crate) fn freed(&self) -> Notified<'_> {
        self.0.freed.notified()
    }

    /// Whether only prefetched inputs and idle processes hold anything.
    pub(crate) fn is_idle(&self) -> bool {
        self.0.state().running == 0
    }

    pub(crate) fn check(&self, required: &AdmissionBudget) -> Result<()> {
        if required.fits_within(&self.0.total) {
            return Ok(());
        }
        Err(Error::Planning(format!("work needs {required:?}, and this worker only has {:?}", self.0.total)))
    }

    /// Let `slot` lose its process when running work needs the memory.
    pub(crate) fn watch(&self, slot: &Arc<impl Idle + 'static>) {
        let slot: Arc<dyn Idle> = slot.clone();
        let mut state = self.0.state();
        state.idle.retain(|known| known.strong_count() > 0 && !std::ptr::addr_eq(known.as_ptr(), &*slot));
        state.idle.push(Arc::downgrade(&slot));
    }

    /// End the oldest idle process if without all of them `required` would fit. Returns whether it did.
    pub(crate) async fn evict_for(&self, required: &AdmissionBudget) -> bool {
        let (idle, mut available) = {
            let mut state = self.0.state();
            (state.idle(), state.available)
        };
        // The lock of a slot comes before that of the state wherever both are held.
        let held: Vec<_> = idle.iter().map(|slot| slot.held()).collect();
        available.ram_bytes = held.iter().fold(available.ram_bytes, |sum, held| sum.saturating_add(*held));
        let oldest = idle.iter().zip(held).find(|(_, held)| *held > 0);
        let Some((slot, _)) = oldest.filter(|_| required.fits_within(&available)) else { return false };
        slot.evict().await;
        true
    }

    /// `available`, and what idle processes would give back.
    pub(crate) fn obtainable(&self) -> AdmissionBudget {
        let (idle, mut available) = {
            let mut state = self.0.state();
            (state.idle(), state.available)
        };
        let held = idle.iter().map(|slot| slot.held());
        available.ram_bytes = held.fold(available.ram_bytes, u64::saturating_add);
        available
    }

    /// Reserve what `required` needs besides `held`, which becomes a part of it. On failure `held` stays.
    pub(crate) fn extend(
        &self,
        required: &AdmissionBudget,
        held: &mut Vec<AdmissionGuard>,
    ) -> Option<AdmissionGuard> {
        let guard = self.take(&missing(required, held), true)?;
        held.drain(..).for_each(|one| guard.absorb(one));
        Some(guard)
    }
}

/// Resources held until this drops.
#[must_use = "dropping the guard releases the resources"]
pub struct AdmissionGuard {
    shared: Arc<Shared>,
    held: Mutex<AdmissionBudget>,
    running: bool,
}

impl AdmissionGuard {
    pub fn held(&self) -> AdmissionBudget {
        *self.budget()
    }

    /// The controller that this came from.
    pub(crate) fn controller(&self) -> AdmissionController {
        AdmissionController(self.shared.clone())
    }

    fn budget(&self) -> MutexGuard<'_, AdmissionBudget> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn absorb(&self, other: Self) {
        let taken = std::mem::take(&mut *other.budget());
        let mut held = self.budget();
        // Both are parts of one node, so their sum is one too.
        *held = held.checked_add(&taken).unwrap_or(self.shared.total);
    }

    /// Move `bytes` of memory to a guard of their own, for something that outlives the running work.
    pub(crate) fn split_ram(&self, bytes: u64) -> Option<Self> {
        let part = AdmissionBudget { ram_bytes: bytes, ..AdmissionBudget::default() };
        let mut held = self.budget();
        *held = held.checked_sub(&part)?;
        Some(Self { shared: self.shared.clone(), held: Mutex::new(part), running: false })
    }
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        let held = self.held();
        let mut state = self.shared.state();
        // Never more than the node has: every guard came out of its total.
        state.available = state.available.checked_add(&held).unwrap_or(self.shared.total);
        state.running -= usize::from(self.running);
        drop(state);
        self.shared.freed.notify_waiters();
    }
}

/// How many units may prepare their inputs ahead of the running ones.
#[derive(Clone)]
pub struct PrefetchWindow {
    slots: Arc<Semaphore>,
    admission: AdmissionController,
}

impl PrefetchWindow {
    pub fn new(units: usize, admission: AdmissionController) -> Self {
        Self { slots: Arc::new(Semaphore::new(units.clamp(1, Semaphore::MAX_PERMITS))), admission }
    }

    /// Wait for a place in the window. The permit is dropped when the unit starts to run.
    pub async fn enter(&self) -> Result<OwnedSemaphorePermit> {
        self.slots.clone().acquire_owned().await.map_err(runtime)
    }

    /// RAM for inputs of `bytes`, if running work leaves enough. Otherwise the unit reads them later.
    pub fn reserve(&self, bytes: u64) -> Option<AdmissionGuard> {
        let budget = AdmissionBudget { ram_bytes: bytes, ..AdmissionBudget::default() };
        self.admission.take(&budget, false)
    }
}
