//! What a unit holds. Its worker processes hold it too, so nothing counts as free before the last of them has
//! been reaped, however the unit ended.
use std::sync::Arc;

use tokio::sync::oneshot;

use crate::admission::AdmissionGuard;
use crate::runs::ActiveUnit;

/// The fields drop in this order: whoever waits for the end of the unit finds its resources free.
pub(crate) struct Reserved {
    guard: AdmissionGuard,
    _active: ActiveUnit,
    _ended: oneshot::Sender<()>,
}

impl Reserved {
    /// The receiver resolves once the last holder is gone.
    pub fn new(guard: AdmissionGuard, active: ActiveUnit) -> (Arc<Self>, oneshot::Receiver<()>) {
        let (ended, end) = oneshot::channel();
        (Arc::new(Self { guard, _active: active, _ended: ended }), end)
    }
}

/// Released when the process that holds it has been reaped.
pub(crate) enum Lease {
    /// A process of a running unit.
    Unit(Arc<Reserved>),
    /// An idle process, which only takes its memory.
    Idle(AdmissionGuard),
}

impl Lease {
    /// The part of a unit's memory that a process keeps when it becomes idle.
    pub fn keep(&self, bytes: u64) -> Option<AdmissionGuard> {
        match self {
            Self::Unit(unit) => unit.guard.split_ram(bytes),
            Self::Idle(_) => None,
        }
    }

    /// Memory that an idle process holds.
    pub fn idle_bytes(&self) -> u64 {
        match self {
            Self::Unit(_) => 0,
            Self::Idle(guard) => guard.held().ram_bytes,
        }
    }
}
