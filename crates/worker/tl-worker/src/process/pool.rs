//! The idle process of an operation. It keeps its memory reserved, and gives way to work that needs it.
use std::sync::{Mutex, PoisonError};

use futures_util::FutureExt;
use futures_util::future::BoxFuture;

use super::blob::Mounts;
use super::child::Child;
use crate::admission::{AdmissionController, AdmissionGuard, Idle};
use crate::lease::Lease;

/// Largest memory of a process that stays warm between units.
const IDLE_BYTES: u64 = 256 << 20;

/// What a process was started for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Mode {
    /// Rows of one vector.
    pub width: Option<u32>,
    /// One vector at a time, whatever the operation allows.
    pub serial: bool,
}

/// A process that serves call after call.
pub(crate) struct Warm {
    pub(super) mode: Mode,
    pub(super) child: Child,
}

#[derive(Default)]
pub(super) struct Pool(Mutex<Option<Warm>>);

impl Pool {
    fn slot(&self) -> std::sync::MutexGuard<'_, Option<Warm>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take the process and its reservation, if both belong to this node and are still good.
    pub fn claim(&self, admission: &AdmissionController) -> Option<(Warm, AdmissionGuard)> {
        let mut warm = self.slot().take()?;
        match warm.child.hold(None) {
            Some(Lease::Idle(guard)) if warm.child.is_running() && guard.controller().is_same(admission) => {
                Some((warm, guard))
            }
            lease => {
                // Dropping it kills and reaps it, and only then the lease ends.
                warm.child.hold(lease);
                None
            }
        }
    }

    /// Keep an idle process with `guard` for its memory, in place of any other.
    pub fn put(&self, mut warm: Warm, guard: AdmissionGuard) {
        warm.child.hold(Some(Lease::Idle(guard)));
        let previous = self.slot().replace(warm);
        drop(previous);
    }
}

impl Warm {
    /// The process becomes a part of a running unit.
    pub(crate) fn join(&mut self, lease: Lease) {
        self.child.hold(Some(lease));
    }

    /// The memory that stays reserved for the process while it is idle. `None` if it is not worth that.
    pub(super) fn retire(&mut self) -> Option<AdmissionGuard> {
        let bytes = self.child.resident().ok().filter(|bytes| *bytes <= IDLE_BYTES)?;
        // Whatever is left there belonged to the unit.
        self.child.mounts.as_mut().map_or(Ok(()), Mounts::clear).ok()?;
        self.child.lease()?.keep(bytes)
    }
}

impl Idle for Pool {
    fn held(&self) -> u64 {
        self.slot().as_ref().and_then(|warm| warm.child.lease()).map_or(0, Lease::idle_bytes)
    }

    fn evict(&self) -> BoxFuture<'static, ()> {
        let warm = self.slot().take();
        async move {
            if let Some(warm) = warm {
                warm.child.stop().await;
            }
        }
        .boxed()
    }
}
