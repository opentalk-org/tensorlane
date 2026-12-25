//! Authorize sessions and select the owning project.
//! Host interfaces scope repository reads, uploads and recovery. No worker execution.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use tl_api::{Access, Operation, Permission};
use tl_core::{Error, Result};
use tl_run::{Caller, StoreId};

/// What a request asks of the token it carries.
#[derive(Clone, Copy)]
pub enum Ask<'a> {
    Operation(&'a Operation),
    /// All of these, with no list of names, branches or a commit.
    Whole(&'a [Permission]),
    /// To go on with an edit or an actor session that was admitted before.
    Resume,
}

impl Ask<'_> {
    fn check(self, access: &Access) -> Result<()> {
        match self {
            Ask::Operation(operation) => access.allows(operation),
            Ask::Whole(permissions) => {
                if access.branches.is_some() {
                    return Err(Error::PermissionDenied("this needs a token for every branch".into()));
                }
                permissions.iter().try_for_each(|permission| access.require(*permission, None))
            }
            // It was allowed when it began, and only its own caller resumes it.
            Ask::Resume => Ok(()),
        }
    }
}

/// Authentication material stays at this boundary. Do not log or persist raw tokens.
pub struct Credential(pub String);

pub type Authorized<'a, Owner> = (&'a Owner, Caller);

/// The result is a direct reference, not a second RPC endpoint. A failed
/// lookup or authorization must never invoke any method on a coordinator.
pub trait Registry {
    type Owner;
    fn authorize(
        &self,
        credential: &Credential,
        store: &StoreId,
        ask: Ask<'_>,
    ) -> Result<Authorized<'_, Self::Owner>>;
}

mod backup;
mod hosted;
pub use hosted::{leased_actor, start};
mod identity;
mod local;
mod retirement;
mod secret;
mod session;
mod upkeep;

pub use identity::{Authority, Config as IdentityConfig, Connection, ProjectConfig};
pub use local::{
    Attach, AttachFuture, Embedded, Ended, NodeParts, Release, ReleaseFuture, StartGateways,
    open_local_project,
    remove::{preview_checkout as preview_checkout_removal, remove as remove_store},
    serve_local,
    workbench::{LocalProject, serve_workbench},
};
pub use secret::{actor as actor_secrets, local as local_secret, lookup as lookup_secrets};
pub type Project = tl_coord::Project<tl_storage::Provider>;

/// Owner runtime shared by the local host and the hosted server. Assignment
/// futures nest deeply (limits, streams, replay); unoptimized builds overflowed
/// tokio's 2 MiB default. Stack pages are committed only when touched.
fn owner_runtime() -> tl_core::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(64 << 20)
        .enable_all()
        .build()
        .map_err(tl_core::runtime)
}
