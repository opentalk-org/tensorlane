//! Shared clusters (design §6): tokens, the project boundary, host policies and
//! client-owned stores. A local project uses none of it: while a cluster has no token,
//! its coordinator serves connections from its own machine only, without credentials.

mod policy;
mod registry;
mod sts;

pub use policy::Policy;
pub use registry::{Access, ClientStore, Grant, Registry, cert_fingerprint};
pub use sts::{StoreCredentials, assume_role};
