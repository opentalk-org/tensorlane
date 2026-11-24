//! Shared clusters (design §6): tokens, the organization boundary, host policies and
//! client-owned stores. A local project uses none of it: while a cluster has no token,
//! its coordinator serves connections from its own machine only, without credentials.

mod policy;
mod registry;
mod sts;

pub use policy::{Policy, policy_rejects};
pub use registry::{
    Access, Grant, LOCAL_ORG, Registry, check_name, org_of, project_name, random_hex,
};
pub use sts::assume_role;
