//! The HTTP server of Tensorlane: it admits requests and hands them to `tl-engine` in the same process. All
//! state is in the store, so any number of replicas can serve the same projects.
#![forbid(unsafe_code)]

mod app;
mod auth;
mod catalog;
mod control;
mod counts;
mod engine;
mod files;
mod http;
mod lifecycle;
mod listen;
mod neighbours;
mod ops;
mod projects;
mod proxy;
mod registry;
mod screen;
mod sealing;
mod secrets;
mod server;
mod source;
mod workbench;

pub use catalog::ProjectCatalog;
pub use control::{ControlStore, Stored};
pub use counts::Ongoing;
pub use engine::ProjectEngine;
pub use listen::{Door, Tls, check_peer, dial, short_address, with_address};
pub use neighbours::{Listed, Neighbour, Owner, Presence};
pub use ops::{named_actor, raised};
pub use registry::{ObjectScope, Registry};
pub use sealing::{Kek, Wiped, random_token};
pub use secrets::Vault;
pub use server::{Server, ServerConfig};
pub use source::{
    Admission, Dependency, DependencyKind, Extension, Frozen, Held, Lag, Method, ObjectBody, ObjectProxy,
    Preset, Project, ReadFile, Retention, Sources,
};
// What `Vault` gives out.
pub use tl_engine::{CheckpointKey, SecretGrant, SecretGrants};
pub use workbench::Assets;
