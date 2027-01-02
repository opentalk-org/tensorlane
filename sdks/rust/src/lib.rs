//! Rust HTTP client for Tensorlane.
//!
//! ```no_run
//! # #[derive(serde::Deserialize)] struct Metric { score: f64 }
//! # async fn example() -> tl_client::Result<()> {
//! let db = tl_client::connect("https://tl.company.com/demo_rl").token("tl_…").open().await?;
//! let mut rows = db.sql("SELECT * FROM metrics").at("exp/labels").rows::<Metric>().await?;
//! while let Some(row) = rows.next().await {
//!     println!("{}", row?.score);
//! }
//! let mut run = db.run("nightly").branch("exp/labels").start().await?;
//! run.wait().await?;
//! # Ok(()) }
//! ```
#![forbid(unsafe_code)]
mod actor;
mod code;
mod connect;
mod error;
mod files;
mod project;
mod rows;
mod runs;
mod server;
mod sharing;
mod table;
mod value;
mod wire;

pub use actor::{Actor, Call, Yielded};
pub use code::{Apps, Code, Version};
pub use connect::{Connect, connect};
pub use error::{Error, Kind, Result};
pub use files::{Files, Put};
pub use project::{Branch, Project, Secrets, Service, Storage, Tokens};
pub use rows::{Batches, Rows, Sql};
pub use runs::{Launch, Run, Runs};
pub use server::{CreatedProject, Listing, Projects, Screen, Server, anonymous, server};
pub use sharing::{Migrated, Shared, Transfer, Transferred};
pub use table::{After, Edited, Page, Select, Table, Trace};
pub use value::{Column, File, FileRef, Nested, Type};
pub use wire::Events;

pub use tl_api::{
    Access, Change, ChangedFile, EditAction, EditorRequest, Gc, Inspection, Json, Limits, Permission,
    PlanSummary, Revision, RunInfo, RunState, Scalar, TagChange, Target,
};
