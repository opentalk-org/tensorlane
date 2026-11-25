//! Definitions the client sends (design §2, §3.1, §3.6): ops, call sites, views, tables,
//! recipes and `@fg.graph` groups, indexed for planning. Shapes are decided by the client
//! from signatures; this crate checks references and answers "what does this node read".
//! It also describes them as boxes and edges for `fg graph` (`describe`, `merge`).

mod diagram;
mod index;
mod loops;
pub mod streaming;

pub use diagram::{BoxKind, Described, Diagram, Edge, Flow, NodeBox, Sample, describe, merge};
pub use index::{DiskCached, GraphIndex, Input, InputKind};
