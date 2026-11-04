//! Definitions the client sends (design §2, §3.1, §3.6): ops, call sites, views, tables,
//! recipes and `@fg.graph` groups, indexed for planning. Shapes are decided by the client
//! from signatures; this crate checks references and answers "what does this node read".
//! It also draws them: `fg diagram` (`describe`, `merge`, `render`).

mod diagram;
mod index;
mod layout;
mod loops;

pub use diagram::{Counts, Described, Flow, Sample, describe, merge};
pub use index::{DiskCached, GraphIndex, Input, InputKind, Kept};
pub use layout::{BoxKind, Diagram, Edge, NodeBox, Placed, place, render};
