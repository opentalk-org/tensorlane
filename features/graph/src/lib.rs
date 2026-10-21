//! Definitions the client sends (design §2, §3.1, §3.6): ops, call sites, views, tables,
//! recipes and `@fg.graph` groups, indexed for planning. Shapes are decided by the client
//! from signatures; this crate checks references and answers "what does this node read".

mod index;
mod loops;

pub use index::{GraphIndex, Input, InputKind};
