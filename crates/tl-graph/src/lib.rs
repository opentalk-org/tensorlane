//! Checked compiler output. Names stay in SourceMap, outside serialized lineage.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use tl_core::Hash;

mod graph;
mod schema;

pub use graph::{
    ActorSpec, Arg, CallSpec, ComputeShape, DesiredGraph, InputRef, InputSpec, LoopBindings, LoopExport,
    OpKind, OpNode, PersistMode, PortRef, Runtime, SourceMap, SqlSpec, TargetPort, TuneHints, lineage,
    same_outputs,
};
pub use schema::{Field, Schema, TypeSpec};

pub type NodeId = LineageId;
pub type ActorId = Hash;
pub type PortId = String;
pub type SlotKey = String;

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LineageId(pub Hash);

impl std::fmt::Display for LineageId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
