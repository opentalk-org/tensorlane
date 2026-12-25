//! Leaf call specifications: arguments, invocation domains, input order and delivery.
use serde::{Deserialize, Serialize};
use tl_core::Map;

use crate::SlotKey;

// Invocation domains refer to slots in OpNode.inputs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum InvocationScope {
    Once,
    #[default]
    Row,
    Global,
    Keyed {
        keys: u32,
    },
    Window {
        keys: u32,
        count: u32,
    },
    Ranks {
        count: u32,
        assignment: RankAssignment,
    },
}

/// Membership affects logical results and cache identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum RankAssignment {
    /// Assign zero-based input position i to rank i % count.
    RoundRobinV1,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputOrder {
    #[default]
    Input,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Delivery {
    Row,
    Batch,
    List,
    Iterator,
    Broadcast,
    Latest,
    Value,
}

/// After removing the physical batch envelope, interpret the outer type once.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputDelivery {
    #[default]
    Single,
    List,
    Iterator,
    /// A positional tuple of independently sized lists.
    Independent,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallSpec {
    pub file: String,
    pub symbol: String,
    pub constructor: Map<String, Arg>,
    pub args: Map<String, Arg>,
    pub scope: InvocationScope,
    pub order: InputOrder,
    pub output: OutputDelivery,
    pub key: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Arg {
    Literal(String),
    /// Fixed tensor declaration and a checked row-major JSON vector.
    Tensor(Vec<String>, String),
    Secret(String),
    List(Vec<Arg>),
    Tuple(Vec<Arg>),
    Record(String, Map<String, Arg>),
    Input {
        value: Projection,
        domain: SlotKey,
        delivery: Delivery,
    },
}

/// Only an input with an explicit domain and delivery can read Arrow columns.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Projection {
    Slot(SlotKey),
    Record(String, Map<String, SlotKey>),
}
