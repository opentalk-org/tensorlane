//! Checks that need the parents' immutable roots as well as a sealed output.
//! Publication retains this part of the call contract alongside its input slots.
use crate::{Completion, TableRoot};
use serde::{Deserialize, Serialize};
use tl_graph::{ComputeShape, InputRef, InvocationScope, NodeId, OpKind, OpNode, OutputDelivery};

#[derive(Serialize, Deserialize)]
pub enum ParentCoverage {
    Rows { aligned: bool },
    Windows(u32),
    Projection,
    Spread,
    Independent,
}

impl ParentCoverage {
    pub fn of(node: &OpNode) -> Self {
        match &node.kind {
            OpKind::Sql(spec) if spec.aligned => Self::Projection,
            OpKind::Union => Self::Spread,
            OpKind::Compute { call, shape, .. } => match call.scope {
                InvocationScope::Row if node.inputs.contains_key("row") => Self::Rows {
                    aligned: *shape == ComputeShape::Map1To1
                        && !node.routes_alternatives()
                        && call.output == OutputDelivery::Single,
                },
                InvocationScope::Window { keys: 0, count } if node.inputs.contains_key("group:0") => {
                    Self::Windows(count)
                }
                _ => Self::Independent,
            },
            _ => Self::Independent,
        }
    }

    pub fn matches<'a, 'b>(
        &self,
        proof: &Completion,
        mut inputs: impl Iterator<Item = (&'a str, &'a InputRef)>,
        root: impl Fn(&NodeId, &str) -> Option<&'b TableRoot>,
    ) -> bool {
        let resolve = |input: &InputRef| root(&input.node, input.port.as_deref().unwrap_or_default());
        let mut parent = |name| inputs.find(|(slot, _)| *slot == name).and_then(|(_, input)| resolve(input));
        match self {
            Self::Independent => true,
            Self::Rows { aligned } => parent("row").is_some_and(|input| {
                proof.coverage.scopes == input.rows
                    && (!aligned || proof.ports.values().all(|port| port.domain == input.domain))
            }),
            Self::Windows(count) => parent("group:0").is_some_and(|input| {
                *count != 0 && proof.coverage.scopes == input.rows.div_ceil(u64::from(*count))
            }),
            Self::Projection => parent("$in0").is_some_and(|input| {
                proof.coverage.scopes == input.rows
                    && proof.ports.values().all(|port| port.domain == input.domain && port.rows == input.rows)
            }),
            Self::Spread => {
                // Each numbered writer contributes its rows, even repeated writers.
                let mut writers = inputs.filter(|(slot, _)| !slot.contains('.'));
                let rows = writers.try_fold(0_u64, |sum, (_, input)| sum.checked_add(resolve(input)?.rows));
                rows.is_some_and(|n| proof.ports.values().all(|port| port.rows == n))
            }
        }
    }
}
