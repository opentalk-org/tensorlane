//! Whether a stage looks up stored answers, and where it stores its own.
use crate::facts::closed_inputs;
use crate::{CacheRule, OperationPolicy, Pricing, RetrySpec, refresh, work};
use tl_core::{Hash, Map, Result, invalid};
use tl_graph::{DesiredGraph, InputOrder, InputSpec, NodeId, OpKind, OpNode, PersistMode, Runtime, TypeSpec};
use tl_types::{Answers, MaskSpec, StageWork, ValueMode, ValuePolicy};

/// What decides reuse beyond the operation itself. A loop's later iterations
/// join a running plan under the rules of its admission.
#[derive(Clone, Debug, Default)]
pub(crate) struct ReuseRules {
    /// Store policies by executable, which override the measured-cost default.
    explicit: Map<Hash, (Runtime, ValuePolicy)>,
    retry: Option<Repeats>,
}

/// What a retry repeats.
#[derive(Clone, Copy, Debug)]
struct Repeats {
    only_errors: bool,
    filtered: bool,
}

impl ReuseRules {
    pub(super) fn new(pricing: &Pricing, retry: Option<&RetrySpec>) -> Self {
        let explicit =
            |(hash, policy): (&Hash, &OperationPolicy)| Some((hash.clone(), (policy.runtime, policy.reuse?)));
        Self {
            explicit: pricing.policies.iter().filter_map(explicit).collect(),
            retry: retry.map(|r| Repeats { only_errors: r.only_errors, filtered: r.filter.is_some() }),
        }
    }

    fn policy(&self, node: &OpNode) -> Option<ValuePolicy> {
        let OpKind::Compute { runtime, .. } = &node.kind else { return None };
        self.explicit.get(&node.op_hash).filter(|(own, _)| own == runtime).map(|(_, policy)| *policy)
    }

    /// Value reuse is automatic for eligible operations. A repeated call never
    /// looks up what it repeats, but stores its answers for the runs after it.
    pub(crate) fn assign(
        &self,
        graph: &DesiredGraph,
        cache: &[CacheRule],
        node: &OpNode,
        refreshed: bool,
        answers: &mut Answers,
        stage: &mut StageWork,
    ) -> Result<()> {
        let explicit = self.policy(node);
        let auto = ValuePolicy { probe: ValueMode::Auto, fill: ValueMode::Auto };
        let allowed = (explicit.is_some() || automatic(node)) && stage.canonical_op_hash == node.op_hash;
        let repeats = self.retry.is_some() || refreshed || refresh::cache_targets_node(cache, node);
        if !repeats {
            if allowed && matches!(stage.mask, MaskSpec::None | MaskSpec::Pages(_)) {
                stage.value_policy = supported(node, graph, explicit.unwrap_or(auto))?;
            }
        } else {
            // It also repeats calls whose first answers are already on record.
            if !answers.renewed() && self.retry.is_some_and(|r| !r.only_errors) {
                answers.extend();
            }
            if answers.renewed() {
                let fills = explicit.is_none_or(|p| p.fill != ValueMode::Off)
                    && self.retry.is_none_or(|r| !r.filtered)
                    && allowed
                    && supported(node, graph, auto)?.is_some();
                if !fills {
                    // Nothing would tell the new answers from the earlier ones.
                    answers.renew();
                } else {
                    // Rows left in place keep their earlier answers, so each new
                    // one has to be on record.
                    let partial = answers.marks.len() > 1;
                    let fill = if partial { ValueMode::Force } else { ValueMode::Auto };
                    stage.value_policy = Some(ValuePolicy { probe: ValueMode::Off, fill });
                }
            }
        }
        if stage.value_policy.is_some() {
            stage.answers.clone_from(&answers.marks);
        }
        Ok(())
    }

    /// Whether workers may reuse single key partitions. Only stored SQL over stored
    /// tables qualifies. Workers prove each key's complete ordered input separately,
    /// including N-way key joins, and evaluate everything when unproven.
    pub(crate) fn partitions(&self, graph: &DesiredGraph, cache: &[CacheRule], node: &OpNode) -> bool {
        let OpKind::Sql(spec) = &node.kind else { return false };
        let stored = |id: &NodeId| {
            let parent = &graph.nodes[id];
            parent.persist != PersistMode::Ephemeral
                && !matches!(parent.kind, OpKind::Loop { .. } | OpKind::Input(InputSpec::Feedback(_)))
        };
        // A global two-input view may be a broadcast CROSS JOIN. The worker proves
        // that exact shape or evaluates the full snapshot.
        (spec.incremental || spec.columns.len() == 2)
            && !spec.volatile
            && !spec.aligned
            && !spec.filtered()
            && spec.system_inputs.is_empty()
            && !spec.columns.is_empty()
            && self.retry.is_none()
            && !refresh::cache_targets_node(cache, node)
            && node.persist != PersistMode::Ephemeral
            && node.inputs.values().all(|input| stored(&input.node))
    }
}

/// Automatic reuse covers operations that observe only their arguments:
/// no actors, no secrets, no ready order and no volatile SQL
/// (docs/requirements.md). Measured cost then decides probes and fills.
fn automatic(node: &OpNode) -> bool {
    node.actors.is_empty()
        && node.secret_names().is_empty()
        && closed_inputs(node).is_none()
        && !work::volatile_sql(node)
        // A ready-order call observes completion order, which values cannot replay.
        && !matches!(&node.kind, OpKind::Compute { call, .. } if call.order == InputOrder::Ready)
}

fn supported(node: &OpNode, graph: &DesiredGraph, policy: ValuePolicy) -> Result<Option<ValuePolicy>> {
    use ValueMode::{Force, Off};
    if policy.probe == Off && policy.fill != Force {
        return Ok(None);
    }
    let unsupported = || {
        if policy.probe == Force || policy.fill == Force {
            Err(invalid(
                "forced value reuse requires a stored, pure, input-ordered row map, expansion or routed alternative",
            ))
        } else {
            Ok(None)
        }
    };
    // A temporary result is never written durably, so neither are its values.
    if node.persist == PersistMode::Ephemeral || !node.value_dedup_eligible() || node.inputs.len() < 2 {
        return unsupported();
    }
    for source in node.inputs.values() {
        let Some(i) = source.column else { continue };
        let Some(field) = graph
            .nodes
            .get(&source.node)
            .and_then(|parent| parent.outputs.get(source.port.as_deref().unwrap_or_default()))
            .and_then(|schema| schema.get(i))
        else {
            return unsupported();
        };
        let ty = match &field.ty {
            TypeSpec::Nullable(t) => t.as_ref(),
            t => t,
        };
        if matches!(ty, TypeSpec::Named(_)) {
            return unsupported();
        }
    }
    Ok(Some(policy))
}
