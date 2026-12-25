//! Whether a stage looks up stored answers, and where it stores its own.
use crate::{DerivedKeys, work};
use tl_catalog::Answers;
use tl_core::Result;
use tl_graph::OpNode;
use tl_work::{MaskSpec, StageWork, ValueMode, ValuePolicy};

/// Value reuse is automatic for eligible operations; an owner policy only
/// overrides the measured-cost default. A repeated call never looks up what it
/// repeats, but stores its answers for the runs after it.
pub(super) fn assign(
    keys: &DerivedKeys<'_>,
    node: &OpNode,
    explicit: Option<ValuePolicy>,
    refreshed: bool,
    answers: &mut Answers,
    stage: &mut StageWork,
) -> Result<()> {
    let auto = ValuePolicy { probe: ValueMode::Auto, fill: ValueMode::Auto };
    let allowed = (explicit.is_some() || work::automatic(node)) && stage.canonical_op_hash == node.op_hash;
    let retry = keys.req.retry.as_ref();
    let repeats = retry.is_some() || refreshed || work::cache_targets_node(&keys.req.cache, node);
    if !repeats {
        if allowed && matches!(stage.mask, MaskSpec::None | MaskSpec::Pages(_)) {
            stage.value_policy = work::reuse(node, &keys.req.graph, explicit.unwrap_or(auto))?;
        }
    } else {
        // It also repeats calls whose first answers are already on record.
        if !answers.renewed() && retry.is_some_and(|r| !r.only_errors) {
            answers.extend();
        }
        if answers.renewed() {
            let fills = explicit.is_none_or(|p| p.fill != ValueMode::Off)
                && retry.is_none_or(|r| r.filter.is_none())
                && allowed
                && work::reuse(node, &keys.req.graph, auto)?.is_some();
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
