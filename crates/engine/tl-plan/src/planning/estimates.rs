//! Expected cost of a plan, from measured history and declared prices.
use crate::{PlanReport, Pricing};
use tl_graph::{InputSpec, OpKind, OpNode};
use tl_run::CostSample;
use tl_types::{StageWork, WorkVolume};

/// An empty plan has no estimate. After the first compute stage, missing
/// evidence for any stage makes the corresponding total unknown.
#[derive(Default)]
pub(crate) struct Estimates {
    totals: Option<(Option<f64>, Option<f64>)>,
}

impl Estimates {
    pub(crate) fn add(&mut self, stage: &StageWork, node: &OpNode, pricing: &Pricing) {
        if matches!(
            node.kind,
            OpKind::Input(
                InputSpec::Editable
                    | InputSpec::Inline(_)
                    | InputSpec::Version { .. }
                    | InputSpec::PinnedVersion { .. }
            ) | OpKind::Union
        ) {
            return;
        }
        let (seconds, usd) = self.totals.get_or_insert((Some(0.), Some(0.)));
        let history = pricing.history.get(&node.op_hash).map(|h| &h.sample).filter(|m| m.rows > 0);
        let rows = match stage.volume {
            WorkVolume::Exact { rows_upper_bound: n, .. } if n > 0 => Some(n as f64),
            _ => None,
        };
        let historical = |metric: fn(&CostSample) -> f64| {
            let previous = history?;
            Some((rows? / previous.rows as f64) * metric(previous))
        };
        *seconds = sum(*seconds, historical(|m| m.worker_s));
        let cost = match node.hints.get("cost_per_1k_rows") {
            Some(rate) => rows.zip(rate.parse::<f64>().ok()).map(|(n, price)| n / 1000. * price),
            None => historical(|m| m.usd),
        };
        *usd = sum(*usd, cost);
    }

    pub(crate) fn write(self, summary: &mut PlanReport) {
        (summary.est_worker_s, summary.est_usd) = self.totals.unwrap_or_default();
    }
}

fn sum(total: Option<f64>, amount: Option<f64>) -> Option<f64> {
    let next = total? + amount.filter(|value| *value >= 0.)?;
    next.is_finite().then_some(next)
}
