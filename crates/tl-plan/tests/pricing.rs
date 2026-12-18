//! RT0020.7. Distinguish an explicit zero price from unknown amounts.
#[path = "support/audio.rs"]
mod audio;
mod support;
use support::Base;
use tl_catalog::{Pricing, ProbeResult};
use tl_core::{Map, Result};
use tl_graph::TargetPort;
use tl_plan::{PlanRequest, derive_keys, finalize_plan};
use tl_work::TelemetrySnapshot;

fn estimates(
    req: &PlanRequest,
    mut inputs: ProbeResult,
    pricing: &Pricing,
) -> Result<(Option<f64>, Option<f64>)> {
    let base = Base::default();
    let (keys, spec) = derive_keys(req, &(&base).into())?;
    inputs.binding = spec.binding;
    let plan = finalize_plan(keys, &inputs, &Map::new(), pricing)?;
    Ok((plan.report.est_worker_s, plan.report.est_usd))
}

#[test]
fn metadata_only_has_no_time_or_price_basis() -> Result<()> {
    let (mut req, input, _) = audio::clips();
    req.targets = vec![TargetPort { node: input.clone(), port: None }];
    assert_eq!(estimates(&req, audio::source(&input, "a", "pcm", "old"), &Pricing::default())?, (None, None));
    Ok(())
}

#[test]
fn unknown_explicit_and_historical_rates_are_distinct() -> Result<()> {
    let (mut req, input, id) = audio::clips();
    let source = audio::source(&input, "a", "pcm", "old");
    let mut pricing = Pricing::default();
    assert_eq!(estimates(&req, source.clone(), &pricing)?, (None, None));
    let rate = "cost_per_1k_rows".to_owned();
    for (cost, expected) in [("0", 0.), ("2.5", 125.)] {
        req.graph.nodes.get_mut(&id).unwrap().hints.insert(rate.clone(), cost.into());
        assert_eq!(estimates(&req, source.clone(), &pricing)?, (None, Some(expected)));
    }
    pricing
        .history
        .insert("transcribe".into(), TelemetrySnapshot { rows: 10000, worker_s: 10., usd: 6., bytes: 0 });
    assert_eq!(estimates(&req, source.clone(), &pricing)?, (Some(50.), Some(125.)));
    req.graph.nodes.get_mut(&id).unwrap().hints.remove(&rate);
    assert_eq!(estimates(&req, source.clone(), &pricing)?, (Some(50.), Some(30.)));
    audio::map(&mut req, &id, "unpriced");
    assert_eq!(estimates(&req, source, &pricing)?, (None, None));
    Ok(())
}

#[test]
fn full_hit_does_not_invent_estimates_without_history() -> Result<()> {
    let (req, input, id) = audio::clips();
    let mut facts = audio::source(&input, "a", "pcm", "old");
    let prior = audio::plan(&req, &Base::default(), facts.clone())?;
    let snapshot = &prior.resolved.nodes[&id].snapshot_hash;
    facts.certificates.insert(id.clone(), audio::proof(snapshot, audio::root("complete", &["text"])));
    let plan = audio::plan(&req, &Base::default(), facts)?;
    assert!(plan.stages.is_empty());
    assert_eq!((plan.report.est_worker_s, plan.report.est_usd), (None, None));
    Ok(())
}

/// A measured auto map feeds a single subscriber. No evidence, ambiguous
/// costs or a target demand must all retain the map.
#[test]
fn automatic_retention_obeys_strict_prices_replay_and_visibility() -> Result<()> {
    use tl_catalog::{OperationPolicy, RetentionPrice};
    use tl_graph::{
        Arg, CallSpec, ComputeShape, Delivery, InputRef, InvocationScope, OpKind, PersistMode, Projection,
        Runtime,
    };
    let (mut req, input, id) = audio::clips();
    req.graph.nodes.get_mut(&id).unwrap().persist = PersistMode::Auto;
    let mut call = CallSpec { scope: InvocationScope::Global, ..Default::default() };
    call.args.insert(
        "pos:0".into(),
        Arg::Input {
            domain: "group:0".into(),
            value: Projection::Slot("pos:0".into()),
            delivery: Delivery::Iterator,
        },
    );
    let mut out = audio::op(
        "count",
        OpKind::Compute { shape: ComputeShape::Reduce, runtime: Runtime::Python, call: Box::new(call) },
    );
    let r = InputRef { node: id.clone(), ..Default::default() };
    out.inputs = Map::from([("group:0".into(), r.clone()), ("pos:0".into(), r.at(0))]);
    req.targets = vec![TargetPort { node: req.graph.insert(out)?, port: None }];
    let row = TelemetrySnapshot { rows: 1, bytes: 2 << 20, worker_s: 0.25, usd: 0. };
    let price = RetentionPrice {
        worker_usd_per_s: 1.,
        input_usd: 0.,
        storage_usd_per_gb_day: 1e9 / (2 << 20) as f64,
        retention_days: 1.,
        expected_reuses: 0.,
        recovery_savings_usd: 0.,
        restore_usd: 0.,
        write_usd: 0.,
        maintenance_usd: 0.,
    };
    let plan = |req: &PlanRequest, evidence: Option<(&RetentionPrice, &TelemetrySnapshot)>, retry_drops| {
        let base = Base::default();
        let (keys, spec) = derive_keys(req, &(&base).into())?;
        let mut inputs = audio::source(&input, "a", "pcm", "old");
        inputs.binding = spec.binding;
        let mut pricing = Pricing { retry_drops, ..Default::default() };
        if let Some((price, row)) = evidence {
            pricing.policies = Map::from([(
                "transcribe".into(),
                OperationPolicy { runtime: Runtime::Python, retention: Some(price.clone()), reuse: None },
            )])
            .into();
            pricing.history.insert("transcribe".into(), row.clone());
        }
        finalize_plan(keys, &inputs, &Map::new(), &pricing)
    };
    let retained = plan(&req, None, None)?;
    let cheap = plan(&req, Some((&price, &row)), None)?;
    assert_eq!(retained.graph.nodes[&id].persist, PersistMode::Auto);
    assert_eq!(cheap.graph.nodes[&id].persist, PersistMode::Ephemeral);
    assert_eq!(cheap.report.auto_drops[&id], "transcribe");
    assert_ne!(cheap.plan_hash, retained.plan_hash);
    for sample in [
        TelemetrySnapshot { rows: 2, ..row.clone() },
        TelemetrySnapshot { bytes: 1 << 20, ..row.clone() },
        TelemetrySnapshot { worker_s: 0., ..row.clone() },
        TelemetrySnapshot { worker_s: f64::NAN, ..row.clone() },
    ] {
        assert_eq!(plan(&req, Some((&price, &sample)), None)?.plan_hash, retained.plan_hash);
    }
    for estimate in [
        RetentionPrice { worker_usd_per_s: 4., write_usd: 2., ..price.clone() },
        RetentionPrice { expected_reuses: 4., ..price.clone() },
        RetentionPrice { expected_reuses: 8., ..price.clone() },
        RetentionPrice { storage_usd_per_gb_day: 0., write_usd: 2., ..price.clone() },
        RetentionPrice { expected_reuses: f64::NAN, ..price.clone() },
        RetentionPrice { maintenance_usd: f64::INFINITY, ..price.clone() },
        RetentionPrice { restore_usd: -1., ..price.clone() },
    ] {
        assert_eq!(plan(&req, Some((&estimate, &row)), None)?.plan_hash, retained.plan_hash);
    }
    let frozen = Some(cheap.report.auto_drops);
    let expensive = RetentionPrice { expected_reuses: 8., ..price.clone() };
    assert_eq!(plan(&req, Some((&expensive, &row)), frozen.clone())?.plan_hash, cheap.plan_hash);
    assert_eq!(plan(&req, None, frozen).unwrap_err(), tl_core::Error::PlanStale);
    assert_eq!(plan(&req, Some((&price, &row)), Some(Map::new()))?.plan_hash, retained.plan_hash);
    req.targets.push(TargetPort { node: id.clone(), port: None });
    assert_eq!(plan(&req, Some((&price, &row)), None)?.graph.nodes[&id].persist, PersistMode::Stored);
    Ok(())
}

#[test]
fn sparse_edits_keep_owner_reuse_and_the_exact_change_index() -> Result<()> {
    use tl_catalog::{Changes, OperationPolicy};
    use tl_graph::{Runtime, TypeSpec};
    use tl_work::{MaskSpec, ValueMode::Force, ValuePolicy, WorkIndex};

    let (mut req, source, op) = audio::clips();
    for id in [&source, &op] {
        req.graph.nodes.get_mut(id).unwrap().outputs.get_mut("").unwrap()[0].ty = TypeSpec::Int;
    }
    let mut base = Base::default();
    let original = audio::plan(&req, &base, audio::source(&source, "a", "initial", "label"))?;
    base.nodes = original.resolved.nodes;
    let previous = base.nodes[&op].snapshot_hash.clone();
    let mut facts = audio::source(&source, "b", "changed", "label");
    facts.certificates.insert(op.clone(), audio::proof(&previous, audio::root("out", &["old"])));
    let full = audio::plan(&req, &base, facts.clone())?;
    let current = full.resolved.nodes[&op].snapshot_hash.clone();
    let selection = WorkIndex { root: "four-edits".into(), generation: 1, units: 1, rows: 4 };
    facts
        .changes
        .insert(op, Changes { columns: Default::default(), previous, current, selection: selection.clone() });
    let off = audio::plan(&req, &base, facts.clone())?;
    let reuse = Some(ValuePolicy { probe: Force, fill: Force });
    let policy = OperationPolicy { runtime: Runtime::Python, retention: None, reuse };
    let pricing =
        Pricing { policies: Map::from([("transcribe".into(), policy)]).into(), ..Default::default() };
    let (keys, spec) = derive_keys(&req, &(&base).into())?;
    facts.binding = spec.binding;
    let on = finalize_plan(keys, &facts, &Map::new(), &pricing)?;
    for plan in [&off, &on] {
        assert_eq!(plan.stages.len(), 1);
        assert!(matches!(&plan.stages[0].mask, MaskSpec::Pages(index) if index == &selection));
    }
    assert!(off.stages[0].value_policy.is_none());
    assert_eq!(on.stages[0].value_policy, reuse);
    assert_ne!(off.plan_hash, on.plan_hash);
    Ok(())
}
