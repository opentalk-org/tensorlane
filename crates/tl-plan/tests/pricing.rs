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
    pricing.history.insert(
        "transcribe".into(),
        TelemetrySnapshot {
            activity: None,
            call: None,
            placements: Default::default(),
            rows_cached: 0,
            logs: vec![],
            rows: 10000,
            worker_s: 10.,
            usd: 6.,
            bytes: 0,
            ..Default::default()
        },
    );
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

fn auto_reduce_graph() -> Result<(PlanRequest, tl_graph::NodeId, tl_graph::NodeId)> {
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
    Ok((req, input, id))
}

/// A measured auto map feeds a single subscriber. No evidence, ambiguous
/// costs or a target demand must all retain the map.
#[test]
fn automatic_retention_obeys_strict_prices_replay_and_visibility() -> Result<()> {
    use tl_catalog::{CostPricing, OperationPolicy};
    use tl_graph::{PersistMode, Runtime};
    let (mut req, input, id) = auto_reduce_graph()?;
    let row = TelemetrySnapshot { rows: 1, bytes: 2 << 20, worker_s: 0.25, ..Default::default() };
    let price = CostPricing {
        worker_usd_per_s: 1.,
        storage_usd_per_gb_day: 1e9 / (2 << 20) as f64,
        retention_days: 1.,
        expected_reuses: 0.,
        ..Default::default()
    };
    let plan = |req: &PlanRequest, evidence: Option<(&CostPricing, &TelemetrySnapshot)>, retry_drops| {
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
    let several = TelemetrySnapshot {
        rows: 128,
        bytes: 128 * row.bytes,
        worker_s: 128.0 * row.worker_s,
        ..row.clone()
    };
    assert_eq!(plan(&req, Some((&price, &several)), None)?.plan_hash, cheap.plan_hash);
    assert_ne!(cheap.plan_hash, retained.plan_hash);
    for sample in [
        TelemetrySnapshot { rows: 2, ..row.clone() },
        TelemetrySnapshot { rows_cached: 1, ..several },
        TelemetrySnapshot { bytes: 1 << 20, ..row.clone() },
        TelemetrySnapshot { worker_s: 0., ..row.clone() },
        TelemetrySnapshot { worker_s: f64::NAN, ..row.clone() },
    ] {
        assert_eq!(plan(&req, Some((&price, &sample)), None)?.plan_hash, retained.plan_hash);
    }
    for estimate in [
        CostPricing { worker_usd_per_s: 4., write_usd: 2., ..price.clone() },
        CostPricing { expected_reuses: 4., ..price.clone() },
        CostPricing { expected_reuses: 8., ..price.clone() },
        CostPricing { storage_usd_per_gb_day: 0., write_usd: 2., ..price.clone() },
        CostPricing { expected_reuses: f64::NAN, ..price.clone() },
        CostPricing { maintenance_usd: f64::INFINITY, ..price.clone() },
        CostPricing { restore_usd: -1., ..price.clone() },
    ] {
        assert_eq!(plan(&req, Some((&estimate, &row)), None)?.plan_hash, retained.plan_hash);
    }
    let frozen = Some(cheap.report.auto_drops);
    let expensive = CostPricing { expected_reuses: 8., ..price.clone() };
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
    use tl_work::{MaskSpec, ValueMode, ValueMode::Force, ValuePolicy, WorkIndex};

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
    // Without an owner policy a pure map reuses equal values automatically.
    assert_eq!(
        off.stages[0].value_policy,
        Some(ValuePolicy { probe: ValueMode::Auto, fill: ValueMode::Auto })
    );
    assert_eq!(on.stages[0].value_policy, reuse);
    assert_ne!(off.plan_hash, on.plan_hash);
    Ok(())
}

#[test]
fn nested_inputs_and_blob_results_bind_each_reuse_mode_to_admission() -> Result<()> {
    use tl_catalog::OperationPolicy;
    use tl_graph::{Runtime, TypeSpec};
    use tl_work::{
        ValueMode::{Auto, Force, Off},
        ValuePolicy,
    };

    let (mut req, source, op) = audio::clips();
    req.graph.nodes.get_mut(&source).unwrap().outputs.get_mut("").unwrap()[0].ty =
        TypeSpec::List(Box::new(TypeSpec::Blob));
    req.graph.nodes.get_mut(&op).unwrap().outputs.get_mut("").unwrap()[0].ty = TypeSpec::Blob;
    let mut hashes = std::collections::BTreeSet::new();
    for (probe, fill) in [(Auto, Off), (Auto, Auto), (Force, Auto), (Off, Force), (Auto, Force)] {
        let reuse = Some(ValuePolicy { probe, fill });
        let policy = OperationPolicy { runtime: Runtime::Python, retention: None, reuse };
        let pricing =
            Pricing { policies: Map::from([("transcribe".into(), policy)]).into(), ..Default::default() };
        let base = Base::default();
        let (keys, spec) = derive_keys(&req, &(&base).into())?;
        let mut facts = audio::source(&source, "a", "initial", "label");
        facts.binding = spec.binding;
        let plan = finalize_plan(keys, &facts, &Map::new(), &pricing)?;
        assert_eq!(plan.stages[0].value_policy, reuse);
        assert!(hashes.insert(plan.plan_hash));
    }
    Ok(())
}

#[test]
fn shared_cost_pricing_accounts_for_upload_and_egress_and_conservative_fallbacks() {
    use tl_run::{CostPricing, CostSample};

    let sample = CostSample { rows: 1, worker_s: 0.4, bytes: 2 << 20, ..Default::default() };
    let gb = sample.bytes as f64 / 1e9;
    // Storage = $0.30/day, compute = $0.40, expected_reuses = 1 -> positive net gain (+0.10), so store.
    let base = CostPricing {
        storage_usd_per_gb_day: 0.30 / gb,
        worker_usd_per_s: 1.0,
        min_break_even_days: 2.0,
        ..Default::default()
    };
    assert!(base.should_store(&sample));

    // Measured upload_s tips gain negative (0.40 - 0.30 - 0.25 = -0.15) -> drop.
    let slow_upload = CostSample { upload_s: 0.25, ..sample };
    assert!(!base.should_store(&slow_upload));
    assert!(base.should_store(&CostSample { upload_s: -0.1, ..sample }));
    assert!(base.should_store(&CostSample { upload_s: f64::NAN, ..sample }));

    // Fallback upload_mb_per_s estimates upload time when upload_s == 0 (2 MiB / 8 MB/s ~= 0.262 s).
    let bandwidth = CostPricing { upload_mb_per_s: 8.0, ..base.clone() };
    assert!(!bandwidth.should_store(&sample));
    assert!(
        bandwidth.upload_cost_usd(&CostSample { upload_bytes: 4 << 20, ..sample })
            > bandwidth.upload_cost_usd(&sample)
    );

    // Per-GB upload fee tips gain negative -> drop.
    let upload_fee = CostPricing { upload_usd_per_gb: 0.20 / gb, ..base.clone() };
    assert!(!upload_fee.should_store(&sample));

    // Egress fee increases restore_cost_usd (reducing reuse gain -> drop) AND raises GC break_even_days.
    let egress = CostPricing { egress_usd_per_gb: 0.15 / gb, ..base.clone() };
    assert!(!egress.should_store(&sample));
    assert!(egress.break_even_days(&sample) > base.break_even_days(&sample));

    // Conservative store on missing/invalid evidence.
    for invalid in [
        CostSample { rows: 0, ..slow_upload },
        CostSample { rows_cached: 1, ..slow_upload },
        CostSample { bytes: 1 << 20, ..slow_upload },
        CostSample { worker_s: 0.0, ..slow_upload },
        CostSample { worker_s: f64::NAN, ..slow_upload },
    ] {
        assert!(base.should_store(&invalid));
    }
    for bad_price in [
        CostPricing { storage_usd_per_gb_day: 0.0, ..base.clone() },
        CostPricing { upload_usd_per_gb: -1.0, ..base.clone() },
        CostPricing { egress_usd_per_gb: f64::NAN, ..base.clone() },
        CostPricing { upload_mb_per_s: f64::INFINITY, ..base.clone() },
    ] {
        assert!(bad_price.should_store(&slow_upload));
    }
}

#[test]
fn store_pricing_triggers_auto_drops_and_freezes_across_retries() -> Result<()> {
    use tl_catalog::{CostPricing, OperationPolicy};
    use tl_graph::{PersistMode, Runtime};
    let (mut req, input, id) = auto_reduce_graph()?;
    req.graph.nodes.get_mut(&id).unwrap().hints.insert("persist".into(), "auto".into());

    let row = TelemetrySnapshot { rows: 1, bytes: 2 << 20, worker_s: 0.25, ..Default::default() };
    let cheap_price = CostPricing {
        worker_usd_per_s: 1.0,
        storage_usd_per_gb_day: 1e9 / (2 << 20) as f64,
        expected_reuses: 0.0,
        ..Default::default()
    };
    let run_plan = |store_pricing: Option<CostPricing>,
                    policies: Map<String, OperationPolicy>,
                    retry_drops: Option<Map<tl_graph::NodeId, String>>| {
        let base = Base::default();
        let (keys, spec) = derive_keys(&req, &(&base).into())?;
        let mut inputs = audio::source(&input, "a", "pcm", "old");
        inputs.binding = spec.binding;
        let mut pricing =
            Pricing { retry_drops, policies: policies.into(), store_pricing, ..Default::default() };
        pricing.history.insert("transcribe".into(), row.clone());
        finalize_plan(keys, &inputs, &Map::new(), &pricing)
    };

    // Store-level pricing triggers auto drop with empty operation policies.
    let dropped = run_plan(Some(cheap_price.clone()), Map::new(), None)?;
    assert_eq!(dropped.graph.nodes[&id].persist, PersistMode::Ephemeral);
    assert!(!dropped.graph.nodes[&id].hints.contains_key("persist"));
    assert_eq!(dropped.report.auto_drops.get(&id).map(String::as_str), Some("transcribe"));

    // Per-operation retention policy overrides store-level pricing.
    let expensive = CostPricing { expected_reuses: 8.0, ..cheap_price.clone() };
    let override_policy = Map::from([(
        "transcribe".into(),
        OperationPolicy { runtime: Runtime::Python, retention: Some(expensive.clone()), reuse: None },
    )]);
    let kept = run_plan(Some(cheap_price), override_policy, None)?;
    assert_eq!(kept.graph.nodes[&id].persist, PersistMode::Auto);
    assert!(kept.report.auto_drops.is_empty());

    // Frozen auto_drops remain deterministic across retries even if store_pricing changes.
    let frozen = Some(dropped.report.auto_drops.clone());
    let retried = run_plan(Some(expensive), Map::new(), frozen.clone())?;
    assert_eq!(retried.plan_hash, dropped.plan_hash);
    assert_eq!(retried.graph.nodes[&id].persist, PersistMode::Ephemeral);
    assert_eq!(run_plan(None, Map::new(), frozen).unwrap_err(), tl_core::Error::PlanStale);
    Ok(())
}

#[test]
fn explicit_persist_hint_forces_demand_for_store_and_disk() -> Result<()> {
    use tl_graph::PersistMode;
    for (mode, hint) in [(PersistMode::Stored, "store"), (PersistMode::Disk, "disk")] {
        let (mut req, input, mid) = audio::clips();
        let out = audio::map(&mut req, &mid, "downstream");
        req.graph.nodes.get_mut(&mid).unwrap().persist = mode;
        let base = Base::default();
        let first = audio::plan(&req, &base, audio::source(&input, "a", "pcm", "old"))?;
        let mid_snap = first.resolved.nodes[&mid].snapshot_hash.clone();
        let mut mid_seal = audio::proof(&mid_snap, audio::root("mid", &["v"]));
        mid_seal.available.clear();
        let mut facts = audio::source(&input, "a", "pcm", "old");
        facts.certificates.insert(mid.clone(), mid_seal);
        let with_mid = audio::plan(&req, &base, facts.clone())?;
        let out_snap = with_mid.resolved.nodes[&out].snapshot_hash.clone();
        facts.certificates.insert(out.clone(), audio::proof(&out_snap, audio::root("done", &["v"])));

        let pruned = audio::plan(&req, &base, facts.clone())?;
        assert!(pruned.stages.is_empty());

        req.graph.nodes.get_mut(&mid).unwrap().hints.insert("persist".into(), hint.into());
        // The rows may come out different, so the stored reader waits for them
        // and is reused only if they are the same.
        let published = Base { nodes: pruned.resolved.nodes.clone(), ..Default::default() };
        let forced = audio::plan(&req, &published, facts)?;
        let stages = forced.stages.iter().map(|stage| &stage.node_id).collect::<Vec<_>>();
        assert_eq!(stages, [&mid, &out]);
        assert!(matches!(&forced.stages[1].volume,
            tl_work::WorkVolume::Dynamic { blocked_by } if blocked_by.contains(&mid)));
        assert!(forced.reuse.contains_key(&out));
        assert_eq!(forced.graph.nodes[&mid].persist, mode);
    }
    Ok(())
}
