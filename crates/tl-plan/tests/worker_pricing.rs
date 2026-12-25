#[path = "support/audio.rs"]
#[allow(dead_code)]
mod audio;
mod support;
use support::Base;
use tl_catalog::{CostPricing, Pricing};
use tl_core::{Map, Result};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, InputRef, InvocationScope, OpKind, PersistMode, Projection,
    Runtime, TargetPort,
};
use tl_plan::{derive_keys, finalize_plan};
use tl_run::WorkerPricing;
use tl_work::TelemetrySnapshot;

#[test]
fn per_worker_and_profile_pricing_overrides_drive_auto_drop_decisions() -> Result<()> {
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

    let mut store_pricing = CostPricing {
        worker_usd_per_s: 0.1,
        storage_usd_per_gb_day: 1e9 / (2 << 20) as f64,
        expected_reuses: 0.0,
        retention_days: 1.0,
        min_break_even_days: 1.0,
        ..Default::default()
    };
    store_pricing
        .workers
        .insert("gpu".into(), WorkerPricing { worker_usd_per_s: Some(10.0), ..Default::default() });

    let row = TelemetrySnapshot {
        rows: 1,
        bytes: 2 << 20,
        worker_s: 0.5,
        placements: Map::from([("cpu-1".into(), (1, 0.5))]),
        ..Default::default()
    };
    let run_plan = |req: &tl_plan::PlanRequest, row: &TelemetrySnapshot| -> Result<PersistMode> {
        let base = Base::default();
        let (keys, spec) = derive_keys(req, &(&base).into())?;
        let mut inputs = audio::source(&input, "a", "pcm", "old");
        inputs.binding = spec.binding;
        let pricing = Pricing {
            store_pricing: Some(store_pricing.clone()),
            history: Map::from([("transcribe".into(), row.clone())]),
            ..Default::default()
        };
        Ok(finalize_plan(keys, &inputs, &Map::new(), &pricing)?.graph.nodes[&id].persist)
    };

    // Cheap global worker ($0.1/s * 0.5s = $0.05 < $1/day) drops auto intermediate.
    assert_eq!(run_plan(&req, &row)?, PersistMode::Ephemeral);

    // Same op placed on the expensive "gpu" worker ($10/s * 0.5s = $5 > $1/day) stays stored (Auto).
    let gpu_row = TelemetrySnapshot { placements: Map::from([("gpu".into(), (1, 0.5))]), ..row.clone() };
    assert_eq!(run_plan(&req, &gpu_row)?, PersistMode::Auto);

    // Explicit `tune { profile = "gpu" }` also selects the "gpu" worker pricing even with cpu history.
    req.graph.nodes.get_mut(&id).unwrap().hints.insert("profile".into(), "gpu".into());
    assert_eq!(run_plan(&req, &row)?, PersistMode::Auto);
    Ok(())
}
