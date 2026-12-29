//! The admission hash covers every fact that a run acts on.
use super::audio::{clips, map, op, plan, proof, root, source};
use super::support::Base;
use crate::{CacheRule, FailedAssignment, PlanRequest, Pricing, ProbeResult, RetrySpec, SavedRows};
use tl_core::{Error, Hash, Map, Result};
use tl_graph::{InputSpec, NodeId, OpKind, PersistMode};
use tl_run::{CostPricing, WorkerPricing};
use tl_types::CasToken;

/// `clips.jsonl -> transcribe`, with the version of the file.
fn file(etag: &str) -> Result<(PlanRequest, ProbeResult)> {
    let mut req = PlanRequest::default();
    let uri = "s3://bucket/clips.jsonl".to_owned();
    let input = OpKind::Input(InputSpec::External { format: "jsonl".into(), uri: uri.clone() });
    let input = req.graph.insert(op("file", input))?;
    map(&mut req, &input, "transcribe");
    let token = CasToken { etag: etag.into(), provider_gen: None };
    let facts = ProbeResult {
        external_versions: Map::from([(input, "same-content".into())]),
        external_etags: Map::from([(uri, token)]),
        ..Default::default()
    };
    Ok((req, facts))
}

#[test]
fn an_object_version_is_admitted_and_never_silently_missing() -> Result<()> {
    let base = Base::default();
    let hash = |etag| -> Result<Hash> {
        let (req, facts) = file(etag)?;
        Ok(plan(&req, &base, facts)?.plan_hash)
    };
    assert_eq!(hash("v1")?, hash("v1")?);
    assert_ne!(hash("v1")?, hash("v2")?, "publication would compare another version");
    let (req, mut facts) = file("v1")?;
    facts.external_etags.clear();
    assert_eq!(plan(&req, &base, facts).unwrap_err(), Error::PlanStale);
    Ok(())
}

#[test]
fn prices_that_a_running_stage_applies_are_admitted() -> Result<()> {
    let (mut req, input, first) = clips();
    map(&mut req, &first, "embed");
    req.graph.nodes.get_mut(&first).unwrap().persist = PersistMode::Auto;
    let hash = |store_pricing: CostPricing| -> Result<Hash> {
        let base = Base::default();
        let (keys, spec) = crate::derive_keys(&req, &(&base).into())?;
        let mut facts = source(&input, "a", "pcm", "label");
        facts.binding = spec.binding;
        let pricing = Pricing { store_pricing: Some(store_pricing), ..Default::default() };
        let p = crate::finalize_plan(keys, &facts, &Map::new(), &pricing)?;
        assert!(p.auto_pricing.contains_key(&first), "without history the run samples");
        Ok(p.plan_hash)
    };
    let price = CostPricing { worker_usd_per_s: 1.0, storage_usd_per_gb_day: 1.0, ..Default::default() };
    let first = hash(price.clone())?;
    assert_eq!(first, hash(price.clone())?);
    assert_ne!(first, hash(CostPricing { expected_reuses: 2.0, ..price.clone() })?);
    let worker = WorkerPricing { worker_usd_per_s: Some(2.0), ..Default::default() };
    assert_ne!(first, hash(CostPricing { workers: Map::from([("gpu".into(), worker)]), ..price })?);
    Ok(())
}

#[test]
fn kept_executables_are_admitted() -> Result<()> {
    let (req, input, id) = clips();
    let hash = |keep_map: Map<Hash, Hash>| -> Result<Hash> {
        // The branch keeps an alias of the same operation or has none.
        let old = plan(&req, &Base::default(), source(&input, "a", "pcm", "label"))?;
        let mut nodes = old.resolved.nodes;
        nodes.get_mut(&id).unwrap().canonical_op_hash = "transcribe".into();
        let base = Base { nodes, keep_map: keep_map.clone(), ..Default::default() };
        let p = plan(&req, &base, source(&input, "a", "pcm", "label"))?;
        assert_eq!(p.keep_map, keep_map);
        Ok(p.plan_hash)
    };
    let alias = |from: &str| Map::from([(from.to_owned(), "transcribe".to_owned())]);
    assert_ne!(hash(Map::new())?, hash(alias("transcribe-v2"))?);
    assert_ne!(hash(alias("transcribe-v3"))?, hash(alias("transcribe-v2"))?);
    Ok(())
}

#[test]
fn failures_that_a_retry_selects_from_are_admitted() -> Result<()> {
    let (mut req, input, id) = clips();
    let facts = source(&input, "a", "pcm", "label");
    let base = Base::default();
    let snapshot = plan(&req, &base, facts.clone())?.resolved.nodes[&id].snapshot_hash.clone();
    let mut hash = |edit: fn(&mut FailedAssignment)| -> Result<Hash> {
        let mut failed = FailedAssignment {
            saved: Some(SavedRows {
                missing: vec![3, 7],
                ids: vec!["r3".into(), "r7".into()],
                messages: vec!["too long".into(), "no audio".into()],
                root: root("kept", &["text"]),
                ..Default::default()
            }),
            message: "failed".into(),
            operation: "transcribe".into(),
            dependencies: snapshot.clone(),
            ..Default::default()
        };
        edit(&mut failed);
        req.retry = Some(RetrySpec {
            failed: Map::from([(id.clone(), failed)]),
            run_id: "run-1".into(),
            only_errors: true,
            ..Default::default()
        });
        Ok(plan(&req, &base, facts.clone())?.plan_hash)
    };
    let hashes = [
        hash(|_| {})?,
        hash(|f| f.message = "other".into())?,
        hash(|f| f.saved.as_mut().unwrap().messages[1] = "too long".into())?,
        hash(|f| f.saved.as_mut().unwrap().ids[1] = "r8".into())?,
        hash(|f| f.saved.as_mut().unwrap().omitted = Some((vec![7], "failed".into())))?,
        hash(|f| f.saved.as_mut().unwrap().omitted = Some((vec![7], "other".into())))?,
    ];
    let distinct: std::collections::BTreeSet<_> = hashes.iter().collect();
    assert_eq!(distinct.len(), hashes.len());
    Ok(())
}

/// UNREFRESH brings back what a whole REFRESH replaced, but only from facts of
/// the epoch in which nothing of it could be collected.
#[test]
fn a_replaced_result_of_another_epoch_is_no_cache_hit() -> Result<()> {
    let (mut req, input, id) = clips();
    let mut facts = source(&input, "a", "pcm", "label");
    let old = plan(&req, &Base::default(), facts.clone())?;
    let snapshot = old.resolved.nodes[&id].snapshot_hash.clone();
    let base = Base { nodes: old.resolved.nodes, ..Default::default() };
    let original = proof(&snapshot, root("original", &["text"]));
    facts.replaced.insert(id.clone(), original.clone());
    req.cache = vec![CacheRule::Unrefresh(id.clone(), None)];
    let restored = plan(&req, &base, facts.clone())?;
    assert!(restored.stages.is_empty());
    assert_eq!(restored.reuse[&id].ports, original.ports);
    facts.replaced.get_mut(&id).unwrap().checked_epoch += 1;
    assert_eq!(plan(&req, &base, facts).unwrap_err(), Error::PlanStale);
    Ok(())
}

#[test]
fn a_run_names_new_answers_before_they_have_a_key() -> Result<()> {
    let (mut req, input, id) = clips();
    req.cache = vec![CacheRule::Refresh(id, None)];
    let mut p = plan(&req, &Base::default(), source(&input, "a", "pcm", "label"))?;
    let stage = p.stages.len() - 1;
    let unnamed = p.unit_key(stage).unwrap_err();
    assert!(unnamed.to_string().contains("name of the run"), "{unnamed}");
    p.name_answers("run-1", true);
    assert!(p.unit_key(stage)?.is_some());
    Ok(())
}

/// A selection that does not fit the failures changes none of them.
#[test]
fn a_rejected_selection_leaves_all_failures_as_they_were() {
    let failure = |ids: &[&str]| FailedAssignment {
        saved: Some(SavedRows {
            missing: vec![3, 7],
            ids: ids.iter().map(|id| (*id).to_owned()).collect(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let node = |id: &str| tl_graph::LineageId(id.into());
    let failures: Map<NodeId, _> =
        Map::from([(node("a"), failure(&["r3", "r7"])), (node("b"), failure(&["r3"]))]);
    let select = |id: &str| (id.to_owned(), ["r3".to_owned()].into());
    for selected in [Map::from([select("a"), select("b")]), Map::from([select("a"), select("unknown")])] {
        let mut changed = failures.clone();
        assert_eq!(crate::select_rows(&mut changed, &selected), Err(Error::PlanStale));
        assert!(changed.values().all(|f| f.saved.as_ref().unwrap().omitted.is_none()));
    }
    let mut changed = failures;
    crate::select_rows(&mut changed, &Map::from([select("a")])).unwrap();
    assert!(changed[&node("a")].saved.as_ref().unwrap().omitted.is_some());
}
