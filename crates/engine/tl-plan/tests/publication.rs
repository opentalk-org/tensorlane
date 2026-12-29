//! What a plan hands to the run and to publication: the versions it read, the
//! keys of its results and the rows a retry takes over.
#[path = "support/audio.rs"]
mod audio;
#[path = "support/edits.rs"]
#[allow(dead_code)]
mod edits;
mod support;
use audio::{clips, op, plan, proof, root, source};
use support::Base;
use tl_core::{Error, Map, Result};
use tl_graph::{InputSpec, OpKind};
use tl_plan::{CacheRule, PlanRequest, RetrySpec, StageCompletion, derive_keys, select_rows};
use tl_plan::{ExternalSource, FailedAssignment, SavedRows};
use tl_types::{CasToken, ReadSet, RowFilter, TargetKey};

#[test]
fn a_plan_records_the_source_versions_of_the_head_it_read() -> Result<()> {
    let (mut req, input, _) = clips();
    req.branch = Some("dev".into());
    let facts = source(&input, "edited", "pcm", "label");
    // Another writer can only have changed a table that the head already has.
    let fresh = plan(&req, &Base::default(), facts.clone())?;
    assert_eq!(*fresh.read_set(), ReadSet { branch: "dev".into(), ..Default::default() });

    let head = Base { id: "head".into(), nodes: fresh.resolved().nodes.clone(), ..Default::default() };
    let reads = plan(&req, &head, facts)?.read_set().clone();
    assert_eq!(reads.expected_head.as_deref(), Some("head"));
    let target = TargetKey { node: input, port: None };
    assert_eq!(reads.inputs, Map::from([(target, "edited".into())]));
    Ok(())
}

#[test]
fn only_selected_external_files_are_checked_again() -> Result<()> {
    let mut req = PlanRequest::default();
    let uri = "s3://bucket/clips.parquet".to_owned();
    let file = OpKind::Input(InputSpec::External { format: "parquet".into(), uri: uri.clone() });
    let input = req.graph.insert(op("file", file))?;
    audio::map(&mut req, &input, "transcribe");
    let base = Base::default();
    let (_, spec) = derive_keys(&req, &(&base).into())?;
    assert!(matches!(&spec.external[&input], ExternalSource { uri: named, .. } if *named == uri));

    let mut facts = source(&input, "v1", "pcm", "label");
    facts.sources.get_mut(&input).unwrap().columns.truncate(1);
    facts.certificates.clear();
    let token = CasToken { etag: "e1".into(), provider_gen: None };
    let other = "s3://bucket/unread.parquet".to_owned();
    facts.external_etags = Map::from([(uri.clone(), token.clone()), (other, CasToken::default())]);
    let reads = plan(&req, &base, facts)?.read_set().clone();
    assert_eq!(reads.external_etags, Map::from([(uri, token)]));
    assert!(reads.inputs.is_empty(), "a file is not a table of the branch");
    Ok(())
}

#[test]
fn a_result_is_probed_under_the_key_that_its_stage_recorded() -> Result<()> {
    let (req, input, ids) = edits::chain();
    let mut p = plan(&req, &Base::default(), source(&input, "a", "pcm", "label"))?;
    p.name_answers("run-1", true);
    let mut keys = Vec::new();
    for i in 0..ids.len() {
        let later: Vec<_> = (i + 1..ids.len()).map(|j| p.unit_key(j)).collect::<Result<_>>()?;
        assert!(later.iter().all(Option::is_none), "a predicted input version named a result");
        keys.push(p.unit_key(i)?.expect("inputs are sealed"));
        let table = root(&ids[i].0, &["value"]);
        let proof = proof(&p.resolved().nodes[&ids[i]].snapshot_hash, table);
        let plan_hash = p.plan_hash().clone();
        p.complete_stage(StageCompletion { stage: i, plan_hash, proof, changes: Map::new() })?;
    }
    assert!(keys[0] != keys[1] && keys[1] != keys[2]);
    let done = Base { nodes: p.resolved().nodes.clone(), ..Default::default() };
    let (_, spec) = derive_keys(&req, &(&done).into())?;
    assert!(ids.iter().map(|id| &spec.units[id]).eq(&keys));
    Ok(())
}

#[test]
fn a_repeated_answer_gets_its_own_key() -> Result<()> {
    let (mut req, input, id) = clips();
    let facts = source(&input, "a", "pcm", "label");
    let first = plan(&req, &Base::default(), facts.clone())?;
    let base = Base { nodes: first.resolved().nodes.clone(), ..Default::default() };
    req.cache.push(CacheRule::Refresh(id.clone(), None));
    let key = |run: &str| -> Result<_> {
        let mut again = plan(&req, &base, facts.clone())?;
        again.name_answers(run, true);
        again.unit_key(0)
    };
    assert_ne!(first.unit_key(0)?, key("run-2")?);
    assert_ne!(key("run-2")?, key("run-3")?);
    assert_eq!(key("run-3")?, key("run-3")?);
    Ok(())
}

/// A failed map over the current input that kept all rows but 3 and 7.
fn failure(executable: &str, dependencies: &str) -> FailedAssignment {
    FailedAssignment {
        saved: Some(SavedRows {
            missing: vec![3, 7],
            ids: vec!["r3".into(), "r7".into()],
            messages: vec!["too long".into(), "no audio".into()],
            root: root("kept", &["text"]),
            ..Default::default()
        }),
        message: "failed".into(),
        operation: executable.into(),
        dependencies: dependencies.into(),
        ..Default::default()
    }
}

#[test]
fn a_retry_takes_over_only_the_rows_of_the_same_call() -> Result<()> {
    let (mut req, input, id) = clips();
    let facts = source(&input, "a", "pcm", "label");
    let base = Base::default();
    let snapshot = plan(&req, &base, facts.clone())?.resolved().nodes[&id].snapshot_hash.clone();
    let filter = Some("message = 'too long'".to_owned());
    let mut retry = RetrySpec {
        failed: Map::from([(id.clone(), failure("transcribe", &snapshot))]),
        run_id: "run-1".into(),
        only_errors: true,
        filter: filter.clone(),
        ..Default::default()
    };
    req.retry = Some(retry.clone());
    let mut p = plan(&req, &base, facts)?;
    assert_eq!(p.saved_rows(Some(&retry))?[&id].saved.as_ref().unwrap().missing, [3, 7]);
    assert!(p.saved_rows(None)?.is_empty());

    let bound = p.bind_retry_map(&retry)?;
    assert_eq!(Some(&bound.predicate), filter.as_ref());
    assert_eq!(bound.failures[&7], ("r7".into(), "no audio".into()));
    assert!(matches!(p.stages()[0].row_filter, RowFilter::Map(_)));

    // Rows that the predicate did not select stay failed.
    let selected = Map::from([(id.0.clone(), ["r3".to_owned()].into())]);
    select_rows(&mut retry.failed, &selected)?;
    let omitted = retry.failed[&id].saved.as_ref().unwrap().omitted.clone();
    assert_eq!(omitted, Some((vec![7], "failed".into())));
    let unknown = Map::from([(id.0.clone(), ["r9".to_owned()].into())]);
    assert_eq!(select_rows(&mut retry.failed, &unknown).unwrap_err(), Error::PlanStale);

    for (executable, dependencies) in [("other", snapshot.as_str()), ("transcribe", "other")] {
        retry.failed.insert(id.clone(), failure(executable, dependencies));
        assert_eq!(p.saved_rows(Some(&retry)).unwrap_err(), Error::PlanStale);
    }
    Ok(())
}

#[test]
fn completed_results_need_no_key_and_no_stage() -> Result<()> {
    let (req, input, id) = clips();
    let mut facts = source(&input, "a", "pcm", "label");
    let cold = plan(&req, &Base::default(), facts.clone())?;
    let snapshot = &cold.resolved().nodes[&id].snapshot_hash;
    facts.certificates.insert(id.clone(), proof(snapshot, root("text", &["text"])));
    let warm = plan(&req, &Base { nodes: cold.resolved().nodes.clone(), ..Default::default() }, facts)?;
    assert!(warm.stages().is_empty() && warm.reuse().contains_key(&id));
    Ok(())
}
