//! Storage accounting reads the same protection rules as collection, and a
//! dry run under a proposed policy matches a dry run after storing it.
use super::*;
use tl_core::Error;
use tl_run::{Eviction, GcCandidate, GcPolicy};
use tl_store::{CollectionRecord, EvictionNote, Holder, RefEdit, References, Retirement, Usage};

#[path = "usage/shared.rs"]
mod shared;

fn holder(kind: &str, name: &str) -> Holder {
    Holder { kind: kind.into(), name: name.into(), path: None }
}

/// Every candidate of one dry run and the bytes it would free, planned as if
/// far in the future so that the grace period no longer applies.
fn preview(s: &Store<Local>, policy: &GcPolicy) -> Result<(Vec<String>, u64)> {
    let mut seen = Vec::new();
    let bytes =
        s.collector().collect(policy, &Default::default(), true, |page: &[GcCandidate], remaining| {
            seen.extend(page.iter().map(|i| i.execution.clone()));
            Ok(tl_gc::plan_automatic_page(policy, u64::MAX, remaining, page)?
                .into_iter()
                .map(|d| d.0)
                .collect())
        })?;
    Ok((seen, bytes))
}

#[tokio::test]
async fn accounting_names_holders_and_previews_a_policy_like_storing_it() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut first = prepare(&s, &req).await?;
    finish(&s, &mut first, 0, &source, "old").await?;
    let old = first.resolved.nodes[&id].execution.clone().unwrap();
    publish(&s, first, "old").await?;
    let commit = s.head("main")?.expected.unwrap();
    replace(&s, &source, 0, "later").await?;
    let mut second = prepare(&s, &req).await?;
    finish(&s, &mut second, 0, &source, "new").await?;
    let new = second.resolved.nodes[&id].execution.clone().unwrap();
    publish(&s, second, "new").await?;

    let footprint = s.footprint()?;
    assert!(footprint.kinds["tables"].bytes > 0, "{footprint:?}");
    assert_eq!(footprint.retired.bytes, 0);
    assert!(!footprint.remote);
    let head = s.head("main")?.expected.unwrap();
    let (outputs, cut) = s.history().commit_outputs(&head, 64)?;
    assert!(!cut);
    let stored_source = outputs.iter().find(|o| o.source).unwrap();
    // An editable source is never a cached output collection could withdraw.
    assert_eq!(
        s.collector().holding(
            stored_source.execution.as_ref().unwrap(),
            "",
            &s.collector().gc_policy(None)?
        )?,
        None
    );
    let output = outputs.iter().find(|o| o.execution.as_deref() == Some(new.as_str())).unwrap();
    let mut visited = Vec::new();
    let (columns, cut) =
        s.collector().objects(&output.root, 1 << 16, |id, bytes| visited.push((id.clone(), bytes)))?;
    assert_eq!((columns, cut), (vec!["value".to_owned()], false));
    assert!(visited.iter().map(|v| v.1).sum::<u64>() > 0);
    let (versions, cut) = s.collector().versions(None, 64)?;
    let of = |execution: &str| versions.iter().find(|v| v.execution.as_deref() == Some(execution)).unwrap();
    assert!(!cut);
    assert_eq!((of(&old).commit.as_str(), of(&new).commit.as_str()), (commit.as_str(), head.as_str()));
    assert!(matches!(s.collector().versions(None, 1)?, (one, true) if one.len() == 1));
    assert!(matches!(s.history().commit_outputs(&head, 1)?, (one, true) if one.len() == 1));

    let manual = s.collector().gc_policy(None)?;
    assert_eq!(s.collector().holding(&new, "", &manual)?.unwrap().holders, [holder("branch", "main")]);
    assert!(s.collector().holding(&old, "", &manual)?.unwrap().holders.is_empty());
    s.edit_ref(RefEdit::Branch { head: s.head("dev")?, from: commit.clone() }).await?;
    assert_eq!(s.collector().holding(&old, "", &manual)?.unwrap().holders, [holder("branch", "dev")]);

    // The stored TTL policy keeps every live tip: nothing is a candidate.
    let ttl = s
        .collector()
        .gc_policy(Some(GcPolicy { eviction: Eviction::Ttl { seconds: 3600 }, ..Default::default() }))?;
    assert_eq!(preview(&s, &ttl)?, (vec![], 0));
    // An irrelevant change takes the proposal path and agrees with storage.
    let grace = GcPolicy { orphan_grace_s: 7200, ..ttl.clone() };
    assert_eq!(preview(&s, &grace)?, (vec![], 0));
    // Tips older than zero seconds are not kept: `dev` no longer holds `old`.
    let proposal = GcPolicy { keep_branch_tips: Some(0), ..ttl.clone() };
    assert!(s.collector().holding(&old, "", &proposal)?.unwrap().holders.is_empty());
    assert_eq!(s.collector().holding(&new, "", &proposal)?.unwrap().holders, [holder("branch", "main")]);
    let (seen, bytes) = preview(&s, &proposal)?;
    assert_eq!(seen, std::slice::from_ref(&old));
    assert!(bytes > 0);
    // A proposal is only ever previewed, and an invalid one is refused.
    let apply =
        s.collector().collect(&proposal, &Default::default(), false, |page, _| Ok(vec![true; page.len()]));
    assert!(matches!(apply, Err(Error::PlanStale)), "{apply:?}");
    let invalid = GcPolicy { eviction: Eviction::BreakEven { min_days: 1. }, ..Default::default() };
    assert!(preview(&s, &invalid).is_err());
    assert_eq!(s.retired_bytes()?, 0);

    s.collector().gc_policy(Some(proposal.clone()))?;
    assert_eq!(preview(&s, &proposal)?, (vec![old.clone()], bytes));
    let freed = s.collector().collect(&proposal, &Default::default(), false, |page, remaining| {
        Ok(tl_gc::plan_automatic_page(&proposal, u64::MAX, remaining, page)?
            .into_iter()
            .map(|d| d.0)
            .collect())
    })?;
    assert_eq!(freed, bytes);
    assert_eq!(s.retired_bytes()?, bytes);
    assert!(s.footprint()?.retired.bytes >= bytes);
    assert!(s.collector().holding(&old, "", &proposal)?.unwrap().evicted);

    // The old commit lists its withdrawn output; its note says when and why.
    let (gone, cut) = s.history().evicted(&commit, 64)?;
    assert!(!cut);
    assert_eq!(gone.iter().map(|e| e.execution.as_str()).collect::<Vec<_>>(), [old.as_str()]);
    assert_eq!(gone[0].note, None);
    assert!(s.history().evicted(&s.head("main")?.expected.unwrap(), 64)?.0.is_empty());
    let note = EvictionNote {
        at: 7,
        reason: "ttl".into(),
        target: None,
        principal: "tester".into(),
        gc_run: "gc-log/x".into(),
    };
    s.history().note_evictions(&[(old.clone(), String::new())], &note)?;
    assert_eq!(s.history().evicted(&commit, 64)?.0[0].note.as_ref(), Some(&note));
    Ok(())
}

#[test]
fn collection_log_keeps_the_newest_records() -> Result<()> {
    let (_root, s) = catalog();
    let record = |at| CollectionRecord {
        at,
        principal: "owner".into(),
        mode: "ttl".into(),
        target: None,
        selected: at,
        reclaimable_bytes: 0,
        retired_bytes: 0,
        deleted_bytes: 0,
        expired_failures: 0,
        expired_runs: vec![],
        scheduled: false,
        error: None,
    };
    for at in 1..=(tl_store::COLLECTION_LOG as u64 + 6) {
        s.collector().record_collection(&record(at))?;
    }
    let log = s.collector().collections()?;
    assert_eq!(log.len(), tl_store::COLLECTION_LOG);
    assert_eq!(log[0].1, record(tl_store::COLLECTION_LOG as u64 + 6));
    assert!(log[0].0.starts_with("gc-log/"));
    assert_eq!(log.last().unwrap().1.at, 7);
    Ok(())
}

#[test]
fn eligibility_follows_grace_history_and_ttl() {
    let item = GcCandidate {
        execution: "e".into(),
        port: String::new(),
        last_seen: 1000,
        bytes: 1,
        rebuild_usd: None,
        break_even_days: None,
        together: 1,
    };
    let manual = GcPolicy::default();
    assert_eq!(tl_gc::eligible_at(&manual, &item), 1000 + tl_gc::MIN_ORPHAN_GRACE_S);
    let ttl =
        GcPolicy { eviction: Eviction::Ttl { seconds: 86_400 }, keep_history: 7200, ..Default::default() };
    assert_eq!(tl_gc::eligible_at(&ttl, &item), 1000 + 86_400);
    for now in [1000 + 86_399, 1000 + 86_400] {
        let selected = tl_gc::select_candidate(&ttl, &item, now, 1).0;
        assert_eq!(selected, now >= tl_gc::eligible_at(&ttl, &item));
    }
}

#[tokio::test]
async fn reclamation_pages_deduplicate_repeated_packs_and_reach_the_tail() -> Result<()> {
    let (_root, store) = catalog();
    let (request, source, id) = audio::clips();
    let node = &request.graph.nodes[&id];
    let rows = tl_catalog::TableRoot::BLOCK_ROWS * 129 + 1;
    let values = data(&[("value", vec!["source"; rows]), ("label", vec!["in"; rows])]);
    let parent = store.tables().ingest(&source, &request.graph.nodes[&source].outputs[""], &values).await?;
    store.history().put_source(&store.head("main")?, &source, &parent)?;
    let head = store.head("main")?;
    let output = data(&[("value", vec!["repeated"; rows])]);
    let table = store.tables().aligned(&parent, &node.outputs[""], &output).await?;
    assert_eq!(table.blocks, 130);
    let key = store.seal(node, "old", Map::from([(String::new(), table)]), rows as u64)?.execution;
    let before = store.traffic().requests;
    let (stamp, (_, bytes, protected)) = store.collector().drop_candidate(&key, "", &head)?;
    assert!(!protected && bytes > 0);
    store.collector().withdraw(&key, "", head.eviction_epoch, Some((&head, stamp)))?;
    assert_eq!(store.head("main")?.eviction_epoch, head.eviction_epoch + 2);
    assert_eq!(store.traffic().requests, before);
    assert_eq!(store.retired_bytes()?, bytes);
    Ok(())
}

#[tokio::test]
async fn withdrawal_reclaims_only_packs_exclusive_to_the_selected_port() -> Result<()> {
    for shared in [true, false] {
        let (_root, store) = catalog();
        let (req, source, id) = audio::clips();
        initialize(&store, &req, &source).await?;
        let parent = input(&store, &source)?;
        let mut node = req.graph.nodes[&id].clone();
        // Positionally aligned tuple siblings, not alternative routes.
        let schema = node.outputs.remove("").unwrap();
        node.outputs.extend([("0".into(), schema.clone()), ("1".into(), schema.clone())]);
        let a = data(&[("value", vec!["a", "mapped", "c"])]);
        let b = data(&[("value", vec!["a", "kept", "c"])]);
        let first = store.tables().aligned(&parent, &schema, &a).await?;
        let second =
            if shared { first.clone() } else { store.tables().aligned(&parent, &schema, &b).await? };
        let tables = Map::from([("0".into(), first), ("1".into(), second)]);
        let key = store.seal(&node, "old", tables, parent.rows)?.execution;
        let head = store.head("main")?;
        let (stamp, (_, bytes, held)) = store.collector().drop_candidate(&key, "0", &head)?;
        assert!(!held);
        assert_eq!(bytes == 0, shared);
        store.collector().withdraw(&key, "0", head.eviction_epoch, Some((&head, stamp)))?;
        assert_eq!(store.retired_bytes()?, bytes);
        let head = store.head("main")?;
        let (stamp, (_, sibling, held)) = store.collector().drop_candidate(&key, "1", &head)?;
        assert!(!held);
        assert_eq!(sibling == 0, shared);
        store.collector().withdraw(&key, "1", head.eviction_epoch, Some((&head, stamp)))?;
        // Equal outputs share one stored table, which another withdrawn
        // output still counts as a user of: its bytes stay.
        assert_eq!(store.retired_bytes()?, bytes + sibling);
    }
    Ok(())
}

/// Commits repeat the results before them. One that the caller found to be
/// left over from earlier code is weighed although `main` holds it, at the
/// age of that code, and only against the tip the caller looked at.
#[tokio::test]
async fn a_result_left_over_in_main_is_weighed_at_the_age_of_its_code() -> Result<()> {
    let (_root, s) = catalog();
    let (req, source, id) = audio::clips();
    initialize(&s, &req, &source).await?;
    let mut plan = prepare(&s, &req).await?;
    finish(&s, &mut plan, 0, &source, "old").await?;
    let lineage = plan.resolved.nodes[&id].lineage_hash.clone();
    publish(&s, plan, "old").await?;
    let tip = s.head("main")?.expected;
    let policy = GcPolicy { eviction: Eviction::Ttl { seconds: 3600 }, ..Default::default() };
    s.collector().gc_policy(Some(policy.clone()))?;
    let weigh = |policy: &GcPolicy, tip: &Option<String>| {
        let old = tl_store::Superseded { tip: tip.clone(), seen: Map::from([(lineage.clone(), 1234)]) };
        let mut ages = Vec::new();
        s.collector().collect(policy, &old, true, |page, _| {
            ages.extend(page.iter().map(|item| item.last_seen));
            Ok(vec![false; page.len()])
        })?;
        Ok::<_, Error>(ages)
    };
    assert_eq!(weigh(&policy, &tip)?, [1234]);
    assert!(matches!(weigh(&policy, &Some("0".repeat(64))), Err(Error::PlanStale)));
    // A proposal that names `main` keeps it, and so do a tag and a branch.
    let guarded = GcPolicy { protect_branches: ["main".into()].into(), ..policy.clone() };
    assert_eq!(weigh(&guarded, &tip)?, [0u64; 0]);
    let proposed = GcPolicy { orphan_grace_s: 7200, ..policy.clone() };
    assert_eq!(weigh(&proposed, &tip)?, [1234]);
    s.edit_ref(RefEdit::Branch { head: s.head("dev")?, from: tip.clone().unwrap() }).await?;
    assert_eq!(weigh(&policy, &tip)?, [0u64; 0]);
    assert_eq!(weigh(&proposed, &tip)?, [0u64; 0]);
    Ok(())
}
