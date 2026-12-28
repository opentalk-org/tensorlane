use super::*;
use arrow_array::Int64Array;
use tl_core::{Set, digest};
use tl_repo::{GitRepository, Repository};
use tl_work::{MaskSpec, UnitKey, WorkIndex};

const FLOW: &str = r#"
from "ops.py" import total
external clips: { key id:int, label:int, audio:int, score:int }
let scores = total(clips.score group by clips.label)
let sounds = total(clips.audio group by clips.label)
let joint = total(clips.score group by clips.label,clips.audio)
"#;

fn integers(columns: &[(&str, &[i64])]) -> RecordBatch {
    RecordBatch::try_from_iter(columns.iter().map(|(name, values)| {
        (*name, Arc::new(Int64Array::from_iter_values(values.iter().copied())) as ArrayRef)
    }))
    .unwrap()
}

// Arrow signed integer rows use a validity byte and sign-flipped big-endian data.
fn bucket(values: &[i64]) -> UnitKey {
    let mut row = Vec::new();
    for &value in values {
        row.push(1);
        row.extend((value ^ i64::MIN).to_be_bytes());
    }
    let ty = "Int64;".repeat(values.len());
    UnitKey::Bucket(digest("key-arrow-row-59", [ty.as_bytes(), &row]))
}

fn keys(s: &Store<Local>, index: &WorkIndex) -> Result<Set<UnitKey>> {
    let keys: Set<_> = s.changes(index, 0, 128)?.into_iter().map(|unit| unit.unit).collect();
    assert_eq!(keys.len() as u64, index.units);
    Ok(keys)
}

async fn edited(labels: &[i64; 4], audio: &[i64; 4], scores: &[i64; 4]) -> Result<Map<String, Set<UnitKey>>> {
    sequence(&[(*labels, *audio, *scores)], 1).await
}

type Values = ([i64; 4], [i64; 4], [i64; 4]);

async fn sequence(edits: &[Values], later_gets: u64) -> Result<Map<String, Set<UnitKey>>> {
    let (_root, store) = catalog();
    let repo = tempfile::tempdir().unwrap();
    let dir = init_repo(repo.path())?;
    std::fs::write(dir.join("ops.py"), "def total(x: list[int]) -> int:\n    return sum(x)\n").unwrap();
    crate::write_source(&dir, "a.tlane", FLOW);
    let files = GitRepository::open(&dir)?.working_tree(&Map::new())?;
    let graph = tl_lang::Frontend::new(tl_sql::validate_view).compile(&files)?;
    let source = graph.names.tables["a.tlane:clips"].row.node.clone();
    let targets = ["a.tlane:scores", "a.tlane:sounds", "a.tlane:joint"].map(String::from);
    let names: Map<_, _> = targets.iter().map(|t| (graph.names.tables[t].row.node.clone(), t)).collect();
    let request = PlanRequest::bind(graph, &targets, "main".into(), None, None)?;
    let rows = |labels: &[i64], audio: &[i64], scores: &[i64]| {
        integers(&[("id", &[0, 1, 2, 3]), ("label", labels), ("audio", audio), ("score", scores)])
    };
    let initial = rows(&[3, 4, 5, 3], &[11, 18, 25, 32], &[101, 102, 103, 104]);
    let root = store.tables().ingest(&source, &request.graph.nodes[&source].outputs[""], &initial).await?;
    store.history().put_source(&store.head("main")?, &source, &root)?;
    let mut plan = prepare(&store, &request).await?;
    assert_eq!(plan.stages.len(), 3);
    for stage in 0..3 {
        let id = &plan.stages[stage].node_id;
        let op = &plan.graph.nodes[id];
        let output = match names[id].as_str() {
            "a.tlane:scores" => integers(&[("label", &[3, 4, 5]), ("value", &[205, 102, 103])]),
            "a.tlane:sounds" => integers(&[("label", &[3, 4, 5]), ("value", &[43, 18, 25])]),
            "a.tlane:joint" => integers(&[
                ("label", &[3, 4, 5, 3]),
                ("audio", &[11, 18, 25, 32]),
                ("value", &[101, 102, 103, 104]),
            ]),
            _ => unreachable!(),
        };
        let table = store.tables().ingest(id, &op.outputs[""], &output).await?;
        let proof = store.seal(
            op,
            &plan.resolved.nodes[id].snapshot_hash,
            Map::from([(String::new(), table)]),
            output.num_rows() as u64,
        )?;
        plan.complete_stage(StageCompletion {
            stage,
            proof,
            plan_hash: plan.plan_hash.clone(),
            changes: Map::new(),
        })?;
    }
    publish(&store, plan, "grouped").await?;
    assert!(prepare(&store, &request).await?.stages.is_empty());
    let stats = store.stats();
    let target = TargetPort { node: source.clone(), port: None };
    for (n, (labels, audio, scores)) in edits.iter().enumerate() {
        let start = store.traffic();
        let input = Edit::Upsert(rows(labels, audio, scores));
        store.edit(store.head("main")?, target.clone(), input).await?;
        // After the first edit the changed column occupies a separate pack.
        assert_eq!(store.traffic().gets - start.gets, if n == 0 { 1 } else { later_gets });
        assert_eq!(store.traffic().puts - start.puts, 1);
    }
    let cost = store.stats();
    eprintln!(
        "grouped upsert queries={} tx={} writes={} db_bytes={}/{}",
        cost.queries - stats.queries,
        cost.transactions - stats.transactions,
        cost.writes - stats.writes,
        cost.bytes_read - stats.bytes_read,
        cost.bytes_written - stats.bytes_written
    );

    let requests = store.traffic().requests;
    let who = Caller::unlimited("owner", store.store().clone());
    let base = store.base(&who, "main", None, None, &request.base_nodes()?).await?;
    let (bound, spec) = derive_keys(&request, &base.snapshot())?;
    let (facts, inputs) = store.probe(&base, &spec).await?;
    if let Some(selected) = facts.projected_buckets.get(&source) {
        for ((columns, _), index) in selected {
            assert!(index.units < facts.buckets[&source][columns].units, "duplicated the full bucket mask");
        }
    }
    let plan = finalize_plan(bound, &facts, &inputs, &base.pricing)?;
    assert_eq!(store.stats().transactions, cost.transactions + 2);
    assert_eq!(store.stats().writes, cost.writes);
    if let Some(joint) = facts.accumulated_buckets.keys().find(|id| names[*id] == "a.tlane:joint") {
        for stale_epoch in [true, false] {
            let mut stale = facts.clone();
            let (_, prior, mask) = stale.accumulated_buckets.get_mut(joint).unwrap();
            if stale_epoch {
                mask.generation = mask.generation.wrapping_add(1);
            } else {
                prior.columns[3] = "wrong score".into();
            }
            let (bound, _) = derive_keys(&request, &base.snapshot())?;
            let retry = finalize_plan(bound, &stale, &inputs, &base.pricing)?;
            let job = retry.stages.iter().find(|s| &s.node_id == joint).unwrap();
            assert!(matches!(job.mask, MaskSpec::None), "used stale accumulated groups");
        }
    }
    let mut found = Map::new();
    found.insert("union".into(), keys(&store, &facts.buckets[&source][&vec![1]])?);
    for stage in &plan.stages {
        let MaskSpec::Pages(index) = &stage.mask else { panic!("missing grouped mask") };
        found.insert(names[&stage.node_id].clone(), keys(&store, index)?);
    }
    assert_eq!(store.traffic().requests, requests);
    Ok(found)
}

#[tokio::test]
async fn disjoint_value_edits_invalidate_only_their_own_groups() -> Result<()> {
    let found = edited(&[3, 4, 5, 3], &[11, 28, 25, 32], &[111, 102, 103, 104]).await?;
    assert_eq!(found["union"], Set::from([bucket(&[3]), bucket(&[4])]));
    assert_eq!(found["a.tlane:scores"], Set::from([bucket(&[3])]), "selected an audio-only group");
    assert_eq!(found["a.tlane:sounds"], Set::from([bucket(&[4])]), "selected a score-only group");
    assert_eq!(found["a.tlane:joint"], Set::from([bucket(&[3, 11]), bucket(&[4, 18]), bucket(&[4, 28])]));
    Ok(())
}

#[tokio::test]
async fn moved_membership_invalidates_both_keys_on_every_projection() -> Result<()> {
    let found = edited(&[3, 4, 15, 3], &[11, 28, 25, 32], &[111, 102, 103, 104]).await?;
    assert_eq!(
        found["a.tlane:scores"],
        Set::from([bucket(&[3]), bucket(&[5]), bucket(&[15])]),
        "missed key movement on a projected value"
    );
    assert_eq!(found["a.tlane:sounds"], Set::from([bucket(&[4]), bucket(&[5]), bucket(&[15])]));
    assert_eq!(found["union"], Set::from([bucket(&[3]), bucket(&[4]), bucket(&[5]), bucket(&[15])]));
    assert_eq!(
        found["a.tlane:joint"],
        Set::from([
            bucket(&[3, 11]),
            bucket(&[4, 18]),
            bucket(&[4, 28]),
            bucket(&[5, 25]),
            bucket(&[15, 25])
        ])
    );
    Ok(())
}

#[tokio::test]
async fn distinct_edits_in_one_group_share_one_mask() -> Result<()> {
    let found = edited(&[3, 4, 5, 3], &[11, 18, 25, 42], &[111, 102, 103, 104]).await?;
    for name in ["union", "a.tlane:scores", "a.tlane:sounds"] {
        assert_eq!(found[name], Set::from([bucket(&[3])]));
    }
    assert_eq!(found["a.tlane:joint"], Set::from([bucket(&[3, 11]), bucket(&[3, 32]), bucket(&[3, 42])]));
    Ok(())
}

#[tokio::test]
async fn untouched_value_projection_stays_cached() -> Result<()> {
    let found = edited(&[3, 4, 5, 3], &[11, 18, 25, 32], &[111, 102, 103, 104]).await?;
    assert_eq!(found["union"], Set::from([bucket(&[3])]));
    assert_eq!(found["a.tlane:scores"], found["union"]);
    assert!(!found.contains_key("a.tlane:sounds"));
    assert_eq!(found["a.tlane:joint"], Set::from([bucket(&[3, 11])]));
    Ok(())
}

const LABELS: [i64; 4] = [3, 4, 5, 3];
const AUDIO: [i64; 4] = [11, 18, 25, 32];
const SCORES: [i64; 4] = [101, 102, 103, 104];

#[tokio::test]
async fn two_moves_exclude_the_intermediate_key() -> Result<()> {
    let edits = [([13, 4, 5, 3], AUDIO, SCORES), ([33, 4, 5, 3], AUDIO, SCORES)];
    let found = sequence(&edits, 2).await?;
    assert_eq!(found["union"], Set::from([bucket(&[13]), bucket(&[33])]));
    for name in ["a.tlane:scores", "a.tlane:sounds"] {
        assert_eq!(found[name], Set::from([bucket(&[3]), bucket(&[33])]), "selected a transient key");
    }
    assert_eq!(found["a.tlane:joint"], Set::from([bucket(&[3, 11]), bucket(&[33, 11])]));
    Ok(())
}

#[tokio::test]
async fn disjoint_edits_preserve_pending_groups() -> Result<()> {
    let changed = [111, 102, 103, 104];
    let edits = [(LABELS, AUDIO, changed), (LABELS, [11, 28, 25, 32], changed)];
    let found = sequence(&edits, 2).await?;
    assert_eq!(found["a.tlane:scores"], Set::from([bucket(&[3])]));
    assert_eq!(found["a.tlane:sounds"], Set::from([bucket(&[4])]));
    assert_eq!(found["a.tlane:joint"], Set::from([bucket(&[3, 11]), bucket(&[4, 18]), bucket(&[4, 28])]));
    Ok(())
}

#[tokio::test]
async fn restoring_one_row_only_drops_its_contribution() -> Result<()> {
    let edits = [(LABELS, AUDIO, [111, 102, 103, 104]), (LABELS, AUDIO, [101, 112, 103, 104])];
    let found = sequence(&edits, 2).await?;
    assert_eq!(found["a.tlane:scores"], Set::from([bucket(&[4])]), "selected a restored row");
    assert_eq!(found["a.tlane:joint"], Set::from([bucket(&[4, 18])]));
    assert!(!found.contains_key("a.tlane:sounds"));
    Ok(())
}

#[tokio::test]
async fn reverted_audio_stays_cached_across_a_score_change() -> Result<()> {
    let edits = [(LABELS, [21, 18, 25, 32], SCORES), (LABELS, AUDIO, [101, 112, 103, 104])];
    // The second edit reads label and score from the original pack and audio
    // from its replacement pack. The trusted owner reader bridges the
    // superseded 258-byte audio extent between label and score with one GET
    // and discards it, so two GETs return exactly the requested extents.
    let found = sequence(&edits, 2).await?;
    assert_eq!(found["a.tlane:scores"], Set::from([bucket(&[4])]));
    assert_eq!(found["a.tlane:joint"], Set::from([bucket(&[4, 18])]));
    assert!(!found.contains_key("a.tlane:sounds"));
    Ok(())
}
