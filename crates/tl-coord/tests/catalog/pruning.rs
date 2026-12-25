//! WHERE pruning reads fewer stored blocks and still returns exactly what an
//! unpruned scan returns, including NULLs, order, _pos and extended columns.
use super::*;
use arrow_array::{Int64Array, TimestampMicrosecondArray};
use futures::TryStreamExt;
use std::fs;
use tl_coord::Project;
use tl_repo::{Capture, GitRepository, Repository, RunHistory};

const FLOW: &str = r#"
from "ops.py" import twice
external rows: { id: int, ts: timestamp, n: int?, label: str, pad: str }
let result = rows extend { extra = twice(result.id) }
"#;
const ROWS: i64 = 4 * 2048;
const NEW_YEAR: i64 = 1_704_067_200_000_000; // 2024-01-01T00:00:00Z

fn source() -> RecordBatch {
    let ids = 0..ROWS;
    // Block 1 (2048..4096) holds only NULLs in `n`; elsewhere every third row.
    let n = ids.clone().map(|i| (i % 3 != 0 && !(2048..4096).contains(&i)).then_some(i));
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from_iter_values(ids.clone())) as ArrayRef),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from_iter_values(
                ids.clone().map(|i| NEW_YEAR + i * 1_000_000),
            )),
        ),
        ("n", Arc::new(Int64Array::from_iter(n))),
        ("label", Arc::new(StringArray::from_iter_values(ids.clone().map(|i| format!("l{}", i % 7))))),
        ("pad", Arc::new(StringArray::from_iter_values(ids.map(noise)))),
    ])
    .unwrap()
}

// About 2 KiB per row once encoded, so a skipped block leaves a gap wider than
// the 1 MiB the reader bridges inside one pack. Small columns are bridged.
fn noise(row: i64) -> String {
    let mut state = (row as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..256)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            format!("{state:016x}")
        })
        .collect()
}

async fn publish_extended(store: &Store<Local>, dir: &std::path::Path) -> Result<NodeId> {
    crate::write_source(dir, "flow.tlane", FLOW);
    fs::write(dir.join("ops.py"), "def twice(x: int) -> int:\n    return 2 * x\n").unwrap();
    let mut repo = GitRepository::open(dir)?;
    let tree = repo.working_tree(&Map::new())?;
    let git =
        repo.capture(&tree, Capture { run: "initial".into(), message: "m".into(), deps_overridden: false })?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile(&tree)?;
    let compiled = tl_plan::restore_versions(compiled, &Map::new())?;
    let rows = compiled.names.tables["flow.tlane:rows"].row.node.clone();
    let req = PlanRequest::bind(compiled, &["flow.tlane:result".into()], "main".into(), None, None)?;
    let parent = store.tables().ingest(&rows, &req.graph.nodes[&rows].outputs[""], &source()).await?;
    assert_eq!(parent.blocks, 4);
    store.history().put_source(&store.head("main")?, &rows, &parent)?;
    let mut plan = prepare(store, &req).await?;
    assert_eq!(plan.stages.len(), 1);
    let id = plan.stages[0].node_id.clone();
    let node = &plan.graph.nodes[&id];
    let extra = Int64Array::from_iter_values((0..ROWS).map(|i| 2 * i));
    // The producer port names its own field; the table binds it as `extra`.
    let field = node.outputs[""][0].name.clone();
    let batch = RecordBatch::try_from_iter([(field, Arc::new(extra) as ArrayRef)]).unwrap();
    let output = store.tables().aligned(&parent, &node.outputs[""], &batch).await?;
    let proof = store.seal(
        node,
        &plan.resolved.nodes[&id].snapshot_hash,
        Map::from([(String::new(), output)]),
        parent.rows,
    )?;
    plan.complete_stage(StageCompletion {
        stage: 0,
        plan_hash: plan.plan_hash.clone(),
        proof,
        changes: Map::new(),
    })?;
    let head = store.head("main")?;
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: plan.resolved.nodes,
        targets: plan.targets,
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(store.publish(head, manifest).await?, Publication::Advanced(_)));
    Ok(rows)
}

async fn collect(project: &Project<Local>, caller: &Caller, sql: &str) -> Result<Vec<RecordBatch>> {
    let query = tl_api::Query { statement: sql.into(), parameters: Default::default() };
    let mut rows = project.sql(caller, "main".into(), query).await?;
    rows.batches().try_collect().await
}

// Batch boundaries may differ; compare names, then row-major values.
fn render(batches: &[RecordBatch]) -> Vec<String> {
    let mut out: Vec<String> =
        batches.first().map_or(vec![], |b| b.schema().fields().iter().map(|f| f.name().clone()).collect());
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.extend(batch.columns().iter().map(|c| format!("{:?}", c.slice(row, 1))));
        }
    }
    out
}

#[tokio::test]
async fn pruned_scans_read_fewer_blocks_and_match_full_scans() -> Result<()> {
    let (storage, store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = init_repo(root.path())?;
    let source_id = publish_extended(&store, &dir).await?;
    let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?
        .with_query_node(crate::query_worker()?);
    let caller = Caller::unlimited("owner", store.store().clone());
    let (rows, result) = (r#""flow.tlane:rows""#, r#""flow.tlane:result""#);
    // (select list, table, WHERE clause, tail, expected row count)
    let cases = [
        ("id, label, length(pad) AS w", rows, "id = 5000 AND label = 'l2'", "", 1),
        ("id, ts, pad", rows, "1500 > id", "ORDER BY id DESC LIMIT 5", 5),
        (
            "DISTINCT label, length(pad) AS w",
            rows,
            "ts >= TIMESTAMP '2024-01-01 01:56:40'",
            "ORDER BY label",
            7,
        ),
        ("id, n, pad", rows, "n < 100 AND label <> 'l0'", "ORDER BY id", 56),
        ("count(*) AS c, min(n) AS m, max(pad) AS p", rows, "n > 7000", "", 794),
        ("id, n, substr(pad, 1, 8) AS p", rows, "n IS NULL AND id >= 6000", "ORDER BY id", 731),
        ("_pos, id, extra, pad", result, "extra BETWEEN 100 AND 110", "ORDER BY _pos", 6),
        ("id, extra, pad", result, "id > 8180 AND extra > 0", "ORDER BY extra", 11),
        ("_pos, extra, pad", result, "_pos >= 8190", "ORDER BY _pos", 2),
        ("label, count(*) AS c, min(pad) AS p", result, "8000 <= extra", "GROUP BY label ORDER BY label", 7),
    ];
    for (select, table, clause, tail, expected) in cases {
        let pruned = format!("SELECT {select} FROM {table} WHERE {clause} {tail}");
        // Comparing the whole predicate with an opaque TRUE keeps the same
        // rows, NULLs included, but neither S1 ranges nor filter pushdown
        // can bound it, so this baseline scans every block.
        let full = format!("SELECT {select} FROM {table} WHERE ({clause}) = (length(label) >= 0) {tail}");
        let before = store.traffic();
        let narrow = collect(&project, &caller, &pruned).await?;
        let middle = store.traffic();
        let wide = collect(&project, &caller, &full).await?;
        let after = store.traffic();
        let count: usize = narrow.iter().map(|b| b.num_rows()).sum();
        let count = if select.starts_with("count") {
            narrow[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0) as usize
        } else {
            count
        };
        assert_eq!(count, expected, "{pruned}");
        assert_eq!(render(&narrow), render(&wide), "{pruned}");
        let (read, scanned) = (middle.bytes_read - before.bytes_read, after.bytes_read - middle.bytes_read);
        eprintln!(
            "{pruned}: pruned {} GET / {read} B, full {} GET / {scanned} B",
            middle.gets - before.gets,
            after.gets - middle.gets
        );
        // Only the all-NULL block and range-straddling cases read a second block.
        let single = !clause.starts_with('n') && !clause.contains("6000") && !clause.starts_with("8000");
        assert!(read < scanned && (!single || read * 2 < scanned), "{pruned}: {read} vs {scanned} bytes");
    }
    // An edited value above the block's original bounds must stay visible.
    let value =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![9000])) as ArrayRef)]).unwrap();
    let port = TargetPort { node: source_id, port: None };
    let replace = Edit::Replace { block: 0, column: 0, positions: vec![1], values: value };
    store.edit(store.head("main")?, port, replace).await?;
    let table = r#""flow.tlane:rows""#;
    let narrow =
        collect(&project, &caller, &format!("SELECT _pos, id FROM {table} WHERE id > 8500 ORDER BY id"))
            .await?;
    let opaque = format!("SELECT _pos, id FROM {table} WHERE (id > 8500) = (length(label) >= 0) ORDER BY id");
    assert_eq!(render(&narrow), render(&collect(&project, &caller, &opaque).await?));
    let ids = narrow.last().unwrap().column(1).as_any().downcast_ref::<Int64Array>().unwrap().clone();
    assert_eq!(ids.value(ids.len() - 1), 9000, "the edited row was pruned with stale bounds");
    Ok(())
}
