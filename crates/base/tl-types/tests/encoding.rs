//! What a commit or a change records survives its encoding unchanged.
use tl_core::Map;
use tl_graph::LineageId;
use tl_types::{
    Answers, AutoDropRecord, BlobExtent, BlobKey, BlobLocation, BlockMeta, ColumnMeta, Commit, CommitMeta,
    CompletionProof, Emitted, Extent, Gaps, Journal, LogLine, NodeResult, NodeState, PackReceipt, Read,
    RowOrigin, RowSource, Stat, Stats, TableChanges, TableRoot, TargetKey, UnitDetails, WorkIndex,
    decode_cbor, encode_cbor,
};

#[test]
fn changes_by_column_survive_a_text_encoding() {
    let index = |root: &str| WorkIndex { root: root.into(), units: 1, rows: 1, generation: 1 };
    let changes = TableChanges {
        previous: "old".into(),
        current: "new".into(),
        selection: index("all"),
        columns: Map::from([(vec![0, 2], index("some"))]),
    };
    let text = serde_json::to_string(&changes).unwrap();
    assert_eq!(serde_json::from_str::<TableChanges>(&text).unwrap().columns, changes.columns);
}

#[test]
fn a_commit_keeps_what_a_later_plan_reads_from_it() {
    let node = LineageId("node".into());
    let drop = AutoDropRecord {
        node: node.clone(),
        op_hash: "transcribe-v2".into(),
        port: String::new(),
        reason: "cheaper to recompute".into(),
        estimated_bytes: 7,
    };
    let answers = Answers { marks: vec!["run-3".into()], below: vec!["run-2".into()] };
    let commit = Commit {
        keep_map: Map::from([("transcribe-v2".into(), "transcribe-v1".into())]),
        answers: Map::from([(node, answers)]),
        op_answers: Map::from([("transcribe-v2".into(), vec!["run-3".into(), "run-1".into()])]),
        auto_drops: vec![drop],
        ..Default::default()
    };
    let text = serde_json::to_string(&commit).unwrap();
    assert_eq!(serde_json::from_str::<Commit>(&text).unwrap(), commit);
}

#[test]
fn receipts_and_commit_metadata_survive_the_store_format() {
    let stats = |min, max| Stats { min: Some(min), max: Some(max), nulls: 1, exact: true };
    let column = |stats| ColumnMeta { col_id: [7; 32], stats };
    let columns = vec![
        column(stats(Stat::Int(-4), Stat::Int(9))),
        column(stats(Stat::Float(-0.0), Stat::Float(0.0))),
        column(stats(Stat::Bytes(Vec::new()), Stat::Bytes(vec![0, 255]))),
        column(Stats::default()),
    ];
    let place = BlobLocation::Packed { pack_id: 5, offset: 1, len: 2 };
    let blob = BlobExtent { origin_idx: 0, scope_id: "main".into(), location: place };
    let details = UnitDetails {
        failures: vec![(3, "no".into())],
        journal: Some(Journal::Inline(vec![0, 1])),
        blobs: Map::from([(BlobKey { blake3: [1; 32], gen_or_0: 0 }, blob)]),
        logs: vec![LogLine { line: "hello".into(), ..LogLine::default() }],
        emitted: Some(Emitted {
            positions: Map::from([("pos:0".into(), (3, false))]),
            streams: Map::from([(String::new(), (2, "digest".into()))]),
        }),
        fatal: true,
        usage: None,
    };
    let receipt = PackReceipt {
        run_id: "run".into(),
        stage: "0".into(),
        partition: 0,
        attempt: 1,
        pack_id: u128::MAX,
        scope: "main".into(),
        extents: vec![Extent::default(); 4],
        blocks: vec![BlockMeta { rows: 2, columns }],
        rows: 2,
        parent_offsets: Vec::new(),
        union_routes: Map::new(),
        durable: true,
        details,
    };
    let data = encode_cbor(&receipt).unwrap();
    assert_eq!(decode_cbor::<PackReceipt>(&data).unwrap(), receipt);
    assert_ne!(Stat::Float(0.0), Stat::Float(-0.0));

    let root = |rows| TableRoot { rows, inline_manifest: Some(vec![0, 255]), ..TableRoot::default() };
    let result = |rows| NodeResult {
        proof: CompletionProof { execution: "e".into(), ..CompletionProof::default() },
        tables: Map::from([(String::new(), root(rows))]),
        counts: Map::from([("a b".to_owned(), root(rows + 1))]),
        routes: Some(root(rows + 10)),
        journal: Some(root(rows + 20)),
    };
    let key = TargetKey { node: LineageId("p".into()), port: Some("out".into()) };
    let node = NodeState {
        op_hash: "op".into(),
        result: result(1),
        original: Some(Box::new(result(3))),
        gaps: Some(Gaps { rows: vec![4], messages: vec!["m".into()], ..Gaps::default() }),
        origin: RowOrigin::Same(RowSource { node: LineageId("p".into()), rows: 7, index: Some(root(7)) }),
        reads: Map::from([(key, Read { index: Some(root(8)), root: Some(root(9)), ..Read::default() })]),
        ..NodeState::default()
    };
    let id = LineageId("n".into());
    let mut meta = CommitMeta { nodes: Map::from([(id.clone(), node)]), computed: [id].into() };
    let data = encode_cbor(&meta).unwrap();
    assert_eq!(decode_cbor::<CommitMeta>(&data).unwrap(), meta);
    assert_eq!(
        meta.tables_mut().map(|root| root.rows).collect::<Vec<_>>(),
        [1, 2, 11, 21, 3, 4, 13, 23, 7, 8, 9]
    );
}
