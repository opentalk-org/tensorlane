use crate::blobs::{PackWriter, hash, key};
use crate::leases::tests::{coordinator, lease, node, run};
use fg_model::ids::{FileId, Key};
use fg_model::part::{ChainRecord, LinkRecord};
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::wire::{Ended, Msg, Outcome, Part};

#[tokio::test]
async fn a_rerun_starts_its_stored_chains_where_they_stopped() {
    let (c, _store) = coordinator().await;
    run(&c).await;
    let n = node(&c).await;
    let (stream, l) = lease(&n).await;
    // The lease's part commits a returned chain of two links; link 1's checkpoint is in its pack.
    let (call_key, checkpoint) = (Key([3; 16]), hash(b"state"));
    let mut pack = PackWriter::new(FileId(7777));
    pack.push(key(&checkpoint).unwrap(), fg_deps_dylib::fg_deps::bytes::Bytes::from_static(b"state"));
    let packs = vec![pack.finish(&c.0.store).await.unwrap()];
    let (kind, status, op_key) = (ChainKind::Source, ChainStatus::Returned, Key([7; 16]));
    let chains = vec![ChainRecord { call_key, op_key, block: 5, kind, status, links: 2, seed: 0 }];
    let link = |k: u64, state: Option<String>| LinkRecord {
        call_key,
        k,
        key: Key([k as u8; 16]),
        prev_state: Key([0; 16]),
        state_at: state.as_ref().map(|_| [5; 16]),
        state,
        input_digest: Key([9; 16]),
        read_version: 0,
        reads: vec![],
        rows: vec![],
    };
    let links = vec![link(0, None), link(1, Some(checkpoint.clone()))];
    let (generation, table) = (l.generation, l.table);
    let part = Part { generation, table, seq: 1, chains, links: links.clone(), packs, ..Part::default() };
    let publish = n.open(&format!("publish/{}/{}", generation.0, table.0)).await.unwrap();
    publish.send(Msg::Part(Box::new(part))).await.unwrap();
    assert!(matches!(publish.recv().await, Ok(Some(Msg::Ack { seq: 1, .. }))));
    let stored = c.0.catalog.chains(&[call_key]).await.unwrap();
    assert!(
        stored.len() == 1 && stored[0].owner_edge == c.0.catalog.source_id(table) && stored[0].job == l.job,
        "{stored:?}"
    );
    let ended = Ended { generation, last: vec![(table, 1)], outcome: Outcome::Done };
    stream.send(Msg::Ended(ended)).await.unwrap();
    c.wait(l.job).await.unwrap();
    // A rerun restarts after the last link, from link 1's state.
    run(&c).await;
    let (_s, again) = lease(&n).await;
    let [start] = &again.state.chains[..] else { panic!("one stored chain: {:?}", again.state.chains) };
    // Each link carries where its checkpoint sits: a restart needs no lookup.
    assert_eq!((start.call_key, start.block, start.from, &start.links[..]), (call_key, 5, 2, &links[..]));
}

#[tokio::test]
async fn a_warm_rerun_of_a_returned_stream_makes_no_lease() {
    // streaming.md: same key, previous success, no input change is a hit. The stream's lease ran
    // anyway and wrote its rows again (resume.rerun: 12 RTT, every row twice).
    use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param, Target};
    use fg_model::rpc::{Reply, Rpc, Submit};
    let (c, s) = coordinator().await;
    let (op_key, call_key, job) = (Key([3; 16]), Key([4; 16]), fg_model::ids::JobId(1));
    let mut g = GraphSpec::default();
    let xs = Param::Stream { table: "t".into(), column: None, fields: vec![] };
    let (op, params) =
        (OpSpec::new("counted", op_key, "python", "m:counted"), [("xs".to_owned(), xs)].into());
    let node =
        Node::Rows { op, params, constants: Key::default(), over: None, id_field: "id".into(), by: None };
    g.nodes.insert(Name::Rows("r".into()), node);
    g.targets.insert(Target::Table("r".into()));
    let leased = |job| c.0.fleet.lock().unwrap().waiting.iter().flatten().any(|l| l.job == job);
    let submit = async |limit| {
        let options = fg_model::rpc::RunOptions { limit, ..Default::default() };
        let Reply::Job(job) = c
            .control(Rpc::Run(Box::new(Submit { ir: g.encode(), options, ..Default::default() })), vec![])
            .await
            .unwrap()
            .reply
        else {
            panic!("a job")
        };
        job
    };
    let first = submit(None).await; // creates r
    assert!(leased(first), "no chain yet: it runs");
    c.cancel(first).await;
    let (t, r) = (
        c.0.catalog.table_id("t").await.unwrap().unwrap(),
        c.0.catalog.table_id("r").await.unwrap().unwrap(),
    );
    let head = c.0.catalog.head(t).await.unwrap().unwrap();
    let (kind, status) = (ChainKind::Stream, ChainStatus::Returned);
    let chain = fg_model::fleet::Chain {
        call_key,
        owner_edge: c.0.catalog.source_id(r),
        op_key,
        block: 0,
        kind,
        status,
        links: 1,
        job,
        seed: 0,
    };
    c.0.catalog.put(&[chain]).await.unwrap();
    let (key, none, committed) = (Key([5; 16]), Key::default(), crate::jobs::now());
    let link = |read_version| fg_model::fleet::LinkRow {
        call_key,
        k: 0,
        key,
        prev_state: none,
        state: None,
        state_at: None,
        input_digest: none,
        read_version,
        read_end: String::new(),
        reads: "[]".into(),
        rows: "[]".into(),
        job,
        committed,
    };
    // Its last link read t at an older version: t changed since, so it runs.
    c.0.catalog.put(&[link(head - 1)]).await.unwrap();
    let stale = submit(None).await;
    assert!(leased(stale), "a changed input runs the stream");
    c.cancel(stale).await;
    c.0.catalog.put(&[link(head)]).await.unwrap();
    s.faults.take_requests();
    let warm = submit(None).await;
    assert!(!leased(warm), "no lease");
    let ten = std::time::Duration::from_secs(10);
    let done = tokio::time::timeout(ten, c.wait(warm)).await.expect("nothing to wait for").unwrap();
    assert_eq!(done, fg_model::record::JobState::Succeeded);
    assert_eq!(s.faults.take_requests(), [], "no store request");
    // Its link read t at its lease's planned head; the cells its own job committed after it, it
    // read live: still a hit. Another job's commit runs it.
    let lance = c.0.catalog.head_row(t).await.unwrap().unwrap().lance;
    let moved = async |version: u64, by: fg_model::ids::JobId| {
        use fg_model::record::{Head, Version, VersionKind};
        let (job, kind) = (Some(by), VersionKind::Job);
        let v = Version { table_id: t, version, job, committed, rows: 0, lance, kind, round: None };
        c.0.catalog.put(&[v]).await.unwrap();
        c.0.catalog.put(&[Head { table_id: t, version, lance }]).await.unwrap();
        submit(None).await
    };
    let live = moved(head + 1, job).await;
    assert!(!leased(live), "its own job's cells: no lease");
    tokio::time::timeout(ten, c.wait(live)).await.expect("nothing to wait for").unwrap();
    let other = moved(head + 2, fg_model::ids::JobId(99)).await;
    assert!(leased(other), "another job's commit runs it");
    c.cancel(other).await;
    let limited = submit(Some(3)).await;
    assert!(leased(limited), "the chain ran without limit=: limit=3 runs it");
    // Afresh: a sample's links do not hold for the full input, nor its first links, which a start
    // at link 0 would cut off (test_limit_caps_root_reads). Its rows go.
    let fleet = c.0.fleet.lock().unwrap();
    let lease = fleet.waiting.iter().flatten().find(|l| l.job == limited).unwrap();
    assert!(lease.state.chains.is_empty(), "nothing resumes: {:?}", lease.state.chains);
    assert_eq!(lease.state.stale.iter().map(|s| s.1.call_key).collect::<Vec<_>>(), [call_key]);
}

#[tokio::test]
async fn a_code_change_supersedes_the_old_keys_chains_rank_groups_too() {
    use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param, Target};
    use fg_model::rpc::{Reply, Rpc, Submit};
    let (c, _s) = coordinator().await;
    let (old, new, call_key, job) = (Key([3; 16]), Key([6; 16]), Key([4; 16]), fg_model::ids::JobId(1));
    let graph = |op_key| {
        let mut g = GraphSpec::default();
        let xs = Param::Stream { table: "t".into(), column: None, fields: vec![] };
        let (op, params) = (OpSpec::new("o", op_key, "python", "m:o"), [("xs".to_owned(), xs)].into());
        let node =
            Node::Rows { op, params, constants: Key::default(), over: None, id_field: "id".into(), by: None };
        g.nodes.insert(Name::Rows("r".into()), node);
        g.targets.insert(Target::Table("r".into()));
        g
    };
    let submit = async |g: GraphSpec| {
        let run = Rpc::Run(Box::new(Submit { ir: g.encode(), ..Default::default() }));
        let Reply::Job(job) = c.control(run, vec![]).await.unwrap().reply else { panic!("a job") };
        job
    };
    let first = submit(graph(old)).await;
    c.cancel(first).await;
    let r = c.0.catalog.table_id("r").await.unwrap().unwrap();
    let op = format!(
        r#"{{"op_key": "{old}", "name": "o", "code_hash": "c", "doc": null, "packages": null,
        "reaches": "[]", "init": null, "args": null, "defined_in_job": null, "defined": 0}}"#
    );
    c.0.catalog.put(&[serde_json::from_str::<fg_model::fleet::Op>(&op).unwrap()]).await.unwrap();
    let (kind, status) = (ChainKind::Group, ChainStatus::Returned);
    let chain = fg_model::fleet::Chain {
        call_key,
        owner_edge: c.0.catalog.source_id(r),
        op_key: old,
        block: 0,
        kind,
        status,
        links: 1,
        job,
        seed: 0,
    };
    c.0.catalog.put(&[chain]).await.unwrap();
    let (none, committed, rows) = (Key::default(), crate::jobs::now(), r#"[{"file":9,"row":0,"n":2}]"#);
    let link = fg_model::fleet::LinkRow {
        call_key,
        k: 0,
        key: Key([5; 16]),
        prev_state: none,
        state: None,
        state_at: None,
        input_digest: none,
        read_version: 0,
        read_end: String::new(),
        reads: "[]".into(),
        rows: rows.into(),
        job,
        committed,
    };
    c.0.catalog.put(&[link]).await.unwrap();
    // The new code's lease voids the old key's rows, though its chain ran in a rank group.
    let changed = submit(graph(new)).await;
    let fleet = c.0.fleet.lock().unwrap();
    let lease = fleet.waiting.iter().flatten().find(|l| l.job == changed).expect("a lease");
    let [(_, stale, rows)] = &lease.state.stale[..] else {
        panic!("one stale chain: {:?}", lease.state.stale)
    };
    assert_eq!((stale.call_key, rows.len(), rows[0].n), (call_key, 1, 2));
}

#[tokio::test]
async fn a_code_change_in_one_loop_member_restarts_every_member() {
    // A loop: `l` writes `p` from `o`, `o` writes `o` from `p`. Only `o`'s code changes, but `l`
    // read `o`'s old rows: its chain is stale too, and neither member resumes.
    use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param, Target};
    use fg_model::rpc::{Reply, Rpc, Submit};
    let (c, _s) = coordinator().await;
    let (keep, old, new, job) = (Key([2; 16]), Key([3; 16]), Key([6; 16]), fg_model::ids::JobId(1));
    let graph = |o_key| {
        let mut g = GraphSpec::default();
        for (name, reads, key) in [("p", "o", keep), ("o", "p", o_key)] {
            let xs = Param::Stream { table: reads.into(), column: None, fields: vec![] };
            let op = OpSpec::new(if name == "p" { "l" } else { "o" }, key, "python", "m:f");
            let (params, constants) = ([("xs".to_owned(), xs)].into(), Key::default());
            let node = Node::Rows { op, params, constants, over: None, id_field: "id".into(), by: None };
            g.nodes.insert(Name::Rows(name.into()), node);
        }
        g.targets.insert(Target::Table("o".into()));
        g
    };
    let submit = async |g: GraphSpec| {
        let run = Rpc::Run(Box::new(Submit { ir: g.encode(), ..Default::default() }));
        let Reply::Job(job) = c.control(run, vec![]).await.unwrap().reply else { panic!("a job") };
        job
    };
    let first = submit(graph(old)).await;
    c.cancel(first).await;
    for (table, name, op_key, call_key) in [("p", "l", keep, Key([4; 16])), ("o", "o", old, Key([5; 16]))] {
        let t = c.0.catalog.table_id(table).await.unwrap().unwrap();
        let op = format!(
            r#"{{"op_key": "{op_key}", "name": "{name}", "code_hash": "c", "doc": null, "packages": null,
            "reaches": "[]", "init": null, "args": null, "defined_in_job": null, "defined": 0}}"#
        );
        c.0.catalog.put(&[serde_json::from_str::<fg_model::fleet::Op>(&op).unwrap()]).await.unwrap();
        let (kind, status, block, links, seed) = (ChainKind::Source, ChainStatus::Returned, 0, 1, 0);
        let chain = fg_model::fleet::Chain {
            call_key,
            owner_edge: c.0.catalog.source_id(t),
            op_key,
            block,
            kind,
            status,
            links,
            job,
            seed,
        };
        c.0.catalog.put(&[chain]).await.unwrap();
        let none = Key::default();
        let link = fg_model::fleet::LinkRow {
            call_key,
            k: 0,
            key: Key([7; 16]),
            prev_state: none,
            state: None,
            state_at: None,
            input_digest: none,
            read_version: 0,
            read_end: String::new(),
            reads: "[]".into(),
            rows: r#"[{"file":9,"row":0,"n":2}]"#.into(),
            job,
            committed: crate::jobs::now(),
        };
        c.0.catalog.put(&[link]).await.unwrap();
    }
    let changed = submit(graph(new)).await;
    let (p, o) = (c.0.catalog.table_id("p").await.unwrap(), c.0.catalog.table_id("o").await.unwrap());
    let fleet = c.0.fleet.lock().unwrap();
    let lease = fleet.waiting.iter().flatten().find(|l| l.job == changed).expect("a lease");
    let mut stale: Vec<_> = lease.state.stale.iter().map(|s| (s.1.call_key, Some(s.0))).collect();
    stale.sort();
    assert_eq!(
        stale,
        [(Key([4; 16]), p), (Key([5; 16]), o)],
        "both members' old rows go, each from its table"
    );
    assert!(lease.state.chains.is_empty(), "no member resumes: {:?}", lease.state.chains);
}

#[tokio::test]
async fn a_value_streams_lease_carries_its_stored_chain() {
    // test_streams early_stopped_stream_hits_after_an_append: a value's call over a stream is a
    // chain too, so its rerun decides from its links like a stream's; else it calls again.
    use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param, Target};
    use fg_model::rpc::{Reply, Rpc, Submit};
    let (c, _s) = coordinator().await;
    let (op_key, call_key, job) = (Key([3; 16]), Key([4; 16]), fg_model::ids::JobId(1));
    let mut g = GraphSpec::default();
    let xs = Param::Stream { table: "t".into(), column: Some("x".into()), fields: vec![] };
    let op = OpSpec::new("first3", op_key, "python", "m:first3");
    let node = Node::Value { op, params: [("xs".to_owned(), xs)].into(), constants: Key::default() };
    g.nodes.insert(Name::Value("v".into()), node);
    g.targets.insert(Target::Value("v".into()));
    let submit = async || {
        let run = Rpc::Run(Box::new(Submit { ir: g.encode(), ..Default::default() }));
        let Reply::Job(job) = c.control(run, vec![]).await.unwrap().reply else { panic!("a job") };
        job
    };
    c.cancel(submit().await).await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let (kind, status, block, links, seed) = (ChainKind::Stream, ChainStatus::Returned, 1, 1, 0);
    let chain = fg_model::fleet::Chain {
        call_key,
        owner_edge: c.0.catalog.source_id(t),
        op_key,
        block,
        kind,
        status,
        links,
        job,
        seed,
    };
    c.0.catalog.put(&[chain]).await.unwrap();
    let none = Key::default();
    let link = fg_model::fleet::LinkRow {
        call_key,
        k: 0,
        key: Key([5; 16]),
        prev_state: none,
        state: None,
        state_at: None,
        input_digest: none,
        read_version: c.0.catalog.head(t).await.unwrap().unwrap(),
        read_end: String::new(),
        reads: "[]".into(),
        rows: "[]".into(),
        job,
        committed: crate::jobs::now(),
    };
    c.0.catalog.put(std::slice::from_ref(&link)).await.unwrap();
    let starts = async || {
        let job = submit().await;
        let fleet = c.0.fleet.lock().unwrap();
        let lease = fleet.waiting.iter().flatten().find(|l| l.job == job).expect("a lease");
        let starts: Vec<_> = lease.state.chains.iter().map(|s| (s.call_key, s.from)).collect();
        (job, starts)
    };
    let (job, hit) = starts().await;
    assert_eq!(hit, [(call_key, 1)], "it returned and nothing it read changed: a hit");
    c.cancel(job).await;
    // The value runs in the lease of t, the table it reads: a row appended to t is still a change.
    let (id, x): (arrow_array::ArrayRef, arrow_array::ArrayRef) = (
        std::sync::Arc::new(arrow_array::StringArray::from(vec!["a", "b", "c"])),
        std::sync::Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
    );
    let rows = arrow_array::RecordBatch::try_from_iter([("_id", id), ("x", x)]).unwrap();
    c.control(Rpc::Append { source_id: "t".into(), options: Default::default(), replace: true }, vec![rows])
        .await
        .unwrap();
    let (job, early) = starts().await;
    assert_eq!(early, [(call_key, 1)], "a call that stopped before it read the end: still a hit");
    c.cancel(job).await;
    let reads = r#"[{"producer":0,"lo":[1,0],"hi":[1,1],"end":true}]"#.into();
    c.0.catalog.put(&[fg_model::fleet::LinkRow { reads, ..link }]).await.unwrap();
    assert_eq!(starts().await.1, [(call_key, 0)], "a call that read the end reads the appended row");
}
