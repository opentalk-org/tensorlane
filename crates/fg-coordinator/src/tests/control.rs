use super::*;
use crate::admin::retention;
use crate::leases::tests::{coordinator, run};
use fg_link::{Carrier, Faults, pair};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::ids::{FileId, Key};
use fg_model::record::{Coverage, File, VersionKind};
use fg_model::wire::{ErrorKind, Mark, Msg, Subscribe};
use fg_model::{fleet::Token, record::Query, rpc::TokenKind};
use fg_store::auth;
use fg_store::catalog::{Advance, RoundRecord};

/// Records that every fragment of `t` has `y` under the op key `run` uses, as a round would.
async fn cover(s: &Shared) {
    let (t, ctx) = (s.table("t").await.unwrap(), sql::context(&s.store, &s.catalog).await.unwrap());
    let v = s.catalog.head(t).await.unwrap().unwrap();
    s.facts.schema(&ctx, t, "t", Some(v)).await.unwrap();
    let first = s.catalog.files(t, v).await.unwrap().remove(0);
    let fragment = first.id;
    let (column_name, op_key) = ("y".to_owned(), Key([7; 16]));
    let (column, key) = (Some(column_name.clone()), Some(op_key));
    let (id, version, files_read) = (FileId(900), v + 1, format!("f{}", fragment.0));
    let file = File { id, column_name: column, op_key: key, version, retired: None, ..first };
    let x = fg_logic::ir::Param::Column { column: "x".into(), fields: vec![] };
    let coverage = vec![Coverage {
        table_id: t,
        fragment,
        column_name,
        op_key,
        files_read,
        sample: None,
        recipe: fg_logic::keys::recipe_key(&op_key, &[0; 16], &fg_logic::keys::binding([&x])),
    }];
    let (from, to, kind, files) = (Some(v), v + 1, VersionKind::Job, vec![file]);
    let advance = Advance { table: t, from, to, lance: None, kind, rows: 0, job: None, files, coverage };
    s.catalog.commit(&RoundRecord { round: 1, advances: vec![advance], ..Default::default() }).await.unwrap();
    let change = fg_store::tables::Change { table: t, files: vec![], deletes: vec![], job: None };
    s.facts.committed(&[change], &[(t, v + 1)].into());
}

#[tokio::test]
async fn warm_rerun_makes_no_lease_and_no_store_request() {
    let (c, store) = coordinator().await;
    let (client, link) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let served = c.clone();
    tokio::spawn(async move { served.serve_client(client, None).await });
    let notices = link.open("notice").await.unwrap();
    notices.send(Msg::Subscribe(Subscribe::default())).await.unwrap();
    cover(&c.0).await;
    c.0.put_blobs(&[crate::leases::tests::blob_rows(crate::leases::tests::BUNDLE)], false).await.unwrap();
    store.faults.take_requests();
    let job = run(&c).await;
    let ten = std::time::Duration::from_secs(10);
    assert_eq!(
        tokio::time::timeout(ten, c.wait(job)).await.expect("no lease to wait for").unwrap(),
        JobState::Succeeded
    );
    assert_eq!(store.faults.take_requests(), [], "planning reads the catalog and the head cache only");
    assert!(c.0.fleet.lock().unwrap().gens().is_empty(), "no lease");
    let Ok(Ok(Some(Msg::Notice(n)))) = tokio::time::timeout(ten, notices.recv()).await else {
        panic!("a notice")
    };
    assert_eq!(n.jobs, [(job, JobState::Succeeded)]);
    let r = c.0.catalog.job(job).await.unwrap().unwrap();
    assert_eq!((r.name.as_deref(), r.git_commit.as_deref()), (Some("nightly"), Some("abc")), "job metadata");
    assert_eq!(
        r.bundle.as_deref(),
        Some(crate::leases::tests::bundle().as_str()),
        "fg.jobs.bundle keeps the 64-hex hash"
    );
    assert!(r.targets.contains("t.y") && r.inputs.contains("\"t\"") && r.ir.is_some(), "{r:?}");
    crate::blocks::flush(&c.0).await.unwrap(); // its new recipe; a plain rerun then sets no log deadline
    assert!(c.wait(run(&c).await).await.is_ok() && c.0.blocks.unrecorded.lock().await.since.is_none());
    // The same op under other constants is another recipe: the coverage does not hold for it.
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("f", Key([7; 16]), "python", "m:f"), &["x"]);
    let Some(fg_logic::ir::Node::Column { constants, .. }) = g.nodes.values_mut().next() else { panic!() };
    *constants = Key([1; 16]);
    let submit = fg_model::rpc::Submit { ir: g.encode(), ..Default::default() };
    let Reply::Job(other) = c.control(Rpc::Run(Box::new(submit)), vec![]).await.unwrap().reply else {
        panic!()
    };
    assert!(
        c.0.fleet.lock().unwrap().waiting.iter().flatten().any(|l| l.job == other),
        "a lease to compute it"
    );
    // Answers on rpc streams: rows then the end, or one failure with its kind.
    let ask = async |n: u32, rpc: Rpc| {
        let s = link.open(&format!("rpc/{n}")).await.unwrap();
        s.send(Msg::Rpc(rpc)).await.unwrap();
        s.send(Msg::Mark(Mark::End)).await.unwrap();
        let mut got = vec![];
        while let Ok(Some(m)) = s.recv().await {
            got.push(m);
        }
        got
    };
    let query = "SELECT x FROM t WHERE x > $1".into();
    let got = ask(1, Rpc::Sql { query, params: "[1]".into(), ir: None }).await;
    assert!(
        matches!(&got[..], [Msg::Reply(Reply::Done), Msg::Batch(b), Msg::Mark(Mark::End)] if b.num_rows() == 1)
    );
    let got = ask(2, Rpc::Status { job: JobId(99) }).await;
    assert!(matches!(&got[..], [Msg::Failed(f)] if f.kind == ErrorKind::NotFound));
    let got = ask(3, Rpc::Status { job }).await;
    // An ended job's status rows (rates, ETA) are empty, with their schema.
    let done = Msg::Reply(Reply::Status { state: JobState::Succeeded, error: None });
    let ok = matches!(&got[..], [r, Msg::Batch(b), Msg::Mark(Mark::End)] if *r == done && b.num_rows() == 0);
    assert!(ok, "{got:?}");
    // A handle's pending definition is a column of its query only, null until it has cells.
    g.column("t", "z", &OpSpec::new("g", Key([9; 16]), "python", "m:g"), &["x"]);
    let query = "SELECT count(*) AS n, count(z) AS z FROM t".into();
    let got = ask(4, Rpc::Sql { query, params: "[]".into(), ir: Some(g.encode()) }).await;
    let [Msg::Reply(Reply::Done), Msg::Batch(b), Msg::Mark(Mark::End)] = &got[..] else { panic!("{got:?}") };
    let z = b.column_by_name("z").unwrap();
    assert_eq!(z.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().value(0), 0, "{b:?}");
}

#[tokio::test]
async fn column_and_table_renames_drops_and_deletes() {
    let (c, _store) = coordinator().await;
    let (s, t) = (&c.0, c.0.table("t").await.unwrap());
    let args = fg_model::record::Args(vec!["x".into()]);
    s.catalog.set_recipe(t, "y", Key([7; 16]), &args).await.unwrap();
    let ask = async |rpc| c.control(rpc, vec![]).await.map(|a| a.reply);
    let rename =
        |old: &str, new: &str| Rpc::RenameColumn { table: "t".into(), old: old.into(), new: new.into() };
    assert!(ask(rename("nope", "z")).await.is_err(), "a missing column");
    assert!(ask(rename("y", "_id")).await.is_err(), "a system column");
    ask(rename("y", "z")).await.unwrap();
    assert_eq!(s.catalog.recipes(t).await.unwrap()[0].column_name, "z");
    let live = async || s.catalog.files(t, s.catalog.head(t).await.unwrap().unwrap()).await.unwrap();
    let before: Vec<FileId> = live().await.iter().map(|f| f.id).collect();
    ask(rename("x", "w")).await.unwrap(); // an input column: its Lance field, in place
    assert!(live().await.iter().all(|f| !before.contains(&f.id)), "fresh ids: every reader of t recomputes");
    let stored = fg_store::schema::fragment_schema(&s.store, &s.catalog, t).await.unwrap().unwrap();
    assert!(stored.field_with_name("w").is_ok() && stored.field_with_name("x").is_err(), "{stored:?}");
    ask(Rpc::DeleteRecipe { table: "t".into(), column: "z".into() }).await.unwrap();
    assert!(s.catalog.recipes(t).await.unwrap().is_empty());
    s.claims.lock().unwrap().insert((t, "w".into()), (JobId(9), Key([1; 16])));
    let busy = ask(Rpc::Rename { old: "t".into(), new: "u".into() }).await;
    assert!(matches!(busy, Err(ControlError::Fault(Error::Conflict(_)))), "a running job writes t");
    s.claims.lock().unwrap().clear();
    ask(Rpc::Rename { old: "t".into(), new: "u".into() }).await.unwrap();
    ask(Rpc::Drop { name: "u".into() }).await.unwrap();
    assert_eq!(s.catalog.table_id("u").await.unwrap(), None);
}

#[tokio::test]
async fn drop_cache_retires_the_ops_cells_so_the_next_reader_computes() {
    let (c, _store) = coordinator().await;
    let (s, t, key) = (&c.0, c.0.table("t").await.unwrap(), Key([7; 16]));
    cover(s).await;
    let op = |op_key, name: &str| fg_model::fleet::Op {
        op_key,
        name: name.into(),
        code_hash: "c".into(),
        packages: None,
        reaches: None,
        init: None,
        args: None,
        defined_in_job: None,
        doc: None,
        returns: None,
        defined: fg_model::record::Time(0),
    };
    s.catalog.put(&[op(key, "f"), op(Key([8; 16]), "g")]).await.unwrap();
    let head = s.catalog.head(t).await.unwrap();
    let ask = async |name: &str| c.control(Rpc::Drop { name: name.into() }, vec![]).await.map(|a| a.reply);
    assert!(matches!(ask("cache:nope").await, Err(ControlError::Fault(Error::NotFound(_)))));
    ask("cache:g").await.unwrap();
    assert_eq!(s.catalog.cell_runs(&[key]).await.unwrap().len(), 1, "another op's drop keeps f's cells");
    ask("cache:f").await.unwrap();
    assert_eq!(s.catalog.cell_runs(&[key]).await.unwrap(), [], "no probe finds them");
    assert!(s.catalog.coverage(t).await.unwrap().is_empty(), "the column is no longer covered");
    assert_eq!(s.catalog.head(t).await.unwrap(), head.map(|v| v + 1), "retired at a new version");
    let v = head.unwrap();
    assert_eq!(
        s.catalog.files(t, v).await.unwrap().iter().filter(|f| f.op_key.is_some()).count(),
        1,
        "the old version keeps them"
    );
}

#[tokio::test]
async fn a_client_locates_a_blob_and_reads_a_range_of_it() {
    use arrow_array::cast::AsArray;
    use fg_model::wire::BlobGet;
    let (c, _store) = coordinator().await;
    let (client, link) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let served = c.clone();
    tokio::spawn(async move { served.serve_client(client, None).await });
    let bytes = crate::leases::tests::BUNDLE;
    c.0.put_blobs(&[crate::leases::tests::blob_rows(bytes)], false).await.unwrap();
    let hash = fg_store::blobs::hash(bytes);
    let got = c.control(Rpc::GetBlob { hash: hash.clone() }, vec![]).await.unwrap().reply;
    let Reply::Blob(info) = got else { panic!("{got:?}") };
    assert_eq!((info.hash.as_str(), info.len), (hash.as_str(), bytes.len() as u64));
    let s = link.open("blob/0").await.unwrap();
    s.send(Msg::BlobGet(BlobGet { hash: hash.clone(), at: Some(info.at), range: 2..5 })).await.unwrap();
    assert!(matches!(s.recv().await.unwrap(), Some(Msg::BlobInfo(i)) if i == info));
    let Some(Msg::Batch(b)) = s.recv().await.unwrap() else { panic!("a piece") };
    assert_eq!(b.column(0).as_binary::<i32>().value(0), &bytes[2..5], "only the range");
    assert!(matches!(s.recv().await.unwrap(), Some(Msg::Mark(Mark::End))));
    let past = BlobGet { hash: hash.clone(), at: Some(info.at), range: bytes.len() as u64 - 2..1 << 40 };
    s.send(Msg::BlobGet(past)).await.unwrap();
    assert!(matches!(s.recv().await.unwrap(), Some(Msg::BlobInfo(_))));
    let Some(Msg::Batch(b)) = s.recv().await.unwrap() else { panic!("a piece") };
    assert_eq!(b.column(0).as_binary::<i32>().value(0), &bytes[bytes.len() - 2..], "clipped to the blob");
    assert!(matches!(s.recv().await.unwrap(), Some(Msg::Mark(Mark::End))));
    let missing = c.control(Rpc::GetBlob { hash: "00".repeat(32) }, vec![]).await;
    assert!(matches!(missing, Err(ControlError::Fault(Error::NotFound(_)))), "no pack holds it");
}

#[tokio::test]
async fn client_append_by_write_grant() {
    let (c, _store) = coordinator().await;
    let Reply::Write(w) = c.control(Rpc::Append { table: "t".into() }, vec![]).await.unwrap().reply else {
        panic!("a write grant")
    };
    let f = format!("f{}", w.ids.start);
    assert!(
        w.puts.iter().any(|(n, put)| *n == f && put.ends_with(&format!("/{f}.lance")))
            && w.blocks.end == w.blocks.start + 1
    );
    let (client, link) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let served = c.clone();
    tokio::spawn(async move { served.serve_client(client, None).await });
    let publish = link.open(&format!("publish/{}/{}", w.generation.0, w.table.0)).await.unwrap();
    let (generation, table) = (w.generation, w.table);
    let part =
        |seq, files| Box::new(fg_model::wire::Part { generation, table, seq, files, ..Default::default() });
    publish.send(Msg::Part(part(1, vec![]))).await.unwrap();
    assert!(matches!(publish.recv().await, Ok(Some(Msg::Ack { seq: 1, .. }))), "acked after its round");
    // A fragment that types a stored column otherwise is refused, naming the column.
    let utf8 =
        serde_json::to_string(&arrow_schema::Field::new("x", arrow_schema::DataType::Utf8, true)).unwrap();
    let (id, columns) = (fg_model::ids::FileId(w.ids.start), vec![("x".into(), utf8)]);
    let file = fg_model::part::DataFile { id, rows: 1, size: 1, tail: 0..1, columns, ..Default::default() };
    publish.send(Msg::Part(part(2, vec![file]))).await.unwrap();
    let got = publish.recv().await;
    assert!(matches!(&got, Ok(Some(Msg::Refused(r))) if r.why.contains("column x")), "{got:?}");
    publish.close().await;
    let ended = async || {
        c.0.writers.lock().unwrap().is_empty() && c.0.intake.lock().unwrap().job(w.generation).is_none()
    };
    fg_testkit::eventually(std::time::Duration::from_secs(5), ended).await;
    // A grant whose publish stream never opens ends within the lease TTL; it holds no intake.
    let ask = || c.control(Rpc::Append { table: "t".into() }, vec![]);
    let Reply::Write(unused) = ask().await.unwrap().reply else { panic!("a write grant") };
    let held = async || c.0.intake.lock().unwrap().job(unused.generation).is_some();
    fg_testkit::eventually(std::time::Duration::from_secs(5), async || !held().await).await;
    assert!(!c.0.writers.lock().unwrap().contains_key(&unused.generation));
}

#[tokio::test]
async fn tokens_are_checked_minted_and_revoked() {
    let (c, _store) = coordinator().await;
    let ask = async |kind, org: Option<&str>, policy: Option<&str>| {
        let (org, policy) = (org.map(Into::into), policy.map(Into::into));
        c.control(Rpc::TokenCreate { kind, org, hosts: vec![], policy }, vec![]).await.map(|a| a.reply)
    };
    assert!(ask(TokenKind::Owner, Some("acme"), None).await.is_err(), "an owner has no organization");
    assert!(ask(TokenKind::Client, None, Some("{}")).await.is_err(), "a policy is for nodes");
    assert!(ask(TokenKind::Node, None, Some(r#"{"ops": 1}"#)).await.is_err(), "a policy that does not parse");
    let Ok(Reply::Token { id, secret }) = ask(TokenKind::Node, Some("acme"), Some(r#"{"ops": ["f"]}"#)).await
    else {
        panic!("a token")
    };
    let stored = async || c.0.catalog.rows::<Token>(Query::default()).await.unwrap().pop().unwrap();
    assert!(auth::open(&stored().await, &secret).is_ok());
    c.control(Rpc::TokenRevoke { id }, vec![]).await.unwrap();
    assert!(auth::open(&stored().await, &secret).is_err(), "revoked");
    let update = async |v: &str| c.control(Rpc::Upgrade { version: v.into() }, vec![]).await.map(|a| a.reply);
    assert!(update("latest").await.is_err(), "a project without `fg server` has no cluster to update");
}

#[tokio::test]
async fn a_writer_over_a_missing_input_column_is_refused_before_its_table_exists() {
    let (c, _store) = coordinator().await;
    let graph = |reads: &str| {
        let (mut g, f) = (GraphSpec::default(), OpSpec::new("f", Key([7; 16]), "python", "m:f"));
        g.column("t", "y", &f, &[reads]);
        g.encode()
    };
    let define = |reads: &str| {
        let (table, source, column, ir) = ("o".into(), "t".into(), Some("y".into()), graph(reads));
        Rpc::DefineWriter { table, source, column, options: Default::default(), ir }
    };
    assert!(c.control(Rpc::Check { ir: graph("nope") }, vec![]).await.is_err(), "t[y] = f(t.nope)");
    c.control(Rpc::Check { ir: graph("x") }, vec![]).await.unwrap();
    let refused = c.control(define("nope"), vec![]).await.is_err();
    assert!(
        refused && c.0.catalog.table_id("o").await.unwrap().is_none(),
        "t has no nope: nothing is created"
    );
    c.control(define("x"), vec![]).await.unwrap(); // y is defined, not yet computed: definable
    assert!(c.0.catalog.table_id("o").await.unwrap().is_some());
}

#[tokio::test]
async fn diagram_gc_and_retention() {
    let secs = |text| retention(text).map(|d| d.as_secs()).ok();
    assert_eq!(
        [secs(None), secs(Some("90m")), secs(Some("0")), secs(Some("1w"))],
        [Some(604_800), Some(5_400), Some(0), None]
    );
    let (c, _store) = coordinator().await;
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("f", Key([7; 16]), "python", "m:f"), &["x"]);
    let ask = async |rpc| c.control(rpc, vec![]).await.unwrap().reply;
    let Reply::Diagram(d) = ask(Rpc::Diagram { ir: g.encode() }).await else { panic!() };
    assert!(d.contains("\"t\"") || d.contains("t.y"), "{d}");
    let t = c.0.table("t").await.unwrap();
    ask(Rpc::Delete { table: "t".into(), ids: vec!["a".into()] }).await;
    let Reply::Gc(report) = ask(Rpc::Gc { target: Some("t".into()) }).await else { panic!() };
    assert!(report.versions_removed >= 1, "a target table is collected without the age window: {report:?}");
    assert_eq!(c.0.catalog.versions(t).await.unwrap().len(), 1, "the latest version stays");
}

#[tokio::test]
async fn retry_selection_and_doctor_checks() {
    let (c, _store) = coordinator().await;
    let job = run(&c).await;
    let text = |v: Vec<&str>| Arc::new(arrow_array::StringArray::from(v)) as arrow_array::ArrayRef;
    let records = |ids, messages| {
        let cols = [("_id", ids), ("op", vec!["f", "f"]), ("error_type", vec!["E", "E"])];
        let cols = cols.into_iter().chain([("message", messages), ("traceback", vec!["", ""])]);
        RecordBatch::try_from_iter(cols.map(|(c, v)| (c, text(v)))).unwrap()
    };
    let (mine, other) =
        (records(vec!["r1", "r2"], vec!["x is 3", "boom"]), records(vec!["r8", "r9"], vec!["x is 4", "x"]));
    let t = fg_store::system::system_table(&c.0.catalog, fg_store::system::ERRORS).await.unwrap();
    let mut files = vec![];
    for (i, (job, records)) in [(job, &mine), (JobId(99), &other)].into_iter().enumerate() {
        let rows = fg_store::system::dataset_rows("fg.errors", records, job, (1, 2 * i as i64)).unwrap();
        files.push(
            fg_store::tables::write_fragment(&c.0.store, t, FileId(90 + i as u64), &rows).await.unwrap(),
        );
    }
    let change = fg_store::tables::Change { table: t, files, deletes: vec![], job: Some(job) };
    let (cx, one) = ((&c.0.store, &c.0.catalog, &c.0.blocks), [t].into());
    crate::pipeline::commit_round(cx.0, cx.1, cx.2, &[change], Default::default(), &one).await.unwrap();
    let filter = Some("message LIKE 'x is%'".into());
    let retry = Rpc::Retry { job, only_errors: true, workers: Some(2), filter };
    let Reply::Job(again) = c.control(retry, vec![]).await.unwrap().reply else { panic!("a job") };
    let (old, new) =
        (c.0.catalog.job(job).await.unwrap().unwrap(), c.0.catalog.job(again).await.unwrap().unwrap());
    assert!(again != job && new.ir == old.ir && new.git_commit == old.git_commit, "from the job record");
    let slice = {
        let fleet = c.0.fleet.lock().unwrap();
        fleet.waiting.iter().flatten().find(|l| l.job == again).unwrap().options.slice.clone()
    };
    assert_eq!(slice, [(Key([7; 16]), vec!["r1".to_owned()])], "the job's failed rows the filter keeps");
    let Reply::Doctor(checks) = c.control(Rpc::Doctor, vec![]).await.unwrap().reply else { panic!("checks") };
    let ok = |name: &str| checks.iter().find(|c| c.name == name).map(|c| c.ok);
    let names =
        ["store", "coordinator", "secret", "tls", "cgroup", "disk", "stale commits", "orphaned caches"];
    assert_eq!(
        checks.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        names,
        "one line per check, in order"
    );
    let all_but_disk = names.iter().filter(|n| **n != "disk").map(|n| ok(n));
    assert!(all_but_disk.into_iter().all(|o| o == Some(true)), "{checks:?}");
}

#[tokio::test]
async fn secrets_and_store_keys_seal_under_the_state_key() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let key = crate::sealing_key(&dir.path().join("seal.key")).unwrap();
    assert_eq!(
        crate::sealing_key(&dir.path().join("seal.key")).unwrap(),
        key,
        "a restart reads the same key"
    );
    let mode = std::fs::metadata(dir.path().join("seal.key")).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    let (c, _store) = coordinator().await;
    let value = |v: &str| {
        let a: arrow_array::ArrayRef = Arc::new(arrow_array::StringArray::from(vec![v]));
        vec![RecordBatch::try_from_iter([("value", a)]).unwrap()]
    };
    let set = || Rpc::SecretSet { name: "api".into() };
    // The key is set before any secret, so the test never makes the K22 file in the user's home.
    c.set_key(key).unwrap();
    c.control(set(), value("hunter2")).await.unwrap();
    let row = c.0.catalog.rows::<fg_model::fleet::Secret>(Query::default()).await.unwrap().pop().unwrap();
    assert!(!row.sealed.windows(7).any(|w| w == b"hunter2"), "stored sealed");
    assert_eq!(fg_store::seal::unseal(&key, &row.sealed).unwrap(), b"hunter2");
    assert!(c.0.open_secrets().await.unwrap().contains_key("api"), "preflight sees it open");
    let opts = fg_model::rpc::StoreOptions { access_key: Some("AK".into()), ..Default::default() };
    let store = Rpc::StoreSet { target: "s3://b".into(), org: None, opts };
    c.control(store, value("SK-secret")).await.unwrap();
    let Reply::Json(ls) = c.control(Rpc::StoreLs { org: None }, vec![]).await.unwrap().reply else {
        panic!()
    };
    assert!(ls.contains("s3://b") && ls.contains("\"secret\":true") && !ls.contains("SK-secret"), "{ls}");
}

#[tokio::test]
async fn define_writer_persists_table_options() {
    let (c, _store) = coordinator().await;
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("emit", Key([4; 16]), "python", "m:emit"), &["x"]);
    let options = fg_model::rpc::TableOptions {
        disk_cache: Some(false),
        doc: Some("derived table doc".into()),
        ..Default::default()
    };
    c.control(
        Rpc::DefineWriter {
            table: "derived".into(),
            source: "t".into(),
            column: Some("y".into()),
            options,
            ir: g.encode(),
        },
        vec![],
    )
    .await
    .unwrap();
    let tbl = c.0.catalog.tables().await.unwrap().into_iter().find(|t| t.name == "derived").unwrap();
    assert!(!tbl.disk_cache, "DefineWriter must persist disk_cache=false");
    assert_eq!(tbl.doc.as_deref(), Some("derived table doc"));
}
