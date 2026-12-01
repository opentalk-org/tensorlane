use super::*;
use fg_model::wire::Mark;
use std::path::PathBuf;

const CALL: &str = concat!(
    r#"{"op_key":"00000000000000000000000000000000","seed":0,"lang":"","entry":"","#,
    r#""call_key":"00000000000000000000000000000000","instance":null,"method":null,"streams":[],"tmpdir":""}"#
);

#[tokio::test]
async fn call_tmpdir_lifecycle() {
    let (dir, call) = (tempfile::tempdir().unwrap(), || serde_json::from_str::<Call>(CALL).unwrap());
    let root = dir.path().join("tmp");
    std::fs::create_dir_all(root.join("call-7/deep")).unwrap();
    let tmp = Arc::new(Tmp::open(root.clone()).unwrap());
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0, "swept at startup");
    let (node, worker) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let slots = Slots::over(vec![node]).tmp(tmp.clone());
    let (one, s) = (slots.call(call()).await.unwrap(), worker.accept().await.unwrap());
    let Some(Msg::Call(c)) = s.recv().await.unwrap() else { panic!("a call") };
    let path = PathBuf::from(&c.tmpdir);
    assert!(path.starts_with(&root) && std::fs::write(path.join("f"), b"x").is_ok(), "one dir per call");
    std::fs::create_dir(root.join("call-orphan")).unwrap();
    assert_eq!(tmp.sweep(), 1, "the sweep takes orphans only; the active dir is protected");
    s.send(Msg::Mark(Mark::End)).await.unwrap();
    assert!(one.recv().await.unwrap().is_none() && path.exists(), "Mark::End; kept until closed");
    drop(one);
    assert!(!path.exists(), "removed when its stream closes");
    let two = slots.call(call()).await.unwrap();
    drop((worker, s));
    assert!(matches!(two.recv().await, Err(Error::Transient(_))), "a lost worker is transient");
}

#[tokio::test]
async fn instances_init_once_per_process_and_actor_errors_keep_the_stream() {
    let (node, worker) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let (procs, bundle) =
        (crate::procs::Procs::new(vec![], std::time::Duration::ZERO).unwrap(), Arc::default());
    let slots = Slots::over(vec![node]).pooled(Arc::new(procs), Arc::clone(&bundle));
    let key = fg_model::ids::Key([7; 16]);
    bundle.set("b.tar.zst".to_owned()).unwrap();
    let body = arrow_array::RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
    let init = fg_model::wire::Init { instance: key, entry: "m:C".into(), seed: 1, body, bundle: None };
    slots.instance(key, init.clone());
    let call = || Call { instance: Some(key), ..serde_json::from_str::<Call>(CALL).unwrap() };
    let (_one, s) = (slots.call(call()).await.unwrap(), worker.accept().await.unwrap());
    let bundled = |m: Option<Msg>| match m {
        Some(Msg::Init(i)) => i.bundle,
        Some(Msg::Call(c)) => c.bundle,
        _ => None,
    };
    assert_eq!(bundled(s.recv().await.unwrap()).as_deref(), Some("b.tar.zst"), "Init first, with the bundle");
    assert_eq!(bundled(s.recv().await.unwrap()).as_deref(), Some("b.tar.zst"), "so is the call");
    let (_two, s) = (slots.call(call()).await.unwrap(), worker.accept().await.unwrap());
    assert!(matches!(s.recv().await.unwrap(), Some(Msg::Call(_))), "the process holds it already");
    let (actor, s) = (slots.actor(init.clone()).await.unwrap(), worker.accept().await.unwrap());
    assert!(matches!(s.recv().await.unwrap(), Some(Msg::Init(_))));
    let error = Msg::Error { type_name: "E".into(), message: "m".into(), traceback: String::new() };
    s.send(error).await.unwrap();
    let reply = fg_model::wire::Return { row: 0, read: vec![], body: init.body.clone() };
    s.send(Msg::Return(reply)).await.unwrap();
    assert!(matches!(actor.recv().await.unwrap(), Some(Msg::Error { .. })));
    assert!(matches!(actor.recv().await.unwrap(), Some(Msg::Return(_))), "an actor error keeps the stream");
}

#[tokio::test]
async fn a_call_answers_blob_gets_from_the_store_and_keeps_blob_puts() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let bytes = b"0123456789".to_vec();
    let hash = fg_store::blobs::hash(&bytes);
    let mut pack = fg_store::blobs::PackWriter::new(fg_model::ids::FileId(1));
    pack.push(fg_store::blobs::key(&hash).unwrap(), bytes.into());
    pack.finish(&store).await.unwrap();
    let at = fg_model::formats::blob_at(fg_model::formats::Span {
        pack: fg_model::ids::FileId(1),
        off: 0,
        len: 10,
    });
    let (node, worker) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let puts = crate::serve::Puts::default();
    let slots = Slots::over(vec![node]).blobs(store, puts.clone());
    let (one, w) = (
        slots.call(serde_json::from_str::<Call>(CALL).unwrap()).await.unwrap(),
        worker.accept().await.unwrap(),
    );
    assert!(matches!(w.recv().await.unwrap(), Some(Msg::Call(_))));
    w.send(Msg::BlobGet(fg_model::wire::BlobGet { hash, at: Some(at), range: 2..5 })).await.unwrap();
    w.send(Msg::BlobPut(fg_model::wire::BlobPut { hash: None, len: 3 })).await.unwrap();
    let piece: arrow_array::ArrayRef = Arc::new(arrow_array::BinaryArray::from_iter_values([b"abc"]));
    w.send(Msg::Batch(arrow_array::RecordBatch::try_from_iter([("data", piece)]).unwrap())).await.unwrap();
    w.send(Msg::Mark(Mark::End)).await.unwrap();
    let ended = tokio::spawn(async move { one.recv().await.map(|m| m.is_none()) });
    assert!(matches!(w.recv().await.unwrap(), Some(Msg::BlobInfo(i)) if i.len == 10));
    let Some(Msg::Batch(b)) = w.recv().await.unwrap() else { panic!("the range") };
    assert_eq!(arrow_array::cast::AsArray::as_binary::<i32>(b.column(0)).value(0), b"234");
    assert!(matches!(w.recv().await.unwrap(), Some(Msg::Mark(Mark::End))));
    assert!(ended.await.unwrap().unwrap(), "the call's own end follows");
    assert_eq!(puts.lock().unwrap().get(&fg_store::blobs::hash(b"abc")).map(|b| &b[..]), Some(&b"abc"[..]));
}

#[tokio::test]
async fn a_failed_background_start_fails_its_slots_first_call_with_its_error() {
    let start: Start = Box::new(|| Box::pin(async { Err(Error::Invalid("no such package".into())) }));
    let slots = Slots::starting(1, start);
    let call = || serde_json::from_str::<Call>(CALL).unwrap();
    assert!(matches!(slots.call(call()).await, Err(Error::Invalid(e)) if e == "no such package"));
    assert!(slots.call(call()).await.is_err(), "the slot stays down");
}
