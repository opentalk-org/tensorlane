use super::*;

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
