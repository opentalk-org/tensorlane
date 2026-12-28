use crate::{Backend, Database, Relation, Transaction};
use tl_core::Error;
fn conforms(db: &impl Database) {
    let read = |tx: &dyn Transaction| tx.get::<u64>(Relation::Branch, "a");
    db.transaction(true, |tx| tx.put(Relation::Branch, "a", &1)).unwrap();
    let fail = db.transaction(true, |tx| {
        tx.put(Relation::Branch, "a", &2)?;
        assert_eq!(read(tx)?, Some(2));
        Err::<(), _>(Error::PlanStale)
    });
    assert_eq!(fail, Err(Error::PlanStale));
    assert_eq!(db.transaction(false, read).unwrap(), Some(1));
    assert!(db.transaction(false, |tx| tx.put(Relation::Branch, "a", &3)).is_err());
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                db.transaction(true, |tx| {
                    let value = read(tx)?.unwrap();
                    tx.put(Relation::Branch, "a", &(value + 1))
                })
                .unwrap()
            });
        }
    });
    assert_eq!(db.transaction(false, read).unwrap(), Some(9));
    db.transaction(true, |tx| {
        tx.save(Relation::Page, "same", b"first")?;
        tx.save(Relation::Page, "same", b"second")?;
        tx.put(Relation::Lost, "gone", &1u64)?;
        tx.attach("one", &["live", "live", "other"])?;
        tx.attach("two", &["live"])
    })
    .unwrap();
    assert!(db.transaction(true, |tx| tx.attach("three", &["live", "gone"])).is_err());
    db.transaction(false, |tx| {
        assert_eq!(tx.lookup(Relation::Page, "same")?.as_deref(), Some(&b"first"[..]));
        assert_eq!(tx.page(Relation::Link, "live:", "")?, ["live:one", "live:two"]);
        assert_eq!(tx.page(Relation::Link, "live:", "live:one")?, ["live:two"]);
        assert!(tx.remove(Relation::Link, "live:one").is_err());
        assert!(tx.attach("three", &["live"]).is_err());
        Ok(())
    })
    .unwrap();
    db.transaction(true, |tx| {
        let (a, b, blob) = ("a".repeat(64), "b".repeat(64), "f".repeat(64));
        let columns = tl_core::Set::from([tl_run::ArtifactId(a.clone()), tl_run::ArtifactId(b.clone())]);
        tx.attach("table", &[&a, &b])?;
        tx.attach("other", &[&b])?;
        tx.attach(&a, &[&blob])?;
        // Each found payload, then the descriptor to resume after.
        let found = |columns: &tl_core::Set<_>, unused: &[&str], after: Option<&str>| {
            let page = tx.exclusive_columns(columns, unused, after)?;
            let payloads = page.payloads.into_iter().map(|id| (id, false));
            Ok::<Vec<_>, Error>(payloads.chain(page.resume.map(|id| (id, true))).collect())
        };
        let eligible = || found(&columns, &["table"], Some(""));
        assert_eq!(
            eligible()?.into_iter().collect::<tl_core::Set<_>>(),
            tl_core::Set::from([(a.clone(), false), (blob.clone(), false)])
        );
        let first = tl_core::Set::from([tl_run::ArtifactId(a.clone())]);
        let c = "c".repeat(64);
        tx.attach("table", &[&c])?;
        tx.attach(&c, &[&blob])?;
        // The second block shares this blob. Both columns belong solely
        // to the withdrawn table, so either block can discover the blob.
        let page = |after: &str| found(&first, &["table"], Some(after));
        assert!(page("")?.contains(&(blob.clone(), false)));
        tx.attach(&b, &[&blob])?;
        assert_eq!(page("")?, [(a.clone(), false)]);
        tx.put(Relation::Upload, "active", &(1u64, 1u64))?;
        assert!(eligible()?.is_empty());
        tx.remove(Relation::Upload, "active")?;
        tx.put(Relation::Upload, "uncertain/stale", &(0u64, 1u64))?;
        assert_eq!(eligible()?, [(a.clone(), false)]);
        tx.remove(Relation::Upload, "uncertain/stale")?;
        // A page containing no eligible descriptors still has to advance.
        let ids = (0..2050).map(|id| format!("{id:064x}")).collect::<Vec<_>>();
        let refs = ids.iter().map(String::as_str).collect::<Vec<_>>();
        tx.attach(&a, &refs)?;
        tx.attach(&b, &refs[..2048])?;
        let mut batch = page("")?;
        batch.sort();
        assert_eq!(batch, [(ids[2047].clone(), true), (a.clone(), false)]);
        let mut batch = page(&ids[2047])?;
        batch.sort();
        assert_eq!(batch, [(ids[2048].clone(), false), (ids[2049].clone(), false), (a.clone(), false)]);
        assert_eq!(found(&first, &["table"], None)?, [(a, false)]);
        Ok(())
    })
    .unwrap();
    db.transaction(true, |tx| {
        // Two known tables share a column under one page and a descriptor
        // under two columns.
        let (column, twin, blob) = ("1".repeat(64), "2".repeat(64), "3".repeat(64));
        for table in ["left", "right"] {
            tx.save(Relation::Table, table, br#"{"blocks":"none"}"#)?;
            tx.attach("commit", &[table])?;
        }
        tx.attach("shared-page", &[&column])?;
        tx.attach("left", &["shared-page"])?;
        tx.attach("right", &["shared-page", &twin])?;
        tx.attach(&column, &[&blob])?;
        tx.attach(&twin, &[&blob])?;
        let columns = tl_core::Set::from([tl_run::ArtifactId(column.clone())]);
        let page = tx.exclusive_columns(&columns, &["left"], Some(""))?;
        assert_eq!((page.payloads.len(), page.resume, page.sharing), (0, None, vec!["right".to_string()]));
        let mut page = tx.exclusive_columns(&columns, &["left", "right"], Some(""))?;
        page.payloads.sort();
        assert_eq!((page.payloads, page.sharing.len()), (vec![column, blob], 0));

        let proof = |root: &str| format!(r#"{{"proof":{{"ports":{{"":{{"content":"{root}"}}}}}}}}"#);
        tx.save(Relation::Proof, "one", proof("left").as_bytes())?;
        tx.save(Relation::Proof, "two", proof("left").as_bytes())?;
        let undo = proof("right").replacen('{', r#"{"original":"one","#, 1);
        tx.save(Relation::Proof, "three", undo.as_bytes())?;
        let edited = proof("right").replacen('{', r#"{"original":{"content":"left"},"#, 1);
        tx.save(Relation::Proof, "four", edited.as_bytes())?;
        let mut named = tx.certificates(&["left", "one", "absent"], 9)?;
        named.sort();
        let named = named.iter().map(|(name, id)| (name.as_str(), id.as_str())).collect::<Vec<_>>();
        assert_eq!(named, [("left", "four"), ("left", "one"), ("left", "two"), ("one", "three")]);
        assert_eq!(tx.certificates(&["left"], 2)?.len(), 2);
        Ok(())
    })
    .unwrap();
}
#[test]
fn sqlite_adapter() {
    let dir = tempfile::tempdir().unwrap();
    let db = Backend::connect(dir.path(), true).unwrap();
    conforms(&db);
    assert!(Backend::connect(dir.path(), false).is_err());
    drop(db);
    let reopened = Backend::connect(dir.path(), false).unwrap();
    assert_eq!(reopened.transaction(false, |tx| tx.get::<u64>(Relation::Branch, "a")).unwrap(), Some(9));
}

#[test]
fn a_record_missing_a_field_is_reported_as_an_older_format() {
    #[derive(Debug, serde::Deserialize)]
    struct Failure {
        #[allow(dead_code)]
        sequence: u64,
    }
    let old = crate::decode::<Failure>(br#"{"message":"private row text"}"#).unwrap_err().to_string();
    assert!(old.contains("written by an older Tensorlane format (no `sequence`)"), "{old}");
    assert!(!old.contains("private row text"), "{old}");
    let broken = crate::decode::<Failure>(b"{not json").unwrap_err().to_string();
    assert!(broken.starts_with("corrupt catalog record (Failure,"), "{broken}");
}
