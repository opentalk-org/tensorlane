//! A clean-up can be tried under another policy, and one that was previewed
//! runs only on the catalog the preview read.
use super::fixture::changes;
use super::*;
use tl_api::{Change, Gc, Maintenance};

fn result(mut found: Vec<Change>) -> Value {
    json!(found.pop().expect("a result"))["Collection"].take()
}

#[tokio::test]
async fn cleanups_preview_a_policy_and_refuse_a_changed_store() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 4, 64 << 20)?;
    let store = tl_store::Store::create(dir.path().join("catalog"), objects)?;
    let owner = Project::new(store, dir.path().into(), dir.path().into())?;
    let caller = Caller::unlimited("local", owner.store().clone());
    let ask = |request| changes(&owner, &caller, request);
    let gc = |dry_run, policy: Option<&str>, stamp| {
        let policy = policy.map(str::to_owned);
        ask(Maintenance::Gc(Gc { branch: "main".into(), dry_run, policy, stamp, ..Default::default() }))
    };
    let set = |body: &str| ask(Maintenance::Policy(Some(body.into())));
    let stored = || async {
        Ok::<_, tl_core::Error>(json!(ask(Maintenance::Policy(None)).await?)[0]["Policy"].take())
    };

    let usage = owner.storage_usage(&caller, "main".into()).await?;
    assert_eq!(usage["tables"], json!([]));
    assert_eq!((&usage["stored"], &usage["free"]["bytes"]), (&json!(0), &json!(0)));
    assert_eq!(usage["can_delete"], false);
    assert!(ask(Maintenance::Pins).await?.is_empty());

    let preview = result(gc(true, None, None).await?);
    assert_eq!((&preview["dry_run"], &preview["selected_bytes"]), (&json!(true), &json!(0)));
    let stamp = preview["stamp"].as_u64();

    let ttl = r#"{"mode":"ttl","ttl":86400,"orphan_grace_s":7200}"#;
    gc(true, Some(ttl), None).await?;
    let unknown = gc(true, Some(r#"{"mode":"ttl","ttl":1,"bogus":1}"#), None).await.unwrap_err();
    assert!(unknown.to_string().contains("bogus") || unknown.to_string().contains("unknown"), "{unknown}");
    let priced = r#"{"mode":"break_even","min_break_even":1}"#;
    assert!(gc(true, Some(priced), None).await.is_err(), "price modes need gc_pricing");
    let apply = gc(false, Some(ttl), stamp).await.unwrap_err();
    assert!(apply.to_string().contains("can only be previewed"), "{apply}");
    let both = Gc {
        dry_run: true,
        drop: Some("a:b".into()),
        branch: "main".into(),
        policy: Some(ttl.into()),
        ..Default::default()
    };
    assert!(ask(Maintenance::Gc(both)).await.unwrap_err().to_string().contains("either a policy or a drop"));
    let daily = set(r#"{"mode":"ttl","ttl":86400,"auto":true}"#).await;
    assert!(daily.unwrap_err().to_string().contains("cannot clean up by itself"));
    // Proposals never reach the catalog.
    assert_eq!(stored().await?["mode"], "manual");

    set(ttl).await?;
    assert_eq!(stored().await?["orphan_grace_s"], 7200);
    // Saving the policy moved the catalog: the earlier preview is stale.
    let stale = gc(false, None, stamp).await.unwrap_err();
    assert!(stale.to_string().contains("preview again"), "{stale}");

    let fresh = result(gc(true, None, None).await?);
    // This owner has no deletion worker, and nothing is logged.
    let refused = gc(false, None, fresh["stamp"].as_u64()).await.unwrap_err();
    assert!(refused.to_string().contains("generation-specific deletion"), "{refused}");
    assert_eq!(owner.storage_usage(&caller, "main".into()).await?["collections"], json!([]));

    assert!(ask(Maintenance::Unpin("pin/none".into())).await.is_err());
    let pin = Maintenance::Pin { target: "0".repeat(64), reference: None };
    assert!(ask(pin).await.is_err(), "no such commit");
    Ok(())
}
