//! Calls of an actor from outside.
use tl_api::{Access, Permission};
use tl_client::Kind;

use crate::host::{Host, OPERATOR, demo, may};

#[tokio::test(flavor = "multi_thread")]
async fn an_actor_keeps_its_state_between_calls() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    let counter = db.actor("a.tlane:counter");
    assert_eq!(counter.call::<i64>("add", (5,)).await.unwrap(), 5);
    assert_eq!(counter.method("add", ()).named("by", 2).result::<i64>().await.unwrap(), 7);
    let mut steps = counter.stream::<i64>("up", (3,)).await.unwrap();
    let mut seen = Vec::new();
    while let Some(step) = steps.next().await {
        seen.push(step.unwrap());
    }
    assert_eq!(seen, [8, 9, 10]);
    drop(steps);
    let raised = counter.call::<i64>("add", ()).await.unwrap_err();
    assert!(raised.to_string().contains("by is missing"), "{raised}");
    assert_eq!(counter.call::<i64>("add", (1,)).await.unwrap(), 11, "a failed call changes nothing");
    counter.close().await.unwrap();
    // Another handle is another actor.
    assert_eq!(db.actor("a.tlane:counter").call::<i64>("add", (1,)).await.unwrap(), 1);
    // The only actor of this name needs no file.
    assert_eq!(db.actor("counter").call::<i64>("add", (4,)).await.unwrap(), 4);
    let missing = db.actor("a.tlane:nobody").call::<i64>("add", (1,)).await.unwrap_err();
    assert_eq!(missing.kind, Kind::NotFound);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_belongs_to_the_token_that_opened_it() {
    let host = Host::new().await;
    let mine = host.token(may(&[tl_api::Permission::Call])).await;
    let other = host.token(may(&[tl_api::Permission::Call])).await;
    let open = r#"{"lifetime":"x","name":"a.tlane:counter","source":"Current","branch":"main"}"#;
    let (status, answer) = host.post(Some(&mine), "/v1/demo/OpenActor", open).await;
    assert_eq!(status, 200, "{answer}");
    let last: serde_json::Value = serde_json::from_str(answer.lines().last().unwrap()).unwrap();
    let call = format!("{}\n{{\"Call\":{{\"method\":\"add\",\"args\":[1]}}}}\n", last["Continue"]);
    host.reached();
    assert_eq!(host.post(Some(&other), "/v1/demo/Continue", call.clone()).await.0, 404);
    let forged = call.replacen(|digit: char| digit.is_ascii_hexdigit(), "", 1);
    assert_eq!(host.post(Some(&mine), "/v1/demo/Continue", forged).await.0, 404);
    assert_eq!(host.reached(), [""; 0]);
    assert_eq!(host.post(Some(&mine), "/v1/demo/Continue", call.clone()).await.0, 200);
    host.server.registry().revoke(&demo(), "test").await.unwrap();
    assert_eq!(host.post(Some(&mine), "/v1/demo/Continue", call).await.0, 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_for_one_actor_may_use_its_short_name() {
    let host = Host::new().await;
    let only = |name: &str| {
        let mut access = Access::default();
        access.grant(Permission::Call, Some(name.into()));
        access
    };
    let db = host.client(&host.token(only("a.tlane:counter")).await).await;
    for name in ["counter", "a.tlane:counter"] {
        assert_eq!(db.actor(name).call::<i64>("add", (4,)).await.unwrap(), 4, "{name}");
    }
    let db = host.client(&host.token(only("a.tlane:other")).await).await;
    for name in ["counter", "a.tlane:counter"] {
        let denied = db.actor(name).call::<i64>("add", (4,)).await.unwrap_err();
        assert_eq!(denied.kind, Kind::PermissionDenied, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_actor_of_unknown_code_needs_the_right_to_bring_code() {
    let host = Host::new().await;
    let caller = host.token(may(&[Permission::Call])).await;
    let coder = host.token(may(&[Permission::Call, Permission::Read, Permission::Code])).await;
    let open = r#"{"lifetime":"x","name":"a.tlane:counter","source":{"Recorded":"0000"},"branch":"main"}"#;
    let (status, answer) = host.post(Some(&caller), "/v1/demo/OpenActor", open).await;
    assert_eq!(status, 403, "{answer}");
    let (status, answer) = host.post(Some(&coder), "/v1/demo/OpenActor", open).await;
    assert_eq!(status, 200, "{answer}");
}
