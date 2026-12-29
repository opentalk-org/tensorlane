//! Calls of an actor from outside.
use tl_api::{Access, Permission};
use tl_client::Kind;

use serde_json::{Value, json};

use crate::host::{Host, OPERATOR, demo, may};
use crate::watch::{next, records};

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
    // A version that `main` does not have.
    let db = host.client(OPERATOR).await;
    db.on("exp/other").table("a.tlane:numbers").append(&[json!({"x": 1})]).await.unwrap();
    let version = db.log(Some("exp/other"), 1).await.unwrap()[0].commit.clone();
    let source = json!({ "Recorded": version });
    let open = json!({"lifetime": "x", "name": "a.tlane:counter", "source": source, "branch": "main"});
    let open = open.to_string();
    let reader = host.token(may(&[Permission::Call, Permission::Read])).await;
    let (status, answer) = host.post(Some(&reader), "/v1/demo/OpenActor", open.clone()).await;
    assert!(status == 403 && answer.contains("code"), "{status} {answer}");
    let (status, answer) = host.post(Some(&caller), "/v1/demo/OpenActor", open.clone()).await;
    assert_eq!(status, 403, "{answer}");
    let (status, answer) = host.post(Some(&coder), "/v1/demo/OpenActor", open).await;
    assert_eq!(status, 200, "{answer}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_for_other_branches_opens_no_actor_of_the_usual_one() {
    let host = Host::new().await;
    let branches = Some(["exp/*".to_owned()].into());
    let token = host.token(Access { branches, ..may(&[Permission::Call]) }).await;
    for branch in [Value::Null, json!("main")] {
        let open = json!({"lifetime": "x", "name": "a.tlane:counter", "source": "Current", "branch": branch});
        assert_eq!(host.post(Some(&token), "/v1/demo/OpenActor", open.to_string()).await.0, 403);
    }
    assert!(host.frozen.lock().unwrap().is_empty(), "nobody read the code");
}

/// Begin a call of `up` whose argument comes in parts.
async fn streamed(host: &Host, session: &str) -> (Value, impl futures_util::Stream<Item = Value> + Unpin) {
    let call = json!({"Call": {"method": "up", "args": [], "input": "by"}});
    let (status, mut said) = records(host, OPERATOR, "Continue", format!("{session}\n{call}\n")).await;
    assert_eq!(status, 200);
    (next(&mut said).await["Feed"].clone(), said)
}

#[tokio::test(flavor = "multi_thread")]
async fn an_actor_answers_while_its_input_still_comes() {
    let host = Host::new().await;
    let open = json!({"lifetime": "x", "name": "counter", "source": "Current", "branch": "main"});
    let (_, mut opened) = records(&host, OPERATOR, "OpenActor", open).await;
    next(&mut opened).await;
    let session = next(&mut opened).await["Continue"].to_string();
    let feed = async |token: &str, part: Value| {
        let (status, answer) = host.post(Some(token), "/v1/demo/Feed", part.to_string()).await;
        (status, serde_json::from_str::<Value>(answer.lines().next().unwrap()).unwrap())
    };
    let fed = |more: bool| (200, json!({ "Fed": more }));

    let (id, mut said) = streamed(&host, &session).await;
    assert_eq!(feed(OPERATOR, json!({"feed": id, "values": [1]})).await, fed(true));
    // The answer to one value comes before the next one is sent.
    assert_eq!(next(&mut said).await, json!({"Yield": 1}));
    let other = host.token(Access::everything()).await;
    assert_eq!(feed(&other, json!({"feed": id, "values": [5]})).await.0, 404, "it is not theirs");
    let viewer = host.token(may(&[Permission::Read])).await;
    assert_eq!(feed(&viewer, json!({"feed": id, "values": [5]})).await.0, 403);
    feed(OPERATOR, json!({"feed": id, "values": [2, 3], "end": true})).await;
    let rest = [next(&mut said).await, next(&mut said).await, next(&mut said).await];
    assert_eq!(rest, [json!({"Yield": 3}), json!({"Yield": 6}), json!({"Returned": null})]);
    let session = next(&mut said).await["Continue"].to_string();
    assert_eq!(feed(OPERATOR, json!({"feed": id, "values": [1]})).await, fed(false), "the call is over");
    assert_eq!(feed(OPERATOR, json!({"feed": "elsewhere.1", "values": [1]})).await.0, 404);

    // A call that fails or loses its client changes nothing.
    let (id, mut said) = streamed(&host, &session).await;
    feed(OPERATOR, json!({"feed": id, "values": [10, "x"]})).await;
    assert_eq!(next(&mut said).await, json!({"Yield": 16}));
    assert_eq!(next(&mut said).await["Raised"]["type"], "TypeError");
    let session = next(&mut said).await["Continue"].to_string();
    let (id, mut said) = streamed(&host, &session).await;
    feed(OPERATOR, json!({"feed": id, "values": [10]})).await;
    assert_eq!(next(&mut said).await, json!({"Yield": 16}));
    drop(said);
    crate::rig::soon(async {
        while feed(OPERATOR, json!({"feed": id, "values": []})).await != fed(false) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let (id, mut said) = streamed(&host, &session).await;
    feed(OPERATOR, json!({"feed": id, "values": [1], "end": true})).await;
    assert_eq!(next(&mut said).await, json!({"Yield": 7}));

    let twice = json!({"Call": {"method": "up", "args": [], "kwargs": {"by": 1}, "input": "by"}});
    let body = format!("{session}\n{twice}\n");
    assert_eq!(host.post(Some(OPERATOR), "/v1/demo/Continue", body).await.0, 400);
}
