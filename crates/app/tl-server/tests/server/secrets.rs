//! Secrets at rest and on the way out.
use std::sync::Arc;

use tl_api::{Operation, Permission, Secrets};
use tl_client::Kind;
use tl_core::Error;
use tl_run::StoreId;
use tl_server::{Kek, Vault};

use crate::host::{Host, KEY, Memory, OPERATOR, Options, demo, may};

const VALUE: &str = "hunter2-and-more";

fn vault(memory: &Arc<Memory>, key: [u8; 32], store: StoreId) -> Vault {
    Vault::new(memory.clone(), Kek::new(&key), &store)
}

fn stored(memory: &Memory) -> Vec<u8> {
    memory.0.lock().unwrap()["secrets"].1.to_vec()
}

fn holds(bytes: &[u8], text: &str) -> bool {
    bytes.windows(text.len()).any(|part| part == text.as_bytes())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_sets_reads_and_removes_secrets() {
    let host = Host::new().await;
    let db = host.client(OPERATOR).await;
    db.secrets().set("api_key", VALUE).await.unwrap();
    assert_eq!(db.secrets().list().await.unwrap(), ["api_key"]);
    assert_eq!(db.secrets().get("api_key").await.unwrap(), VALUE);
    let bytes = stored(&host.secrets);
    assert!(!holds(&bytes, VALUE) && !holds(&bytes, "api_key"));

    // Only one operation ever answers with a value, and only to a token that may read it.
    let manager = host.token(may(&[Permission::Secrets])).await;
    let (status, answer) = host.ask(Some(&manager), "demo", &Operation::Secrets(Secrets::List)).await;
    assert!(status == 200 && !answer.contains(VALUE), "{answer}");
    let get = Operation::Secrets(Secrets::Get { name: "api_key".into() });
    let (status, answer) = host.ask(Some(&manager), "demo", &get).await;
    assert!(status == 403 && !answer.contains(VALUE), "{answer}");
    let set = Operation::Secrets(Secrets::Set { name: String::new(), value: VALUE.into() });
    let (status, answer) = host.ask(Some(OPERATOR), "demo", &set).await;
    assert!(status == 400 && !answer.contains(VALUE), "{answer}");
    let (status, answer) =
        host.post(Some(OPERATOR), "/v1/demo/Secrets", format!("{{\"Set\":{{\"value\":\"{VALUE}\"}}}}")).await;
    assert!(status == 400 && !answer.contains(VALUE), "{answer}");

    db.secrets().remove("api_key").await.unwrap();
    assert!(db.secrets().get("api_key").await.is_err());
}

#[tokio::test]
async fn sealed_secrets_open_only_unchanged_and_with_their_key() {
    let memory = Arc::new(Memory::default());
    vault(&memory, KEY, demo()).set("api_key", VALUE).await.unwrap();
    assert_eq!(vault(&memory, KEY, demo()).get("api_key").await.unwrap(), VALUE);
    let refused = |result: Result<String, Error>| {
        let error = result.unwrap_err().to_string();
        assert!(!error.contains(VALUE), "{error}");
    };
    refused(vault(&memory, [8; 32], demo()).get("api_key").await);
    refused(vault(&memory, KEY, StoreId("other".into())).get("api_key").await);
    assert!(vault(&memory, [8; 32], demo()).set("another", "x").await.is_err(), "that would lose the others");
    let whole = stored(&memory);
    for at in 0..whole.len() {
        let mut changed = whole.clone();
        changed[at] ^= 1;
        memory.0.lock().unwrap().insert("secrets".into(), (9, changed.into()));
        refused(vault(&memory, KEY, demo()).get("api_key").await);
    }
}

#[tokio::test]
async fn an_actor_loses_its_checkpoints_when_a_secret_changes() {
    let memory = Arc::new(Memory::default());
    let vault = vault(&memory, KEY, demo());
    vault.set("api_key", VALUE).await.unwrap();
    let names = ["api_key".to_owned()].into();
    let grants = vault.grants(&names).await.unwrap();
    assert_eq!(grants["api_key"].value(), VALUE);
    assert!(!format!("{grants:?}").contains(VALUE));
    let key = vault.checkpoint_key("a", &grants).unwrap();
    assert_eq!(key, vault.checkpoint_key("a", &vault.grants(&names).await.unwrap()).unwrap());
    assert_ne!(key, vault.checkpoint_key("b", &grants).unwrap());
    vault.set("api_key", VALUE).await.unwrap();
    assert_ne!(key, vault.checkpoint_key("a", &vault.grants(&names).await.unwrap()).unwrap());
    assert!(vault.grants(&["missing".to_owned()].into()).await.is_err());
}

const DECLARED: &str = "from \"ops.py\" import signed, Signer
let token = secret(\"KEY\")
let c = signed(numbers.x, token)
actor signer = Signer(token)
";

#[tokio::test(flavor = "multi_thread")]
async fn a_run_gets_its_secrets_or_does_not_start() {
    let host = Host::with(Options { source: DECLARED, ..Options::default() }).await;
    let db = host.client(OPERATOR).await;
    db.run("a.tlane:numbers").start().await.unwrap().wait().await.unwrap();
    db.table("a.tlane:numbers").append(&[serde_json::json!({"x": 1})]).await.unwrap();
    let missing = db.run("a.tlane:c").start().await.err().unwrap();
    assert!(
        missing.kind == Kind::NotFound && missing.to_string().contains("missing declared secret KEY"),
        "{missing}"
    );
    assert!(host.rig.calls.take("signed").is_empty() && db.health().await.unwrap().active_runs == 0);
    db.secrets().set("KEY", VALUE).await.unwrap();
    // Whoever may run it still needs the right to use its secrets.
    let runner = host.client(&host.token(may(&[Permission::Read, Permission::Run])).await).await;
    let denied = runner.run("a.tlane:c").start().await.err().unwrap();
    assert!(denied.kind == Kind::PermissionDenied && !denied.to_string().contains(VALUE), "{denied}");
    db.run("a.tlane:c").start().await.unwrap().wait().await.unwrap();
    assert_eq!(*host.granted.lock().unwrap(), [VALUE]);
    assert_eq!(host.rig.calls.take("signed"), [1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_actor_starts_anew_when_its_secret_changes() {
    let host = Host::with(Options { source: DECLARED, ..Options::default() }).await;
    let db = host.client(OPERATOR).await;
    let missing = db.actor("a.tlane:signer").call::<i64>("add", (1,)).await.unwrap_err();
    assert_eq!(missing.kind, Kind::NotFound, "{missing}");
    db.secrets().set("KEY", "one").await.unwrap();
    let signer = db.actor("a.tlane:signer");
    assert_eq!(signer.call::<i64>("add", (5,)).await.unwrap(), 5);
    assert_eq!(signer.call::<i64>("add", (1,)).await.unwrap(), 6);
    db.secrets().set("KEY", "two").await.unwrap();
    assert_eq!(signer.call::<i64>("add", (1,)).await.unwrap(), 1, "its state came from the old value");
    assert_eq!(signer.call::<i64>("add", (1,)).await.unwrap(), 2);
    assert_eq!(*host.granted.lock().unwrap(), ["one", "one", "two", "two"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn secrets_stay_out_of_errors_and_of_what_is_remembered() {
    let host = Host::new().await;
    for (route, body) in [
        ("Secrets", format!("{{\"Set\":\"{VALUE}\"}}")),
        ("Secrets", format!("{{\"{VALUE}\":{{}}}}")),
        ("Tokens", format!("{{\"Create\":\"{VALUE}\"}}")),
        ("App", format!("{{\"name\":\"x\",\"branch\":\"main\",\"access\":\"{VALUE}\"}}")),
    ] {
        let (status, answer) = host.post(Some(OPERATOR), &format!("/v1/demo/{route}"), body).await;
        assert!(status == 400 && !answer.contains(VALUE), "{answer}");
    }
    // The secret of a token is told once. The same request again replaces the token.
    let create = async |name: &str| {
        let body = serde_json::json!({"Create": {"name": name, "preset": "viewer", "access": {}}});
        let request = reqwest::Client::new().post(format!("{}/v1/demo/Tokens", host.address));
        let request = request.bearer_auth(OPERATOR).header("idempotency-key", "0123456789abcdef");
        let answer = request.body(body.to_string()).send().await.unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    };
    let secret = |(status, answer): (u16, String)| {
        assert_eq!(status, 200, "{answer}");
        let answer: serde_json::Value = serde_json::from_str(answer.lines().next().unwrap()).unwrap();
        answer["Token"]["secret"].as_str().unwrap().to_owned()
    };
    let (first, second) = (secret(create("ci").await), secret(create("ci").await));
    assert_ne!(first, second);
    for (token, status) in [(&first, 401), (&second, 200)] {
        assert_eq!(host.ask(Some(token), "demo", &Operation::Permissions).await.0, status);
    }
    assert_eq!(create("other").await.0, 400);
    assert_eq!(host.server.registry().list(&demo()).await.unwrap().len(), 1);
}

const FUSED: &str = "from \"ops.py\" import signed
let token = secret(\"KEY\")
temp let hidden = signed(numbers.x, token)
let shown = inc(hidden.value)
";

#[tokio::test(flavor = "multi_thread")]
async fn a_temporary_table_gets_its_secrets_as_the_start_of_a_chain() {
    let host = Host::with(Options { source: FUSED, ..Options::default() }).await;
    let db = host.client(OPERATOR).await;
    db.secrets().set("KEY", VALUE).await.unwrap();
    db.run("a.tlane:numbers").start().await.unwrap().wait().await.unwrap();
    db.table("a.tlane:numbers").append(&[serde_json::json!({"x": 1})]).await.unwrap();
    host.rig.calls.chains();
    db.run("a.tlane:shown").start().await.unwrap().wait().await.unwrap();
    assert_eq!(host.rig.calls.chains().len(), 1);
    assert_eq!(*host.granted.lock().unwrap(), [VALUE]);
}
