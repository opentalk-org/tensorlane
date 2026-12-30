//! The removal of an open project, whose host does it.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use async_trait::async_trait;
use tl_api::{Operation, Reply};
use tl_core::Result;
use tl_run::Caller;
use tl_server::Extension;

use crate::host::{Host, OPERATOR, Options};

/// A host that removes data once it is `able` to.
#[derive(Default)]
struct Remover {
    able: AtomicBool,
}

#[async_trait]
impl Extension for Remover {
    async fn answer(&self, _: &Caller, operation: Operation) -> Result<Option<Vec<Reply>>> {
        assert!(matches!(operation, Operation::Remove(_)));
        Ok(self.able.load(SeqCst).then(|| vec![Reply::Removal(None)]))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_removal_that_happened_ends_a_project() {
    let remover = Arc::new(Remover::default());
    let host = Host::with(Options {
        source: "external clips: { key id: int, sound: blob? }\n",
        extension: Some(remover.clone()),
        ..Options::default()
    })
    .await;
    let post =
        async |route: &str, body: &str| host.post(Some(OPERATOR), &format!("/v1/demo/{route}"), body).await;

    // Mint a valid file ticket before removal so we can verify both unauthenticated and valid tickets after removal.
    let put_body = [br#"{"length":3}"#.as_slice(), b"\n", b"abc"].concat();
    let put_res = reqwest::Client::new()
        .post(format!("{}/v1/demo/BlobPut", host.address))
        .bearer_auth(OPERATOR)
        .body(put_body)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let descriptor =
        serde_json::from_str::<serde_json::Value>(put_res.lines().next().unwrap()).unwrap()["Blob"]
            ["descriptor"]
            .clone();
    let bytes: Vec<u8> = serde_json::from_value(descriptor.clone()).unwrap();
    let file_hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    let edit_head = serde_json::json!({
        "source": "Current", "path": "a.tlane", "name": "clips", "branch": "main",
        "action": "Append", "data_only": true,
    });
    let edit_row = serde_json::json!({ "id": 1, "sound": { "file": file_hex } });
    assert_eq!(post("Edit", &format!("{edit_head}\n{edit_row}\n")).await.0, 200);
    let sign_req = serde_json::json!({ "descriptor": descriptor, "ttl_s": 60 }).to_string();
    let (sign_status, sign_body) = post("BlobSign", &sign_req).await;
    assert_eq!(sign_status, 200, "{sign_body}");
    let ticket =
        serde_json::from_str::<serde_json::Value>(sign_body.lines().next().unwrap()).unwrap()["SignedMedia"]
            ["ticket"]
            .as_str()
            .unwrap()
            .to_owned();

    let confirmed = r#"{"confirm":"demo","token":"0","force":false}"#;
    let (status, answer) = post("Remove", confirmed).await;
    assert!(status == 400 && answer.contains("not available"), "{status} {answer}");
    assert_eq!(post("Branches", "").await.0, 200, "nothing was removed");
    assert_eq!(host.raw("GET", "/v1/demo/File/00", None).await.0, 401, "this is no ticket");
    assert_eq!(host.raw("GET", &format!("/v1/demo/File/{ticket}"), None).await.0, 200);

    remover.able.store(true, SeqCst);
    assert_eq!(post("Remove", confirmed).await.0, 200);
    let (status, answer) = post("Branches", "").await;
    assert!(status == 404 && answer.contains("was removed"), "{status} {answer}");
    // Unauthenticated invalid ticket must still fail with 401 so removal state is not enumerable.
    assert_eq!(host.raw("GET", "/v1/demo/File/00", None).await.0, 401);
    let (status, answer) = host.raw("GET", &format!("/v1/demo/File/{ticket}"), None).await;
    assert!(status == 404 && answer.contains("was removed"), "{status} {answer}");
}
