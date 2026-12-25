use super::*;
use tl_api::Access;

#[tokio::test]
async fn read_only_session_rejects_an_edit_before_the_queued_body() -> Result<()> {
    use tl_api::{EDIT_FRAGMENT, EditAction, EditRequest, Operation, PROTOCOL_VERSION, Reply, Request};
    use tl_net::{Payload, PeerStream};
    use tl_run::{GitRevision, Preview};

    let dir = tempfile::tempdir().unwrap();
    let host = LocalRegistry {
        account: Access::preset("viewer")?,
        ..LocalRegistry::new(open(dir.path(), false).await?, dir.path(), false)
    };
    let credential = Credential(host.principal.clone());
    let store = host.project.store();
    let (client, server): (Vec<_>, Vec<_>) = session::windows(false)
        .into_iter()
        .map(|w| tl_net::in_process(w, |p: &Payload| Ok(p.size())).unwrap())
        .unzip();
    let (_shutdown, stop) = watch::channel(());
    let edit = EditRequest {
        source: Preview::Tree(GitRevision::parse(&"1".repeat(40))?),
        path: "flow.tlane".into(),
        name: "rows".into(),
        action: EditAction::Append,
        branch: None,
        local_branch: None,
        user_branch: None,
        locked: false,
        data_only: false,
        coalesce_ms: None,
    };
    let request =
        Request { store: store.clone(), operation: Operation::Edit(Box::new(edit.with(Into::into))) };
    // Queue the header and body together before admission. Resetting the
    // stream instead of finishing it would discard the permission error.
    client[0].send(Payload::Bytes(serde_json::to_vec(&PROTOCOL_VERSION).unwrap().into())).await?;
    client[1].send(Payload::Bytes(serde_json::to_vec(&request).unwrap().into())).await?;
    client[1].send(Payload::Bytes(vec![EDIT_FRAGMENT, b'x'].into())).await?;
    for lane in &client {
        lane.finish()?;
    }
    session::serve(server, &host, &credential, &host.keys, greeting(store), None, stop).await;
    let packet = client[1].receive().await?.unwrap();
    let Payload::Bytes(bytes) = &*packet else { panic!("expected a rejection") };
    let answer: Reply = serde_json::from_slice(bytes).unwrap();
    assert!(matches!(answer, Reply::Failed(Error::PermissionDenied(_))));
    assert!(client[1].receive().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn read_only_session_can_list_but_cannot_change_heads() -> Result<()> {
    use tl_api::{BranchChange, Operation, PROTOCOL_VERSION, Reply, Request};
    use tl_net::{Payload, PeerStream};
    let dir = tempfile::tempdir().unwrap();
    let host = LocalRegistry {
        account: Access::preset("viewer")?,
        ..LocalRegistry::new(open(dir.path(), false).await?, dir.path(), false)
    };
    let store = host.project.store();
    let credential = Credential(host.principal.clone());
    let (client, server): (Vec<_>, Vec<_>) = session::windows(false)
        .into_iter()
        .map(|w| tl_net::in_process(w, |p: &Payload| Ok(p.size())).unwrap())
        .unzip();
    let (_shutdown, stop) = watch::channel(());
    client[0].send(Payload::Bytes(serde_json::to_vec(&PROTOCOL_VERSION).unwrap().into())).await?;
    let change = |change| Operation::ChangeBranch { branch: "dev".into(), change };
    for (lane, operation) in client[1..].iter().zip([
        Operation::Branches,
        change(BranchChange::Delete),
        change(BranchChange::Reset("other".into())),
    ]) {
        let request = Request { store: store.clone(), operation };
        lane.send(Payload::Bytes(serde_json::to_vec(&request).unwrap().into())).await?;
    }
    let serve = session::serve(server, &host, &credential, &host.keys, greeting(store), None, stop);
    let read = async {
        let ready = client[0].receive().await?.unwrap();
        let Payload::Bytes(bytes) = &*ready else { panic!("expected a handshake") };
        assert!(matches!(serde_json::from_slice::<Reply>(bytes).unwrap(), Reply::Ready { .. }));
        for round in 0..3 {
            for (index, lane) in client[1..].iter().enumerate() {
                if round > 0 {
                    let operation = match (round, index) {
                        (1, 0) => Operation::Tags { after: None },
                        (1, _) => Operation::ChangeTag {
                            name: "v1".into(),
                            commit: "fake".into(),
                            change: if index == 1 {
                                tl_api::TagChange::Create { run: "fake".into() }
                            } else {
                                tl_api::TagChange::Remove { version: "fake".into() }
                            },
                        },
                        _ => Operation::Branches,
                    };
                    let request = Request { store: store.clone(), operation };
                    lane.send(Payload::Bytes(serde_json::to_vec(&request).unwrap().into())).await?;
                }
                if round == 1 && index == 0 {
                    let packet = lane.receive().await?.unwrap();
                    let Payload::Bytes(bytes) = &*packet else { panic!("expected tag page") };
                    assert!(
                        matches!(serde_json::from_slice::<Reply>(bytes).unwrap(),Reply::Tags(page) if page.entries.is_empty())
                    );
                }
                let packet = lane.receive().await?.unwrap();
                let Payload::Bytes(bytes) = &*packet else { panic!("expected a terminal response") };
                let answer: Reply = serde_json::from_slice(bytes).unwrap();
                if index == 0 || round == 2 {
                    assert!(matches!(answer, Reply::Done));
                } else {
                    assert!(matches!(answer, Reply::Failed(Error::PermissionDenied(_))));
                }
            }
        }
        for lane in &client {
            lane.finish()?;
        }
        Ok::<(), Error>(())
    };
    tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(serve, read) }).await.unwrap().1
}

/// The handshake identity a local owner without a profile or checkout sends.
fn greeting(store: &StoreId) -> session::Greeting {
    session::Greeting {
        store: store.clone(),
        payload_profile: None,
        repository: None,
        build: None,
        local: None,
    }
}
