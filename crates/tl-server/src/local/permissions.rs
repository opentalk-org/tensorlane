use super::*;

#[tokio::test]
async fn read_only_session_rejects_an_edit_before_the_queued_body() -> Result<()> {
    use tl_api::{EDIT_FRAGMENT, EditAction, EditRequest, Operation, PROTOCOL_VERSION, Reply, Request};
    use tl_net::{Payload, PeerStream};
    use tl_run::{GitRevision, Preview};

    let dir = tempfile::tempdir().unwrap();
    let host = LocalRegistry {
        allowed: &[Permission::Read],
        project: open(dir.path()).await?,
        principal: "uid:7".into(),
    };
    let credential = Credential("uid:7".into());
    let store = host.project.store();
    let (client, server): (Vec<_>, Vec<_>) = session::windows()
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
    };
    let request = Request { store: store.clone(), operation: Operation::Edit(Box::new(edit)) };
    // Queue the header and body together before admission. Resetting the
    // stream instead of finishing it would discard the permission error.
    client[0].send(Payload::Bytes(serde_json::to_vec(&PROTOCOL_VERSION).unwrap().into())).await?;
    client[1].send(Payload::Bytes(serde_json::to_vec(&request).unwrap().into())).await?;
    client[1].send(Payload::Bytes(vec![EDIT_FRAGMENT, b'x'].into())).await?;
    for lane in &client {
        lane.finish()?;
    }
    session::serve(server, &host, &credential, store, stop).await;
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
        allowed: &[Permission::Read],
        project: open(dir.path()).await?,
        principal: "uid:7".into(),
    };
    let store = host.project.store();
    let credential = Credential("uid:7".into());
    let (client, server): (Vec<_>, Vec<_>) = session::windows()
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
    let serve = session::serve(server, &host, &credential, store, stop);
    let read = async {
        let ready = client[0].receive().await?.unwrap();
        let Payload::Bytes(bytes) = &*ready else { panic!("expected a handshake") };
        assert!(matches!(serde_json::from_slice::<Reply>(bytes).unwrap(), Reply::Ready { .. }));
        for round in 0..2 {
            for (index, lane) in client[1..].iter().enumerate() {
                if round == 1 {
                    let request = Request { store: store.clone(), operation: Operation::Branches };
                    lane.send(Payload::Bytes(serde_json::to_vec(&request).unwrap().into())).await?;
                }
                let packet = lane.receive().await?.unwrap();
                let Payload::Bytes(bytes) = &*packet else { panic!("expected a terminal response") };
                let answer: Reply = serde_json::from_slice(bytes).unwrap();
                if index == 0 || round == 1 {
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
