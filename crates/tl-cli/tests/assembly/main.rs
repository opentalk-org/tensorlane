//! Exercise the real session codec on Unix sockets with an independent peer.
use serde_json::{Value, json};
use std::time::Duration;
use tl_api::{
    FRAME_BYTES, PLAN_FRAGMENT, PROTOCOL_VERSION, Plan, Reply, SESSION_STREAMS, Selection, Target,
    WINDOW_FRAMES,
};
use tl_cli::Session;
use tl_core::{Error, Result};
use tl_net::{Channel, Credit, Payload, PeerStream};
use tl_run::{GitRevision, Preview, StoreId};
use tokio::{net::UnixListener, time::timeout};

type Lane = Channel<Payload>;

async fn read(lane: &Lane) -> Value {
    let frame = lane.receive().await.unwrap().expect("message");
    let Payload::Bytes(data) = &*frame else { panic!("unexpected descriptor") };
    serde_json::from_slice(data).unwrap()
}

async fn send(lane: &Lane, reply: Reply) {
    lane.send(Payload::Bytes(serde_json::to_vec(&reply).unwrap().into())).await.unwrap();
}

#[tokio::test]
async fn one_session_preserves_selection_and_does_not_retry_rejected_requests() -> Result<()> {
    let root = tempfile::tempdir().unwrap();
    let socket = UnixListener::bind(root.path().join("host.sock")).unwrap();
    let peer = async {
        let (socket, _) = socket.accept().await.unwrap();
        let windows = [Credit { frames: WINDOW_FRAMES, bytes: FRAME_BYTES as u64 }; SESSION_STREAMS];
        let lanes = tl_net::unix(socket, rustix::process::geteuid().as_raw(), &windows).unwrap();
        assert_eq!(read(&lanes[0]).await, json!(PROTOCOL_VERSION));
        send(&lanes[0], Reply::Ready { version: PROTOCOL_VERSION, store: StoreId("chosen".into()) }).await;
        let lane = &lanes[1];
        for branch in ["denied", "accepted"] {
            let actual = read(lane).await;
            let expected = json!({
                "store":"chosen", "operation":{"Plan":{
                    "source":{"Tree":"a".repeat(40)},
                    "overrides":{"deps":{"Commit":"b".repeat(40)}},
                    "selection":{"target":{"File":{"path":"f.tlane","names":["z","a"]}},
                        "from_ref":"seed","cache":"KEEP f.tlane:z; UNKEEP f.tlane:a"},
                    "branch":branch, "local_branch":"work", "user_branch":"stable","locked":true
                }}
            });
            assert_eq!(actual, expected);
            if branch == "denied" {
                send(lane, Reply::Failed(Error::PermissionDenied("not a writer".into()))).await;
            }
        }
        let summary = json!({
            "plan_hash":"bound","branch":"accepted","seed":"s","destination":null,
            "generation":4294967297_u64,"cached":1,"targets":["z","a"],"nodes":[],
            "stages":[],"warnings":["two fragments"],"est_worker_s":2.5,"est_usd":null
        });
        let bytes = serde_json::to_vec(&summary).unwrap();
        let (prefix, rest) = bytes.split_at(7);
        for part in [prefix, rest] {
            let mut frame = vec![PLAN_FRAGMENT];
            frame.extend_from_slice(part);
            lane.send(Payload::Bytes(frame.into())).await.unwrap();
        }
        send(lane, Reply::Done).await;
        lanes
    };
    let client = async {
        let session = Session::connect(root.path(), None).await?;
        let mut plan = Plan {
            source: Preview::Tree(GitRevision::parse(&"a".repeat(40))?),
            overrides: [("deps".into(), Preview::Commit(GitRevision::parse(&"b".repeat(40))?))].into(),
            selection: Selection {
                target: Target::File { path: "f.tlane".into(), names: vec!["z".into(), "a".into()] },
                from_ref: Some("seed".into()),
                cache: Some("KEEP f.tlane:z; UNKEEP f.tlane:a".into()),
            },
            branch: Some("denied".into()),
            local_branch: Some("work".into()),
            user_branch: Some("stable".into()),
            locked: true,
        };
        let denied = session.plan(plan.clone()).await;
        assert!(matches!(denied, Err(Error::PermissionDenied(msg)) if msg=="not a writer"));
        plan.branch = Some("accepted".into());
        let reply = session.plan(plan).await?;
        assert_eq!(reply.plan_hash, "bound");
        assert_eq!(reply.generation, 4_294_967_297);
        assert_eq!(reply.est_worker_s, Some(2.5));
        assert_eq!(reply.warnings, ["two fragments"]);
        assert_eq!(reply.targets, ["z", "a"]);
        Ok(())
    };
    let (_, result) = timeout(Duration::from_secs(5), async { tokio::join!(peer, client) })
        .await
        .expect("client or control peer stalled");
    result
}
