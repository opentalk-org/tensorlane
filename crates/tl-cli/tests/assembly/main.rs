//! Exercise the real session codec on Unix sockets with an independent peer.
use serde_json::{Value, json};
use std::time::Duration;
use tl_api::{
    PLAN_FRAGMENT, PROTOCOL_VERSION, Plan, Reply, SESSION_STREAMS, Selection, Target, WINDOW_FRAMES,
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

async fn handshake(socket: &UnixListener, version: u32) -> Vec<Lane> {
    let (socket, _) = socket.accept().await.unwrap();
    let windows: [Credit; SESSION_STREAMS] = std::array::from_fn(|i| Credit {
        frames: WINDOW_FRAMES,
        bytes: tl_api::session_window_bytes(true, i),
    });
    let lanes = tl_net::unix(socket, rustix::process::geteuid().as_raw(), &windows).unwrap();
    assert_eq!(read(&lanes[0]).await, json!(PROTOCOL_VERSION));
    send(
        &lanes[0],
        Reply::Ready {
            version,
            store: StoreId("chosen".into()),
            payload_profile: None,
            repository: None,
            build: None,
        },
    )
    .await;
    lanes
}

#[tokio::test]
async fn stale_commit_only_edit_peer_cannot_admit_a_client() {
    let root = tempfile::tempdir().unwrap();
    let socket = UnixListener::bind(root.path().join("host.sock")).unwrap();
    let (_lanes, client) = timeout(Duration::from_secs(5), async {
        tokio::join!(handshake(&socket, 3), Session::connect(root.path(), None))
    })
    .await
    .expect("stale handshake stalled");
    assert_eq!(client.err(), Some(tl_core::invalid("unexpected host protocol")));
}

#[tokio::test]
async fn one_session_preserves_selection_and_does_not_retry_rejected_requests() -> Result<()> {
    let root = tempfile::tempdir().unwrap();
    let socket = UnixListener::bind(root.path().join("host.sock")).unwrap();
    let peer = async {
        let lanes = handshake(&socket, PROTOCOL_VERSION).await;
        let lane = &lanes[1];
        for branch in ["denied", "accepted"] {
            let actual = read(lane).await;
            let expected = json!({
                "store":"chosen", "operation":{"Plan":{
                    "source":{"Tree":"a".repeat(40)},
                    "overrides":{},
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
            // `--locked` rejects dependency overrides before any request.
            overrides: Default::default(),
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

#[tokio::test]
async fn control_requires_one_matching_reply_then_success() -> Result<()> {
    let root = tempfile::tempdir().unwrap();
    let socket = UnixListener::bind(root.path().join("host.sock")).unwrap();
    let peer = async {
        let lanes = handshake(&socket, PROTOCOL_VERSION).await;
        let lane = &lanes[0];
        for (run, terminal) in [
            ("failed", Reply::Failed(Error::PlanStale)),
            ("ok", Reply::Done),
            ("duplicate", Reply::Cancelled(false)),
        ] {
            assert_eq!(read(lane).await["operation"], json!({"CancelRun":run}));
            send(lane, Reply::Cancelled(true)).await;
            send(lane, terminal).await;
        }
        // A duplicate is rejected before the host ends the operation.
        assert_eq!(read(lane).await["operation"], json!("Cancel"));
        send(lane, Reply::Done).await;
        lanes
    };
    let client = async {
        let session = Session::connect(root.path(), None).await?;
        assert_eq!(session.cancel_run("failed".into()).await, Err(Error::PlanStale));
        assert!(session.cancel_run("ok".into()).await?);
        assert_eq!(
            session.cancel_run("duplicate".into()).await,
            Err(tl_core::invalid("duplicate cancellation response"))
        );
        Ok(())
    };
    let (_, result) = timeout(Duration::from_secs(5), async { tokio::join!(peer, client) })
        .await
        .expect("client or control peer stalled");
    result
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn sql_and_plan_decode_shared_memfd_frames_zero_copy_and_cancel_cleanly() -> Result<()> {
    use arrow_array::{ArrayRef, Float64Array, RecordBatch};
    use arrow_ipc::writer::StreamWriter;
    use std::io::Write;
    use std::sync::Arc;
    use tl_api::{Parameters, Query, SHARED_HEADER, shared_header};
    use tl_net::Sealed;

    let root = tempfile::tempdir().unwrap();
    let socket = UnixListener::bind(root.path().join("host.sock")).unwrap();
    // 16,384 f64 values = 128 KiB (> 64 KiB SHARED_THRESHOLD), representing dense tensor/array payloads.
    let expected: Vec<f64> = (0..16_384).map(|i| (i as f64) * 0.25).collect();
    let batch =
        RecordBatch::try_from_iter([("tensor", Arc::new(Float64Array::from(expected.clone())) as ArrayRef)])
            .unwrap();
    let schema = batch.schema();

    let encode_shared = |tag: u8, payload: &[u8]| -> Sealed {
        Sealed::create(|mut file| {
            file.write_all(&shared_header(tag)).map_err(tl_core::runtime)?;
            file.write_all(payload).map_err(tl_core::runtime)
        })
        .unwrap()
    };

    let mut schema_ipc = Vec::new();
    let mut batch_ipc = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut schema_ipc, &schema).unwrap();
        writer.flush().unwrap();
        let schema_len = writer.get_ref().len();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
        drop(writer);
        batch_ipc.extend_from_slice(&schema_ipc[schema_len..]);
        schema_ipc.truncate(schema_len);
    }
    let eos_ipc = [255u8, 255, 255, 255, 0, 0, 0, 0];

    let peer = async {
        let lanes = handshake(&socket, PROTOCOL_VERSION).await;
        let lane = &lanes[1];

        // 1. SQL response: small schema over Bytes, 128 KiB batch over Sealed memfd, EOS over Bytes.
        assert!(read(lane).await["operation"].get("Sql").is_some());
        let mut s_frame = vec![0u8];
        s_frame.extend_from_slice(&schema_ipc);
        lane.send(Payload::Bytes(s_frame.into())).await.unwrap();
        lane.send(Payload::Shared(encode_shared(0, &batch_ipc))).await.unwrap();
        let mut eos = vec![0u8];
        eos.extend_from_slice(&eos_ipc);
        lane.send(Payload::Bytes(eos.into())).await.unwrap();
        send(lane, Reply::Done).await;

        // 2. Large Plan summary delivered as Payload::Shared(Sealed).
        assert!(read(lane).await["operation"].get("Plan").is_some());
        let summary = json!({
            "plan_hash":"shared-plan","branch":"main","seed":null,"destination":null,
            "generation":1,"cached":0,"targets":["x"],"nodes":[],
            "stages":[],"warnings":["x".repeat(70_000)],"est_worker_s":0.1,"est_usd":null
        });
        let summary_bytes = serde_json::to_vec(&summary).unwrap();
        lane.send(Payload::Shared(encode_shared(PLAN_FRAGMENT, &summary_bytes))).await.unwrap();
        send(lane, Reply::Done).await;

        // 3. Cancellation mid-stream drains queued Payload::Shared frames without wedging the lane.
        assert!(read(lane).await["operation"].get("Sql").is_some());
        let mut s_frame = vec![0u8];
        s_frame.extend_from_slice(&schema_ipc);
        lane.send(Payload::Bytes(s_frame.into())).await.unwrap();
        lane.send(Payload::Shared(encode_shared(0, &batch_ipc))).await.unwrap();
        assert_eq!(read(lane).await["operation"], json!("Cancel"));
        send(lane, Reply::Done).await;

        // 4. Subsequent request on the same lane succeeds cleanly (and rejects bad shared header).
        assert!(read(lane).await["operation"].get("Sql").is_some());
        let bad =
            Sealed::create(|mut f| f.write_all(&[0u8, 1, 0, 0, 0, 0, 0, 0, 99]).map_err(tl_core::runtime))
                .unwrap();
        assert_eq!(SHARED_HEADER, 8);
        lane.send(Payload::Shared(bad)).await.unwrap();
        send(lane, Reply::Done).await;
        lanes
    };

    let client = async {
        let session = Session::connect(root.path(), None).await?;
        let query = Query { statement: "SELECT 1".into(), parameters: Parameters::default() };

        // 1. Decode zero-copy from memfd and verify 8-byte alignment + exact values.
        let mut rows = session.sql("main".into(), query.clone()).await?;
        let got = rows.next().await?.expect("shared batch");
        assert!(rows.next().await?.is_none());
        let col = got.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(col.values().as_ptr() as usize % 8, 0, "expected 8-byte aligned zero-copy buffer");
        assert_eq!(col.values().as_ref(), expected.as_slice());

        // 2. Large Plan delivered via memfd.
        let plan = Plan {
            source: Preview::Tree(GitRevision::parse(&"b".repeat(40))?),
            overrides: Default::default(),
            selection: Selection {
                target: Target::File { path: "f.tlane".into(), names: vec!["x".into()] },
                from_ref: None,
                cache: None,
            },
            branch: Some("main".into()),
            local_branch: None,
            user_branch: None,
            locked: true,
        };
        let summary = session.plan(plan).await?;
        assert_eq!(summary.plan_hash, "shared-plan");
        assert_eq!(summary.warnings[0].len(), 70_000);

        // 3. Cancel mid-stream before consuming shared batch, then wait for drain.
        let cancelled = session.sql("main".into(), query.clone()).await?;
        drop(cancelled);
        tokio::time::sleep(Duration::from_millis(50)).await;

        // 4. Malformed shared header rejected cleanly.
        let mut bad_rows = session.sql("main".into(), query).await?;
        assert!(bad_rows.next().await.is_err());
        Ok(())
    };

    let (_, result) = timeout(Duration::from_secs(5), async { tokio::join!(peer, client) })
        .await
        .expect("shared-memory session test stalled");
    result
}
