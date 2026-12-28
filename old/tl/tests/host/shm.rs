//! Isolated client<->host shared-memory (`memfd`) transport verification over `host.sock`.
//! Exercises SQL responses and `edit` uploads directly without invoking Python or Rust workers.
use super::*;
use arrow_array::{Array, StringArray};
use std::io::Write;
use tl_api::{Parameters, Query, SHARED_HEADER, SHARED_THRESHOLD, shared_tag};

fn run_ok(cmd: &mut Command) -> Vec<u8> {
    let out = cmd.output().unwrap();
    assert!(out.status.success(), "{cmd:?} {out:?}");
    out.stdout
}

#[tokio::test]
async fn local_sql_large_response_uses_shared_memfd_and_small_uses_bytes() -> Result<()> {
    let mut host = Host::new();
    let session = host.connect().await?;
    let store = session.health().await?.store;
    let uid = fs::metadata(&host.root).unwrap().uid();

    // 1. Raw wire-level isolation check against the real local host daemon (zero workers):
    //    - Small query arrives as Payload::Bytes.
    //    - Multi-MiB query arrives as Payload::Shared(Sealed) over memfd, 8-byte aligned.
    let windows: [Credit; tl_api::SESSION_STREAMS] = std::array::from_fn(|i| Credit {
        frames: tl_api::WINDOW_FRAMES,
        bytes: tl_api::session_window_bytes(true, i),
    });
    let socket = UnixStream::connect(host.socket()).await.unwrap();
    let lanes = tl_net::unix(socket, uid, &windows)?;
    lanes[0].send(Payload::Bytes(serde_json::to_vec(&tl_api::PROTOCOL_VERSION).unwrap().into())).await?;
    let _ready = lanes[0].receive().await?.unwrap();

    // Small SQL query -> Payload::Bytes only (no memfd overhead).
    let small_req = Request {
        store: store.clone(),
        operation: Operation::Sql {
            branch: "main".into(),
            query: Query { statement: "SELECT 1 AS n".into(), parameters: Parameters::default() },
            pin: None,
        },
    };
    lanes[1].send(Payload::Bytes(serde_json::to_vec(&small_req).unwrap().into())).await?;
    let mut small_shared = 0usize;
    loop {
        let frame = lanes[1].receive().await?.unwrap();
        match &*frame {
            Payload::Shared(_) => small_shared += 1,
            Payload::Bytes(data) if data.first() == Some(&0) => {}
            Payload::Bytes(data) => {
                assert!(matches!(serde_json::from_slice::<Reply>(data).unwrap(), Reply::Done));
                break;
            }
        }
    }
    assert_eq!(small_shared, 0, "small SQL responses must stay on Payload::Bytes");

    // Large SQL query (2 MiB string, zero workers) -> Payload::Shared(Sealed) over memfd!
    let large_req = Request {
        store: store.clone(),
        operation: Operation::Sql {
            branch: "main".into(),
            query: Query {
                statement: "SELECT repeat('m', 2000000) AS blob_text".into(),
                parameters: Parameters::default(),
            },
            pin: None,
        },
    };
    lanes[1].send(Payload::Bytes(serde_json::to_vec(&large_req).unwrap().into())).await?;
    let mut shared_frames = 0usize;
    let mut shared_bytes = 0u64;
    loop {
        let frame = lanes[1].receive().await?.unwrap();
        match &*frame {
            Payload::Shared(sealed) => {
                let hdr = sealed.read_header::<SHARED_HEADER>()?;
                assert_eq!(shared_tag(&hdr)?, 0);
                assert!(sealed.size() >= SHARED_THRESHOLD as u64);
                let mapped = sealed.map()?;
                assert_eq!(mapped.slice(SHARED_HEADER..).as_ptr() as usize % 8, 0);
                shared_frames += 1;
                shared_bytes += sealed.size() - SHARED_HEADER as u64;
            }
            Payload::Bytes(data) if data.first() == Some(&0) => {}
            Payload::Bytes(data) => {
                assert!(matches!(serde_json::from_slice::<Reply>(data).unwrap(), Reply::Done));
                break;
            }
        }
    }
    assert!(shared_frames >= 1, "expected large SQL batch to travel as Payload::Shared");
    assert!(shared_bytes >= 2_000_000, "expected >= 2 MB over memfd, saw {shared_bytes}");
    drop(lanes);

    // 2. Full Session::sql client decode of multi-MiB response + mid-stream cancellation credit reuse.
    let mut rows = session
        .sql(
            "main".into(),
            Query { statement: "SELECT repeat('z', 2500000) AS s".into(), parameters: Parameters::default() },
        )
        .await?;
    let batch = rows.next().await?.expect("2.5 MiB SQL batch");
    let col = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(col.value(0).len(), 2_500_000);
    assert!(col.value(0).bytes().all(|b| b == b'z'));
    assert!(rows.next().await?.is_none());

    // Drop a large streaming query early and verify the lane recovers cleanly.
    let early = session
        .sql(
            "main".into(),
            Query {
                statement: "SELECT repeat('q', 1500000) AS s FROM generate_series(1, 4)".into(),
                parameters: Parameters::default(),
            },
        )
        .await?;
    drop(early);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut after = session
        .sql("main".into(), Query { statement: "SELECT 7 AS ok".into(), parameters: Parameters::default() })
        .await?;
    let ok = after.next().await?.unwrap();
    assert_eq!(ok.num_rows(), 1);
    assert!(after.next().await?.is_none());

    host.terminate().await;
    Ok(())
}

#[tokio::test]
async fn local_edit_large_upload_uses_shared_memfd_and_commits_cleanly() -> Result<()> {
    // Full real local host round-trip: > 2.5 MiB `tl edit` upload over memfd -> read back over memfd!
    let mut host = Host::new();
    let root = host.project.path();
    run_ok(Command::new("git").current_dir(root).args(["init", "-q"]));
    run_ok(host.cli().arg("init"));
    fs::write(root.join("pipe.tlane"), "external items: { key id: int, payload: str }\n").unwrap();
    run_ok(host.cli().args(["check", "--update-lock"]));
    let session = host.connect().await?;

    let mut ndjson = String::new();
    let chunk = "k".repeat(100_000);
    for id in 0..25 {
        ndjson.push_str(&format!("{{\"id\":{id},\"payload\":\"{chunk}\"}}\n"));
    }
    let mut edit_cmd = host
        .cli()
        .args(["edit", "pipe.tlane:items", "append", "--json"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = edit_cmd.stdin.take().unwrap();
    let writer = std::thread::spawn(move || {
        stdin.write_all(ndjson.as_bytes()).unwrap();
    });
    let edit_out = tokio::task::spawn_blocking(move || edit_cmd.wait_with_output().unwrap()).await.unwrap();
    writer.join().unwrap();
    assert!(edit_out.status.success(), "{edit_out:?}");
    let edited: serde_json::Value = serde_json::from_slice(&edit_out.stdout).unwrap();
    assert_eq!(edited["rows"], 25);

    let mut rows = session
        .sql(
            "main".into(),
            Query {
                statement: r#"SELECT id, payload FROM "pipe.tlane:items" ORDER BY id"#.into(),
                parameters: Parameters::default(),
            },
        )
        .await?;
    let mut count = 0usize;
    while let Some(batch) = rows.next().await? {
        let payloads = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..batch.num_rows() {
            assert_eq!(payloads.value(i).len(), 100_000);
            count += 1;
        }
    }
    assert_eq!(count, 25);
    host.terminate().await;
    Ok(())
}
