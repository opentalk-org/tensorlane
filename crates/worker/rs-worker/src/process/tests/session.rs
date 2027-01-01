//! Exercise the real sealed-file and direct byte protocols with socketpairs.
use super::*;
use arrow_array::{ArrayRef, Int64Array};
use rustix::net::{RecvFlags, SendAncillaryBuffer, SendAncillaryMessage, SendFlags, recv, sendmsg};
use std::io::{IoSlice, Read, Write};
use std::mem::MaybeUninit;
use std::net::Shutdown;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixDatagram;
use std::time::Duration;

/// Shared-memory `memfd` frames require Linux; other Unix platforms use inline frames.
const SEALED: bool = cfg!(target_os = "linux");

fn sockets() -> Result<(UnixStream, UnixStream)> {
    let pair = UnixStream::pair()?;
    for socket in [&pair.0, &pair.1] {
        socket.set_read_timeout(Some(Duration::from_secs(5)))?;
        socket.set_write_timeout(Some(Duration::from_secs(5)))?;
    }
    Ok(pair)
}

fn transfer(control: &UnixStream, tag: u8, descriptors: &[BorrowedFd<'_>]) -> Result<()> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(3))];
    let mut message = SendAncillaryBuffer::new(&mut space);
    if !descriptors.is_empty() {
        assert!(message.push(SendAncillaryMessage::ScmRights(descriptors)));
    }
    #[cfg(target_os = "linux")]
    let flags = SendFlags::NOSIGNAL;
    #[cfg(not(target_os = "linux"))]
    let flags = SendFlags::empty();
    assert_eq!(sendmsg(control, &[IoSlice::new(&[tag])], &mut message, flags)?, 1);
    Ok(())
}

fn request(control: &mut UnixStream) -> Result<()> {
    let body = json!({
        "kind": {"Compute":{"runtime":"Rust","call":{
            "file":"op.rs","symbol":"increment","scope":"Row",
            "args":{"pos:0":{"Input":{"value":{"Slot":"x"},"domain":"row","delivery":"Row"}}}
        }}},
        "outputs":{"":[{"name":"out","ty":"Int"}]}
    })
    .to_string();
    control.write_all(&(body.len() as u32).to_be_bytes())?;
    control.write_all(body.as_bytes())
}

/// Return the passed child endpoint too so the test keeps a live reference until the worker adopts it,
/// avoiding macOS XNU's `unp_gc` discarding in-flight socketpair descriptors.
fn endpoint(control: &UnixStream) -> Result<(UnixStream, UnixStream)> {
    let (parent, child) = sockets()?;
    transfer(control, b'T', &[child.as_fd()])?;
    Ok((parent, child))
}

fn batch(values: &[i64]) -> RecordBatch {
    let values: ArrayRef = Arc::new(Int64Array::from_iter_values(values.iter().copied()));
    RecordBatch::try_from_iter([("x", values)]).unwrap()
}

fn increment(symbol: &str, call: &mut Call<'_>) -> Result<()> {
    assert_eq!(symbol, "increment");
    let input = call.input(0, "x", &[], &[])?;
    call.scalar(
        |r| Ok(input.get::<i64>(0, r.start)? + 1),
        |_| 0,
        |fields, rows| fields[0].column("out", rows),
    )
}

fn exchange(
    turn: &mut UnixStream,
    held: Option<UnixStream>,
    rows: &[i64],
    session: bool,
    sealed: bool,
) -> Result<()> {
    ipc::send(turn, sealed, &batch(rows))?;
    if session {
        turn.shutdown(Shutdown::Write)?;
    }
    if held.is_some() {
        let mut peek = [0_u8; 1];
        recv(&*turn, &mut peek, RecvFlags::PEEK)?;
        drop(held);
    }
    if !rows.is_empty() {
        let (out, actual) = ipc::batch(turn)?;
        assert_eq!(actual, sealed);
        let col = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(col.values().as_ref(), rows.iter().map(|n| n + 1).collect::<Vec<_>>());
    }
    let mut tag = [0];
    turn.read_exact(&mut tag)?;
    assert_eq!(tag, [b'D']);
    let expected = json!({"scopes": rows.len(), "rows":{"":rows.len()}});
    assert_eq!(ipc::control(turn)?, Some(expected));
    if session {
        ipc::eof(turn)?;
    }
    Ok(())
}

fn repeated(session: bool) -> Result<()> {
    let (mut control, worker) = sockets()?;
    let child = std::thread::spawn(move || run(worker, "op.rs", session, increment));
    if session {
        request(&mut control)?;
    }
    for (i, rows) in [&[2, 1][..], &[], &[40], &[0, -2, 0]].into_iter().enumerate() {
        let (mut turn, held) = if session {
            let (parent, child) = endpoint(&control)?;
            (parent, Some(child))
        } else {
            request(&mut control)?;
            (control.try_clone()?, None)
        };
        let sealed = SEALED && (session || i % 2 == 0);
        exchange(&mut turn, held, rows, session, sealed)?;
    }
    control.shutdown(Shutdown::Write)?;
    ipc::eof(&mut control)?;
    child.join().unwrap()
}

#[test]
fn direct_calls_have_independent_counts() -> Result<()> {
    repeated(false)
}

#[test]
fn every_session_turn_has_independent_counts_and_eof() -> Result<()> {
    repeated(true)
}

#[test]
fn invalid_turn_endpoint_never_reaches_an_operator() -> Result<()> {
    let (host, worker) = sockets()?;
    let (a, b) = sockets()?;
    let (d, _peer) = UnixDatagram::pair()?;
    for (tag, fds) in [
        (b'T', vec![]),
        (b'F', vec![a.as_fd()]),
        (b'T', vec![a.as_fd(), b.as_fd()]),
        (b'T', vec![a.as_fd(), b.as_fd(), d.as_fd()]),
        (b'T', vec![d.as_fd()]),
    ] {
        transfer(&host, tag, &fds)?;
        assert!(ipc::turn(&worker).is_err());
    }
    Ok(())
}

#[test]
fn trailing_input_or_late_panic_ends_the_session() -> Result<()> {
    for tail in [true, false] {
        let (mut control, worker) = sockets()?;
        let child = std::thread::spawn(move || {
            run(worker, "op.rs", true, |symbol, call| {
                if !tail && call.input(0, "x", &[], &[])?.get::<i64>(0, 0)? == 4 {
                    panic!("late failure");
                }
                increment(symbol, call)
            })
        });
        request(&mut control)?;
        let (mut first, held) = endpoint(&control)?;
        exchange(&mut first, Some(held), &[3], true, SEALED)?;
        // Queue the malformed request before transferring the descriptor.
        // Its rejection must not depend on a race with the user call.
        let (mut turn, peer) = sockets()?;
        ipc::send(&mut turn, SEALED, &batch(&[4]))?;
        if tail {
            turn.write_all(b"X")?;
        }
        turn.shutdown(Shutdown::Write)?;
        transfer(&control, b'T', &[peer.as_fd()])?;
        let mut header = [0; 5];
        turn.read_exact(&mut header)?;
        drop(peer);
        assert_eq!(header[0], b'E');
        let mut error = vec![0; u32::from_be_bytes(header[1..].try_into().unwrap()) as usize];
        turn.read_exact(&mut error)?;
        assert_eq!(error, if tail { "trailing worker input" } else { "late failure" }.as_bytes());
        ipc::eof(&mut turn)?;
        ipc::eof(&mut control)?;
        child.join().unwrap()?;
    }
    Ok(())
}

#[test]
fn retained_input_prevents_reuse() -> Result<()> {
    let (mut control, worker) = sockets()?;
    let child = std::thread::spawn(move || {
        let saved = std::cell::RefCell::new(None);
        run(worker, "op.rs", true, |_, call| {
            saved.replace(Some(call.input(0, "x", &[], &[])?));
            Ok(())
        })
    });
    request(&mut control)?;
    let (mut turn, held) = endpoint(&control)?;
    ipc::send(&mut turn, SEALED, &batch(&[4]))?;
    turn.shutdown(Shutdown::Write)?;
    let mut tag = [0];
    turn.read_exact(&mut tag)?;
    drop(held);
    assert_eq!(tag, [b'E']);
    let mut error = vec![];
    turn.read_to_end(&mut error)?;
    assert_eq!(&error[4..], b"Rust input retained beyond invocation");
    ipc::eof(&mut control)?;
    child.join().unwrap()?;
    Ok(())
}

#[test]
fn leased_blob_range_pass_through_and_upload() -> Result<()> {
    use crate::Blob;
    use arrow_array::{FixedSizeBinaryArray, builder::FixedSizeBinaryBuilder};
    let (mut control, worker) = sockets()?;
    let child = std::thread::spawn(move || {
        run(worker, "op.rs", true, |_, call| {
            let input = call.input(0, "x", &[], &[])?;
            call.sequence(
                |rows| {
                    let data = input.get::<Blob>(0, rows.start)?;
                    assert_eq!(data.len(), 1 << 34);
                    assert!(data.read_range(0..data.len() + 1).is_err());
                    let tail = data.read_range(data.len() - 3..data.len())?;
                    Ok([data, Blob::from(tail.to_vec())])
                },
                Value::heap_bytes,
                |cols, rows| cols[0].column("out", rows),
            )
        })
    });
    let op=json!({
        "kind":{"Compute":{"runtime":"Rust","call":{"file":"op.rs","symbol":"slice","scope":"Row","output":"List",
            "args":{"pos:0":{"Input":{"value":{"Slot":"x"},"domain":"row","delivery":"Row"}}}}}},
        "outputs":{"":[{"name":"out","ty":"Blob"}]}
    }).to_string();
    control.write_all(&(op.len() as u32).to_be_bytes())?;
    control.write_all(op.as_bytes())?;
    let (mut turn, held) = endpoint(&control)?;
    let mut descriptor = [42; 52];
    descriptor[44..].copy_from_slice(&(1u64 << 34).to_le_bytes());
    let mut values = FixedSizeBinaryBuilder::new(52);
    values.append_value(descriptor).unwrap();
    let mut batch = RecordBatch::try_from_iter([("x", Arc::new(values.finish()) as ArrayRef)]).unwrap();
    batch.schema_metadata_mut().insert("tl.blobs".into(), "1".into());
    ipc::send(&mut turn, SEALED, &batch)?;
    let mut range = [0; 69];
    turn.read_exact(&mut range)?;
    drop(held);
    assert_eq!(range[0], b'R');
    assert_eq!(range[1..53], descriptor);
    assert_eq!(range[53..61], ((1u64 << 34) - 3).to_be_bytes());
    assert_eq!(range[61..], (1u64 << 34).to_be_bytes());
    turn.write_all(b"\0\0\0\x03abc")?;
    let mut upload = [0; 8];
    turn.read_exact(&mut upload)?;
    assert_eq!(&upload, b"W\0\0\0\x03abc");
    let mut new = [13; 52];
    new[44..].copy_from_slice(&3u64.to_le_bytes());
    turn.write_all(&new)?;
    let (output, _) = ipc::batch(&mut turn)?;
    let values = output.column(0).as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
    assert_eq!(values.value(0), descriptor);
    assert_eq!(values.value(1), new);
    let mut tag = [0];
    turn.read_exact(&mut tag)?;
    assert_eq!(tag, [b'D']);
    assert_eq!(ipc::control(&mut turn)?, Some(json!({"scopes":1,"rows":{"":2}})));
    turn.shutdown(Shutdown::Write)?;
    ipc::eof(&mut turn)?;
    control.shutdown(Shutdown::Write)?;
    ipc::eof(&mut control)?;
    child.join().unwrap()
}
