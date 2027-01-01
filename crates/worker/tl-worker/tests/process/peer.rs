//! Workers that speak the raw protocol, to break it on purpose or to check the host's side byte by byte.
use std::io::{Error, Read, Result, Write};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use tl_core::Map;

use crate::support::ints;

/// Names the behaviour of the process in its environment.
pub const MODE: &str = "TEST_PEER";

/// Names a file for processes that wait for each other.
pub const SIGNAL: &str = "TEST_SIGNAL";

pub fn env(mode: &str) -> Map<String, String> {
    [(MODE.to_owned(), mode.to_owned())].into()
}

/// The size of a large blob, which has an object of its own.
pub const LARGE: usize = (4 << 20) + 1000;

pub fn serve(mode: &str) -> Result<()> {
    if mode == "broken" {
        // As an interpreter does that cannot import the worker.
        eprintln!("ModuleNotFoundError: No module named 'probe' (hunter2)");
        return Ok(());
    }
    if mode == "starved" {
        let signal = std::env::var(SIGNAL).map_err(Error::other)?;
        if std::fs::File::create_new(signal).is_ok() {
            eprintln!("Traceback (most recent call last):\nMemoryError");
            return Ok(());
        }
    }
    let mut control = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned()?);
    let hello: serde_json::Value = serde_json::from_slice(&record(&mut control)?)?;
    if mode == "greedy" {
        // Before the host sees anything of this process but its size.
        let held = vec![1_u8; 256 << 20];
        std::thread::sleep(Duration::from_secs(60));
        drop(held);
    }
    for turn in 0.. {
        let Ok(turn_socket) = receive(&control) else { return Ok(()) };
        let mut socket = UnixStream::from(turn_socket);
        match mode {
            "unsealed" => return unsealed(&socket),
            "deaf" => std::thread::sleep(Duration::from_secs(60)),
            _ => {}
        }
        let input = input(&mut socket)?;
        match mode {
            "stall" => {
                output(&mut socket, column(0..input.num_rows() as i64), &[])?;
                // The length of the last record, and nothing behind it.
                socket.write_all(b"D\0\0\0\x20")?;
                std::thread::sleep(Duration::from_secs(60));
            }
            "once" => {
                let pid = i64::from(std::process::id());
                output(&mut socket, column(std::iter::repeat_n(pid, input.num_rows())), &[])?;
                // Alive, but deaf for the next call. Before the end of this one, so that the host cannot win.
                control.shutdown(std::net::Shutdown::Both)?;
                done(&mut socket, input.num_rows(), &[("", input.num_rows())])?;
                drop(socket);
                std::thread::sleep(Duration::from_secs(60));
            }
            "halves" => halves(&mut socket, &input)?,
            "ready" => ready(&mut socket, &input)?,
            // Whether the host asked for one vector at a time.
            "hints" | "unnamed" | "starved" => {
                let serial = i64::from(hello["hints"].get("concurrency").is_none());
                if mode == "unnamed" && serial == 0 {
                    // One vector of several failed, and the answer does not tell which.
                    fail(&mut socket, "one of them failed")?;
                    continue;
                }
                output(&mut socket, column(std::iter::repeat_n(serial, input.num_rows())), &[])?;
                done(&mut socket, input.num_rows(), &[("", input.num_rows())])?;
            }
            "blobs" => blobs(&mut socket, &input)?,
            "either" => either(&mut socket, &input)?,
            "tiny" => {
                let written = request(&mut socket, b'W', b"tiny")?;
                output(&mut socket, descriptors("blob", written)?, &[])?;
                done(&mut socket, 1, &[("", 1)])?;
            }
            "foreign" => {
                socket.write_all(b"R")?;
                socket.write_all(&[7; 52])?;
                socket.write_all(&[0; 16])?;
                socket.read_exact(&mut [0; 4])?;
            }
            "echo" => {
                let blobs = input.column_by_name("pos:0").ok_or_else(|| Error::other("no blobs"))?;
                let batch = RecordBatch::try_from_iter([("blob", blobs.clone())]).map_err(Error::other)?;
                output(&mut socket, batch, &[])?;
                done(&mut socket, input.num_rows(), &[("", input.num_rows())])?;
            }
            _ => return Err(Error::other(format!("unknown behaviour {mode} in turn {turn}"))),
        }
    }
    Ok(())
}

/// The first time, the process with row 0 stops in the middle of its call, and then the other one fails.
fn halves(socket: &mut UnixStream, input: &RecordBatch) -> Result<()> {
    let signal = std::path::PathBuf::from(std::env::var(SIGNAL).map_err(Error::other)?);
    let numbers = input.column_by_name("pos:0").ok_or_else(|| Error::other("no argument"))?;
    let numbers = numbers.as_primitive::<Int64Type>().values();
    let again = signal.with_extension("again");
    if again.exists() {
        for (row, x) in numbers.iter().enumerate() {
            output(socket, column([*x]), &[("tl.parent", row.to_string())])?;
        }
        return done(socket, numbers.len(), &[("", numbers.len())]);
    }
    if numbers.contains(&0) {
        output(socket, column([0]), &[("tl.parent", "0".into())])?;
        // More than any buffer holds, so the host has taken the rows before.
        for _ in 0..256 {
            output(socket, column(0..1024), &[("tl.parent", "1".into())])?;
        }
        std::fs::write(&signal, "")?;
        std::thread::sleep(Duration::from_secs(60));
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !signal.exists() && std::time::Instant::now() < deadline {
        std::thread::yield_now();
    }
    std::fs::write(again, "")?;
    fail(socket, "the second half failed")
}

/// The first call fails for 2 and answers the other rows from the last to the first. Every later one succeeds.
fn ready(socket: &mut UnixStream, input: &RecordBatch) -> Result<()> {
    let numbers = input.column_by_name("pos:0").ok_or_else(|| Error::other("no argument"))?;
    let numbers = numbers.as_primitive::<Int64Type>().values();
    if numbers.len() == 1 {
        output(socket, column([100 + numbers[0]]), &[])?;
        return done(socket, 1, &[("", 1)]);
    }
    let schema = input.schema();
    if schema.metadata().get("tl.ready").map(String::as_str) != Some("1") {
        return fail(socket, "the host does not take rows as they finish");
    }
    for (row, x) in numbers.iter().enumerate().rev().filter(|(_, x)| **x != 2) {
        output(socket, column([*x]), &[("tl.parent", row.to_string())])?;
    }
    if !numbers.contains(&2) {
        return done(socket, numbers.len(), &[("", numbers.len())]);
    }
    socket.write_all(b"H")?;
    send(socket, br#"[[2,"not yet"]]"#)
}

/// Even numbers go to port A and odd ones to port B. Fails for 2.
fn either(socket: &mut UnixStream, input: &RecordBatch) -> Result<()> {
    let numbers = input.column_by_name("pos:0").ok_or_else(|| Error::other("no argument"))?;
    let (mut rows, mut failed) = (Map::from([("A", 0), ("B", 0)]), None);
    for (row, x) in numbers.as_primitive::<Int64Type>().values().iter().enumerate() {
        if *x == 2 {
            failed = Some(row);
            continue;
        }
        let port = if x % 2 == 0 { "A" } else { "B" };
        *rows.entry(port).or_default() += 1;
        output(socket, column([*x]), &[("tl.port", port.into()), ("tl.parent", row.to_string())])?;
    }
    let Some(row) = failed else {
        return done(socket, input.num_rows(), &rows.into_iter().collect::<Vec<_>>());
    };
    socket.write_all(b"H")?;
    send(socket, format!("[[{row},\"not two\"]]").as_bytes())
}

/// Use every request about blobs once.
fn blobs(socket: &mut UnixStream, input: &RecordBatch) -> Result<()> {
    let given = input.column_by_name("pos:0").and_then(|column| column.as_fixed_size_binary_opt());
    let given = given.ok_or_else(|| Error::other("no blob descriptors"))?.value(0).to_vec();
    let len = u64::from_le_bytes(std::array::from_fn(|i| given[44 + i]));

    socket.write_all(b"R")?;
    socket.write_all(&given)?;
    socket.write_all(&2_u64.to_be_bytes())?;
    socket.write_all(&len.to_be_bytes())?;
    let part = record(socket)?;
    socket.write_all(b"M")?;
    socket.write_all(&given)?;
    let path = String::from_utf8(record(socket)?).map_err(Error::other)?;
    let whole = std::fs::read(&path)?;
    let inside = std::path::Path::new(&path).starts_with(std::env::temp_dir());
    if !inside || whole.len() as u64 != len || whole[2..] != part {
        return fail(socket, "the file and the range of a blob differ");
    }

    let small = [&whole[..], b" and more"].concat();
    let small = request(socket, b'W', &small)?;
    let file = std::env::temp_dir().join("large");
    std::fs::write(&file, vec![b'x'; LARGE])?;
    let large = request(socket, b'P', file.as_os_str().as_encoded_bytes())?;
    let tree = std::env::temp_dir().join("tree");
    std::fs::create_dir_all(tree.join("inner"))?;
    std::fs::write(tree.join("inner/leaf"), b"a leaf")?;
    let tree = request(socket, b'T', tree.as_os_str().as_encoded_bytes())?;
    let columns = [("small", small), ("large", large), ("tree", tree)]
        .map(|(name, descriptor)| descriptors(name, descriptor).map(|batch| (name, batch.column(0).clone())));
    let columns = columns.into_iter().collect::<Result<Vec<_>>>()?;
    output(socket, RecordBatch::try_from_iter(columns).map_err(Error::other)?, &[])?;
    done(socket, 1, &[("", 1)])
}

fn descriptors(name: &str, descriptor: [u8; 52]) -> Result<RecordBatch> {
    let array = FixedSizeBinaryArray::try_from_iter(std::iter::once(descriptor)).map_err(Error::other)?;
    RecordBatch::try_from_iter([(name, std::sync::Arc::new(array) as ArrayRef)]).map_err(Error::other)
}

fn request(socket: &mut UnixStream, tag: u8, body: &[u8]) -> Result<[u8; 52]> {
    socket.write_all(&[tag])?;
    send(socket, body)?;
    let mut descriptor = [0; 52];
    socket.read_exact(&mut descriptor)?;
    Ok(descriptor)
}

fn column(values: impl IntoIterator<Item = i64>) -> RecordBatch {
    RecordBatch::try_from_iter([("value", ints(values))]).unwrap()
}

fn record(socket: &mut UnixStream) -> Result<Vec<u8>> {
    let mut size = [0; 4];
    socket.read_exact(&mut size)?;
    let mut data = vec![0; u32::from_be_bytes(size) as usize];
    socket.read_exact(&mut data)?;
    Ok(data)
}

fn send(socket: &mut UnixStream, data: &[u8]) -> Result<()> {
    socket.write_all(&(data.len() as u32).to_be_bytes())?;
    socket.write_all(data)
}

/// The input of a call, which these tests send on the socket itself.
fn input(socket: &mut UnixStream) -> Result<RecordBatch> {
    let mut tag = [0];
    socket.read_exact(&mut tag)?;
    if tag != *b"B" {
        return Err(Error::other("expected an inline frame"));
    }
    let data = record(socket)?;
    let batch = StreamReader::try_new(&data[..], None).map_err(Error::other)?.next();
    batch.ok_or_else(|| Error::other("an empty frame"))?.map_err(Error::other)
}

fn output(socket: &mut UnixStream, mut batch: RecordBatch, metadata: &[(&str, String)]) -> Result<()> {
    let own = batch.schema_metadata_mut();
    own.insert("tl.port".into(), String::new());
    own.extend(metadata.iter().map(|(name, value)| ((*name).to_owned(), value.clone())));
    socket.write_all(b"B")?;
    send(socket, &encode(&batch)?)
}

fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).map_err(Error::other)?;
    writer.write(batch).map_err(Error::other)?;
    writer.into_inner().map_err(Error::other)
}

fn done(socket: &mut UnixStream, scopes: usize, rows: &[(&str, usize)]) -> Result<()> {
    let rows: Map<&str, usize> = rows.iter().copied().collect();
    socket.write_all(b"D")?;
    send(socket, serde_json::json!({ "scopes": scopes, "rows": rows }).to_string().as_bytes())
}

fn fail(socket: &mut UnixStream, text: &str) -> Result<()> {
    socket.write_all(b"E")?;
    send(socket, text.as_bytes())
}

/// Answer with a file that somebody could still change.
#[cfg(target_os = "linux")]
fn unsealed(turn: &UnixStream) -> Result<()> {
    use rustix::net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg};
    receive(turn)?;

    let file = rustix::fs::memfd_create("open", rustix::fs::MemfdFlags::ALLOW_SEALING)?;
    let batch = RecordBatch::try_from_iter([("value", ints([2, 4]))]).map_err(Error::other)?;
    std::fs::File::from(file.try_clone()?).write_all(&encode(&batch)?)?;
    let mut space = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut message = SendAncillaryBuffer::new(&mut space);
    let files = [file.as_fd()];
    message.push(SendAncillaryMessage::ScmRights(&files));
    sendmsg(turn, &[std::io::IoSlice::new(b"F")], &mut message, SendFlags::empty())?;
    std::thread::sleep(Duration::from_secs(60));
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn unsealed(_turn: &UnixStream) -> Result<()> {
    Err(Error::new(std::io::ErrorKind::Unsupported, "memfd is Linux only"))
}

fn receive(socket: &UnixStream) -> Result<OwnedFd> {
    use rustix::net::{RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, recvmsg};
    let mut space = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut tag = [0];
    #[cfg(target_os = "linux")]
    let flags = RecvFlags::CMSG_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = RecvFlags::empty();
    recvmsg(socket, &mut [std::io::IoSliceMut::new(&mut tag)], &mut control, flags)?;
    let files = control.drain().find_map(|item| match item {
        RecvAncillaryMessage::ScmRights(mut files) => files.next(),
        _ => None,
    });
    let fd = files.ok_or_else(|| Error::other("no descriptor"))?;
    #[cfg(not(target_os = "linux"))]
    rustix::io::fcntl_setfd(&fd, rustix::io::FdFlags::CLOEXEC)?;
    Ok(fd)
}
