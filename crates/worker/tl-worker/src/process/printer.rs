//! What a worker process writes to its stdout and stderr. A task reads both at any time, so that a process never
//! waits because nobody listens. The end of a call takes what was written until then.
use std::io::ErrorKind;
use std::os::fd::OwnedFd;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use tl_core::{Result, runtime};
use tl_types::LogLine;
use tokio::net::unix::pipe::Receiver;

use super::secret::Redactor;
use crate::background::Background;

/// Lines that one unit can log, and bytes of each.
const LINES: usize = 1000;
const LINE_BYTES: usize = 4096;
/// Bytes of one stream that wait for the end of a call.
const PENDING: usize = 1 << 20;
const BUFFER: usize = 1 << 14;
/// Reads before a listener lets other tasks run.
const TURN: usize = 4;
/// Reads at the end of a call. No pipe holds more than this, so all that the call wrote is among it, and a
/// descendant that writes on cannot keep anybody here.
const REST: usize = 2 * PENDING / BUFFER;

/// Where the lines of a unit go, also of one that fails.
pub type UnitLogs = Arc<Mutex<Vec<LogLine>>>;

#[derive(Default)]
struct Pending {
    data: Vec<u8>,
    /// More was written than fits.
    cut: bool,
}

struct Pipe {
    reader: Receiver,
    name: &'static str,
    /// Bytes to keep. The part beyond `PENDING` only shows whether a secret goes on there.
    limit: usize,
    pending: Mutex<Pending>,
}

impl Pipe {
    /// Read what is there, up to so many times. Returns `false` once nobody can write any more.
    fn pull(&self, reads: usize, read: impl Fn(&mut [u8]) -> std::io::Result<usize>) -> bool {
        // The lock also keeps the order of what two readers get.
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let mut buffer = [0; BUFFER];
        for _ in 0..reads {
            match read(&mut buffer) {
                Ok(0) => return false,
                Ok(read) => {
                    let room = read.min(self.limit - pending.data.len());
                    pending.data.extend(&buffer[..room]);
                    pending.cut |= room < read;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return error.kind() == ErrorKind::WouldBlock,
            }
        }
        true
    }

    async fn listen(self: Arc<Self>) {
        while self.reader.readable().await.is_ok() {
            // Only an empty pipe stops being ready.
            if !self.pull(TURN, |buffer| self.reader.try_read(buffer)) {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    fn take(&self) -> Pending {
        // The pipe itself knows what was written a moment ago, and tokio may not yet.
        self.pull(REST, |buffer| Ok(rustix::io::read(&self.reader, buffer)?));
        std::mem::take(&mut *self.pending.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// Both streams of one process. What it wrote can still be read after its end.
#[derive(Clone)]
pub(super) struct Printer {
    process: String,
    pipes: [Arc<Pipe>; 2],
    redactor: Arc<Redactor>,
    _listeners: Arc<[Background<()>; 2]>,
}

impl Printer {
    /// Needs a tokio runtime.
    pub fn new(process: String, stdout: OwnedFd, stderr: OwnedFd, redactor: Arc<Redactor>) -> Result<Self> {
        let limit = PENDING + redactor.longest();
        let pipe = |fd, name| {
            let reader = Receiver::from_owned_fd(fd).map_err(runtime)?;
            Ok::<_, tl_core::Error>(Arc::new(Pipe { reader, name, limit, pending: Mutex::default() }))
        };
        let pipes = [pipe(stdout, "stdout")?, pipe(stderr, "stderr")?];
        let listeners = pipes.each_ref().map(|pipe| Background::spawn(pipe.clone().listen()));
        Ok(Self { process, pipes, redactor, _listeners: Arc::new(listeners) })
    }

    /// Forget what was written until now, which belongs to nobody.
    pub fn skip(&self) {
        self.pipes.iter().for_each(|pipe| drop(pipe.take()));
    }

    /// Add what was written since the last time to `logs`. Secrets are replaced in each stream as a whole, since
    /// one can have several lines, and before anything is cut off.
    pub fn flush(&self, logs: &UnitLogs) {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
        let time_ms = u64::try_from(now).unwrap_or(u64::MAX);
        let mut logs = logs.lock().unwrap_or_else(PoisonError::into_inner);
        for pipe in &self.pipes {
            let Pending { data, cut } = pipe.take();
            let (text, whole) = self.redactor.redact(&data, PENDING);
            let mut add = |line: &str| {
                let line = match logs.len() {
                    LINES.. => return,
                    count if count + 1 == LINES => "further output of this unit is left out",
                    _ => &line[..line.floor_char_boundary(LINE_BYTES)],
                };
                let (process, stream) = (self.process.clone(), pipe.name.to_owned());
                logs.push(LogLine { process, stream, line: line.to_owned(), time_ms });
            };
            String::from_utf8_lossy(&text).lines().for_each(&mut add);
            if cut || !whole {
                add("further output of this call is left out");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::secret::Secret;
    use super::*;

    fn printer(secrets: &[&str]) -> (Printer, [OwnedFd; 2]) {
        let pipe = || rustix::pipe::pipe().unwrap();
        let ((out, to_out), (err, to_err)) = (pipe(), pipe());
        let secrets: Vec<_> = secrets.iter().map(|value| Secret::new(*value)).collect();
        let redactor = Arc::new(Redactor::new(&secrets));
        (Printer::new("7".into(), out, err, redactor).unwrap(), [to_out, to_err])
    }

    fn lines(logs: &UnitLogs) -> Vec<(String, String)> {
        let logs = std::mem::take(&mut *logs.lock().unwrap());
        logs.into_iter().map(|line| (line.stream, line.line)).collect()
    }

    fn write(to: &OwnedFd, mut data: &[u8]) {
        while !data.is_empty() {
            data = &data[rustix::io::write(to, data).unwrap()..];
        }
    }

    #[tokio::test]
    async fn each_call_gets_what_was_written_before_its_end() {
        let (printer, [out, err]) = printer(&["e\nt"]);
        let logs = UnitLogs::default();
        write(&out, b"idle\n");
        printer.skip();
        write(&out, b"one\ntwo");
        write(&err, "ü\n".as_bytes());
        printer.flush(&logs);
        let expected = [("stdout", "on[secret]wo"), ("stderr", "ü")];
        assert_eq!(lines(&logs), expected.map(|(stream, line)| (stream.into(), line.into())));
        write(&out, b"last");
        drop((out, err));
        printer.flush(&logs);
        assert_eq!(lines(&logs), [("stdout".into(), "last".into())]);
    }

    #[tokio::test]
    async fn a_writer_never_waits_and_the_rest_is_left_out() {
        let (printer, [out, err]) = printer(&[]);
        let written = tokio::task::spawn_blocking(move || {
            for _ in 0..3 * PENDING / 1024 {
                write(&out, &[b"x".repeat(1023), b"\n".to_vec()].concat());
            }
            drop(err);
        });
        written.await.unwrap();
        let logs = UnitLogs::default();
        printer.flush(&logs);
        printer.flush(&logs);
        let found = lines(&logs);
        assert_eq!(found.len(), LINES);
        assert_eq!(found[LINES - 1].1, "further output of this unit is left out");
    }

    #[tokio::test]
    async fn no_part_of_a_secret_is_left_where_the_output_is_cut() {
        const SECRET: &str = "correct horse battery";
        for before in [1, SECRET.len() - 1] {
            let (printer, [out, _err]) = printer(&[SECRET]);
            // Few long lines, so that the limit of bytes is the one that counts.
            let mut text = b"x".repeat(PENDING - 1 - before);
            text.push(b'\n');
            text.extend(SECRET.as_bytes());
            text.extend(b"y".repeat(PENDING));
            tokio::task::spawn_blocking(move || write(&out, &text)).await.unwrap();
            let logs = UnitLogs::default();
            printer.flush(&logs);
            let found: Vec<_> = lines(&logs).into_iter().skip(1).map(|(_, line)| line).collect();
            assert_eq!(found, ["[secret]", "further output of this call is left out"], "{before}");
        }
    }
}
