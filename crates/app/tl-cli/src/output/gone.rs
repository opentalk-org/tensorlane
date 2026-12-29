//! A reader that leaves early, as `| head` does, ends the output and is no error.
use std::io::{self, ErrorKind, Write};

/// Standard output, or what stands for it, with what became of it.
pub(crate) struct Reader<W> {
    out: W,
    /// It takes no more. Everything after that is dropped.
    pub gone: bool,
    /// It may have some of the output.
    pub started: bool,
}

impl<W: Write> Reader<W> {
    pub fn new(out: W) -> Self {
        Self { out, gone: false, started: false }
    }

    fn told<T>(&mut self, done: io::Result<T>, instead: T) -> io::Result<T> {
        match done {
            Err(error) if error.kind() == ErrorKind::BrokenPipe => {
                self.gone = true;
                Ok(instead)
            }
            done => done,
        }
    }
}

impl<W: Write> Write for Reader<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.gone {
            return Ok(bytes.len());
        }
        self.started |= !bytes.is_empty();
        let done = self.out.write(bytes);
        self.told(done, bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.gone {
            return Ok(());
        }
        let done = self.out.flush();
        self.told(done, ())
    }
}
