//! Pure layouts defined once: ids, positions, keys, file formats, records, messages, errors, config. No I/O.

pub mod backoff;
pub mod cellrun;
pub mod ids;
pub mod key;
pub mod keymap_page;
pub mod pos;
pub mod record;
pub mod wire;

pub use backoff::{Config, Mode};
pub use keymap_page::Loc;

/// What callers branch on: the user's mistake, a missing name, memory, a retryable fault, a
/// permanent fault, or bytes that do not decode.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("out of memory: {0}")]
    Oom(String),
    #[error("{0}")]
    Transient(String),
    #[error("{0}")]
    Failed(String),
    #[error("corrupt {0}")]
    Corrupt(String),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Reads little-endian fields of a `what`; running out or bytes left over is `Corrupt`.
pub(crate) struct Reader<'a> {
    b: &'a [u8],
    what: &'static str,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(b: &'a [u8], what: &'static str) -> Reader<'a> {
        Reader { b, what }
    }
    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (head, rest) = self
            .b
            .split_at_checked(n)
            .ok_or_else(|| self.corrupt("short"))?;
        self.b = rest;
        Ok(head)
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub(crate) fn end(self) -> Result<()> {
        match self.b.is_empty() {
            true => Ok(()),
            false => Err(self.corrupt("trailing bytes")),
        }
    }
    pub(crate) fn corrupt(&self, why: &str) -> Error {
        Error::Corrupt(format!("{}: {why}", self.what))
    }
}
