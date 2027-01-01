//! Stands in for sealed shared memory where a descriptor cannot be sealed. Another process could change such memory
//! after it was checked, so its bytes stay in this process and a socket carries them.
use std::io::Write;

use bytes::Bytes;
use tl_core::{Result, invalid};

use super::bounded::Bounded;
use crate::payload::{MAX_PAYLOAD, PayloadRef, write_batch};

/// Bytes that nobody can change any more.
#[derive(Debug)]
pub struct SealedMemfd(Bytes);

impl From<Bytes> for SealedMemfd {
    fn from(data: Bytes) -> Self {
        Self(data)
    }
}

impl SealedMemfd {
    pub fn new(data: &[u8]) -> Result<Self> {
        Ok(Self(Bytes::copy_from_slice(data)))
    }

    /// The bytes of a batch or of raw bytes. Handles and pointers have no bytes to share.
    pub(super) fn from_payload(payload: &PayloadRef) -> Result<Self> {
        match payload {
            PayloadRef::Bytes(data) if data.len() as u64 > MAX_PAYLOAD => {
                Err(invalid("the data exceeds its size limit"))
            }
            PayloadRef::Bytes(data) => Ok(Self(data.clone())),
            PayloadRef::Batch(batch) => Self::write(MAX_PAYLOAD, |out| write_batch(out, batch)),
            _ => Err(invalid("this payload has no bytes to share")),
        }
    }

    /// Collect many small writes. Fails before it would hold more than `limit` bytes.
    pub fn write(limit: u64, fill: impl FnOnce(&mut dyn Write) -> Result<()>) -> Result<Self> {
        let mut data = Vec::new();
        fill(&mut Bounded::new(&mut data, limit))?;
        Ok(Self(data.into()))
    }

    pub fn len(&self) -> u64 {
        self.0.len() as u64
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The contents, without copying them.
    pub fn map(&self) -> Result<Bytes> {
        Ok(self.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use tl_core::runtime;

    use super::*;

    #[test]
    fn it_holds_what_was_written_up_to_its_limit() {
        let fill =
            |out: &mut dyn Write| out.write_all(b"abc").and_then(|()| out.write_all(b"def")).map_err(runtime);
        let sealed = SealedMemfd::write(6, fill).unwrap();
        assert_eq!((sealed.len(), &sealed.map().unwrap()[..]), (6, &b"abcdef"[..]));
        assert!(SealedMemfd::write(5, fill).is_err());

        let data = Bytes::from_static(b"raw");
        let shared = SealedMemfd::from_payload(&PayloadRef::Bytes(data.clone())).unwrap();
        assert_eq!(shared.map().unwrap().as_ptr(), data.as_ptr(), "copied");
        assert!(SealedMemfd::new(b"").unwrap().is_empty());
    }
}
