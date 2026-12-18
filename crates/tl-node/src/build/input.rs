//! Hash Git bytes as they are staged. Digest fields must be independent of
//! pipe writes. The source generator uses the same fixed 64 KiB framing.
use std::io::{self, Write};
use tl_core::{Digest, Hash};

pub(super) struct Input<W> {
    out: W,
    state: Digest,
    pending: Vec<u8>,
}
const BLOCK: usize = 64 << 10;
impl<W: Write> Input<W> {
    pub fn new(out: W) -> Self {
        Self { out, state: Digest::new("rust-input"), pending: Vec::new() }
    }
    pub fn finish(mut self) -> Hash {
        if !self.pending.is_empty() {
            self.state.add(&self.pending);
        }
        self.state.finish()
    }
}
impl<W: Write> Write for Input<W> {
    fn write(&mut self, mut data: &[u8]) -> io::Result<usize> {
        let bytes = self.out.write(data)?;
        data = &data[..bytes];
        while !data.is_empty() {
            if self.pending.is_empty() && data.len() >= BLOCK {
                self.state.add(&data[..BLOCK]);
                data = &data[BLOCK..];
            } else {
                let n = data.len().min(BLOCK - self.pending.len());
                self.pending.extend_from_slice(&data[..n]);
                if self.pending.len() == BLOCK {
                    self.state.add(&self.pending);
                    self.pending.clear();
                }
                data = &data[n..];
            }
        }
        Ok(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}
#[test]
fn irregular_writes_match_immutable_bytes() {
    for len in [0, 1, 65535, 65536, 65537, 204801] {
        let bytes = (0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let expected = tl_core::digest("rust-input", bytes.chunks(65536));
        for n in [37, 65536, 125001] {
            let mut out = Vec::new();
            let mut input = Input::new(&mut out);
            for chunk in bytes.chunks(n) {
                input.write_all(chunk).unwrap();
            }
            assert_eq!(input.finish(), expected, "digest depends on source write boundaries");
            assert_eq!(out, bytes);
        }
    }
}
