//! A limit on what a writer takes.
use std::io::{self, Write};

/// Fails the write that would pass its limit, before the bytes are stored anywhere.
pub struct Bounded<W> {
    out: W,
    left: u64,
}

impl<W: Write> Bounded<W> {
    pub fn new(out: W, limit: u64) -> Self {
        Self { out, left: limit }
    }
}

impl<W: Write> Write for Bounded<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() as u64 > self.left {
            return Err(io::Error::other("the data exceeds its size limit"));
        }
        let written = self.out.write(data)?;
        self.left -= written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_written_bytes_count_and_the_limit_is_exact() {
        let mut room = [0; 3];
        let mut out = Bounded::new(&mut room[..], 5);
        assert_eq!(out.write(b"abcd").unwrap(), 3, "a short write");
        assert_eq!(out.left, 2);
        let mut out = Bounded::new(Vec::new(), 5);
        out.write_all(b"abc").unwrap();
        assert!(out.write_all(b"def").is_err());
        out.write_all(b"de").unwrap();
        assert_eq!(out.out, b"abcde");
    }
}
