//! Scoped duplicate checks use the same canonical bytes as Child IDs.
//! A streamed driver exposes final parent IDs only at close. Retain the
//! ordered digests, never the payload, and spill in bounded chunks.
use std::{
    fs::File,
    io::{Read, Seek, Write},
};
use tl_core::{Error, Result, runtime};
use tl_pack::MIB;
use tokio::task::spawn_blocking;

const WIDTH: usize = blake3::OUT_LEN * 2;
const CHUNK: usize = MIB;
const LIMIT: usize = 256 * MIB;

#[derive(Default)]
pub(super) struct Keys {
    tail: Vec<u8>,
    file: Option<File>,
    spilled: usize,
    block: Vec<u8>,
}

impl Keys {
    pub(crate) async fn push(&mut self, key: &str, used: &mut usize) -> Result<()> {
        if key.len() != WIDTH {
            return Err(Error::PlanStale);
        }
        // Charge all ports to the same writer budget.
        if *used >= LIMIT {
            return Err(runtime("emission key spill capacity exhausted"));
        }
        if self.tail.len() == CHUNK {
            let buffer = std::mem::take(&mut self.tail);
            let file = self.file.take();
            let (file, mut buffer) = spawn_blocking(move || {
                let mut file = match file {
                    Some(file) => file,
                    None => tempfile::tempfile()?,
                };
                file.write_all(&buffer)?;
                std::io::Result::Ok((file, buffer))
            })
            .await
            .map_err(runtime)?
            .map_err(runtime)?;
            self.file = Some(file);
            self.spilled += CHUNK;
            buffer.clear();
            self.tail = buffer;
        }
        *used += WIDTH;
        self.tail.extend_from_slice(key.as_bytes());
        Ok(())
    }

    pub(crate) fn len(&self) -> u64 {
        ((self.spilled + self.tail.len()) / WIDTH) as u64
    }

    /// The offset reader visits every child in its original emission order.
    pub(crate) async fn at(&mut self, row: u64) -> Result<&[u8]> {
        let start = usize::try_from(row).ok().and_then(|i| i.checked_mul(WIDTH)).ok_or(Error::PlanStale)?;
        let offset = start % CHUNK;
        let data = if start < self.spilled {
            if offset == 0 {
                let mut file = self.file.take().ok_or(Error::PlanStale)?;
                let mut buffer = std::mem::take(&mut self.block);
                (self.file, self.block) = spawn_blocking(move || {
                    if start == 0 {
                        file.rewind()?;
                    }
                    buffer.resize(CHUNK, 0);
                    file.read_exact(&mut buffer)?;
                    std::io::Result::Ok((Some(file), buffer))
                })
                .await
                .map_err(runtime)?
                .map_err(runtime)?;
            }
            &self.block
        } else {
            &self.tail
        };
        data.get(offset..offset + WIDTH).ok_or(Error::PlanStale)
    }
}

#[cfg(test)]
#[path = "tests/keys.rs"]
mod tests;
