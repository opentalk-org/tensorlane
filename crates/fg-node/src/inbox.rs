//! What a lease's live edges deliver (core-model §5 "Read order"): each message routed to the live
//! input it belongs to, queued without ever holding its writers back (up to a credit of bytes in
//! memory per input, the rest spilled to the lease's temporary directory and read back in order:
//! the spilling reorder buffer), then merged by writer (`Writers`).

use super::merge::Head;
use fg_model::ids::{GenId, Pos, TableId};
use fg_model::wire::{Mark, Msg};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use tokio::sync::mpsc;

/// A live message: its writer, the table it writes (`None`: the coordinator's `Ended` of the
/// writer, for every input), the message.
pub(crate) type Tagged = (GenId, Option<TableId>, Msg);

/// One input's queued messages: in memory up to `budget` bytes, then in a spill file.
struct Fifo {
    mem: VecDeque<(GenId, Msg, usize)>,
    bytes: usize,
    budget: usize,
    path: PathBuf,
    file: Option<File>,
    /// Frames in the file and the read and write offsets.
    spilled: usize,
    at: (u64, u64),
}

impl Fifo {
    fn is_empty(&self) -> bool {
        self.mem.is_empty() && self.spilled == 0
    }

    fn push(&mut self, (w, msg): (GenId, Msg)) -> Result<()> {
        let size = msg.batch().map_or(64, |b| b.get_array_memory_size());
        if self.spilled == 0 && self.bytes + size <= self.budget.max(size) {
            self.bytes += size;
            self.mem.push_back((w, msg, size));
            return Ok(());
        }
        let file = match &mut self.file {
            Some(f) => f,
            None => self.file.insert(File::options().create(true).truncate(true).read(true).write(true).open(&self.path)?),
        };
        let data = msg.encode()?;
        file.seek(SeekFrom::Start(self.at.1))?;
        file.write_all(&w.0.to_le_bytes())?;
        file.write_all(&(data.len() as u64).to_le_bytes())?;
        file.write_all(&data)?;
        self.at.1 += 16 + data.len() as u64;
        self.spilled += 1;
        Ok(())
    }

    fn pop(&mut self) -> Result<(GenId, Msg)> {
        if let Some((w, msg, size)) = self.mem.pop_front() {
            self.bytes -= size;
            return Ok((w, msg));
        }
        let file = self.file.as_mut().ok_or_else(|| Error::Failed("a live spill without its file".into()))?;
        let mut head = [0u8; 16];
        file.seek(SeekFrom::Start(self.at.0))?;
        file.read_exact(&mut head)?;
        let (w, len) = (u64::from_le_bytes(head[..8].try_into().unwrap()), u64::from_le_bytes(head[8..].try_into().unwrap()));
        let mut data = vec![0; len as usize];
        file.read_exact(&mut data)?;
        self.at.0 += 16 + len;
        self.spilled -= 1;
        if self.spilled == 0 {
            file.set_len(0)?; // read back whole: the file starts over
            self.at = (0, 0);
        }
        Ok((GenId(w), Msg::decode(arrow_buffer::Buffer::from_vec(data))?))
    }
}

/// Routes `rx` to one queue per input in `tables`, each spilling to `dir` past `budget` bytes; a
/// message for no input is dropped (its edge is not read here).
pub(crate) fn spool(
    mut rx: mpsc::Receiver<Tagged>,
    tables: &[TableId],
    dir: &Path,
    budget: usize,
) -> BTreeMap<TableId, mpsc::Receiver<Result<(GenId, Msg)>>> {
    let (mut ins, mut outs) = (BTreeMap::new(), BTreeMap::new());
    for &t in tables {
        let ((tx, input), (out, rx)) = (mpsc::channel(1), mpsc::channel(1));
        let (mem, file, path) = (VecDeque::new(), None, dir.join(format!("live-{}.spill", t.0)));
        let q = Fifo { mem, bytes: 0, budget, path, file, spilled: 0, at: (0, 0) };
        tokio::spawn(queue(input, out, q));
        (ins.insert(t, tx), outs.insert(t, rx));
    }
    tokio::spawn(async move {
        while let Some((w, t, msg)) = rx.recv().await {
            let to: Vec<_> = ins.iter().filter(|(i, _)| t.is_none_or(|t| t == **i)).map(|i| i.1.clone()).collect();
            for tx in to {
                drop(tx.send((w, msg.clone())).await);
            }
        }
    });
    outs
}

/// Takes every message of `input` at once, and hands them to `out` in order as it reads them.
async fn queue(
    mut input: mpsc::Receiver<(GenId, Msg)>,
    out: mpsc::Sender<Result<(GenId, Msg)>>,
    mut q: Fifo,
) {
    let mut open = true;
    while open || !q.is_empty() {
        tokio::select! {
            m = input.recv(), if open => match m.map(|m| q.push(m)) {
                Some(Ok(())) => {}
                Some(Err(e)) => return drop(out.send(Err(e)).await),
                None => open = false,
            },
            permit = out.reserve(), if !q.is_empty() => {
                let Ok(permit) = permit else { return }; // the edge is no longer read
                let next = q.pop();
                let failed = next.is_err();
                permit.send(next);
                if failed {
                    return;
                }
            }
        }
    }
    if let Some(f) = q.file.take() {
        drop(f);
        drop(std::fs::remove_file(&q.path));
    }
}
