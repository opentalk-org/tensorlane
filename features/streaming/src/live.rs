//! The live log of a table produced in this job: the rows its producer emits, in table
//! order, readable from any offset by any number of readers (each pass of each call). It
//! holds a bounded number of batches in memory and spills older ones to a local file, so a
//! slow reader never holds the producer back and memory stays bounded.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Mutex;

use arrow::array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, QueueBound, Result};
use tokio::sync::Notify;

enum Place {
    Memory(RecordBatch),
    Disk { at: u64, len: u64 },
}

struct Segment {
    start: u64,
    rows: u64,
    bytes: usize,
    place: Place,
}

struct State {
    segments: Vec<Segment>,
    rows: u64,
    in_memory: usize,
    mem_rows: usize,
    mem_bytes: usize,
    file: Option<File>,
    file_len: u64,
    closed: bool,
}

pub struct LiveLog {
    bound: QueueBound,
    state: Mutex<State>,
    grew: Notify,
}

impl LiveLog {
    /// A log keeping at most `bound` rows and bytes in memory (the newest batch always).
    pub fn new(bound: QueueBound) -> LiveLog {
        LiveLog {
            bound,
            state: Mutex::new(State {
                segments: Vec::new(),
                rows: 0,
                in_memory: 0,
                mem_rows: 0,
                mem_bytes: 0,
                file: None,
                file_len: 0,
                closed: false,
            }),
            grew: Notify::new(),
        }
    }

    pub fn push(&self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut st = self.state.lock().unwrap();
        let rows = batch.num_rows() as u64;
        let bytes = batch.get_array_memory_size();
        let start = st.rows;
        st.segments.push(Segment {
            start,
            rows,
            bytes,
            place: Place::Memory(batch),
        });
        st.rows += rows;
        st.in_memory += 1;
        st.mem_rows += rows as usize;
        st.mem_bytes += bytes;
        while st.in_memory > 1 && (st.mem_rows > self.bound.rows || st.mem_bytes > self.bound.bytes)
        {
            spill_oldest(&mut st)?;
        }
        drop(st);
        self.grew.notify_waiters();
        Ok(())
    }

    /// No more rows: readers at the end get `None`.
    pub fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.grew.notify_waiters();
    }

    pub fn rows(&self) -> u64 {
        self.state.lock().unwrap().rows
    }

    pub fn is_closed(&self) -> bool {
        self.state.lock().unwrap().closed
    }

    /// Rows from `offset` (up to the end of one stored batch), waiting until they exist;
    /// `None` once the log is closed and `offset` is at its end.
    pub async fn read(&self, offset: u64) -> Result<Option<RecordBatch>> {
        loop {
            let notified = self.grew.notified();
            {
                let mut st = self.state.lock().unwrap();
                if offset < st.rows {
                    return read_at(&mut st, offset).map(Some);
                }
                if st.closed {
                    return Ok(None);
                }
            }
            notified.await;
        }
    }

    /// Wait until the log holds more than `offset` rows or is closed.
    pub async fn wait_beyond(&self, offset: u64) {
        loop {
            let notified = self.grew.notified();
            {
                let st = self.state.lock().unwrap();
                if st.rows > offset || st.closed {
                    return;
                }
            }
            notified.await;
        }
    }
}

fn spill_oldest(st: &mut State) -> Result<()> {
    let Some(i) = st
        .segments
        .iter()
        .position(|s| matches!(s.place, Place::Memory(_)))
    else {
        return Ok(());
    };
    if st.file.is_none() {
        st.file = Some(tempfile::tempfile()?);
    }
    let Place::Memory(batch) = &st.segments[i].place else {
        unreachable!()
    };
    let mut bytes = Vec::new();
    {
        let mut w = StreamWriter::try_new(&mut bytes, &batch.schema()).map_err(Error::storage)?;
        w.write(batch).map_err(Error::storage)?;
        w.finish().map_err(Error::storage)?;
    }
    let at = st.file_len;
    let file = st.file.as_mut().unwrap();
    file.seek(SeekFrom::Start(at))?;
    file.write_all(&bytes)?;
    st.file_len += bytes.len() as u64;
    st.segments[i].place = Place::Disk {
        at,
        len: bytes.len() as u64,
    };
    st.in_memory -= 1;
    st.mem_rows -= st.segments[i].rows as usize;
    st.mem_bytes -= st.segments[i].bytes;
    Ok(())
}

fn read_at(st: &mut State, offset: u64) -> Result<RecordBatch> {
    let i = st.segments.partition_point(|s| s.start + s.rows <= offset);
    let seg = &st.segments[i];
    let skip = (offset - seg.start) as usize;
    let batch = match &seg.place {
        Place::Memory(b) => b.clone(),
        Place::Disk { at, len } => {
            let (at, len) = (*at, *len);
            let file = st.file.as_mut().expect("spilled segments have a file");
            file.seek(SeekFrom::Start(at))?;
            let mut buf = vec![0u8; len as usize];
            file.read_exact(&mut buf)?;
            let mut r =
                StreamReader::try_new(std::io::Cursor::new(buf), None).map_err(Error::storage)?;
            r.next()
                .ok_or_else(|| Error::Storage("empty live log segment".into()))?
                .map_err(Error::storage)?
        }
    };
    Ok(batch.slice(skip, batch.num_rows() - skip))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};

    use super::*;

    fn batch(start: i64, n: i64) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from((start..start + n).collect::<Vec<_>>())) as ArrayRef,
        )])
        .unwrap()
    }

    fn values(b: &RecordBatch) -> Vec<i64> {
        b.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    #[tokio::test]
    async fn readers_read_any_offset_after_spilling() {
        let log = LiveLog::new(QueueBound {
            rows: 6,
            bytes: usize::MAX,
        });
        for i in 0..10 {
            log.push(batch(i * 3, 3)).unwrap();
        }
        log.close();
        assert_eq!(log.state.lock().unwrap().in_memory, 2);
        let mut got = Vec::new();
        let mut off = 4;
        while let Some(b) = log.read(off).await.unwrap() {
            off += b.num_rows() as u64;
            got.extend(values(&b));
        }
        assert_eq!(got, (4..30).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_reader_waits_for_rows() {
        let log = Arc::new(LiveLog::new(QueueBound {
            rows: 12,
            bytes: usize::MAX,
        }));
        let reader = {
            let log = log.clone();
            tokio::spawn(async move { log.read(0).await.unwrap().map(|b| values(&b)) })
        };
        log.push(batch(7, 1)).unwrap();
        assert_eq!(reader.await.unwrap(), Some(vec![7]));
        log.close();
        assert!(log.read(1).await.unwrap().is_none());
    }
}
