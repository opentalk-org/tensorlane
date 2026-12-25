//! Worker reads of assigned descriptors. Packed values are fetched in input
//! order with one request per dense run. Larger values use bounded ranges.
use super::*;
use crate::blobs::PACKED_BYTES;

const BLOCK: u64 = 256 << 10;

pub(super) fn len(d: &Descriptor) -> u64 {
    u64::from_le_bytes(d[44..].try_into().unwrap())
}

pub(super) fn hash(d: &Descriptor) -> String {
    blake3::Hash::from_bytes(d[..32].try_into().unwrap()).to_hex().to_string()
}

impl WorkerBlobs<'_> {
    pub async fn read(&mut self, d: Descriptor, range: Range<u64>) -> Result<Bytes> {
        self.check(&d)?;
        // Staged outputs keep packing across rows; only a read of a value
        // still being staged needs it durable first.
        if self.unwritten(&d) {
            self.flush().await?;
        }
        if let Some(pool) = &self.pool
            && let Some(data) = pool.read(&d, range.clone()).await?
        {
            if let Transfer::Local(local) = &self.transfer {
                local(Operation::Check).await?;
            }
            return Ok(data);
        }
        // Dense prefetch serves whole values, values within one 256 KiB block
        // and reads of a packed value from offset 0. A mounted file arrives
        // as block-sized reads, so the first block fetches the whole value
        // (at most `PACKED`) and the following blocks hit `ready`, which is
        // bounded by `PREFETCH`. Other partial reads, such as tail seeks, keep
        // the bounded aligned-range path.
        let whole = range.start == 0 || len(&d) <= BLOCK || self.ready.values.contains_key(&d);
        if whole && len(&d) <= PACKED_BYTES as u64 && range.start < range.end && range.end <= len(&d) {
            let value = match self.ready.values.get(&d) {
                Some(value) => value.clone(),
                None => self.dense(d).await?,
            };
            if let Transfer::Local(local) = &self.transfer {
                local(Operation::Check).await?;
            }
            return Ok(value.slice(range.start as usize..range.end as usize));
        }
        let channel = match &self.transfer {
            Transfer::Local(local) => {
                if self.ahead.sequential(&d, &range) {
                    let data = self.ahead.read(ahead::Source::Local(local), d, range, &self.order).await?;
                    local(Operation::Check).await?;
                    return Ok(data);
                }
                let data = local(Operation::Read(d, range.clone())).await?.pop().ok_or(Error::PlanStale)?;
                self.ahead.note(d, range.end);
                return Ok(data);
            }
            Transfer::Joined(channel) => channel,
        };
        if range.start >= range.end || range.end > len(&d) || range.end - range.start > PART_BYTES {
            return Err(invalid("invalid joined blob range"));
        }
        if self.ahead.sequential(&d, &range) {
            let source = ahead::Source::Joined(channel, self.disk.clone());
            return self.ahead.read(source, d, range, &self.order).await;
        }
        self.ahead.note(d, range.end);
        let id = hash(&d);
        let block = 256 << 10;
        let width = (range.end - range.start).max(block);
        let aligned = range.start / block * block;
        let base = if self.disk.is_some() && range.end - aligned <= block { aligned } else { range.start };
        let end = base.saturating_add(width).min(len(&d));
        if let Some((key, base, bytes)) = &self.cached
            && key == &id
            && *base <= range.start
            && range.end - base <= bytes.len() as u64
        {
            return Ok(bytes.slice((range.start - base) as usize..(range.end - base) as usize));
        }
        let key = (id, base, end);
        if !self.reads.contains_key(&key) {
            // Batch grants for the following inputs. Authorize a small
            // sequential lookahead without downloading unrequested data.
            let start = self.order.iter().position(|v| v == &d).ok_or(Error::PlanStale)?;
            let mut requests = Vec::new();
            for next in self.order[start..].iter().take(128) {
                if let Some(pool) = &self.pool
                    && pool.lookup(next)?.is_some()
                {
                    continue;
                }
                let mut from =
                    if range.end == len(&d) { len(next).saturating_sub(range.end - base) } else { base };
                for _ in 0..16 {
                    if from >= len(next) || requests.len() == 128 {
                        break;
                    }
                    let until = from.saturating_add(width).min(len(next));
                    requests.push((hash(next), from..until));
                    from = until;
                }
            }
            let BlobReply::Reads(grants) = channel(BlobPacket::Read(requests.clone()), None).await? else {
                return Err(Error::PlanStale);
            };
            if requests.len() != grants.len() {
                return Err(Error::PlanStale);
            }
            self.reads.clear();
            for ((id, r), mut grant) in requests.into_iter().zip(grants) {
                grant.disk = self.disk.clone();
                if *grant.checksum() != id || grant.bytes() != r.end - r.start {
                    return Err(Error::PlanStale);
                }
                self.reads.insert((id, r.start, r.end), grant);
            }
        }
        let grant = self.reads.get(&key).ok_or(Error::PlanStale)?;
        let data =
            if base == 0 && end == len(&d) { grant.download().await? } else { grant.partial().await? };
        if data.len() as u64 != end - base {
            return Err(Error::PlanStale);
        }
        self.cached = Some((key.0, base, data.clone()));
        Ok(data.slice((range.start - base) as usize..(range.end - base) as usize))
    }
}

#[cfg(test)]
mod tests {
    use super::super::ahead::WINDOW;
    use super::*;
    use std::sync::{Arc, Mutex};

    type Log = Arc<Mutex<Vec<&'static str>>>;

    /// A local transfer that serves constant bytes and records each request.
    fn counting(log: Log) -> WorkerBlobs<'static> {
        let transfer = move |operation| -> BoxFuture<'static, Result<Vec<Bytes>>> {
            let log = log.clone();
            Box::pin(async move {
                let fill = |n: u64| Bytes::from(vec![7u8; n as usize]);
                Ok(match operation {
                    Operation::Check => Vec::new(),
                    Operation::Read(_, r) => {
                        log.lock().unwrap().push("range");
                        vec![fill(r.end - r.start)]
                    }
                    Operation::Dense(ds) => {
                        log.lock().unwrap().push("dense");
                        ds.iter().map(|d| fill(len(d))).collect()
                    }
                    Operation::Write(_) => {
                        log.lock().unwrap().push("write");
                        Vec::new()
                    }
                    _ => unreachable!("reads only"),
                })
            })
        };
        WorkerBlobs::open(Transfer::Local(Box::new(transfer)))
    }

    fn descriptor(tag: u8, size: u64) -> Descriptor {
        let mut d = [tag; 52];
        d[44..].copy_from_slice(&size.to_le_bytes());
        d
    }

    #[tokio::test]
    async fn block_reads_of_packed_values_coalesce() {
        // Regression: a mounted 300,000-byte packed file arrived as two block
        // reads, and each became its own ranged GET.
        let log = Log::default();
        let mut blobs = counting(log.clone());
        let values = [descriptor(1, 300_000), descriptor(2, 300_000)];
        for d in values {
            blobs.register(d).unwrap();
        }
        for d in values {
            assert_eq!(blobs.read(d, 0..BLOCK).await.unwrap().len() as u64, BLOCK);
            assert_eq!(blobs.read(d, BLOCK..300_000).await.unwrap().len() as u64, 300_000 - BLOCK);
        }
        assert_eq!(*log.lock().unwrap(), ["dense"], "one batched read serves both values");

        // A tail seek fetches only its own range, never the whole value.
        let log = Log::default();
        let mut tails = counting(log.clone());
        tails.register(values[0]).unwrap();
        assert_eq!(tails.read(values[0], 299_995..300_000).await.unwrap().len(), 5);
        assert_eq!(*log.lock().unwrap(), ["range"]);

        // Standalone values keep bounded ranges even from offset 0.
        let log = Log::default();
        let mut large = counting(log.clone());
        let big = descriptor(3, PACKED_BYTES as u64 + 1);
        large.register(big).unwrap();
        assert_eq!(large.read(big, 0..BLOCK).await.unwrap().len() as u64, BLOCK);
        assert_eq!(*log.lock().unwrap(), ["range"]);
    }

    #[tokio::test]
    async fn sequential_reads_of_a_large_value_stream_windows() {
        // Regression: a 1 GiB value read in 1 MiB steps cost one round trip per
        // read (1,024 serial GETs). A continuation now streams 16 MiB windows.
        let log = Log::default();
        let mut blobs = counting(log.clone());
        let size = 4 * WINDOW;
        let big = descriptor(4, size);
        blobs.register(big).unwrap();
        let step = 1 << 20;
        let mut total = 0;
        for start in (0..size).step_by(step as usize) {
            total += blobs.read(big, start..start + step).await.unwrap().len() as u64;
        }
        assert_eq!(total, size);
        // The first read is direct; the rest come from 4 windows of 16 MiB.
        assert_eq!(log.lock().unwrap().len(), 1 + 4);

        // A read spanning two windows joins them; a jump stops streaming.
        let log = Log::default();
        let mut spans = counting(log.clone());
        spans.register(big).unwrap();
        spans.read(big, 0..WINDOW - 8).await.unwrap();
        assert_eq!(spans.read(big, WINDOW - 8..WINDOW + 8).await.unwrap().len(), 16);
        let before = log.lock().unwrap().len();
        assert_eq!(spans.read(big, 3 * WINDOW + 5..3 * WINDOW + 9).await.unwrap().len(), 4);
        assert_eq!(log.lock().unwrap().len(), before + 1, "a jump is one bounded read");
    }

    #[tokio::test]
    async fn sequential_joined_reads_stream_granted_windows() {
        // Regression: a hosted worker read a 256 MiB value through 1,025
        // serial 256 KiB signed ranges. A continuation now streams 16 MiB
        // windows, with one grant round trip for every few windows.
        use tl_storage::Condition;
        let dir = tempfile::tempdir().unwrap();
        let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 2, 128 << 20).unwrap();
        let size = 4 * WINDOW + 5;
        let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        let meta = <tl_storage::Local as tl_storage::ObjectWriter>::put(
            &objects,
            "s/value",
            &data,
            Condition::Absent,
        )
        .await
        .unwrap();
        let big = descriptor(5, size);
        let calls = Arc::new(Mutex::new(Vec::<usize>::new()));
        let (seen, root) = (calls.clone(), dir.path().to_path_buf());
        let channel: BlobChannel<'static> = Box::new(move |packet, _| {
            let BlobPacket::Read(requests) = packet else { unreachable!("reads only") };
            seen.lock().unwrap().push(requests.len());
            let grants = requests.into_iter().map(|(id, r)| {
                let value = serde_json::json!({"url": "local:s/value", "etag": meta.etag, "range": r, "checksum": id});
                let mut grant: ReadGrant = serde_json::from_value(value).unwrap();
                grant.bind_override(&root, &tl_run::StoreId("s".into())).unwrap();
                grant
            });
            let reply = BlobReply::Reads(grants.collect());
            Box::pin(async move { Ok(reply) })
        });
        let mut blobs = WorkerBlobs::joined(channel);
        blobs.register(big).unwrap();
        let (step, mut read) = (1u64 << 20, Vec::new());
        for start in (0..size).step_by(step as usize) {
            read.extend_from_slice(&blobs.read(big, start..(start + step).min(size)).await.unwrap());
        }
        assert!(read == data, "streamed bytes equal the stored value");
        // The direct first read grants a 16-range lookahead; the stream then
        // asks for 3 windows, then 2 more (4 full windows and a 5-byte tail).
        let calls = calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 3, "{calls:?}");
        assert_eq!(&calls[1..], [3, 2]);
    }

    #[tokio::test]
    async fn outputs_keep_packing_across_input_reads() {
        // Regression: every input read flushed the staged outputs, so 1,000
        // rows of 1 MiB made 1,000 PUTs instead of 32 MiB packs.
        let log = Log::default();
        let mut blobs = counting(log.clone());
        let inputs = [descriptor(6, 300_000), descriptor(7, 300_000)];
        for d in inputs {
            blobs.register(d).unwrap();
        }
        let mut outputs = Vec::new();
        for (i, d) in inputs.into_iter().enumerate() {
            blobs.read(d, 0..300_000).await.unwrap();
            outputs.push(blobs.upload(Bytes::from(vec![i as u8; 1 << 20])).await.unwrap());
        }
        assert_eq!(*log.lock().unwrap(), ["dense"], "no write until the outputs are emitted");
        // Reading a value that is still staged makes it durable first.
        blobs.read(outputs[0], 0..8).await.unwrap();
        assert_eq!(log.lock().unwrap()[1], "write");
        blobs.flush().await.unwrap();
        assert_eq!(log.lock().unwrap().iter().filter(|op| **op == "write").count(), 1);
    }

    #[tokio::test]
    async fn the_next_input_window_is_fetched_while_this_one_is_used() {
        // Regression: a worker fetched 32 MiB of packed inputs, computed,
        // and only then asked for the next window: transfer never overlapped
        // compute. The following window is now in flight before it is read.
        let log = Log::default();
        let mut blobs = counting(log.clone());
        let values: Vec<_> = (0..40).map(|i| descriptor(100 + i, 1 << 20)).collect();
        for d in &values {
            blobs.register(*d).unwrap();
        }
        blobs.read(values[0], 0..1 << 20).await.unwrap();
        tokio::task::yield_now().await;
        assert_eq!(*log.lock().unwrap(), ["dense", "dense"], "window 2 starts with window 1's first read");
        for d in &values[1..] {
            assert_eq!(blobs.read(*d, 0..1 << 20).await.unwrap().len(), 1 << 20);
        }
        assert_eq!(log.lock().unwrap().len(), 2, "40 values in two windows, none fetched twice");
    }

    #[tokio::test]
    async fn streaming_continues_into_the_next_large_input() {
        // Regression: a hosted worker read sixteen 16 MiB inputs one after
        // another, each paying a direct range and a window round trip.
        let log = Log::default();
        let mut blobs = counting(log.clone());
        let values = [descriptor(8, 2 * WINDOW), descriptor(9, 2 * WINDOW)];
        for d in values {
            blobs.register(d).unwrap();
        }
        let step = 1 << 20;
        for d in values {
            for start in (0..2 * WINDOW).step_by(step as usize) {
                assert_eq!(blobs.read(d, start..start + step).await.unwrap().len() as u64, step);
            }
        }
        // One direct read of the first value, then 4 windows: the second
        // value's first window was already in flight when it was read.
        assert_eq!(log.lock().unwrap().len(), 1 + 4);
    }
}
