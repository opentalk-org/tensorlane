//! Multiple projected columns can occupy one descriptor. The authenticated
//! grant fixes their order. Each recipient still verifies the column digest.
use super::*;
use std::io::Write;
use tl_pack::RetainedColumn;

impl Cache {
    pub async fn publish(&self, run: &str, items: Vec<(Hash, Bytes)>, retained: bool) -> Result<()> {
        if retained {
            self.pipes.retain(run, items).await
        } else {
            self.retain(run, items, false);
            Ok(())
        }
    }

    pub(super) async fn import(&self, run: &str, hash: Hash, data: Bytes, retained: bool) -> Result<()> {
        if retained {
            self.pipes.import_column(run, hash, data).await
        } else {
            self.receive(run, hash, data);
            Ok(())
        }
    }
}

pub(super) fn seal(chunks: Vec<RetainedColumn>) -> Result<tl_net::Sealed> {
    tl_net::Sealed::create(|mut file| {
        for chunk in chunks {
            let RetainedColumn::Memory(bytes) = chunk else {
                return Err(invalid("expected resident column"));
            };
            file.write_all(&(bytes.len() as u64).to_le_bytes()).map_err(runtime)?;
            file.write_all(&bytes).map_err(runtime)?;
        }
        Ok(())
    })
}

pub(super) fn split(mut buffer: Bytes, count: usize) -> Result<Vec<Bytes>> {
    let mut chunks = Vec::with_capacity(count);
    for _ in 0..count {
        if buffer.len() < 8 {
            return Err(invalid("missing shared range"));
        }
        let size = u64::from_le_bytes(buffer.split_to(8).as_ref().try_into().unwrap());
        if size == 0 || size > buffer.len() as u64 {
            return Err(invalid("invalid shared range length"));
        }
        chunks.push(buffer.split_to(size as usize));
    }
    if !buffer.is_empty() {
        return Err(invalid("trailing shared ranges"));
    }
    Ok(chunks)
}

pub(super) struct Direct {
    pub endpoint: Endpoint,
    pub stream: Lane,
    pub peer: Hash,
    pub run: String,
}

pub(super) async fn receive(
    cache: &Cache,
    channel: &Lane,
    run: &str,
    ranges: &[(Hash, bool)],
    retained: bool,
) -> Result<()> {
    let mut remaining = 128usize << 20;
    for (hash, files) in ranges {
        let data = packet(channel).await?;
        if !retained {
            remaining = remaining
                .checked_sub(data.len())
                .ok_or_else(|| invalid("peer projection exceeds cache capacity"))?;
        }
        if *files {
            cache.pipes.receive_files(run, hash, data.clone(), || packet(channel)).await?;
        }
        cache.import(run, hash.clone(), data, retained).await?;
    }
    Ok(())
}

pub(super) async fn send(
    cache: &Cache,
    stream: &Lane,
    run: &str,
    ranges: &[(Hash, bool)],
    data: Vec<RetainedColumn>,
) -> Result<()> {
    for ((hash, files), chunk) in ranges.iter().zip(data) {
        let chunk = chunk.read().await?;
        stream.send(Payload::Bytes(chunk.clone())).await?;
        if *files {
            cache.pipes.send_files(run, hash, chunk, |bytes| stream.send(Payload::Bytes(bytes))).await?;
        }
    }
    Ok(())
}
