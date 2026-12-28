//! Verified reads of immutable extents. Extents of one physical generation coalesce into one
//! request; independent requests run concurrently, because at 200 ms each one costs a round
//! trip. The caller receives every requested byte, so concurrency adds no memory beyond the
//! result itself.
use crate::Owner;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use tl_core::{Error, Result, invalid};
use tl_pack::{DENSE_GAP, DENSE_SPAN, Flight, Location, MIB, Scoped};
use tl_storage::{ObjectStore, Read};

/// Coalesced requests in flight per call.
const GROUPS: usize = 8;
const CHUNK: u64 = 16 * MIB as u64;

/// Index ranges of `order` whose extents are read by one request.
fn groups(locations: &[Location], order: &[usize]) -> Result<Vec<std::ops::Range<usize>>> {
    let mut out = Vec::new();
    let mut cursor = 0;
    while cursor < order.len() {
        let start = cursor;
        let first = &locations[order[cursor]];
        let mut end = first.offset;
        // Bridge short gaps inside one pack generation: a request costs
        // more than its gap bytes. This trusted reader discards the gaps.
        // Only verified extents leave this module.
        while cursor < order.len() {
            let next = &locations[order[cursor]];
            let next_end = next.offset.checked_add(next.len).ok_or(Error::PlanStale)?;
            if next.key != first.key
                || next.etag != first.etag
                || next.offset > end.saturating_add(DENSE_GAP)
                || cursor > start && next_end.max(end) - first.offset > DENSE_SPAN
            {
                break;
            }
            end = end.max(next_end);
            cursor += 1;
        }
        out.push(start..cursor);
    }
    Ok(out)
}

/// End of the extent one coalesced group reads.
fn extent_end(locations: &[Location], group: &[usize]) -> Result<u64> {
    group.iter().map(|&i| locations[i].offset + locations[i].len).max().ok_or(Error::PlanStale)
}

impl<S: ObjectStore> Owner<S> {
    pub async fn ranges(&self, locations: &[Location]) -> Result<Vec<Bytes>> {
        let mut order: Vec<_> = (0..locations.len()).collect();
        order.sort_by_key(|i| (&locations[*i].key, locations[*i].offset));
        let groups = groups(locations, &order)?;
        // Claim every extent before the first await, so a query retains its
        // extents in the order it asked for them, independent of timing.
        let claims = groups
            .into_iter()
            .map(|g| {
                let (first, end) = (&locations[order[g.start]], extent_end(locations, &order[g.clone()])?);
                let extent = (first.key.clone(), first.etag.clone(), first.offset, end);
                Ok((g, self.payloads.flights.join(extent)?))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut result = vec![Bytes::new(); order.len()];
        let mut fetched =
            stream::iter(claims.into_iter().map(|(g, flight)| self.group(locations, &order[g], flight)))
                .buffered(GROUPS);
        while let Some(values) = fetched.try_next().await? {
            for (i, bytes) in values {
                result[i] = bytes;
            }
        }
        Ok(result)
    }

    /// Reads one coalesced group, verifying every member; a stale disposable copy is refetched.
    async fn group(
        &self,
        locations: &[Location],
        group: &[usize],
        flight: Flight,
    ) -> Result<Vec<(usize, Bytes)>> {
        let first = &locations[group[0]];
        let end = extent_end(locations, group)?;
        let size = end - first.offset;
        let key = self.payloads.residency.key(self.store(), size, group.iter().map(|&i| &locations[i]));
        let mut cached = if let Some(key) = &key {
            self.check_grants()?;
            self.payloads.residency.access(key, size, None).await?
        } else {
            None
        };
        let mut flight = Some(flight);
        'fetch: loop {
            let hit = cached.is_some();
            let started = key.as_ref().map(|_| std::time::Instant::now());
            let bytes = match cached.take() {
                Some(bytes) => bytes,
                None => {
                    // Only a miss reads storage, and a miss ends the loop.
                    let flight = flight.take().ok_or(Error::PlanStale)?;
                    let bytes = flight.read(|| self.read_extent(first, first.offset, end)).await?;
                    // A shared answer was fetched under another reader's grants.
                    self.check_grants()?;
                    bytes
                }
            };
            if bytes.len() as u64 != size {
                return Err(Error::PlanStale);
            }
            let mut out = Vec::with_capacity(group.len());
            for &i in group {
                let l = &locations[i];
                let pos = (l.offset - first.offset) as usize;
                let slice = bytes.slice(pos..pos + l.len as usize);
                if blake3::hash(&slice).to_hex().as_str() != l.checksum {
                    if hit {
                        continue 'fetch;
                    }
                    self.lost(l)?;
                    return Err(invalid("payload checksum mismatch"));
                }
                out.push((i, slice));
            }
            if hit {
                tl_pack::count_received(size, true);
            }
            if let Some(key) = &key {
                if !hit {
                    self.payloads
                        .residency
                        .access(key, size, Some((bytes, started.unwrap().elapsed())))
                        .await?;
                }
                self.check_grants()?;
            }
            return Ok(out);
        }
    }

    /// Reads `start..end` in serial 16 MiB ranges into one buffer. Each range starts only after
    /// the previous answer passed the grant check, so a revoked reader issues no follow-up.
    pub async fn read_extent(&self, l: &Location, start: u64, end: u64) -> Result<Bytes> {
        if let Some(bytes) = self.payloads.recent.range(&l.key, &l.etag, start, end) {
            self.check_grants()?;
            tl_pack::count_received(end - start, true);
            return Ok(bytes);
        }
        let mut pos = start;
        let mut bytes = Vec::new();
        while pos < end {
            let until = pos + (end - pos).min(CHUNK);
            let read = Read { key: &l.key, if_match: Some(&l.etag), range: Some(pos..until) };
            self.check_grants()?;
            let response = self.payloads.objects.get(read).await;
            self.check_grants()?;
            let chunk = match response {
                Ok(b) if b.len() as u64 == until - pos => b,
                Ok(_) | Err(Error::NotFound(_) | Error::PlanStale | Error::VersionGone(_)) => {
                    self.lost(l)?;
                    return Err(Error::VersionGone("missing physical generation".into()));
                }
                Err(e) => return Err(e),
            };
            tl_pack::count_received(until - pos, false);
            if pos == start && until == end {
                return Ok(Bytes::from(chunk));
            }
            bytes.extend_from_slice(&chunk);
            pos = until;
        }
        Ok(Bytes::from(bytes))
    }
}
