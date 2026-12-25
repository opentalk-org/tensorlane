//! Blob and column packs have separate lifetimes and storage bindings. The
//! worker receives a single ordered grant list, columns followed by blobs.

use futures::future::BoxFuture;
use tl_core::{Error, Hash, Map, Result, Set, invalid};
use tl_db::Transaction;
use tl_owner::{Fence, Owner, Reservation};
use tl_pack::{BlobLinks, Location, PackGrant, ReadGrant, WriteGrant};
use tl_run::ArtifactId;
use tl_storage::{ObjectMeta, ObjectStore};

pub type Upload<'a> = Box<dyn FnOnce(Vec<PackGrant>) -> BoxFuture<'a, Result<Vec<String>>> + Send + 'a>;
type Item = (ArtifactId, u64, Hash);
type Entry<'a> = (&'a ArtifactId, u64, blake3::Hash);

pub(super) fn export(
    tx: &dyn Transaction,
    f: &Fence,
    columns: &[&str],
    locations: &mut Vec<Location>,
) -> Result<BlobLinks> {
    let mut links = BlobLinks::new();
    if columns.is_empty() {
        return Ok(links);
    }
    let edges = tx.blob_links(columns)?;
    if edges.len() > 4096 {
        return Err(invalid("too many blob references in push"));
    }
    let mut blobs = Map::new();
    for edge in &edges {
        let (id, column) = edge.split_once(':').ok_or(Error::PlanStale)?;
        blobs.entry(id).or_insert_with(Vec::new).push(column);
    }
    if blobs.len() > 256 {
        return Err(invalid("too many distinct blobs in push"));
    }
    let ids = blobs.keys().copied().collect::<Vec<_>>();
    let mut ordered = vec![None; ids.len()];
    tx.locations(&ids, &mut |i, raw| {
        let loc: Location = tl_db::decode(raw)?;
        tl_owner::check_blob(&loc, f.id(), &ArtifactId(ids[i].into()), loc.len)?;
        ordered[i] = Some(loc);
        Ok(())
    })?;
    let mut budget = 512u64;
    for ((id, columns), loc) in blobs.into_iter().zip(ordered) {
        let loc = loc.ok_or(Error::PlanStale)?;
        budget = budget
            .checked_sub(loc.len.div_ceil(tl_pack::PART_BYTES))
            .ok_or_else(|| invalid("too many blob parts"))?;
        for column in columns {
            links.entry(column.into()).or_default().insert(id.into(), loc.len);
        }
        if loc.len > 0 {
            locations.push(loc);
        }
    }
    Ok(links)
}

pub(super) struct Pending<'a> {
    batch: Reservation,
    entries: Vec<Entry<'a>>,
    meta: ObjectMeta,
}

impl Pending<'_> {
    pub(super) fn attach(self, tx: &dyn Transaction, f: &Fence) -> Result<()> {
        self.batch.attach(tx, f, self.meta, &self.entries, false)
    }
}

pub(super) async fn stage<'a>(
    store: &Owner<impl ObjectStore>,
    columns: &[&'a Item],
    blobs: &'a [Item],
    upload: Upload<'_>,
) -> Result<(Vec<Pending<'a>>, Vec<(ArtifactId, ReadGrant)>)> {
    let items = columns.iter().copied().chain(blobs).collect::<Vec<_>>();
    let mut locations = store.read(|tx, f| {
        let ids = items.iter().map(|(id, ..)| id.0.as_str()).collect::<Vec<_>>();
        let mut known = Map::new();
        for (page, slice) in ids.chunks(256).enumerate() {
            tx.locations(slice, &mut |i, raw| {
                let i = page * 256 + i;
                let p: Location = tl_db::decode(raw)?;
                if i >= columns.len() {
                    let (id, n, _) = items[i];
                    tl_owner::check_blob(&p, f.id(), id, *n)?;
                } else if p.blob_binding.is_some() {
                    return Err(Error::PlanStale);
                }
                let end = p.offset.checked_add(p.len).ok_or(Error::PlanStale)?;
                known.insert(ids[i], (p.key, p.etag, p.offset..end, p.checksum));
                Ok(())
            })?;
        }
        Ok(known)
    })?;
    let mut grants = Vec::new();
    let mut pending = Vec::new();
    // Each missing value keeps the ordinal of its source read: grants select
    // reads by that position, and empty values have no read.
    let mut seen = Set::new();
    let mut ordinal = 0;
    let mut tables = Vec::new();
    let mut missing = Vec::new();
    for (i, item) in items.iter().enumerate() {
        if !locations.contains_key(item.0.0.as_str()) && seen.insert(&item.0.0) {
            if i < columns.len() { &mut tables } else { &mut missing }.push((*item, ordinal));
        }
        ordinal += usize::from(item.1 > 0);
    }
    let mut groups = vec![("tables", tables)];
    groups.extend(blob_groups(missing));
    for (kind, group) in groups {
        let mut indices = Vec::new();
        let mut entries = Vec::new();
        let mut size = 0;
        for (&(ref id, n, ref sum), ordinal) in group {
            if n > 0 {
                indices.push(ordinal);
            }
            size += n;
            entries.push((id, n, blake3::Hash::from_hex(sum).map_err(|_| Error::PlanStale)?));
        }
        if entries.is_empty() {
            continue;
        }
        let mut batch = store.reserve_payload(kind)?;
        let multipart = if kind == "blobs/standalone" && size > 32 << 20 {
            let session =
                store.payloads().objects().r2()?.begin(batch.key(), tl_storage::Condition::Absent).await?;
            batch.track(store, &session)?;
            let width = tl_pack::PART_BYTES;
            for i in 0..size.div_ceil(width) as usize {
                let write = WriteGrant::part(&session, i, width, size)?;
                grants.push(PackGrant::new(write, indices.clone(), Some(i)));
            }
            Some(session)
        } else {
            let write = WriteGrant::issue(store.payloads().objects(), batch.key(), size)?;
            grants.push(PackGrant::new(write, indices, None));
            None
        };
        pending.push((batch, entries, size, multipart));
    }
    let mut staged = Vec::new();
    if !grants.is_empty() {
        let count = grants.len();
        let tags = upload(grants).await?;
        if tags.len() != count || tags.iter().any(|tag| tag.is_empty() || tag.len() > 256) {
            return Err(Error::PlanStale);
        }
        let mut tags = tags.into_iter();
        for (batch, entries, size, multipart) in pending {
            let meta = if let Some(session) = multipart {
                let width = tl_pack::PART_BYTES;
                let parts = tags.by_ref().take(size.div_ceil(width) as usize).collect();
                session.complete_signed(parts, width, size).await?
            } else {
                let meta = store.payloads().objects().head(batch.key()).await?;
                if Some(&meta.etag) != tags.next().as_ref() || meta.size != size {
                    return Err(Error::PlanStale);
                }
                meta
            };
            let etag = &meta.etag;
            let mut offset = 0;
            for (id, n, checksum) in &entries {
                locations.insert(
                    id.0.as_str(),
                    (batch.key().to_owned(), etag.clone(), offset..offset + n, checksum.to_hex().to_string()),
                );
                offset += n;
            }
            staged.push(Pending { batch, meta, entries });
        }
    }
    let mut reads = Vec::new();
    let mut budget = 64u64 << 20;
    for (i, (id, len, _)) in items.into_iter().enumerate() {
        if *len == 0 {
            continue;
        }
        let (key, etag, range, sum) = locations.get(id.0.as_str()).ok_or(Error::PlanStale)?;
        let grant = if i >= columns.len() && *len > 32 << 20 {
            ReadGrant::segmented(store.payloads().objects(), key, etag, range.clone(), sum.clone())?
        } else {
            if i < columns.len() {
                budget = budget.checked_sub(range.end - range.start).ok_or(Error::PlanStale)?;
            }
            ReadGrant::issue(store.payloads().objects(), key, etag, range.clone(), sum.clone())?
        };
        reads.push((id.clone(), grant));
    }
    Ok((staged, reads))
}

/// Packs every value through `PACKED` bytes in inventory order, even when
/// standalone values sort between them. Splitting a pack around a standalone
/// value would cost an extra PUT and HEAD, and an empty value could otherwise
/// end up alone in a zero-byte object.
fn blob_groups<T>(blobs: Vec<(&Item, T)>) -> Vec<(&'static str, Vec<(&Item, T)>)> {
    use tl_pack::{PACK_BYTES, PACKED_BYTES};
    let (packed, standalone): (Vec<_>, Vec<_>) =
        blobs.into_iter().partition(|(item, _)| item.1 <= PACKED_BYTES as u64);
    let mut groups = Vec::new();
    let mut pack = Vec::new();
    let mut size = 0;
    for entry in packed {
        if !pack.is_empty() && size + entry.0.1 > PACK_BYTES as u64 {
            groups.push(("blobs/packs", std::mem::take(&mut pack)));
            size = 0;
        }
        size += entry.0.1;
        pack.push(entry);
    }
    if !pack.is_empty() {
        groups.push(("blobs/packs", pack));
    }
    groups.extend(standalone.into_iter().map(|entry| ("blobs/standalone", vec![entry])));
    groups
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(name: &str, len: u64) -> Item {
        (ArtifactId(name.into()), len, Hash::new())
    }

    fn shape<T: Copy>(groups: Vec<(&'static str, Vec<(&Item, T)>)>) -> Vec<(&'static str, Vec<T>)> {
        groups.into_iter().map(|(kind, group)| (kind, group.into_iter().map(|(_, t)| t).collect())).collect()
    }

    #[test]
    fn standalone_values_never_split_a_pack() {
        // Regression: an empty blob sorted after a standalone one was
        // uploaded as its own zero-byte pack.
        let items = [item("a", 80050), item("b", 68 << 20), item("c", 0), item("d", 5)];
        let groups = blob_groups(items.iter().zip(0..).collect());
        assert_eq!(shape(groups), [("blobs/packs", vec![0, 2, 3]), ("blobs/standalone", vec![1])]);
    }

    #[test]
    fn packs_stay_within_their_byte_bound() {
        let full = (32 << 20) / 8;
        let items: Vec<Item> = (0..10).map(|i| item(&i.to_string(), full)).collect();
        let groups = shape(blob_groups(items.iter().zip(0..).collect()));
        assert_eq!(groups, [("blobs/packs", (0..8).collect()), ("blobs/packs", vec![8, 9])]);
        let edge = [item("x", 4 << 20), item("y", (4 << 20) + 1)];
        assert_eq!(
            shape(blob_groups(edge.iter().zip(0..).collect())),
            [("blobs/packs", vec![0]), ("blobs/standalone", vec![1])]
        );
    }
}
