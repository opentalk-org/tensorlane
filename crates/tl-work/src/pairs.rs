//! A leaf is bounded by the decoded size of its entries. Read one entry
//! at a time, ignoring untrusted sequence length hints.
use super::{ArtifactId, PortId, ResolvedUnits, UnitKey};
use serde::de::{Error, SeqAccess, Visitor};
use std::fmt;

type Key = (Option<PortId>, UnitKey);
const LEAF_BYTES: usize = 64 * 1024;

fn charge(left: &mut usize, (port, unit): &Key, artifact: &ArtifactId) -> Result<(), &'static str> {
    for size in [
        size_of::<(Key, ArtifactId)>(),
        port.as_ref().map_or(0, String::len),
        unit.key().len(),
        artifact.0.len(),
    ] {
        *left = left.checked_sub(size).ok_or("resolved unit page exceeds byte limit")?;
    }
    Ok(())
}

pub(super) fn serialize<S: serde::Serializer>(units: &ResolvedUnits, s: S) -> Result<S::Ok, S::Error> {
    let mut left = LEAF_BYTES;
    for (key, artifact) in units {
        charge(&mut left, key, artifact).map_err(serde::ser::Error::custom)?;
    }
    s.collect_seq(units.iter())
}

struct Page;

impl<'de> Visitor<'de> for Page {
    type Value = ResolvedUnits;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a bounded sequence of distinct resolved units")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut units = ResolvedUnits::new();
        let mut left = LEAF_BYTES;
        while let Some((key, artifact)) = seq.next_element()? {
            charge(&mut left, &key, &artifact).map_err(Error::custom)?;
            if units.insert(key, artifact).is_some() {
                return Err(Error::custom("duplicate resolved unit"));
            }
        }
        Ok(units)
    }
}

pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<ResolvedUnits, D::Error> {
    d.deserialize_seq(Page)
}
