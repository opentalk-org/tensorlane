//! Parse wire routing and compare terminal counts with checked deliveries.
use arrow_array::RecordBatch;
use serde::Deserialize;
use std::sync::Arc;
use tl_core::{Map, Result, runtime};
use tl_exec::{CheckedOutput, Emission, Output};

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Counts {
    scopes: u64,
    compute_ns: Option<u64>,
    #[serde(deserialize_with = "ports")]
    rows: Map<String, u64>,
}

// Deserializing directly to a map would silently replace a duplicate leg.
fn ports<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Map<String, u64>, D::Error> {
    struct Ports;
    impl<'de> serde::de::Visitor<'de> for Ports {
        type Value = Map<String, u64>;
        fn expecting(&self, out: &mut std::fmt::Formatter) -> std::fmt::Result {
            out.write_str("port names and counts")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut rows = Map::new();
            while let Some((port, count)) = map.next_entry()? {
                if rows.insert(port, count).is_some() {
                    return Err(serde::de::Error::custom("duplicate worker port"));
                }
            }
            Ok(rows)
        }
    }
    d.deserialize_map(Ports)
}

/// The frames a worker joined (`tl.parents`: `parent:rows;...`, one run per
/// original frame), each with its share of the transferred bytes. Any other
/// frame is returned whole.
pub(super) fn split(batch: RecordBatch, bytes: usize) -> Result<Vec<(RecordBatch, usize)>> {
    let Some(runs) = batch.schema_ref().metadata().get("tl.parents") else { return Ok(vec![(batch, bytes)]) };
    let mut metadata = batch.schema_ref().metadata().clone();
    metadata.remove("tl.parents");
    if metadata.contains_key("tl.parent") || metadata.contains_key("tl.done") {
        return Err(runtime("invalid joined worker frame"));
    }
    let rows = batch.num_rows().max(1);
    let (mut offset, mut frames) = (0, Vec::new());
    for run in runs.split(';') {
        let (parent, count) = run.split_once(':').ok_or_else(|| runtime("invalid joined worker frame"))?;
        let parent: u64 = parent.parse().map_err(runtime)?;
        let count: usize = count.parse().map_err(runtime)?;
        if count > batch.num_rows() - offset || frames.len() >= 65536 {
            return Err(runtime("joined worker frame exceeds its rows"));
        }
        let mut own = metadata.clone();
        own.insert("tl.parent".into(), parent.to_string());
        if count == 0 {
            own.insert("tl.done".into(), "1".into());
        }
        let schema = Arc::new(batch.schema_ref().as_ref().clone().with_metadata(own));
        let piece =
            RecordBatch::try_new(schema, batch.slice(offset, count).columns().to_vec()).map_err(runtime)?;
        frames.push((piece, bytes * count / rows));
        offset += count;
    }
    if offset != batch.num_rows() || frames.is_empty() {
        return Err(runtime("joined worker frame differs from its runs"));
    }
    Ok(frames)
}

pub(super) fn emission(mut batch: RecordBatch) -> Result<Emission> {
    // Lift wire routing into Emission. The sink rejects any other metadata.
    let empty = batch.num_rows() == 0;
    let metadata = batch.schema_metadata_mut();
    let name = metadata.remove("tl.port").ok_or_else(|| runtime("missing worker port"))?;
    let parent = metadata.remove("tl.parent").map(|index| index.parse().map_err(runtime)).transpose()?;
    // Independent tuple legs carry their own explicit empty arrays. An
    // unlabelled empty expansion requires the worker's completion marker.
    match metadata.remove("tl.done").as_deref() {
        Some("1") if empty && parent.is_some() => {}
        None if !empty || parent.is_none() || !name.is_empty() => {}
        _ => return Err(runtime("invalid worker empty marker")),
    }
    let port = (!name.is_empty()).then_some(name);
    Ok(Emission { group: None, batch, parent, port })
}

pub(super) fn finish(bytes: &[u8], scopes: u64, rows: &Map<String, u64>) -> Result<Option<u64>> {
    let actual: Counts = serde_json::from_slice(bytes).map_err(runtime)?;
    if actual.scopes != scopes || &actual.rows != rows {
        return Err(runtime("worker completion differs from delivered rows or expected scopes"));
    }
    Ok(actual.compute_ns)
}

pub(super) fn failure(bytes: &[u8], sink: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
    let mut missing: Vec<(u32, String)> = serde_json::from_slice(bytes).map_err(runtime)?;
    if missing.is_empty()
        || missing.len() > 2048
        || missing.iter().any(|(_, detail)| detail.len() > 32768)
        || !missing.is_sorted_by(|a, b| a.0 < b.0)
        || missing.last().is_some_and(|&(n, _)| u64::from(n) >= sink.scopes())
        || sink.rows().get("").copied() != Some(sink.scopes() - missing.len() as u64)
    {
        return Err(runtime("invalid map failure coverage"));
    }
    for (_, detail) in &mut missing {
        *detail = tl_core::Error::Call(std::mem::take(detail)).to_string();
    }
    let gaps = sink.missing().ok_or_else(|| runtime("unexpected map failure"))?;
    if gaps.len() + missing.len() > 2048 {
        return Err(runtime("map errors exceed the diagnostic limit"));
    }
    gaps.extend(missing);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};

    fn joined(runs: &str, rows: i64) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
        let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
        let meta = [("tl.port", ""), ("tl.parents", runs)].map(|(k, v)| (k.to_string(), v.to_string()));
        let schema = batch.schema_ref().as_ref().clone().with_metadata(meta.into_iter().collect());
        RecordBatch::try_new(Arc::new(schema), batch.columns().to_vec()).unwrap()
    }

    #[test]
    fn a_joined_frame_splits_into_its_original_frames() {
        let frames = split(joined("7:2;8:0;9:1", 3), 300).unwrap();
        let shape: Vec<_> = frames
            .iter()
            .map(|(b, bytes)| {
                let meta = b.schema_ref().metadata();
                (meta["tl.parent"].clone(), meta.get("tl.done").cloned(), b.num_rows(), *bytes)
            })
            .collect();
        assert_eq!(
            shape,
            [("7".into(), None, 2, 200), ("8".into(), Some("1".into()), 0, 0), ("9".into(), None, 1, 100),]
        );
        assert!(frames.iter().all(|(b, _)| !b.schema_ref().metadata().contains_key("tl.parents")));
        let emitted = emission(frames[1].0.clone()).unwrap();
        assert_eq!(emitted.parent, Some(8));
    }

    #[test]
    fn joined_runs_must_cover_exactly_the_rows() {
        for runs in ["7:2", "7:4", "7:x", "7", "7:2;8:2", ""] {
            assert!(split(joined(runs, 3), 1).is_err(), "{runs}");
        }
    }
}
