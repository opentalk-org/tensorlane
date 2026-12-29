//! Route the frames of a worker to the ports and parents that they name, and check its final counts.
use std::sync::Arc;

use arrow_array::RecordBatch;
use serde::Deserialize;
use serde::de::{Deserializer, Error as _, MapAccess, Visitor};
use tl_core::{Error, Map, Result, runtime};
use tl_exec::{CheckedOutput, Emission, IteratorPositions, Output};
use tl_graph::{OpNode, PortId};

/// Failed rows of one call that a worker may name.
const MAX_GAPS: usize = 2048;
/// Parents of one joined frame.
const MAX_RUNS: usize = 65_536;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Counts {
    scopes: u64,
    compute_ns: Option<u64>,
    #[serde(deserialize_with = "unique_ports")]
    rows: Map<PortId, u64>,
}

/// A map would silently keep the last of two entries for one port.
fn unique_ports<'de, D: Deserializer<'de>>(input: D) -> std::result::Result<Map<PortId, u64>, D::Error> {
    struct Ports;
    impl<'de> Visitor<'de> for Ports {
        type Value = Map<PortId, u64>;
        fn expecting(&self, out: &mut std::fmt::Formatter) -> std::fmt::Result {
            out.write_str("port names and counts")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Self::Value, A::Error> {
            let mut rows = Map::new();
            while let Some((port, count)) = map.next_entry()? {
                if rows.insert(port, count).is_some() {
                    return Err(A::Error::custom("repeated worker port"));
                }
            }
            Ok(rows)
        }
    }
    input.deserialize_map(Ports)
}

/// Split a frame that joins the rows of several parents (`tl.parents`, as `parent:rows;…`).
pub(super) fn split(batch: RecordBatch) -> Result<Vec<RecordBatch>> {
    let mut metadata = batch.schema_ref().metadata().clone();
    let Some(runs) = metadata.remove("tl.parents") else { return Ok(vec![batch]) };
    let malformed = || runtime("malformed joined worker frame");
    if metadata.contains_key("tl.parent") || metadata.contains_key("tl.done") {
        return Err(malformed());
    }
    let (mut offset, mut frames) = (0, Vec::new());
    for run in runs.split(';') {
        let (parent, count) = run.split_once(':').ok_or_else(malformed)?;
        let parent: u64 = parent.parse().map_err(runtime)?;
        let count: usize = count.parse().map_err(runtime)?;
        if count > batch.num_rows() - offset || frames.len() >= MAX_RUNS {
            return Err(malformed());
        }
        let mut own = metadata.clone();
        own.insert("tl.parent".into(), parent.to_string());
        if count == 0 {
            own.insert("tl.done".into(), "1".into());
        }
        let schema = Arc::new(batch.schema_ref().as_ref().clone().with_metadata(own));
        frames.push(
            RecordBatch::try_new(schema, batch.slice(offset, count).columns().to_vec()).map_err(runtime)?,
        );
        offset += count;
    }
    if offset == batch.num_rows() { Ok(frames) } else { Err(malformed()) }
}

/// Lift the route of a frame out of its metadata. The checker rejects whatever is left there.
fn emission(mut batch: RecordBatch) -> Result<Emission> {
    let empty = batch.num_rows() == 0;
    let metadata = batch.schema_metadata_mut();
    let name = metadata.remove("tl.port").ok_or_else(|| runtime("a worker frame names no port"))?;
    let parent = metadata.remove("tl.parent").map(|parent| parent.parse().map_err(runtime)).transpose()?;
    // A leg of a tuple can be empty by itself. An empty expansion needs the marker.
    match metadata.remove("tl.done").as_deref() {
        Some("1") if empty && parent.is_some() => {}
        None if !empty || parent.is_none() || !name.is_empty() => {}
        _ => return Err(runtime("invalid marker of an empty worker result")),
    }
    Ok(Emission { group: None, parent, port: (!name.is_empty()).then_some(name), batch })
}

/// Deliver one frame.
pub(crate) async fn deliver(batch: RecordBatch, sink: &mut CheckedOutput<'_, impl Output>) -> Result<()> {
    deliver_all(split(batch)?, sink).await
}

/// Deliver the parts of one frame.
pub(super) async fn deliver_all(
    frames: Vec<RecordBatch>,
    sink: &mut CheckedOutput<'_, impl Output>,
) -> Result<()> {
    let joined = frames.len() > 1;
    if joined {
        sink.burst(true).await?;
    }
    for frame in frames {
        sink.emit(emission(frame)?).await?;
    }
    if joined {
        sink.burst(false).await?;
    }
    Ok(())
}

/// Compare the counts of a `D` record with what arrived. Returns the compute time that the worker measured.
pub(super) fn finish(record: &[u8], sink: &CheckedOutput<'_, impl Output>) -> Result<Option<u64>> {
    let counts: Counts = serde_json::from_slice(record).map_err(runtime)?;
    if counts.scopes != sink.scopes() || &counts.rows != sink.rows() {
        return Err(runtime("the worker counted other rows than it delivered"));
    }
    Ok(counts.compute_ns)
}

/// The failed rows of an `H` record. Together with the delivered rows they must cover the whole call.
pub(super) fn gaps(
    record: &[u8],
    op: &OpNode,
    sink: &CheckedOutput<'_, impl Output>,
) -> Result<Vec<(u32, String)>> {
    let gaps: Vec<(u32, String)> = serde_json::from_slice(record).map_err(runtime)?;
    let ordered = gaps.is_sorted_by(|a, b| a.0 < b.0);
    let inside = gaps.last().is_some_and(|(row, _)| u64::from(*row) < sink.scopes());
    // Every other row is on each port of a tuple, and on one port of a union.
    let left = sink.scopes().checked_sub(gaps.len() as u64);
    let complete = if op.routes_alternatives() {
        Some(sink.rows().values().sum()) == left
    } else {
        sink.rows().values().all(|rows| Some(*rows) == left)
    };
    if !ordered || !inside || gaps.len() > MAX_GAPS || !complete {
        return Err(runtime("the worker named other failed rows than it left out"));
    }
    Ok(gaps)
}

/// The rows that the worker took from each iterator, and whether it saw the end. It cannot have taken more than
/// it was given.
pub(super) fn positions(record: &[u8], pulled: &IteratorPositions) -> Result<IteratorPositions> {
    let found: Vec<(String, (u64, bool))> = serde_json::from_slice(record).map_err(runtime)?;
    let count = found.len();
    let positions: IteratorPositions = found.into_iter().collect();
    let possible = |(slot, (rows, ended)): (&String, &(u64, bool))| {
        pulled.get(slot).is_some_and(|(given, closed)| rows <= given && (!ended || *closed))
    };
    if count != pulled.len() || positions.len() != count || !positions.iter().all(possible) {
        return Err(runtime("the worker reported other iterator positions than it can have reached"));
    }
    Ok(positions)
}

/// Hand failed rows to the sink. The call then ends with the returned error.
pub(crate) fn record_gaps(gaps: Vec<(u32, String)>, sink: &mut CheckedOutput<'_, impl Output>) -> Error {
    let Some(first) = gaps.first().map(|(_, detail)| detail.clone()) else { return Error::PlanStale };
    let Some(missing) = sink.missing() else { return Error::Call(first) };
    if missing.len() + gaps.len() > MAX_GAPS {
        return runtime("more failed rows than one unit may record");
    }
    // The public form of the text, as in any other error.
    missing.extend(gaps.into_iter().map(|(row, detail)| (row, Error::Call(detail).to_string())));
    Error::Call(first)
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array};

    use super::*;

    fn joined(runs: &str, rows: i64) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
        let mut batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
        batch.schema_metadata_mut().insert("tl.port".into(), String::new());
        batch.schema_metadata_mut().insert("tl.parents".into(), runs.into());
        batch
    }

    #[test]
    fn a_joined_frame_splits_into_its_parents() {
        let frames = split(joined("7:2;8:0;9:1", 3)).unwrap();
        let found: Vec<_> = frames.into_iter().map(|frame| emission(frame).unwrap()).collect();
        let shape: Vec<_> = found.iter().map(|item| (item.parent, item.batch.num_rows())).collect();
        assert_eq!(shape, [(Some(7), 2), (Some(8), 0), (Some(9), 1)]);
        assert!(
            found.iter().all(|item| item.port.is_none() && item.batch.schema_ref().metadata().is_empty())
        );
    }

    #[test]
    fn runs_cover_exactly_the_rows() {
        for runs in ["7:2", "7:4", "7:x", "7", "7:2;8:2", ""] {
            assert!(split(joined(runs, 3)).is_err(), "{runs}");
        }
    }

    #[test]
    fn a_port_counts_once() {
        let parse = |text: &str| serde_json::from_str::<Counts>(text);
        assert_eq!(parse(r#"{"scopes":1,"rows":{"a":1,"b":2}}"#).unwrap().rows.len(), 2);
        assert!(parse(r#"{"scopes":1,"rows":{"a":1,"a":1}}"#).is_err());
        assert!(parse(r#"{"scopes":1,"rows":{},"more":1}"#).is_err());
    }
}
