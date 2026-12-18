//! Parse wire routing and compare terminal counts with checked deliveries.
use arrow_array::RecordBatch;
use serde::Deserialize;
use tl_core::{Map, Result, runtime};
use tl_exec::Emission;

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Counts {
    scopes: u64,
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

pub(super) fn finish(bytes: &[u8], scopes: u64, rows: &Map<String, u64>) -> Result<()> {
    let actual: Counts = serde_json::from_slice(bytes).map_err(runtime)?;
    if actual.scopes != scopes || &actual.rows != rows {
        return Err(runtime("worker completion differs from delivered rows or expected scopes"));
    }
    Ok(())
}
