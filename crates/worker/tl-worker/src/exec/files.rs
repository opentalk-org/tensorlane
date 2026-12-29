//! Tables that are files outside the store.
mod blobs;
mod convert;
mod fetch;
mod parquet;
mod size;

use bytes::BytesMut;
use futures_util::StreamExt;
use tl_columns::decode_jsonl;
use tl_core::{Error, Result, invalid, runtime};
use tl_exec::{Emission, Output};
use tl_graph::Schema;
use tl_types::CasToken;

use super::sink::UnitSink;
use super::{Ran, StageRun};

/// Lines are decoded in pages of this size.
const PAGE_BYTES: usize = 4 << 20;
/// The longest line that a file may have.
const LINE_BYTES: usize = 256 << 20;

impl StageRun {
    /// Read a file as the version that the run planned with.
    pub(super) async fn file(&self, format: &str, uri: &str, sink: &mut UnitSink) -> Result<Ran> {
        let version = self.spec.file_version.as_ref();
        let version = version.ok_or_else(|| invalid(format!("the unit reads {uri} without its version")))?;
        let schema = self.spec.operation.outputs.get("").ok_or_else(|| invalid("a file is one table"))?;
        match format {
            "jsonl" => self.jsonl(uri, version, schema, sink).await?,
            "parquet" => self.parquet(uri, version, schema, sink).await?,
            _ => {
                return Err(Error::Planning(format!(
                    "this worker cannot read {format} files, such as {uri}"
                )));
            }
        }
        Ok(Ran { scopes: 1, failure: None, journal: None })
    }

    /// Read a file line by line.
    async fn jsonl(&self, uri: &str, version: &CasToken, schema: &Schema, sink: &mut UnitSink) -> Result<()> {
        let mut pages = self.host.tables.inputs().read(uri, version).await?;
        let (mut lines, mut rows) = (BytesMut::new(), 0);
        while let Some(page) = pages.next().await {
            // A line ends in the new part, if it ends at all.
            let page = page?;
            let end = page.iter().rposition(|byte| *byte == b'\n').map(|end| lines.len() + end + 1);
            lines.extend_from_slice(&page);
            match end.filter(|_| lines.len() >= PAGE_BYTES) {
                Some(end) => rows += emit(schema, lines.split_to(end), rows, uri, sink).await?,
                None if lines.len() > LINE_BYTES => {
                    return Err(invalid(format!("line {} of {uri} is too long", rows + 1)));
                }
                None => {}
            }
        }
        if !lines.is_empty() {
            emit(schema, lines, rows, uri, sink).await?;
        }
        Ok(())
    }
}

/// Deliver whole lines. Returns how many rows they are.
async fn emit(schema: &Schema, lines: BytesMut, before: u64, uri: &str, sink: &mut UnitSink) -> Result<u64> {
    let schema = schema.clone();
    // Decoding is computation, and other cores can do it.
    let decoded = tokio::task::spawn_blocking(move || decode_jsonl(&schema, &lines, before));
    let batch = decoded.await.map_err(runtime)?.map_err(|error| error.context(uri))?;
    let rows = batch.num_rows() as u64;
    sink.emit(Emission { group: None, parent: None, port: None, batch }).await?;
    Ok(rows)
}
