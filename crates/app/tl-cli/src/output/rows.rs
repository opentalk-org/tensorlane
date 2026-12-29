//! Query results as they arrive. Nothing holds more than one batch.
use std::io::Write;

use arrow_array::RecordBatch;
use arrow_json::{
    WriterBuilder,
    writer::{JsonArray, LineDelimited, Writer},
};
use futures_util::{TryStreamExt, stream::BoxStream};
use tl_core::{Result, runtime};

use super::{gone::Reader, table::Table};

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Format {
    Table,
    Json,
    Csv,
    Ndjson,
}

/// Write every batch, until the reader has gone.
pub(crate) async fn print(
    out: &mut Reader<impl Write + Send>,
    format: Format,
    mut rows: BoxStream<'static, Result<RecordBatch>>,
) -> Result<()> {
    let builder = WriterBuilder::new().with_explicit_nulls(true);
    let mut sheet = match format {
        Format::Json => Sheet::Json(builder.build(Vec::new())),
        Format::Ndjson => Sheet::Ndjson(builder.build(Vec::new())),
        Format::Csv => Sheet::Csv(true),
        Format::Table => Sheet::Table(Table::default()),
    };
    while !out.gone
        && let Some(batch) = rows.try_next().await?
    {
        sheet.write(out, &batch)?;
        out.flush().map_err(runtime)?;
    }
    sheet.finish(out)?;
    out.flush().map_err(runtime)
}

/// One batch is formatted at a time, and only then written.
enum Sheet {
    Json(Writer<Vec<u8>, JsonArray>),
    Ndjson(Writer<Vec<u8>, LineDelimited>),
    /// Whether the names of the columns come next.
    Csv(bool),
    Table(Table),
}

impl Sheet {
    fn write(&mut self, out: &mut dyn Write, batch: &RecordBatch) -> Result<()> {
        match self {
            Self::Json(writer) => {
                writer.write(batch).map_err(runtime)?;
                out.write_all(&std::mem::take(writer.get_mut())).map_err(runtime)
            }
            Self::Ndjson(writer) => {
                writer.write(batch).map_err(runtime)?;
                out.write_all(&std::mem::take(writer.get_mut())).map_err(runtime)
            }
            Self::Csv(names) => {
                let mut text = Vec::new();
                let options = arrow_csv::WriterBuilder::new().with_header(std::mem::take(names));
                options.build(&mut text).write(batch).map_err(runtime)?;
                out.write_all(&text).map_err(runtime)
            }
            Self::Table(table) => table.write(out, batch),
        }
    }

    fn finish(self, out: &mut dyn Write) -> Result<()> {
        match self {
            Self::Json(mut writer) => {
                writer.finish().map_err(runtime)?;
                out.write_all(writer.get_ref()).and_then(|()| writeln!(out)).map_err(runtime)
            }
            Self::Table(table) => table.finish(out),
            Self::Ndjson(_) | Self::Csv(_) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, StringArray};
    use futures_util::{StreamExt, stream};

    use super::*;

    async fn text(format: Format, batches: usize) -> String {
        let columns: [(&str, arrow_array::ArrayRef); 2] = [
            ("n", Arc::new(Int64Array::from(vec![Some(1), None]))),
            ("s", Arc::new(StringArray::from(vec!["a,b", "c"]))),
        ];
        let batch =
            RecordBatch::try_from_iter_with_nullable(columns.map(|(name, column)| (name, column, true)));
        let batches: Vec<_> = (0..batches).map(|_| Ok(batch.as_ref().unwrap().clone())).collect();
        let mut out = Vec::new();
        print(&mut Reader::new(&mut out), format, stream::iter(batches).boxed()).await.unwrap();
        String::from_utf8(out).unwrap()
    }

    #[tokio::test]
    async fn every_format_keeps_nulls_and_joins_batches() {
        let row = r#"{"n":1,"s":"a,b"},{"n":null,"s":"c"}"#;
        assert_eq!(text(Format::Json, 2).await, format!("[{row},{row}]\n"));
        assert_eq!(text(Format::Json, 0).await, "[]\n");
        assert_eq!(text(Format::Ndjson, 1).await, format!("{}\n", row.replace("},{", "}\n{")));
        assert_eq!(text(Format::Csv, 2).await, "n,s\n1,\"a,b\"\n,c\n1,\"a,b\"\n,c\n");
        let table = text(Format::Table, 1).await;
        assert!(table.contains("| n | s   |") && table.contains("| 1 | a,b |"), "{table}");
        let table = text(Format::Table, 2).await;
        assert_eq!((table.matches("| n |").count(), table.matches("| 1 |").count()), (1, 2), "{table}");
        assert_eq!(table.matches("+---+").count(), 3, "{table}");
        assert_eq!(text(Format::Table, 0).await, "");
    }

    /// Takes one write.
    struct Head(Vec<u8>);

    impl Write for Head {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if !self.0.is_empty() {
                return Err(std::io::ErrorKind::BrokenPipe.into());
            }
            self.0.extend(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_list_that_breaks_off_is_left_open() {
        let column: arrow_array::ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let batch = RecordBatch::try_from_iter([("n", column)]).unwrap();
        for (batches, written) in [(vec![Ok(batch)], "[{\"n\":1}"), (vec![], "")] {
            let lost = stream::iter(batches.into_iter().chain([Err(runtime("lost"))]));
            let mut text = Vec::new();
            let mut out = Reader::new(&mut text);
            assert!(print(&mut out, Format::Json, lost.boxed()).await.is_err());
            assert_eq!(out.started, !written.is_empty(), "only what nobody saw may be followed by an error");
            assert_eq!(String::from_utf8(text).unwrap(), written);
        }
    }

    #[tokio::test]
    async fn a_reader_that_leaves_stops_the_query() {
        let column: arrow_array::ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let batch = RecordBatch::try_from_iter([("n", column)]).unwrap();
        for format in [Format::Json, Format::Ndjson, Format::Csv, Format::Table] {
            let mut out = Reader::new(Head(Vec::new()));
            // Without an end, so this returns only because the reader left.
            print(
                &mut out,
                format,
                stream::repeat_with({
                    let batch = batch.clone();
                    move || Ok(batch.clone())
                })
                .boxed(),
            )
            .await
            .unwrap();
            assert!(out.gone && out.started, "{format:?}");
        }
    }
}
