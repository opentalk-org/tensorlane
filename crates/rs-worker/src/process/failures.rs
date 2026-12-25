//! A row of a map that panics is reported beside the results of the others,
//! like a Python row that raises.
use super::{AssertUnwindSafe, Call, catch_unwind};
use std::any::Any;
use std::io::{Error, Result};
use std::ops::Range;

/// The node accepts this many bytes of messages for one request.
const CAPACITY: usize = 60 << 10;

#[derive(Default)]
pub(super) struct Failures {
    rows: Vec<(usize, String)>,
    bytes: usize,
}

impl Failures {
    fn push(&mut self, row: usize, panic: &(dyn Any + Send)) -> Result<()> {
        let text = message(panic);
        let line = text.lines().next().unwrap_or_default();
        let line = &line[..line.floor_char_boundary(line.len().min(4096))];
        // Quotes and escapes can double a character, and each row has its
        // number and brackets around the text.
        self.bytes += serde_json::to_string(line)?.len() + 16;
        if self.bytes > CAPACITY {
            return Err(Error::other(format!("map errors exceed the diagnostic limit: {line}")));
        }
        self.rows.push((row, line.to_owned()));
        Ok(())
    }

    /// The report for the node, unless every row returned.
    pub(super) fn report(&self) -> Result<Option<Vec<u8>>> {
        Ok(if self.rows.is_empty() { None } else { Some(serde_json::to_vec(&self.rows)?) })
    }

    /// The result of one row, or none after a panic.
    pub(super) fn row<T>(
        &mut self,
        call: &mut impl FnMut(Range<usize>) -> Result<T>,
        row: usize,
    ) -> Option<Result<T>> {
        match catch_unwind(AssertUnwindSafe(|| call(row..row + 1))) {
            Ok(value) => Some(value),
            Err(panic) => self.push(row, &*panic).err().map(Err),
        }
    }

    /// The results of a vector. One that panics is split until the rows that
    /// caused it stand alone.
    pub(super) fn vector<T, I: IntoIterator<Item = T>>(
        &mut self,
        call: &mut impl FnMut(Range<usize>) -> Result<I>,
        rows: Range<usize>,
    ) -> Result<Vec<T>> {
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            call(rows.clone()).map(|values| values.into_iter().collect::<Vec<_>>())
        }));
        match outcome {
            Ok(values) => {
                let values = values?;
                if values.len() != rows.len() {
                    return Err(Error::other("expected exactly one result per input"));
                }
                Ok(values)
            }
            Err(panic) if rows.len() == 1 => self.push(rows.start, &*panic).map(|()| Vec::new()),
            Err(_) => {
                let middle = rows.start + rows.len() / 2;
                let mut values = self.vector(call, rows.start..middle)?;
                values.extend(self.vector(call, middle..rows.end)?);
                Ok(values)
            }
        }
    }
}

impl Call<'_> {
    /// Whether the node keeps the other rows of a map when one fails.
    pub(super) fn retains(&self) -> bool {
        self.batch.schema_ref().metadata().contains_key("tl.retain")
    }
}

pub(super) fn message(panic: &(dyn Any + Send)) -> String {
    let text = panic.downcast_ref::<&str>().map(|text| (*text).to_owned());
    text.or_else(|| panic.downcast_ref::<String>().cloned()).unwrap_or_else(|| "Rust worker panic".into())
}
