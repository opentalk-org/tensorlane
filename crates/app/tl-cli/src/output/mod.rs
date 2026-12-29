//! What commands print: one JSON value or text for a person, always on standard output.
use std::{
    fmt,
    io::{self, Write},
};

use serde::Serialize;
use tl_core::{Result, runtime};

mod diagnostics;
mod gone;
mod rows;
mod run;
mod table;
mod view;

pub(crate) use diagnostics::Detail;
pub(crate) use gone::Reader;
pub(crate) use rows::{Format, print as rows};
pub(crate) use run::{display, workers};
pub(crate) use view::{change, plan, schema};

/// Write and flush. A reader that has gone, as after `| head`, is no error.
pub(crate) fn emit(write: impl FnOnce(&mut dyn Write) -> io::Result<()>) -> Result<()> {
    let mut out = io::stdout().lock();
    match write(&mut out).and_then(|()| out.flush()) {
        Err(error) if error.kind() != io::ErrorKind::BrokenPipe => Err(runtime(error)),
        _ => Ok(()),
    }
}

/// `value` as a line of JSON, or `text`.
pub(crate) fn either(json: bool, value: &impl Serialize, text: impl fmt::Display) -> Result<u8> {
    emit(|out| match json {
        true => {
            serde_json::to_writer(&mut *out, value)?;
            writeln!(out)
        }
        false => writeln!(out, "{text}"),
    })?;
    Ok(0)
}

/// Like [`either`], with a text of any length.
pub(crate) fn either_with(
    json: bool,
    value: &impl Serialize,
    text: impl FnOnce(&mut dyn Write) -> io::Result<()>,
) -> Result<u8> {
    emit(|out| match json {
        true => {
            serde_json::to_writer(&mut *out, value)?;
            writeln!(out)
        }
        false => text(out),
    })?;
    Ok(0)
}

/// Entries as one JSON array, or a line of text each.
pub(crate) fn listing<T: Serialize>(json: bool, entries: &[T], line: impl Fn(&T) -> String) -> Result<u8> {
    either_with(json, &entries, |out| entries.iter().try_for_each(|entry| writeln!(out, "{}", line(entry))))
}

/// A change that has nothing more to say.
pub(crate) fn applied(json: bool) -> Result<u8> {
    if json {
        emit(|out| writeln!(out, "{{\"applied\":true}}"))?;
    }
    Ok(0)
}

pub(crate) fn receipt(commit: &str, json: bool) -> Result<u8> {
    either(json, &serde_json::json!({ "commit": commit }), commit)
}
