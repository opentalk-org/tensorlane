//! Tab answers as text: one `key: value` per line, rows as JSON lines.
use super::people::Tab;
use crate::output::emit;
use serde_json::Value;
use std::fmt::Write as _;
use tl_core::Result;

/// What a reader looks for first; other keys follow in their own order.
const FIRST: [&str; 23] = [
    "error",
    "person",
    "tab",
    "project",
    "branch",
    "run",
    "page",
    "loading",
    "errors",
    "dialog",
    "card",
    "table",
    "file",
    "filter",
    "sort",
    "lines",
    "in_view",
    "columns",
    "cell",
    "open_row",
    "selection",
    "text",
    "rows",
];
/// Bookkeeping of the tab a reader does not need. Its parts may use these names for content.
const HIDDEN: [&str; 7] = ["focused_s", "focused", "visible", "silent", "closed", "missing", "what"];

pub(super) fn line(text: &str) -> Result<u8> {
    emit(|out| writeln!(out, "{text}"))?;
    Ok(0)
}

pub(super) fn json(value: &Value) -> Result<u8> {
    line(&value.to_string())
}

pub(super) fn tabs(tabs: &[Tab]) -> Result<u8> {
    let text =
        |tab: &Tab, key: &str| tab.about.get(key).and_then(Value::as_str).unwrap_or_default().to_owned();
    let rows: Vec<[String; 5]> = tabs
        .iter()
        .map(|t| [t.id.clone(), t.person.clone(), text(t, "project"), text(t, "what"), ago(t.idle.as_secs())])
        .collect();
    let head = ["TAB", "PERSON", "PROJECT", "PAGE", "USED"].map(str::to_owned);
    let all: Vec<_> = std::iter::once(&head).chain(&rows).collect();
    let widths = [0, 1, 2, 3].map(|n| all.iter().map(|row| row[n].chars().count()).max().unwrap_or(0));
    let mut out = String::new();
    for row in all {
        for (cell, width) in row.iter().zip(widths) {
            let _ = write!(out, "{cell:width$}  ");
        }
        let _ = writeln!(out, "{}", row[4]);
    }
    emit(|to| to.write_all(out.as_bytes()))?;
    Ok(0)
}

fn ago(seconds: u64) -> String {
    match seconds {
        0..5 => "now".into(),
        5..120 => format!("{seconds}s ago"),
        120..7200 => format!("{}m ago", seconds / 60),
        // The browser reports at most 24 days, also for a tab that only opened in the background.
        7200..2_000_000 => format!("{}h ago", seconds / 3600),
        _ => "not yet".into(),
    }
}

pub(super) fn describe(answer: &Value) -> String {
    let mut out = String::new();
    fields(&mut out, answer, 0);
    out
}

fn fields(out: &mut String, value: &Value, depth: usize) {
    let Some(map) = value.as_object() else { return };
    let mut keys: Vec<_> = map.keys().filter(|k| depth > 0 || !HIDDEN.contains(&k.as_str())).collect();
    keys.sort_by_key(|key| FIRST.iter().position(|f| f == key).unwrap_or(FIRST.len()));
    let pad = "  ".repeat(depth);
    for key in keys {
        match &map[key] {
            Value::Null | Value::Bool(false) => {}
            Value::String(text) if text.is_empty() => {}
            Value::String(text) if text.contains('\n') => {
                let _ = writeln!(out, "{pad}{key}:");
                for line in text.lines() {
                    let _ = writeln!(out, "{pad}  {line}");
                }
            }
            Value::Array(items) if items.is_empty() => {}
            Value::Array(items) if items.iter().all(short) => {
                let items: Vec<_> = items.iter().map(scalar).collect();
                let _ = writeln!(out, "{pad}{key}: {}", items.join(", "));
            }
            Value::Array(items) => {
                let _ = writeln!(out, "{pad}{key}:");
                for item in items {
                    let _ = writeln!(out, "{pad}  {}", scalar(item).replace('\n', &format!("\n{pad}    ")));
                }
            }
            nested @ Value::Object(_) => {
                let mut inner = String::new();
                fields(&mut inner, nested, depth + 1);
                if !inner.is_empty() {
                    let _ = write!(out, "{pad}{key}:\n{inner}");
                }
            }
            other => {
                let _ = writeln!(out, "{pad}{key}: {}", scalar(other));
            }
        }
    }
}

/// Fits in a comma-separated line.
fn short(value: &Value) -> bool {
    !value.is_object()
        && !value.is_array()
        && value.as_str().is_none_or(|s| s.len() < 80 && !s.contains([',', '\n']))
}

fn scalar(value: &Value) -> String {
    value.as_str().map_or_else(|| value.to_string(), str::to_owned)
}
