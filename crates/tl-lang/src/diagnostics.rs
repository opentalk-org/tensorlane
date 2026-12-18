use crate::{Diagnostic, Severity, leaf::Sources};
use tl_core::{Error, Result};

#[derive(Default)]
pub(crate) struct Diagnostics {
    pub items: Vec<Diagnostic>,
    first: Option<Error>,
}

impl Diagnostics {
    // Resolve locations against the cached source bytes in one pass per file.
    pub fn into_items(mut self, sources: &Sources<'_>) -> Vec<Diagnostic> {
        self.items.sort_unstable_by(|a, b| {
            (&a.file, a.offset, a.code, &a.message).cmp(&(&b.file, b.offset, b.code, &b.message))
        });
        self.items.dedup();
        for group in self.items.chunk_by_mut(|a, b| a.file == b.file) {
            let Ok(text) = sources.text(&group[0].file) else { continue };
            let (mut cursor, mut line, mut column) = (0, 1, 1);
            for item in group {
                let end = text.floor_char_boundary(item.offset.min(text.len()));
                for c in text[cursor..end].chars() {
                    if c == '\n' {
                        line += 1;
                        column = 1;
                    } else {
                        column += 1;
                    }
                }
                (cursor, item.line, item.column) = (end, line, column);
            }
        }
        self.items
    }

    pub fn warn(&mut self, file: &str, at: usize, code: &'static str, message: impl Into<String>) {
        self.items.push(Diagnostic {
            file: file.into(),
            offset: at,
            line: 1,
            column: 1,
            severity: Severity::Warning,
            code,
            message: message.into(),
        });
    }

    pub fn error(&mut self, file: &str, offset: usize, code: &'static str, error: Error) {
        self.items.push(Diagnostic {
            file: file.into(),
            offset,
            line: 1,
            column: 1,
            severity: Severity::Error,
            code,
            message: error.to_string(),
        });
        self.first.get_or_insert(error);
    }

    /// Never pass a partial graph into the next phase.
    pub fn finish_phase(&mut self) -> Result<()> {
        self.first.take().map_or(Ok(()), Err)
    }

    pub fn fallback(&mut self, sources: &Sources<'_>, error: Error) {
        if self.items.iter().any(|d| d.severity == Severity::Error) {
            return;
        }
        let message = error.to_string();
        let file = message.split(':').next().filter(|p| sources.contains(p)).unwrap_or("tl.toml");
        self.error(file, 0, "definition", error);
    }
}

pub(super) fn syntax_offset(text: &str, message: &str) -> usize {
    let mut nums = message.split(':').map_while(|s| s.parse::<usize>().ok());
    let line = nums.next().unwrap_or(1);
    let col = nums.next().unwrap_or(1);
    offset(text, line, col)
}

pub(super) fn offset(text: &str, line: usize, col: usize) -> usize {
    let start = text.split_inclusive('\n').take(line.saturating_sub(1)).map(str::len).sum::<usize>();
    start + text[start..].chars().take(col.saturating_sub(1)).map(char::len_utf8).sum::<usize>()
}

pub(super) fn presets(
    cfg: &crate::Manifest,
    names: &tl_graph::SourceMap,
    vfs: &Sources<'_>,
    out: &mut Diagnostics,
) -> Result<()> {
    if cfg.run.is_empty() {
        return Ok(());
    }
    let text = vfs.text("tl.toml")?;
    for (name, preset) in &cfg.run {
        for target in &preset.targets {
            if names.target(target).is_none() {
                out.error(
                    "tl.toml",
                    text.find(target).unwrap_or(0),
                    "unknown-target",
                    tl_core::invalid(format!(
                        "tl.toml: run.{name} references unknown table or column {target}"
                    )),
                );
            }
        }
    }
    out.finish_phase()
}
