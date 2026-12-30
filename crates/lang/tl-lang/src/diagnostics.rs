use crate::{Check, Diagnostic, Frontend, Map, Severity, SqlLogicalValidator, build, leaf::Sources};
use tl_core::{Error, Result};
use tl_graph::SourceMap;
use tl_source::Vfs;

/// Editor-only observations. Incomplete bindings can inform static help,
/// never a graph, execution request or refactor.
pub enum Observed<'a> {
    Complete(&'a SourceMap),
    Partial(Box<SourceMap>),
}

impl<S: SqlLogicalValidator> Frontend<S> {
    /// Observe bindings during the same check. Only Check::compilation can authorize execution.
    pub fn check_with(&mut self, snapshot: &dyn Vfs, record: &mut dyn FnMut(Observed<'_>)) -> Result<Check> {
        self.cache.with_sources(snapshot, |sources, cache| observe(sources, cache, &self.sql, record))
    }

    /// The same check over files that the caller keeps open, which have their syntax afterwards.
    pub fn check_in(&self, sources: &Sources<'_>, record: &mut dyn FnMut(Observed<'_>)) -> Result<Check> {
        observe(sources, &mut Map::new(), &self.sql, record)
    }
}

fn observe(
    sources: &Sources<'_>,
    modules: &mut Map<String, crate::index::Module>,
    sql: &dyn SqlLogicalValidator,
    record: &mut dyn FnMut(Observed<'_>),
) -> Result<Check> {
    let mut out = Diagnostics::default();
    let compilation = match build(sources, modules, sql, &mut out, Some(record)) {
        Ok(checked) => Some(checked),
        Err(error) => {
            out.fallback(sources, error);
            None
        }
    };
    let diagnostics = out.into_items(sources);
    // Neither a withdrawn snapshot nor a failed read is a finding about the code.
    sources.ensure_current()?;
    sources.ensure_read()?;
    Ok(Check { compilation, diagnostics })
}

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

pub(super) fn presets(
    cfg: &crate::Manifest,
    graph: &tl_graph::DesiredGraph,
    names: &tl_graph::SourceMap,
    vfs: &Sources<'_>,
    out: &mut Diagnostics,
) -> Result<()> {
    if cfg.run.is_empty() && cfg.app.is_empty() {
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
    for (name, app) in &cfg.app {
        if let Some(entry) = &app.entry
            && !vfs.contains(entry)
        {
            out.error(
                "tl.toml",
                text.find(entry).unwrap_or(0),
                "unknown-entry",
                tl_core::invalid(format!("tl.toml: app.{name} entry {entry} does not exist")),
            );
        }
        for target in &app.read {
            if names.target(target).is_none() {
                out.error(
                    "tl.toml",
                    text.find(target).unwrap_or(0),
                    "unknown-target",
                    tl_core::invalid(format!("tl.toml: app.{name}.read references unknown table {target}")),
                );
            }
        }
        for target in &app.write {
            let editable =
                names.tables.get(target).and_then(|port| graph.nodes.get(&port.row.node)).is_some_and(
                    |node| matches!(node.kind, tl_graph::OpKind::Input(tl_graph::InputSpec::Editable)),
                );
            if !editable {
                out.error(
                    "tl.toml",
                    text.find(target).unwrap_or(0),
                    "non-editable-target",
                    tl_core::invalid(format!(
                        "tl.toml: app.{name}.write target {target} must be a declared external table"
                    )),
                );
            }
        }
        for actor in &app.actors {
            if !names.actors.contains_key(actor) {
                out.error(
                    "tl.toml",
                    text.find(actor).unwrap_or(0),
                    "unknown-actor",
                    tl_core::invalid(format!("tl.toml: app.{name}.actors references unknown actor {actor}")),
                );
            }
        }
    }
    out.finish_phase()
}
