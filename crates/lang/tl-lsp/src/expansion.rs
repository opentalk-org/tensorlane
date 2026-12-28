//! Fn expansion chains for `tensorlane/graph`. The compiler records each chain
//! with byte spans in the source map. This only converts them to UTF-16 ranges.
use super::{Text, Value, json};
use tl_core::Map;
use tl_graph::{ExpansionFrame, SourceSpan};

/// The text of every file that a rendered chain refers to, read once.
pub(super) struct Sources(Map<String, String>);

impl Sources {
    pub(super) fn load<'a>(
        vfs: &dyn super::Vfs,
        chains: impl IntoIterator<Item = &'a Vec<ExpansionFrame>>,
    ) -> super::Result<Self> {
        let mut texts = Map::new();
        for frame in chains.into_iter().flatten() {
            for span in [&frame.call, &frame.body] {
                if !texts.contains_key(&span.file) {
                    texts.insert(span.file.clone(), vfs.text(&span.file)?);
                }
            }
        }
        Ok(Self(texts))
    }

    pub(super) fn documents(&self) -> Documents<'_> {
        Documents(self.0.iter().map(|(file, text)| (file.as_str(), Text::new(text))).collect())
    }
}

pub(super) struct Documents<'a>(Map<&'a str, Text<'a>>);

impl Documents<'_> {
    /// `[{function, call: {file, range}, body: {file, range}}]`, outermost first.
    pub(super) fn render(&self, frames: &[ExpansionFrame]) -> Value {
        let location = |span: &SourceSpan| json!({"file":span.file,"range":self.0[span.file.as_str()].range(span.start, span.end)});
        frames
            .iter()
            .map(|f| json!({"function":f.function,"call":location(&f.call),"body":location(&f.body)}))
            .collect()
    }
}
