//! Fn expansion chains for `tensorlane/graph`. The compiler records each chain
//! with byte spans in the source map. This only converts them to UTF-16 ranges.
use super::{Text, Value, json};
use tl_core::Map;
use tl_graph::{ExpansionFrame, SourceSpan};

/// Every file that a rendered chain refers to.
pub(super) struct Documents<'a>(Map<&'a str, Text<'a>>);

impl<'a> Documents<'a> {
    pub(super) fn load(
        sources: &'a tl_leaf::Sources<'_>,
        chains: impl IntoIterator<Item = &'a Vec<ExpansionFrame>>,
    ) -> super::Result<Self> {
        let mut texts = Map::new();
        for span in chains.into_iter().flatten().flat_map(|frame| [&frame.call, &frame.body]) {
            if !texts.contains_key(span.file.as_str()) {
                texts.insert(span.file.as_str(), Text::new(sources.text(&span.file)?));
            }
        }
        Ok(Self(texts))
    }
}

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
