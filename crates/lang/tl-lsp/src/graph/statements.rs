//! Places of operations that no table locates, such as the inner call of
//! `f(g(x))` or the calls of a spread's writers: the statement that emitted them.
use crate::{Text, Value};
use std::cell::RefCell;
use tl_core::Map;
use tl_graph::{NodeId, SourceSpan};
use tl_leaf::Sources;

pub(crate) struct Statements<'a> {
    spans: &'a Map<NodeId, SourceSpan>,
    sources: &'a Sources<'a>,
    /// Each file is read at most once, and only when an operation needs it.
    texts: RefCell<Map<&'a str, Option<Text<'a>>>>,
}

impl<'a> Statements<'a> {
    pub fn new(sources: &'a Sources<'a>, spans: &'a Map<NodeId, SourceSpan>) -> Self {
        Self { spans, sources, texts: RefCell::default() }
    }

    pub fn span(&self, id: &NodeId) -> Option<&'a SourceSpan> {
        self.spans.get(id)
    }

    /// The file and range of a statement, unless this snapshot cannot show it.
    pub fn place(&self, span: &'a SourceSpan) -> Option<(&'a str, Value)> {
        let mut texts = self.texts.borrow_mut();
        let text =
            texts.entry(&span.file).or_insert_with(|| self.sources.text(&span.file).ok().map(Text::new));
        let text = text.as_ref().filter(|text| span.start <= span.end && span.end <= text.src.len())?;
        Some((&span.file, text.range(span.start, span.end)))
    }
}
