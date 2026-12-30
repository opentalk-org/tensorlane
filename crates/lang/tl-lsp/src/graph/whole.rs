//! `tensorlane/graph` of the whole project, for a client that shows every pipeline at once.
use super::{Labels, Project, project};
use crate::{Text, Value, index::Index};
use tl_core::{Map, Result, Set};
use tl_graph::Compilation;
use tl_leaf::Sources;

/// What the graphs of all documents show together, each table and operation once and where it is defined.
pub(crate) fn whole(
    sources: &Sources<'_>,
    c: &Compilation,
    labels: &Labels,
    shared: &Project,
) -> Result<Value> {
    let files = c.names.tables.keys().map(|key| tl_lang::split(key).0).filter(|file| sources.contains(file));
    let mut indices = Map::new();
    for file in files.collect::<Set<_>>() {
        // Only where names are: what their functions take and give is in the graph itself.
        indices.insert(file, Index::new(sources, file, Some(&c.names), false)?);
    }
    let mut open = Map::new();
    for (&file, index) in &indices {
        open.insert(file, (Text::new(sources.text(file)?), index));
    }
    project(sources, c, "", &open, labels, shared)
}
