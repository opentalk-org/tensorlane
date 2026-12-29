//! The tables, actors and apps that a version of the source declares.
use tl_api::{ProjectSchema, SchemaActor, SchemaColumn, SchemaTable};
use tl_core::{Error, Result, Set};
use tl_graph::{Compilation, TypeSpec};
use tl_source::Vfs;

use super::{Local, methods::methods};
use crate::source::{Frozen, blocking};

fn tables(compilation: &Compilation) -> Vec<SchemaTable> {
    let names = &compilation.names;
    let shown = names.tables.iter().filter(|(name, _)| !names.unresolved.contains(*name));
    let table = |(name, table): (&String, &tl_graph::PortRef)| {
        let columns = table.schema.iter().filter(|field| !table.temp.contains(&field.name));
        let column = |field: &tl_graph::Field| SchemaColumn {
            name: field.name.clone(),
            ty: field.ty.to_string(),
            nullable: matches!(field.ty, TypeSpec::Nullable(_)),
            is_key: field.key,
            is_media: field.ty.contains_blob(),
        };
        SchemaTable {
            target: name.clone(),
            external: names.editable.contains(name),
            columns: columns.map(column).collect(),
        }
    };
    shown.map(table).collect()
}

/// Actors with every method that their classes declare.
fn actors(frozen: &Frozen) -> Result<Vec<SchemaActor>> {
    let Compilation { graph, names } = &frozen.compilation;
    let actor = |(name, id): (&String, &tl_graph::ActorId)| {
        let methods = match graph.actors.get(id) {
            Some(actor) => methods(&frozen.view.text(&actor.call.file)?, &actor.call.symbol),
            None => Set::new(),
        };
        Ok(SchemaActor { target: name.clone(), methods: methods.into_iter().collect() })
    };
    names.actors.iter().map(actor).collect()
}

impl Local {
    /// The source of the checkout, or that of a version of the data.
    pub(super) async fn schema(&self, commit: Option<String>) -> Result<ProjectSchema> {
        let (engine, root) = (&self.opened.engine, self.project.root.clone());
        let frozen = match &commit {
            None => blocking(move || Frozen::checkout(&root, false)).await?,
            Some(id) => {
                let version = engine.log(&self.caller, id, 1).await?.pop();
                let sha = version.map(|entry| entry.git_sha).filter(|sha| !sha.is_empty());
                let sha = sha.ok_or_else(|| Error::NotFound(format!("{id} names no source")))?;
                blocking(move || Frozen::archived(&root, &sha)).await?
            }
        };
        let heads = engine.branches(&self.caller).await?;
        Ok(ProjectSchema {
            branch: self.branch.or(None),
            commit,
            branches: heads.into_iter().map(|head| head.name).collect(),
            tables: tables(&frozen.compilation),
            actors: actors(&frozen)?,
            apps: crate::commands::app::declared(&frozen.manifest),
        })
    }
}
