//! Machine-readable schema discovery (`Project::schema`) returning declared
//! tables, columns (nullability, keys, media types), external roots, actors,
//! `[app.*]` manifests, and branch names.
use super::compile_for_branch;
use crate::project::Project;
use tl_api::{ProjectSchema, SchemaActor, SchemaApp, SchemaColumn, SchemaTable};
use tl_core::{Error, Result, Set, invalid, runtime};
use tl_graph::{OpKind, TypeSpec};
use tl_pack::ArtifactReader;
use tl_run::{Caller, CommitId};
use tl_store::{RefCursor, References, Store};

fn format_type(ty: &TypeSpec) -> String {
    match ty {
        TypeSpec::Str => "str".into(),
        TypeSpec::Int => "int".into(),
        TypeSpec::Float => "float".into(),
        TypeSpec::Bool => "bool".into(),
        TypeSpec::Bytes => "bytes".into(),
        TypeSpec::Blob => "blob".into(),
        TypeSpec::Timestamp => "timestamp".into(),
        TypeSpec::Tensor(dims) => format!("tensor[{}]", dims.join(",")),
        TypeSpec::List(inner) => format!("list<{}>", format_type(inner)),
        TypeSpec::Nullable(inner) => format!("{}?", format_type(inner)),
        TypeSpec::Named(name) => name.clone(),
        TypeSpec::Record(name, _) => format!("record<{name}>"),
    }
}

fn is_media_type(ty: &TypeSpec) -> bool {
    match ty {
        TypeSpec::Nullable(inner) => is_media_type(inner),
        TypeSpec::Blob | TypeSpec::Bytes => true,
        _ => false,
    }
}

impl<S> Project<S>
where
    Store<S>: ArtifactReader + References + Clone + Send + 'static,
{
    pub async fn schema(
        &self,
        caller: &Caller,
        branch: String,
        commit: Option<CommitId>,
    ) -> Result<ProjectSchema> {
        self.known(caller)?;
        let scope = caller.scope.clone();
        scope.branch(&branch)?;
        if scope.branches.is_some() && commit.is_some() {
            return Err(Error::PermissionDenied("this token reads branches by name, not by commit".into()));
        }
        if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
            return Err(invalid("expected a valid data branch"));
        }
        let active = self.reserve().await?;
        let store = self.store.clone();
        let streaming = self.streaming.clone();
        let directory = self.repository.clone();
        let syntax = self.syntax.clone();
        tokio::task::spawn_blocking(move || {
            let _active = active;
            let mut branches = Vec::new();
            let mut cursor = RefCursor::default();
            while let Some(page) = store.refs(&mut cursor)? {
                branches.extend(page.into_keys());
            }
            branches.retain(|name| scope.enters(name));
            branches.sort();
            let (resolved_commit, compiled, cfg) =
                compile_for_branch(&store, &streaming, &directory, &syntax, &branch, commit.as_deref())?;
            let mut tables = Vec::new();
            let mut actors = Vec::new();
            if let Some(compilation) = compiled {
                for (target, port_ref) in &compilation.names.tables {
                    if compilation.names.unresolved.contains(target) || !scope.sees(target) {
                        continue;
                    }
                    let external = compilation.names.editable.contains(target);
                    let columns = port_ref
                        .schema
                        .iter()
                        .filter(|f| !port_ref.temp.contains(&f.name))
                        .map(|f| SchemaColumn {
                            name: f.name.clone(),
                            ty: format_type(&f.ty),
                            nullable: matches!(f.ty, TypeSpec::Nullable(_)),
                            is_key: f.key,
                            is_media: is_media_type(&f.ty),
                        })
                        .collect();
                    tables.push(SchemaTable { target: target.clone(), external, columns });
                }
                for (target, actor_id) in &compilation.names.actors {
                    if !scope.offers(target) {
                        continue;
                    }
                    let mut method_set = Set::new();
                    for node in compilation.graph.nodes.values() {
                        if node.actors.contains(actor_id)
                            && let OpKind::Compute { call, .. } = &node.kind
                            && !call.symbol.is_empty()
                        {
                            method_set.insert(call.symbol.clone());
                        }
                    }
                    if method_set.is_empty()
                        && let Some(spec) = compilation.graph.actors.get(actor_id)
                        && !spec.call.symbol.is_empty()
                    {
                        method_set.insert(spec.call.symbol.clone());
                    }
                    actors.push(SchemaActor {
                        target: target.clone(),
                        methods: method_set.into_iter().collect(),
                    });
                }
            }
            // An app's entry names the tables and secrets it uses.
            let shown = scope.tables.is_none();
            let apps = cfg
                .app
                .into_iter()
                .filter(|_| shown)
                .map(|(name, app)| SchemaApp {
                    name,
                    entry: app.entry,
                    read: app.read,
                    write: app.write,
                    actors: app.actors,
                    secrets: app.secrets,
                    allowed_origins: app.allowed_origins,
                })
                .collect();
            Ok(ProjectSchema { branch, commit: resolved_commit, branches, tables, actors, apps })
        })
        .await
        .map_err(|_| runtime("schema introspection task failed"))?
    }
}
