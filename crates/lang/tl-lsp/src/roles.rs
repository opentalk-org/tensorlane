//! `tensorlane/fileRoles`: every path of the snapshot by what the
//! compilation made of it, never by its extension alone.
//!   source:    a .tlane module, or Python/Rust code an operation's hash reaches
//!   lock:      a manifest or lock that an operation's hash reaches, and the
//!              project's own tl.toml and tl.lock (they define every table)
//!   data:      a repository file an input reads (`jsonl(...)`, `parquet(...)`);
//!              its entry names the inputs that read it
//!   generated: an output of `tl check --codegen`
//!   other:     nothing the results depend on (READMEs, scripts, notebooks)
//! Source and lock entries name the operations whose hash reaches them.
//! `tensorlane/source` reads only some of these files, by their names (pages.rs),
//! and never one that is data here.
use serde_json::{Value, json};
use tl_core::{Map, Result, Set};
use tl_graph::{Compilation, DesiredGraph, InputSpec, NodeId, OpKind};
use tl_source::Vfs;

/// Paths listed per answer; a larger snapshot reports `truncated`.
const PATHS: usize = 20_000;
/// The store's own directory is never part of a snapshot's files.
const PRIVATE: [&str; 2] = [".tensorlane/", ".git/"];

pub(super) fn roles(vfs: &dyn Vfs, compiled: Option<&Compilation>) -> Result<Value> {
    // Without parsable modules nothing is known to be generated; the answer says why.
    let (generated, codegen_error): (Set<String>, _) = match tl_lang::generate(vfs) {
        Ok(files) => (files.into_keys().collect(), None),
        Err(error) => (Set::new(), Some(error.to_string())),
    };
    // Data file → inputs that read it; code file → operations whose executable hash reaches it.
    let mut data = Map::<String, Set<&NodeId>>::new();
    let mut reached = Map::<String, Set<&NodeId>>::new();
    if let Some(c) = compiled {
        readers(&c.graph, &mut data);
        reaches(&c.graph, c, &mut reached);
    }
    let mut paths = vfs.paths();
    paths.retain(|p| !PRIVATE.iter().any(|dir| p.starts_with(dir)));
    let mut files = Vec::new();
    for path in paths.iter().take(PATHS) {
        let ops = reached.get(path.as_str());
        let role = if generated.contains(path) {
            "generated"
        } else {
            role(path, ops.is_some(), data.contains_key(path))
        };
        let mut file = json!({"path":path,"role":role});
        if let Some(ops) = ops.or_else(|| data.get(path.as_str()).filter(|_| role == "data")) {
            file["ops"] = json!(ops);
        }
        if role == "data" {
            file["bytes"] = json!(vfs.size(path)?);
        }
        files.push(file);
    }
    Ok(json!({"compiled":compiled.is_some(),"codegen_error":codegen_error,"files":files,
        "truncated":paths.len() > files.len()}))
}

/// The role of a file that is not generated: whether an operation's hash reaches it, and whether an input reads it.
fn role(path: &str, reached: bool, read: bool) -> &'static str {
    let name = path.rsplit('/').next().unwrap_or(path);
    if path.ends_with(".tlane") || (reached && crate::is_source(path)) {
        "source"
    } else if reached || matches!(name, "tl.toml" | "tl.lock") {
        "lock"
    } else if read {
        "data"
    } else {
        "other"
    }
}

/// Whether a file is data to a compilation, whatever its name.
pub(super) fn is_data(compiled: &Compilation, path: &str) -> bool {
    let (mut data, mut reached) = (Map::new(), Map::new());
    readers(&compiled.graph, &mut data);
    reaches(&compiled.graph, compiled, &mut reached);
    role(path, reached.contains_key(path), data.contains_key(path)) == "data"
}

/// The repository files each input reads (as `tl_lang::data_files`), with the inputs reading them.
fn readers<'g>(graph: &'g DesiredGraph, out: &mut Map<String, Set<&'g NodeId>>) {
    for (id, node) in &graph.nodes {
        match &node.kind {
            OpKind::Loop { body, .. } => readers(body, out),
            OpKind::Input(InputSpec::External { uri, .. }) if !uri.starts_with('@') => {
                out.entry(uri.clone()).or_default().insert(id);
            }
            _ => {}
        }
    }
}

/// The files each compute operation's implementation hash covers, loop bodies included.
fn reaches<'c>(graph: &'c DesiredGraph, c: &'c Compilation, out: &mut Map<String, Set<&'c NodeId>>) {
    for (id, node) in &graph.nodes {
        match &node.kind {
            OpKind::Loop { body, .. } => reaches(body, c, out),
            OpKind::Compute { .. } => {
                for file in c.names.implementations.get(&node.op_hash).iter().flat_map(|s| &s.reaches) {
                    // A Rust `include!` is recorded as `path\0literal`.
                    let path = file.split('\0').next().unwrap_or(file);
                    out.entry(path.to_owned()).or_default().insert(id);
                }
            }
            _ => {}
        }
    }
}
