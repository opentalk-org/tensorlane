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
use tl_leaf::Sources;
use tl_source::Vfs;
use tl_syntax::{self as syntax, Kind};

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

/// The files that inputs read, whatever their names.
pub(super) enum Data {
    Compiled(Set<String>),
    /// Without a compilation, the ends of all paths that an input could read. They may include some that none does.
    Possible(Set<String>),
}

impl Data {
    pub fn of(compiled: Option<&Compilation>, sources: &Sources<'_>) -> Result<Self> {
        compiled.map_or_else(|| possible(sources).map(Self::Possible), |c| Ok(Self::Compiled(data(c))))
    }

    pub fn contains(&self, path: &str) -> bool {
        match self {
            Self::Compiled(files) => files.contains(path),
            Self::Possible(ends) => ends.iter().any(|end| path.ends_with(end)),
        }
    }
}

/// Whatever a path is computed from, its end is in some string of a pipeline. The lock names the files that inputs read
/// before. Text that is no code yet counts too, whatever it is going to be.
fn possible(sources: &Sources<'_>) -> Result<Set<String>> {
    let mut ends = Set::new();
    let mut rough = |text: &str| {
        let parts = text.split(['"', '\'', '\n', '=', ',', '(', ')']).map(str::trim);
        for part in parts.clone().chain(quoted(text)) {
            ends.extend(serde_json::from_str::<String>(&format!("\"{part}\"")));
        }
        ends.extend(parts.map(str::to_owned));
    };
    let mut named = Vec::new();
    for path in sources.paths().filter(|path| path.ends_with(".tlane")) {
        let text = sources.text(path)?;
        let code = crate::recovery::lexable(text);
        rough(&text[code.len()..]);
        let tokens = syntax::lex(code)?;
        for (i, token) in tokens.iter().enumerate().filter(|(_, token)| token.kind == Kind::String) {
            // An import names code.
            if i == 0 || !matches!(tokens[i - 1].text, "from" | "import") {
                match serde_json::from_str::<String>(token.text) {
                    Ok(name) => named.push(name),
                    Err(_) => rough(token.text),
                }
            }
        }
    }
    if sources.contains("tl.lock") {
        match tl_lang::project_pins(&**sources, false) {
            // Tables have a colon in their names.
            Ok((_, lock)) => named.extend(lock.roots.into_keys().filter(|name| !name.contains(':'))),
            Err(_) => rough(sources.text("tl.lock")?),
        }
    }
    ends.extend(named);
    // Every path ends with it.
    ends.remove("");
    Ok(ends)
}

/// What is between quotes that no backslash escapes. After an error nobody knows which of them open a string, so this is
/// also what is between two strings.
fn quoted(text: &str) -> impl Iterator<Item = &str> {
    let mut escaped = false;
    text.split(move |c| {
        let ends = c == '"' && !escaped;
        escaped = c == '\\' && !escaped;
        ends
    })
}

/// The files that are data to a compilation.
fn data(compiled: &Compilation) -> Set<String> {
    let (mut data, mut reached) = (Map::new(), Map::new());
    readers(&compiled.graph, &mut data);
    reaches(&compiled.graph, compiled, &mut reached);
    data.into_keys().filter(|path| role(path, reached.contains_key(path), true) == "data").collect()
}

/// Whether only a compilation knows that `tensorlane/source` may read a file, since an input could read it as data.
pub fn may_be_data(path: &str) -> bool {
    crate::pages::readable(path) && role(path, false, true) == "data"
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
