//! One editor session over a snapshot, and the compilation that sessions share.
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use tl_core::{Map, Result};
use tl_graph::{Compilation, SourceMap};
use tl_leaf::Sources;
use tl_source::Vfs;

use super::{
    Text, Value, diagnostics, graph, index, json, pages, plain, recovery, references, request_in, roles,
    subject, uri,
};

/// Documents of one snapshot whose index is kept.
const DOCUMENTS: usize = 512;

/// One compilation of an immutable snapshot, with what requests derive from it once. Cloning it is cheap, so
/// editors of the same snapshot share it. It never answers for other files than it was compiled from.
#[derive(Clone)]
pub struct EditorSnapshot(Arc<Compiled>);

struct Compiled {
    check: tl_lang::Check,
    labels: graph::Labels,
    /// Names of code that does not compile, as far as they are known.
    hints: OnceLock<SourceMap>,
    /// Held while they are recovered.
    recovering: Mutex<()>,
    /// `tensorlane/fileRoles`.
    roles: OnceLock<Value>,
    /// Files that inputs read, which are never shown as source.
    data: OnceLock<roles::Data>,
    project: OnceLock<graph::Project>,
    /// `tensorlane/graph` of the whole project, unless it is too large to keep. Held while it is built.
    whole: Mutex<Option<Arc<Value>>>,
    /// By path, and whether names of code that does not compile were known by then.
    documents: Mutex<Map<(String, bool), Arc<index::Index>>>,
}

impl EditorSnapshot {
    /// Compile open files, which requests about them then need not parse again. A snapshot that has errors is a result
    /// too, with its diagnostics.
    pub fn compile<S: tl_lang::SqlLogicalValidator>(
        frontend: &tl_lang::Frontend<S>,
        sources: &Sources<'_>,
    ) -> Result<Self> {
        Self::observed(|record| frontend.check_in(sources, record))
    }

    fn observed(
        check: impl FnOnce(&mut dyn FnMut(tl_lang::Observed<'_>)) -> Result<tl_lang::Check>,
    ) -> Result<Self> {
        let (mut labels, hints) = (graph::Labels::new(), OnceLock::new());
        let check = check(&mut |observed| match observed {
            tl_lang::Observed::Complete(map) => labels = graph::labels(map),
            tl_lang::Observed::Partial(map) => drop(hints.set(*map)),
        })?;
        Ok(Self::of(check, labels, hints))
    }

    fn of(check: tl_lang::Check, labels: graph::Labels, hints: OnceLock<SourceMap>) -> Self {
        let (recovering, roles, data, project, whole, documents) = Default::default();
        Self(Arc::new(Compiled { check, labels, hints, recovering, roles, data, project, whole, documents }))
    }

    /// What the snapshot compiled to, unless it has errors.
    pub fn compilation(&self) -> Option<&Compilation> {
        self.0.check.compilation.as_ref()
    }

    /// Find the names that a request may know in code that does not compile (`recovers`), which checks it once more.
    /// Whoever asks meanwhile waits for that. The one who does it holds what `permit` gives.
    pub fn recover<S: tl_lang::SqlLogicalValidator, P>(
        &self,
        frontend: &mut tl_lang::Frontend<S>,
        sources: &Sources<'_>,
        permit: impl FnOnce() -> P,
    ) -> Result<()> {
        let Compiled { check, hints, recovering, .. } = &*self.0;
        let known = || check.compilation.is_some() || hints.get().is_some();
        if known() {
            return Ok(());
        }
        let _alone = recovering.lock().unwrap_or_else(PoisonError::into_inner);
        if !known() {
            let _permit = permit();
            let names = recovery::schemas(frontend, &**sources, &check.diagnostics)?;
            hints.get_or_init(|| names);
        }
        Ok(())
    }
}

impl Compiled {
    fn is_data(&self, sources: &Sources<'_>, path: &str) -> Result<bool> {
        let data = || roles::Data::of(self.check.compilation.as_ref(), sources);
        Ok(roles::may_be_data(path) && once(&self.data, data)?.contains(path))
    }

    /// The graph of the whole project. Whoever asks while it is built waits for that.
    fn whole(&self, build: impl FnOnce() -> Result<Value>) -> Result<Value> {
        let mut kept = self.whole.lock().unwrap_or_else(PoisonError::into_inner);
        let graph = match &*kept {
            Some(graph) => graph.clone(),
            None => {
                let graph = Arc::new(build()?);
                if graph.to_string().len() as u64 <= pages::ANSWER_LIMIT {
                    *kept = Some(graph.clone());
                }
                graph
            }
        };
        drop(kept);
        Ok(Arc::unwrap_or_clone(graph))
    }

    /// The index of a document. Several editors may build one at once, and nobody waits for that.
    fn document(&self, sources: &Sources<'_>, path: &str) -> Result<Arc<index::Index>> {
        let names = self.check.compilation.as_ref().map(|c| &c.names).or(self.hints.get());
        let hinted = self.check.compilation.is_none() && names.is_some_and(|hints| !hints.tables.is_empty());
        let key = (path.to_owned(), hinted);
        let open = || self.documents.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(index) = open().get(&key) {
            return Ok(index.clone());
        }
        let index = Arc::new(index::Index::new(sources, path, names, true)?);
        let mut documents = open();
        if documents.len() >= DOCUMENTS && !documents.contains_key(&key) {
            documents.pop_first();
        }
        documents.insert(key, index.clone());
        Ok(index)
    }
}

/// The value of a cell, which only a success fills. Two that compute it at once find the same.
fn once<T>(cell: &OnceLock<T>, load: impl FnOnce() -> Result<T>) -> Result<&T> {
    match cell.get() {
        Some(value) => Ok(value),
        None => load().map(|value| cell.get_or_init(|| value)),
    }
}

/// A single immutable snapshot in an editor session. Discard on any
/// document edit or external dependency change. No cache in batch compilers.
#[derive(Default)]
pub struct Editor {
    checked: Option<EditorSnapshot>,
}

impl Editor {
    /// An editor over a commit that the owner already compiled, with its
    /// restored version bindings (rekeyed historical producers). Requests
    /// then answer for exactly that snapshot, like any other editor session.
    pub fn archived(compilation: Compilation) -> Self {
        let labels = graph::labels(&compilation.names);
        let check = tl_lang::Check { compilation: Some(compilation), diagnostics: Vec::new() };
        Self::from_snapshot(EditorSnapshot::of(check, labels, OnceLock::new()))
    }

    /// An editor that never compiles: the snapshot was compiled from the files it is going to be asked about.
    pub fn from_snapshot(snapshot: EditorSnapshot) -> Self {
        Self { checked: Some(snapshot) }
    }

    /// The compilation behind the answers, once a request needed one.
    pub fn snapshot(&self) -> Option<EditorSnapshot> {
        self.checked.clone()
    }

    /// Answer one request. Several requests about one snapshot are cheaper through `request_in`.
    pub fn request<S: tl_lang::SqlLogicalValidator>(
        &mut self,
        frontend: &mut tl_lang::Frontend<S>,
        vfs: &dyn Vfs,
        path: &str,
        method: &str,
        params: &Value,
    ) -> Result<Value> {
        self.request_in(frontend, &Sources::new(vfs)?, path, method, params)
    }

    /// The same over files that the caller keeps open, so each is read and parsed once for all its requests.
    pub fn request_in<S: tl_lang::SqlLogicalValidator>(
        &mut self,
        frontend: &mut tl_lang::Frontend<S>,
        sources: &Sources<'_>,
        path: &str,
        method: &str,
        params: &Value,
    ) -> Result<Value> {
        let vfs: &dyn Vfs = &**sources;
        vfs.ensure_current()?;
        let path = subject(method, path, params);
        if plain(method) {
            // Data has any name, and a compilation knows which files are data.
            if method == "tensorlane/source"
                && let Some(known) = &self.checked
                && known.0.is_data(sources, path)?
            {
                return Err(pages::refused());
            }
            return pages::answer(sources, method, path, params);
        }
        // Highlighting and local repairs must also work during incomplete edits.
        if pages::local(method) || (self.checked.is_none() && !pages::compiles(method)) {
            return request_in(sources, path, method, params, None);
        }
        if self.checked.is_none() {
            // Through the frontend, which knows what it parsed before the last edit.
            self.checked = Some(EditorSnapshot::observed(|record| frontend.check_with(vfs, record))?);
        }
        let snapshot = self.checked.as_ref().unwrap();
        let shared = &*snapshot.0;
        let (check, compiled) = (&shared.check, shared.check.compilation.as_ref());
        if method == "tensorlane/fileRoles" {
            return once(&shared.roles, || roles::roles(vfs, compiled)).cloned();
        }
        if method == "textDocument/diagnostic" {
            return report(sources, path, params, &check.diagnostics);
        }
        if method == "tensorlane/operation" {
            let Some(c) = compiled else { return Ok(Value::Null) };
            return graph::operation(sources, c, params);
        }
        if method == "tensorlane/graph" {
            let Some(c) = compiled else {
                return graph::unavailable(vfs, path, &check.diagnostics, params);
            };
            let project = once(&shared.project, || graph::Project::read(vfs))?;
            if path.is_empty() {
                return shared.whole(|| graph::whole(sources, c, &shared.labels, project));
            }
            let index = &*shared.document(sources, path)?;
            let open = Map::from([(path, (Text::new(sources.text(path)?), index))]);
            return graph::project(sources, c, path, &open, &shared.labels, project);
        }
        if pages::recovers(method) {
            snapshot.recover(frontend, sources, || ())?;
        }
        let index = &*shared.document(sources, path)?;
        let src = sources.text(path)?;
        let doc = Text::new(src);
        match method {
            "textDocument/references" | "textDocument/prepareRename" | "textDocument/rename" => {
                let Some(c) = compiled else { return Ok(Value::Null) };
                let Some(at) = doc.byte(&params["position"]) else { return Ok(Value::Null) };
                let Some(name) = index.lookup(src, at, false) else { return Ok(Value::Null) };
                references::find(vfs, path, params, method, (at, name), c, |changed| {
                    frontend.compile(changed)
                })
            }
            "tensorlane/target" => {
                let Some(c) = compiled else { return Ok(Value::Null) };
                let Some(name) = doc.byte(&params["position"]).and_then(|at| index.lookup(src, at, true))
                else {
                    return Ok(Value::Null);
                };
                Ok(graph::target(c, path, name))
            }
            "textDocument/codeLens" => {
                Ok(compiled.map_or_else(|| json!([]), |c| graph::lenses(c, path, &doc, index)))
            }
            _ => super::answer(vfs, path, method, params, &doc, index, compiled),
        }
    }
}

/// The findings in one file, and those in others that belong to the project.
fn report(
    sources: &Sources<'_>,
    path: &str,
    params: &Value,
    findings: &[tl_lang::Diagnostic],
) -> Result<Value> {
    let mut report = diagnostics(sources.text(path)?, path, findings);
    let mut related = Map::new();
    for group in findings.chunk_by(|a, b| a.file == b.file) {
        let file = &group[0].file;
        if file != path && !file.starts_with('@') {
            let src = sources.text(file).unwrap_or_default();
            related.insert(uri(params, path, file), diagnostics(src, file, group));
        }
    }
    if !related.is_empty() {
        report["relatedDocuments"] = json!(related)
    }
    Ok(report)
}
