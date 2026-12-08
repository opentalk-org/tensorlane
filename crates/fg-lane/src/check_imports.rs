//! Python import inspection and stale generated type hash verification.

use crate::ast::{Item, Span, TypeBody};
use crate::check::{Checker, OpInfo};
use crate::check_lint::strip_py_comments_and_strings;
use crate::plan::is_untyped_dict;
use crate::pyast::{PyField, PyModule, PySymbol, inspect_file, op_key, resolve_py_source};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};

impl Checker {
    pub(crate) fn inspect_imports(&mut self, items: &[Item]) {
        let mut cache: HashMap<PathBuf, PyModule> = HashMap::new();
        for item in items {
            let Item::PyImport { source, items: syms, span } = item else { continue };
            let path = match resolve_py_source(source, &self.base_dir).and_then(|p| {
                if !cache.contains_key(&p) {
                    cache.insert(p.clone(), inspect_file(&p)?);
                }
                Ok(p)
            }) {
                Ok(p) => p,
                Err(e) => {
                    self.err(*span, format!("python import '{source}': {e}"));
                    continue;
                }
            };
            let sibs = path
                .parent()
                .into_iter()
                .flat_map(|d| [Some(d), d.parent()])
                .flatten()
                .map(|d| d.join("types.py"))
                .filter(|p| p.is_file() && *p != path);
            for sib in sibs {
                if !cache.contains_key(&sib)
                    && let Ok(m) = inspect_file(&sib)
                {
                    cache.insert(sib.clone(), m);
                }
                if let Some(m) = cache.get(&sib) {
                    collect_module_schema_hashes(m, *span, false, &mut self.py_schema_hashes);
                }
            }
            let module = &cache[&path];
            self.py_modules.insert(source.clone(), module.clone());
            self.py_paths.insert(source.clone(), path.clone());
            collect_module_schema_hashes(module, *span, true, &mut self.py_schema_hashes);
            for sym in syms {
                let Some(py_sym) = module.symbols.get(&sym.name) else {
                    if !module.globals.contains_key(&sym.name) {
                        self.err(sym.span, format!("symbol '{}' not found in '{source}'", sym.name));
                    }
                    continue;
                };
                let local = sym.local_name().to_string();
                if let PySymbol::Class(cls) = py_sym {
                    if let Some(h) = extract_fg_schema_hash(&cls.source) {
                        self.py_schema_hashes.insert(sym.name.clone(), (h, sym.span));
                    }
                    if py_sym.is_record() {
                        if !self.tlane_types.contains(&cls.name) {
                            self.err(
                                sym.span,
                                format!(
                                    "undeclared custom type '{}' — declare 'type {} {{ ... }}' in .tlane and run 'fg codegen'",
                                    cls.name, cls.name
                                ),
                            );
                        }
                        if self.strict {
                            if cls.kind == crate::pyast::PyRecordKind::TypedDict && cls.is_total_false {
                                self.err(
                                    sym.span,
                                    format!("TypedDict '{}' uses total=False; declare explicit required fields or 'T | None' instead", cls.name),
                                );
                            }
                            for f in cls.fields.iter().filter(|f| is_untyped_dict(&f.annotation)) {
                                self.err(
                                    sym.span,
                                    format!(
                                        "record '{}' field '{}' uses untyped dict/Any ('{}'); use a typed column or TypedDict/dataclass",
                                        cls.name, f.name, f.annotation
                                    ),
                                );
                            }
                        }
                    }
                }
                if !py_sym.is_record() {
                    if let Some(ty) = py_sym.return_type() {
                        if self.strict && is_untyped_dict(ty) {
                            self.err(
                                sym.span,
                                format!(
                                    "op '{local}' returns untyped dict/Any; use TypedDict/dataclass or json"
                                ),
                            );
                        } else {
                            for undecl in crate::types::undeclared_py_types(ty, &self.tlane_types) {
                                self.err(
                                    sym.span,
                                    format!("op '{local}' returns undeclared custom type '{undecl}' — declare 'type {undecl} {{ ... }}' in .tlane and run 'fg codegen'"),
                                );
                            }
                        }
                    } else if self.strict {
                        self.err(sym.span, format!("strict mode: op '{local}' missing return type"));
                    }
                    for p in py_sym.params() {
                        match p.annotation.as_deref() {
                            None if self.strict => self.err(
                                sym.span,
                                format!("strict mode: op '{local}' parameter '{}' missing type annotation", p.name),
                            ),
                            Some(ty) if self.strict && is_untyped_dict(ty) => self.err(
                                sym.span,
                                format!(
                                    "op '{local}' parameter '{}' uses untyped dict/Any ('{ty}'); use typed columns or TypedDict/dataclass",
                                    p.name
                                ),
                            ),
                            Some(ty) => {
                                for undecl in crate::types::undeclared_py_types(ty, &self.tlane_types) {
                                    self.err(
                                        sym.span,
                                        format!(
                                            "op '{local}' parameter '{}' uses undeclared custom type '{undecl}' — declare 'type {undecl} {{ ... }}' in .tlane and run 'fg codegen'",
                                            p.name
                                        ),
                                    );
                                }
                            }
                            None => {}
                        }
                    }
                }
                let (op_key, reached) = crate::pyast::op_key_for_path(&path, &sym.name)
                    .unwrap_or_else(|| (op_key(module, &sym.name).unwrap_or_default(), Vec::new()));
                self.report.ops.insert(
                    local.clone(),
                    OpInfo {
                        local_name: local,
                        py_name: sym.name.clone(),
                        source: source.clone(),
                        resolved_path: path.clone(),
                        op_key,
                        reached,
                        symbol: py_sym.clone(),
                    },
                );
            }
        }
    }

    pub(crate) fn check_stale_generated_types(&mut self, items: &[Item]) {
        let manifest = crate::manifest::FgManifest::load(&self.base_dir);
        let root = manifest.root.as_deref().unwrap_or(&self.base_dir);
        for cg in manifest.codegen.iter().filter(|c| !c.out.is_empty()) {
            let out_file =
                if Path::new(&cg.out).is_absolute() { PathBuf::from(&cg.out) } else { root.join(&cg.out) };
            if out_file.is_file()
                && let Ok(m) = inspect_file(&out_file)
            {
                collect_module_schema_hashes(&m, Span::default(), false, &mut self.py_schema_hashes);
            }
        }
        for item in items {
            if let Item::Type(td) = item
                && let TypeBody::Record(fields) = &td.body
                && let Some((actual, span)) = self.py_schema_hashes.get(&td.name).cloned()
                && actual != crate::codegen::schema_hash(fields)
            {
                self.err(
                    if span.line > 0 { span } else { td.span },
                    format!("stale generated type '{}' — run 'fg codegen' to refresh", td.name),
                );
            }
        }
    }

    pub(crate) fn check_op_hygiene_warnings(&mut self, items: &[Item]) {
        let (mut warned_cache, mut warned_sys_path) = (BTreeSet::new(), BTreeSet::new());
        let mut warns = Vec::new();
        for (op, _args, call_span) in &self.called_ops {
            let (mut uses_cache, mut mutates_sys) = (false, false);
            for src in collect_op_and_helper_sources(op, self.py_modules.get(&op.source)) {
                let clean = strip_py_comments_and_strings(src);
                uses_cache |= has_cache_decorator(&clean);
                mutates_sys |= has_sys_path_mutation(&clean);
                if uses_cache && mutates_sys {
                    break;
                }
            }
            if uses_cache && warned_cache.insert(op.local_name.clone()) {
                warns.push((
                    *call_span,
                    format!(
                        "op '{}' uses @cache/@lru_cache — use a stateful op class (__init__ + __call__) so Fieldgraph manages lifecycle and VRAM",
                        op.local_name
                    ),
                ));
            }
            if mutates_sys && warned_sys_path.insert(op.local_name.clone()) {
                warns.push((
                    *call_span,
                    format!(
                        "op '{}' mutates sys.path/sys.modules at runtime — declare dependencies in the file's PEP 723 '# /// script' header instead",
                        op.local_name
                    ),
                ));
            }
        }
        let mut warned_records = BTreeSet::new();
        for item in items {
            let Item::PyImport { source, items: syms, span } = item else { continue };
            let Some(module) = self.py_modules.get(source) else { continue };
            let all_syms = syms
                .iter()
                .filter_map(|s| Some((module.symbols.get(&s.name)?, s.span)))
                .chain(module.symbols.values().map(|s| (s, *span)));
            for (py_sym, sp) in all_syms {
                if let PySymbol::Class(cls) = py_sym
                    && py_sym.is_record()
                    && has_status_and_error(&cls.fields)
                    && warned_records.insert(cls.name.clone())
                {
                    warns.push((
                        sp,
                        format!(
                            "record '{}' embeds status/error fields — filter invalid rows in SQL and let real errors raise into fg.errors",
                            cls.name
                        ),
                    ));
                }
            }
        }
        warns.into_iter().for_each(|(sp, msg)| self.warn(sp, msg));
    }
}

fn collect_op_and_helper_sources<'a>(op: &'a OpInfo, module: Option<&'a PyModule>) -> Vec<&'a str> {
    let root_src = match &op.symbol {
        PySymbol::Func(f) => f.source.as_str(),
        PySymbol::Class(c) => c.source.as_str(),
    };
    let mut out = vec![root_src];
    let Some(m) = module else { return out };
    let (mut seen, mut queue) = (BTreeSet::from([op.py_name.as_str()]), VecDeque::from([root_src]));
    while let Some(src) = queue.pop_front() {
        for id in
            src.split(|c: char| !c.is_ascii_alphanumeric() && c != '_').filter(|s| crate::dag::is_ident(s))
        {
            if !seen.insert(id) {
                continue;
            }
            let next = match m.symbols.get(id) {
                Some(PySymbol::Func(f)) => Some(f.source.as_str()),
                Some(PySymbol::Class(c)) => Some(c.source.as_str()),
                None => m.globals.get(id).map(String::as_str),
            };
            if let Some(s) = next {
                out.push(s);
                queue.push_back(s);
            }
        }
    }
    out
}

fn has_cache_decorator(clean: &str) -> bool {
    ["@cache", "@functools.cache", "@lru_cache", "@functools.lru_cache"].iter().any(|pat| {
        clean.match_indices(pat).any(|(idx, _)| {
            clean.as_bytes()[idx + pat.len()..]
                .first()
                .is_none_or(|&b| !b.is_ascii_alphanumeric() && b != b'_')
        })
    })
}

fn has_sys_path_mutation(clean: &str) -> bool {
    clean.contains("sys.path.insert") || clean.contains("sys.path.append") || clean.contains("sys.modules[")
}

fn has_status_and_error(fields: &[PyField]) -> bool {
    fields.iter().any(|f| f.name == "status") && fields.iter().any(|f| f.name == "error")
}

fn unquote(s: &str) -> Option<&str> {
    s.strip_prefix('"').and_then(|x| x.strip_suffix('"')).or_else(|| s.strip_prefix('\'')?.strip_suffix('\''))
}

fn collect_module_schema_hashes(
    module: &PyModule,
    span: Span,
    overwrite: bool,
    out: &mut BTreeMap<String, (String, Span)>,
) {
    let mut put = |k: String, h: String| {
        if overwrite { _ = out.insert(k, (h, span)) } else { _ = out.entry(k).or_insert((h, span)) }
    };
    for (name, sym) in &module.symbols {
        if let PySymbol::Class(cls) = sym
            && let Some(h) = extract_fg_schema_hash(&cls.source)
        {
            put(name.clone(), h);
        }
    }
    for (k, v) in &module.globals {
        if let Some(ty) = k.strip_prefix("_FG_SCHEMA_HASH_")
            && let Some(h) = v.split_once('=').and_then(|(_, r)| unquote(r.trim()))
        {
            put(ty.to_string(), h.to_string());
        }
    }
}

fn extract_fg_schema_hash(source: &str) -> Option<String> {
    source.lines().find_map(|line| {
        let stripped = crate::dag::strip_py_line(line, false);
        let rest = stripped.trim().strip_prefix("__fg_schema_hash__")?;
        rest.starts_with(|c: char| c.is_whitespace() || c == ':' || c == '=').then_some(())?;
        unquote(rest.split_once('=')?.1.trim()).map(str::to_string)
    })
}
