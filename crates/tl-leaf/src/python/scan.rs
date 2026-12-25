//! Normalized AST folding, docstring stripping, local-scope tracking, and import extraction.
use super::super::{Error, Hash, Map, Set, digest};
use super::{
    access, directory, hidden,
    locals::{Scope, bound_by, collect_scope, collect_target, type_scope},
};
use rustpython_ast::{self as ast, Constant, Expr, Fold, Ranged, Stmt, text_size::TextRange};
use rustpython_parser::Parse;

mod effects;
mod fold;
mod functions;
mod names;

pub(super) use names::Owner;

pub(in super::super) struct Part {
    pub(in super::super) stmt_idx: usize,
    /// Its place in the module. One import statement can have several parts.
    pub(super) position: usize,
    pub(super) label: Option<String>,
    /// Module globals it binds while the module is imported, in any form.
    pub(super) binds: Set<String>,
    /// Module globals its functions bind when they are called.
    pub(super) sets: Set<String>,
    /// The docstrings left out of `hash`.
    pub(super) docs: Vec<String>,
    pub(super) decl: bool,
    pub(super) hash: Hash,
    pub(in super::super) refs: Set<String>,
    pub(in super::super) local_refs: Set<String>,
    /// Names read while the module is imported: outside function bodies and
    /// annotations.
    pub(super) eager: Set<String>,
    /// Names read by the lambdas that it hands out while it is imported.
    pub(super) handed: Set<String>,
    /// Attribute names it uses, also inside function bodies.
    pub(super) attributes: Set<String>,
    /// The members it reads of each module global, `x` in `m.x`. None if it
    /// uses the global in another way as well.
    pub(super) members: Map<String, Option<Set<String>>>,
    /// It binds a name and calls something else than a decorator on import.
    pub(super) calls: bool,
    /// It runs an operator, a lookup or an iteration on import.
    pub(super) operates: bool,
    /// A class body changes something besides its own members.
    pub(super) acts: bool,
    /// It binds a plain constant, which nothing can change.
    pub(super) constant: bool,
    /// Classes it creates objects of on import without using them at once.
    pub(super) built: Set<String>,
    /// Names a class reads while it creates an object.
    pub(super) constructs: Set<String>,
    /// The constructor runs other methods of the object, or an import.
    pub(super) opens: bool,
    /// Members of the new object that the constructor uses; `.x` is one whose
    /// value it changes in place.
    pub(super) own: Set<String>,
    /// Members of a class that run code when they are used; `*` is all and
    /// `.x` a value that its objects share.
    pub(super) guards: Set<String>,
    /// The constructor can change an object it did not make.
    pub(super) alters: bool,
    /// It can change an object it did not make: `x.y = 1`, `x.update(...)`.
    pub(super) mutates: bool,
    /// The names outside it through which it does that: `x`.
    pub(super) patches: Set<String>,
    /// A function that can change one of its arguments.
    pub(super) argued: bool,
    /// A function that makes the value of a default once, `seen=[]`.
    pub(super) keeps: bool,
    /// The function of this module that `@show.register` adds this one to.
    pub(super) registers: Option<String>,
    pub(super) function: bool,
    pub(super) import_indices: Vec<usize>,
    pub(super) top_level_import: bool,
}

pub(super) struct Import {
    pub module: String,
    pub level: usize,
    pub names: Vec<String>,
}

pub(super) struct Parsed {
    pub doc: Option<String>,
    pub parts: Vec<Part>,
    pub imports: Vec<Import>,
    pub path_receivers: Set<String>,
    pub ban: Option<&'static str>,
}

fn docstring(stmt: &Stmt) -> Option<&str> {
    let Stmt::Expr(e) = stmt else { return None };
    let Expr::Constant(c) = e.value.as_ref() else { return None };
    c.value.as_str().map(String::as_str)
}

pub(super) fn parse_parts(
    suite: &[Stmt],
    source: &str,
    file: &str,
    bindings: &Map<String, String>,
) -> std::result::Result<Parsed, (usize, Error)> {
    let mut scan = Scan::default();
    let mut parts = Vec::with_capacity(suite.len());
    let mut doc = None;
    for (stmt_idx, stmt) in suite.iter().enumerate() {
        // Decorators can lie before the statement's own range.
        let start = stmt_idx.checked_sub(1).map_or(0, |before| suite[before].end().to_usize());
        scan.source = source.get(start..stmt.end().to_usize()).unwrap_or(source);
        // Strip module-level docstring from hashed parts while keeping `suite` intact.
        if stmt_idx == 0
            && let Some(text) = docstring(stmt)
        {
            doc = Some(text.to_owned());
            continue;
        }
        match stmt {
            // An imported module never has that name.
            Stmt::If(s) if s.orelse.is_empty() && effects::script(&s.test) => continue,
            Stmt::If(s) if effects::typing(&s.test, bindings) => {
                if !s.orelse.is_empty() {
                    let other = Stmt::If(ast::StmtIf { body: vec![], ..s.clone() });
                    parts.push(scan.emit_part(stmt_idx, None, false, false, other));
                }
                continue;
            }
            Stmt::Assign(s) if let Some(pairs) = effects::constants(s) => {
                for (name, value) in pairs {
                    let label = Some(name.id.to_string());
                    let targets = vec![Expr::Name(name.clone())];
                    let single = ast::StmtAssign { targets, value: Box::new(value.clone()), ..s.clone() };
                    parts.push(scan.emit_part(stmt_idx, label, false, false, Stmt::Assign(single)));
                }
                continue;
            }
            Stmt::Import(s) if s.names.len() > 1 => {
                for alias in &s.names {
                    let single = Stmt::Import(ast::StmtImport { names: vec![alias.clone()], range: s.range });
                    let label = alias.asname.as_ref().map(|a| a.to_string()).unwrap_or_else(|| {
                        alias.name.split('.').next().unwrap_or(alias.name.as_str()).to_owned()
                    });
                    parts.push(scan.emit_part(stmt_idx, Some(label), false, true, single));
                }
                continue;
            }
            Stmt::ImportFrom(s) if s.names.len() > 1 => {
                for alias in &s.names {
                    let single = Stmt::ImportFrom(ast::StmtImportFrom {
                        module: s.module.clone(),
                        names: vec![alias.clone()],
                        level: s.level,
                        range: s.range,
                    });
                    let label = if alias.name.as_str() == "*" {
                        None
                    } else {
                        Some(alias.asname.as_ref().unwrap_or(&alias.name).to_string())
                    };
                    parts.push(scan.emit_part(stmt_idx, label, false, true, single));
                }
                continue;
            }
            _ => {}
        }
        let (label, decl, top_import) = match stmt {
            Stmt::FunctionDef(f) => (Some(f.name.to_string()), true, false),
            Stmt::AsyncFunctionDef(f) => (Some(f.name.to_string()), true, false),
            Stmt::ClassDef(c) => (Some(c.name.to_string()), true, false),
            Stmt::Import(s) => {
                let alias = &s.names[0];
                let name = alias.asname.as_ref().map(|a| a.to_string()).unwrap_or_else(|| {
                    alias.name.split('.').next().unwrap_or(alias.name.as_str()).to_owned()
                });
                (Some(name), false, true)
            }
            Stmt::ImportFrom(s) => {
                let alias = &s.names[0];
                let name = if alias.name.as_str() == "*" {
                    None
                } else {
                    Some(alias.asname.as_ref().unwrap_or(&alias.name).to_string())
                };
                (name, false, true)
            }
            Stmt::Assign(a) if a.targets.len() == 1 => match &a.targets[0] {
                Expr::Name(n) => (Some(n.id.to_string()), false, false),
                _ => (None, false, false),
            },
            Stmt::AnnAssign(a) => match a.target.as_ref() {
                Expr::Name(n) => (Some(n.id.to_string()), false, false),
                _ => (None, false, false),
            },
            Stmt::TypeAlias(a) => match a.name.as_ref() {
                Expr::Name(n) => (Some(n.id.to_string()), false, false),
                _ => (None, false, false),
            },
            _ => (None, false, false),
        };
        parts.push(scan.emit_part(stmt_idx, label, decl, top_import, stmt.clone()));
    }
    for import in &scan.imports {
        directory(file, import.level).map_err(|e| (0, e))?;
    }
    Ok(Parsed { doc, parts, imports: scan.imports, path_receivers: scan.access.receivers(), ban: scan.ban })
}

#[derive(Default)]
struct Scan<'a> {
    /// The text of the current statement.
    source: &'a str,
    position: usize,
    refs: Set<String>,
    local_refs: Set<String>,
    binds: Set<String>,
    sets: Set<String>,
    docs: Vec<String>,
    eager: Set<String>,
    handed: Set<String>,
    /// A lambda encloses the scan that no function delays any further.
    handing: bool,
    attributes: Set<String>,
    /// How often a global is used other than for one of its members, and those.
    members: Map<String, (i32, Set<String>)>,
    calls: bool,
    operates: bool,
    built: Set<String>,
    /// New objects that a method call or another function uses at once.
    used: Set<String>,
    constructs: Set<String>,
    opens: bool,
    alters: bool,
    /// How many enclosing functions run when a class creates an object.
    constructing: usize,
    /// The object a constructor works on, usually `self`.
    receiver: Option<String>,
    /// How often it uses that object other than for one of its members.
    bare: i32,
    own: Set<String>,
    guards: Set<String>,
    mutates: bool,
    patches: Set<String>,
    argued: bool,
    /// A class body changes something besides its own members.
    acts: bool,
    /// How many enclosing function bodies and annotations delay evaluation.
    deferred: usize,
    /// Every name the enclosing class bodies assign.
    class_targets: Vec<Set<String>>,
    /// The names of the enclosing classes.
    classes: Vec<String>,
    access: access::Access,
    imports: Vec<Import>,
    part_imports: Vec<usize>,
    locals: Vec<Scope>,
    ban: Option<&'static str>,
}

impl Scan<'_> {
    fn emit_part(
        &mut self,
        stmt_idx: usize,
        label: Option<String>,
        decl: bool,
        top_level_import: bool,
        stmt: Stmt,
    ) -> Part {
        let function = matches!(stmt, Stmt::FunctionDef(_) | Stmt::AsyncFunctionDef(_));
        if label.is_none() {
            collect_scope(std::slice::from_ref(&stmt), &mut self.binds);
        }
        let (keeps, registers) = (effects::keeps(&stmt), effects::registers(&stmt));
        let constant = match &stmt {
            Stmt::Assign(a) => effects::frozen(&a.value),
            Stmt::AnnAssign(a) => a.value.as_deref().is_some_and(effects::frozen),
            _ => false,
        };
        self.position += 1;
        let norm = self.fold(stmt).unwrap();
        let acts = std::mem::take(&mut self.acts);
        let mut code = vec![format!("{norm:?}")];
        if code[0].contains('\u{fffd}') {
            code.push(hidden::surrogates(self.source));
        }
        let hash = digest("python", code);
        Part {
            stmt_idx,
            position: self.position,
            label,
            binds: std::mem::take(&mut self.binds),
            sets: std::mem::take(&mut self.sets),
            docs: std::mem::take(&mut self.docs),
            decl,
            hash,
            refs: std::mem::take(&mut self.refs),
            local_refs: std::mem::take(&mut self.local_refs),
            eager: std::mem::take(&mut self.eager),
            handed: std::mem::take(&mut self.handed),
            attributes: std::mem::take(&mut self.attributes),
            members: self.take_members(),
            calls: std::mem::take(&mut self.calls) || acts,
            operates: std::mem::take(&mut self.operates),
            acts,
            constant,
            built: &std::mem::take(&mut self.built) - &std::mem::take(&mut self.used),
            constructs: std::mem::take(&mut self.constructs),
            opens: std::mem::take(&mut self.opens),
            own: std::mem::take(&mut self.own),
            guards: std::mem::take(&mut self.guards),
            alters: std::mem::take(&mut self.alters),
            mutates: std::mem::take(&mut self.mutates),
            patches: std::mem::take(&mut self.patches),
            argued: std::mem::take(&mut self.argued),
            keeps,
            registers,
            function,
            import_indices: std::mem::take(&mut self.part_imports),
            top_level_import,
        }
    }

    fn strip_docstring(&mut self, body: &mut Vec<Stmt>) {
        if let Some(text) = body.first().and_then(docstring) {
            self.docs.push(text.to_owned());
            body.remove(0);
        }
    }

    /// Record an assignment to `name` that reaches past the enclosing scopes.
    fn bind(&mut self, name: &str) {
        if !self.assigns_member(name) {
            let names = if self.deferred == 0 { &mut self.binds } else { &mut self.sets };
            names.insert(name.to_owned());
            if self.constructing > 0 {
                self.constructs.insert(name.to_owned());
            }
        }
    }

    /// Whether assigning `name` here sets a member of the enclosing class or
    /// a local, not a module global.
    fn assigns_member(&self, name: &str) -> bool {
        let member = self.locals.last().is_some_and(|scope| scope.class)
            && self.class_targets.last().is_some_and(|names| names.contains(name));
        member || self.is_local(name)
    }

    fn is_local(&self, name: &str) -> bool {
        // A class body skips enclosing functions for the names it assigns.
        if self.locals.last().is_some_and(|scope| scope.class && !scope.bound.contains(name))
            && self.class_targets.last().is_some_and(|names| names.contains(name))
        {
            return false;
        }
        let last = self.locals.len().saturating_sub(1);
        // The innermost scope that knows the name decides. `global` ends the
        // search even below an outer function with a local of that name.
        self.locals
            .iter()
            .enumerate()
            .rev()
            .filter(|(i, scope)| !scope.class || *i == last)
            .find(|(_, scope)| scope.bound.contains(name) || scope.globals.contains(name))
            .is_some_and(|(_, scope)| scope.bound.contains(name))
    }

    /// Quoted types count like written ones, at any depth: `list["Item"]`.
    fn scan_annotation_str(&mut self, expr: &Expr) {
        match expr {
            Expr::Constant(c) => {
                let Constant::Str(text) = &c.value else { return };
                let Ok(parsed) = Expr::parse(text, "<annotation>") else { return };
                self.scan_annotation_str(&parsed);
                let mut inner = Scan { locals: self.locals.clone(), ..Default::default() };
                let _ = inner.fold_expr(parsed);
                self.refs.extend(inner.refs);
                self.attributes.extend(inner.attributes);
                self.join_members(inner.members);
            }
            Expr::Subscript(e) => {
                self.scan_annotation_str(&e.value);
                self.scan_annotation_str(&e.slice);
            }
            Expr::BinOp(e) => {
                self.scan_annotation_str(&e.left);
                self.scan_annotation_str(&e.right);
            }
            Expr::Tuple(e) => e.elts.iter().for_each(|e| self.scan_annotation_str(e)),
            Expr::List(e) => e.elts.iter().for_each(|e| self.scan_annotation_str(e)),
            _ => {}
        }
    }

    fn record_import(&mut self, import: Import) {
        self.opens |= self.constructing > 0;
        self.part_imports.push(self.imports.len());
        self.imports.push(import);
    }
}
