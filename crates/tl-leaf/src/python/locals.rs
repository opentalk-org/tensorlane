//! Collect Python local bindings (excluding `global`/`nonlocal` declarations)
//! so local variables shadowing top-level names do not pull unrelated defs into `reached`.
use super::super::{Map, Set};
use rustpython_ast::{self as ast, Expr, Stmt, Visitor};

#[derive(Clone, Default)]
pub(super) struct Scope {
    pub(super) bound: Set<String>,
    /// Names a `global` statement sends straight to the module.
    pub(super) globals: Set<String>,
    pub(super) class: bool,
    pub(super) arguments: Set<String>,
    /// Local names for something that a module global holds.
    pub(super) aliases: Map<String, super::scan::Owner>,
}

/// The scope around a generic function or class, which holds its parameters.
pub(super) fn type_scope(params: &[ast::TypeParam]) -> Scope {
    let bound = params.iter().map(|param| match param {
        ast::TypeParam::TypeVar(p) => p.name.to_string(),
        ast::TypeParam::ParamSpec(p) => p.name.to_string(),
        ast::TypeParam::TypeVarTuple(p) => p.name.to_string(),
    });
    Scope { bound: bound.collect(), ..Default::default() }
}

pub(super) fn collect_target(expr: &Expr, out: &mut Set<String>) {
    match expr {
        Expr::Name(n) => {
            out.insert(n.id.to_string());
        }
        Expr::Tuple(t) => t.elts.iter().for_each(|e| collect_target(e, out)),
        Expr::List(l) => l.elts.iter().for_each(|e| collect_target(e, out)),
        Expr::Starred(s) => collect_target(&s.value, out),
        _ => {}
    }
}

fn collect_pattern(pat: &ast::Pattern, out: &mut Set<String>) {
    match pat {
        ast::Pattern::MatchAs(p) => {
            if let Some(name) = &p.name {
                out.insert(name.to_string());
            }
            if let Some(inner) = &p.pattern {
                collect_pattern(inner, out);
            }
        }
        ast::Pattern::MatchStar(p) => {
            if let Some(name) = &p.name {
                out.insert(name.to_string());
            }
        }
        ast::Pattern::MatchMapping(p) => {
            if let Some(rest) = &p.rest {
                out.insert(rest.to_string());
            }
            p.patterns.iter().for_each(|inner| collect_pattern(inner, out));
        }
        ast::Pattern::MatchSequence(p) => p.patterns.iter().for_each(|inner| collect_pattern(inner, out)),
        ast::Pattern::MatchClass(p) => {
            p.patterns.iter().chain(&p.kwd_patterns).for_each(|inner| collect_pattern(inner, out));
        }
        ast::Pattern::MatchOr(p) => p.patterns.iter().for_each(|inner| collect_pattern(inner, out)),
        _ => {}
    }
}

/// Names a statement of a class body has certainly bound once it has run.
/// Branches, loops and handlers may leave theirs unbound.
pub(super) fn bound_by(stmt: &Stmt) -> Set<String> {
    let mut names = Set::new();
    let certain = match stmt {
        Stmt::AnnAssign(a) => a.value.is_some(),
        Stmt::FunctionDef(_)
        | Stmt::AsyncFunctionDef(_)
        | Stmt::ClassDef(_)
        | Stmt::Assign(_)
        | Stmt::AugAssign(_)
        | Stmt::TypeAlias(_)
        | Stmt::Import(_)
        | Stmt::ImportFrom(_) => true,
        _ => false,
    };
    if certain {
        collect_locals(std::slice::from_ref(stmt), &mut names, &mut Outer::default());
    }
    names
}

/// Names bound by `:=`, also from within a comprehension. A nested function,
/// lambda or class has its own.
struct Walrus<'a>(&'a mut Set<String>);

impl Visitor for Walrus<'_> {
    fn visit_expr_named_expr(&mut self, node: ast::ExprNamedExpr) {
        collect_target(&node.target, self.0);
        self.visit_expr(*node.value);
    }
    fn visit_stmt_function_def(&mut self, _: ast::StmtFunctionDef) {}
    fn visit_stmt_async_function_def(&mut self, _: ast::StmtAsyncFunctionDef) {}
    fn visit_stmt_class_def(&mut self, _: ast::StmtClassDef) {}
    fn visit_expr_lambda(&mut self, _: ast::ExprLambda) {}
}

/// Names a scope assigns without binding them itself.
#[derive(Default)]
struct Outer {
    globals: Set<String>,
    nonlocals: Set<String>,
}

/// Add the names a function or class body binds. Returns those it declares `global`.
pub(super) fn collect_scope(body: &[Stmt], bound: &mut Set<String>) -> Set<String> {
    let mut outer = Outer::default();
    collect_locals(body, bound, &mut outer);
    let mut walrus = Walrus(bound);
    body.iter().cloned().for_each(|stmt| walrus.visit_stmt(stmt));
    bound.retain(|name| !outer.globals.contains(name) && !outer.nonlocals.contains(name));
    outer.globals
}

fn collect_locals(stmts: &[Stmt], locals: &mut Set<String>, outer: &mut Outer) {
    for stmt in stmts {
        match stmt {
            Stmt::FunctionDef(f) => {
                locals.insert(f.name.to_string());
            }
            Stmt::AsyncFunctionDef(f) => {
                locals.insert(f.name.to_string());
            }
            Stmt::ClassDef(c) => {
                locals.insert(c.name.to_string());
            }
            Stmt::Global(g) => outer.globals.extend(g.names.iter().map(ToString::to_string)),
            Stmt::Nonlocal(n) => outer.nonlocals.extend(n.names.iter().map(ToString::to_string)),
            Stmt::Assign(a) => a.targets.iter().for_each(|t| collect_target(t, locals)),
            Stmt::AnnAssign(a) => collect_target(&a.target, locals),
            Stmt::AugAssign(a) => collect_target(&a.target, locals),
            Stmt::TypeAlias(a) => collect_target(&a.name, locals),
            Stmt::Import(s) => {
                for a in &s.names {
                    let name =
                        a.asname.as_ref().map(ToString::to_string).unwrap_or_else(|| {
                            a.name.split('.').next().unwrap_or(a.name.as_str()).to_owned()
                        });
                    locals.insert(name);
                }
            }
            Stmt::ImportFrom(s) => {
                for a in &s.names {
                    if a.name.as_str() != "*" {
                        locals.insert(a.asname.as_ref().unwrap_or(&a.name).to_string());
                    }
                }
            }
            Stmt::For(s) => {
                collect_target(&s.target, locals);
                collect_locals(&s.body, locals, outer);
                collect_locals(&s.orelse, locals, outer);
            }
            Stmt::AsyncFor(s) => {
                collect_target(&s.target, locals);
                collect_locals(&s.body, locals, outer);
                collect_locals(&s.orelse, locals, outer);
            }
            Stmt::While(s) => {
                collect_locals(&s.body, locals, outer);
                collect_locals(&s.orelse, locals, outer);
            }
            Stmt::If(s) => {
                collect_locals(&s.body, locals, outer);
                collect_locals(&s.orelse, locals, outer);
            }
            Stmt::With(s) => {
                for item in &s.items {
                    if let Some(var) = &item.optional_vars {
                        collect_target(var, locals);
                    }
                }
                collect_locals(&s.body, locals, outer);
            }
            Stmt::AsyncWith(s) => {
                for item in &s.items {
                    if let Some(var) = &item.optional_vars {
                        collect_target(var, locals);
                    }
                }
                collect_locals(&s.body, locals, outer);
            }
            Stmt::Try(s) => collect_try(&s.body, &s.handlers, &s.orelse, &s.finalbody, locals, outer),
            Stmt::TryStar(s) => collect_try(&s.body, &s.handlers, &s.orelse, &s.finalbody, locals, outer),
            Stmt::Match(s) => {
                for case in &s.cases {
                    collect_pattern(&case.pattern, locals);
                    collect_locals(&case.body, locals, outer);
                }
            }
            _ => {}
        }
    }
}

fn collect_try(
    body: &[Stmt],
    handlers: &[ast::ExceptHandler],
    orelse: &[Stmt],
    finalbody: &[Stmt],
    locals: &mut Set<String>,
    outer: &mut Outer,
) {
    collect_locals(body, locals, outer);
    for ast::ExceptHandler::ExceptHandler(h) in handlers {
        if let Some(name) = &h.name {
            locals.insert(name.to_string());
        }
        collect_locals(&h.body, locals, outer);
    }
    collect_locals(orelse, locals, outer);
    collect_locals(finalbody, locals, outer);
}
