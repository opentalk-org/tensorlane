//! What the expressions of a statement can do besides having a value.
use super::*;
use crate::python::stdlib;

/// The class whose new object `expr` is.
pub(super) fn created(expr: &Expr) -> Option<&str> {
    let Expr::Call(call) = expr else { return None };
    let Expr::Name(n) = call.func.as_ref() else { return None };
    n.id.trim_start_matches('_').starts_with(char::is_uppercase).then_some(n.id.as_str())
}

/// Whether `expr` is a constant made of constants, which runs no code of the
/// program and which nothing can change.
pub(super) fn frozen(expr: &Expr) -> bool {
    match expr {
        Expr::Constant(_) => true,
        Expr::Tuple(t) => t.elts.iter().all(frozen),
        Expr::UnaryOp(e) => frozen(&e.operand),
        Expr::BinOp(e) => frozen(&e.left) && frozen(&e.right),
        _ => false,
    }
}

/// Whether a function has a default that is made once and can change, unlike
/// a constant. One that a name stands for belongs to that name.
pub(super) fn keeps(stmt: &Stmt) -> bool {
    let args = match stmt {
        Stmt::FunctionDef(f) => &f.args,
        Stmt::AsyncFunctionDef(f) => &f.args,
        _ => return false,
    };
    args.posonlyargs
        .iter()
        .chain(&args.args)
        .chain(&args.kwonlyargs)
        .filter_map(|arg| arg.default.as_deref())
        .any(|value| !frozen(value) && !value.is_name_expr())
}

/// `show` in `@show.register` and `@show.register(int)`.
pub(super) fn registers(stmt: &Stmt) -> Option<String> {
    let Stmt::FunctionDef(f) = stmt else { return None };
    f.decorator_list.iter().find_map(|decorator| {
        let decorator = decorator.as_call_expr().map_or(decorator, |call| &call.func);
        let attribute = decorator.as_attribute_expr().filter(|a| a.attr.as_str() == "register")?;
        Some(attribute.value.as_name_expr()?.id.to_string())
    })
}

/// Whether `expr` is the table of this module's names, `globals()`.
fn namespace(expr: &Expr) -> bool {
    expr.as_call_expr()
        .is_some_and(|call| call.func.as_name_expr().is_some_and(|name| name.id.as_str() == "globals"))
}

/// The module names that `globals().update(..)` or `.setdefault(..)` binds.
/// `None` stands for a name that the source does not tell.
fn bound(call: &ast::ExprCall) -> Vec<Option<String>> {
    let text = |key: &Expr| key.as_constant_expr().and_then(|c| c.value.as_str()).cloned();
    let Some(method) = call.func.as_attribute_expr().filter(|a| namespace(&a.value)) else { return vec![] };
    let mut names = match (method.attr.as_str(), call.args.first()) {
        ("setdefault" | "__setitem__" | "pop", Some(key)) => vec![text(key)],
        ("update", Some(Expr::Dict(d))) => d.keys.iter().map(|key| key.as_ref().and_then(text)).collect(),
        ("update", Some(_)) => vec![None],
        ("update", None) => vec![],
        _ => return vec![],
    };
    names.extend(call.keywords.iter().map(|k| k.arg.as_ref().map(ToString::to_string)));
    names
}

/// `__name__ == "__main__"`.
pub(super) fn script(test: &Expr) -> bool {
    let Expr::Compare(e) = test else { return false };
    let main = |e: &Expr| matches!(e, Expr::Constant(c) if c.value.as_str().is_some_and(|s| s == "__main__"));
    matches!(e.left.as_ref(), Expr::Name(n) if n.id.as_str() == "__name__")
        && matches!(e.ops.as_slice(), [ast::CmpOp::Eq])
        && e.comparators.iter().all(main)
}

/// Whether `test` is `typing.TYPE_CHECKING`, which is false in every run.
pub(super) fn typing(test: &Expr, bindings: &Map<String, String>) -> bool {
    const NAME: &str = "TYPE_CHECKING";
    let (name, member) = match test {
        Expr::Name(n) => (n, false),
        Expr::Attribute(a) if a.attr.as_str() == NAME => match a.value.as_ref() {
            Expr::Name(n) => (n, true),
            _ => return false,
        },
        _ => return false,
    };
    let Some(path) = bindings.get(name.id.as_str()) else { return false };
    let module =
        if member { Some(path.as_str()) } else { path.strip_suffix(NAME).and_then(|p| p.strip_suffix('.')) };
    matches!(module, Some("typing" | "typing_extensions"))
}

/// The constants of `A, B = 1, 2`, each of which stands alone.
pub(super) fn constants(stmt: &ast::StmtAssign) -> Option<Vec<(&ast::ExprName, &Expr)>> {
    let [Expr::Tuple(names)] = stmt.targets.as_slice() else { return None };
    let Expr::Tuple(values) = stmt.value.as_ref() else { return None };
    if names.elts.len() != values.elts.len() || !values.elts.iter().all(frozen) {
        return None;
    }
    let pairs = names.elts.iter().zip(&values.elts);
    pairs.map(|(name, value)| name.as_name_expr().map(|name| (name, value))).collect()
}

/// The name an attribute or an item is looked up from: `x` in `x.y[0].z`.
fn root(expr: &Expr) -> Option<&ast::ExprName> {
    match expr {
        Expr::Name(n) => Some(n),
        Expr::Attribute(a) => root(&a.value),
        Expr::Subscript(s) => root(&s.value),
        Expr::Call(c) => root(&c.func),
        _ => None,
    }
}

/// The operands whose own methods answer `expr`: an index, an operator, a
/// property, a truth value or an iteration can all run code without a call.
fn operands(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::Attribute(e) if matches!(e.ctx, ast::ExprContext::Load) => vec![&e.value],
        // `list[int]` names a type.
        Expr::Subscript(e) if matches!(e.ctx, ast::ExprContext::Load) => match e.value.as_ref() {
            Expr::Name(n)
                if matches!(n.id.as_str(), "dict" | "frozenset" | "list" | "set" | "tuple" | "type") =>
            {
                vec![]
            }
            value => vec![value, &e.slice],
        },
        Expr::BinOp(e) => vec![&e.left, &e.right],
        Expr::UnaryOp(e) => vec![&e.operand],
        Expr::BoolOp(e) => e.values.iter().collect(),
        Expr::Compare(e) => std::iter::once(e.left.as_ref()).chain(&e.comparators).collect(),
        Expr::IfExp(e) => vec![&e.test],
        Expr::FormattedValue(e) => vec![&e.value],
        Expr::Starred(e) => vec![&e.value],
        Expr::ListComp(e) => e.generators.iter().map(|g| &g.iter).collect(),
        Expr::SetComp(e) => e.generators.iter().map(|g| &g.iter).collect(),
        Expr::DictComp(e) => e.generators.iter().map(|g| &g.iter).collect(),
        _ => vec![],
    }
}

/// The attributes that `getattr(x, "a.b")` and its relatives read. A computed
/// name can be any of them, written `*`.
fn looked_up(call: &ast::ExprCall) -> Vec<String> {
    let name = match call.func.as_ref() {
        Expr::Name(n) => n.id.as_str(),
        Expr::Attribute(a) => a.attr.as_str(),
        _ => return vec![],
    };
    let names = match name {
        "getattr" | "hasattr" => call.args.get(1..2).unwrap_or_default(),
        "attrgetter" => &call.args[..],
        "vars" if !call.args.is_empty() => return vec!["*".into()],
        _ => return vec![],
    };
    let parts = |arg: &Expr| match arg {
        Expr::Constant(c) => c.value.as_str().map(|s| s.split('.').map(str::to_owned).collect::<Vec<_>>()),
        _ => None,
    };
    names.iter().flat_map(|arg| parts(arg).unwrap_or_else(|| vec!["*".into()])).collect()
}

impl Scan<'_> {
    pub(super) fn observe(&mut self, expr: &Expr) {
        if self.deferred == 0 {
            let operands = operands(expr);
            self.operates |= operands.iter().any(|e| !frozen(e));
            self.used.extend(operands.into_iter().filter_map(created).map(str::to_owned));
        }
        match expr {
            Expr::Name(n) if self.constructing > 0 && self.receives(n) => self.bare += 1,
            Expr::Attribute(a) => {
                self.attributes.insert(if a.attr.as_str() == "__dict__" {
                    "*".into()
                } else {
                    a.attr.to_string()
                });
                let stored = !matches!(a.ctx, ast::ExprContext::Load) && self.shared(&a.value);
                let changes = stored || stdlib::mutator(&a.attr);
                if changes || !matches!(a.ctx, ast::ExprContext::Load) && self.held(&a.value) {
                    self.changes(&a.value);
                }
                self.mutates |= changes;
                self.alters |= changes && self.constructing > 0;
                self.used.extend(created(&a.value).map(str::to_owned));
                self.acts |= stored && self.deferred == 0;
                if let Expr::Name(n) = a.value.as_ref()
                    && self.constructing > 0
                    && self.receives(n)
                {
                    self.bare -= 1;
                    self.own.insert(a.attr.to_string());
                }
            }
            Expr::Subscript(s) if !matches!(s.ctx, ast::ExprContext::Load) && namespace(&s.value) => {
                self.name(s.slice.as_constant_expr().and_then(|c| c.value.as_str()).cloned());
            }
            Expr::Subscript(s) if !matches!(s.ctx, ast::ExprContext::Load) && self.shared(&s.value) => {
                self.changes(&s.value);
                self.mutates = true;
                self.alters |= self.constructing > 0;
                self.acts |= self.deferred == 0;
            }
            Expr::Subscript(s) if !matches!(s.ctx, ast::ExprContext::Load) && self.held(&s.value) => {
                self.changes(&s.value);
            }
            // `getattr(f, "__doc__")` reads the attribute as well.
            Expr::Constant(c) if c.value.as_str().is_some_and(|text| text == "__doc__") => {
                self.attributes.insert("__doc__".into());
            }
            Expr::Call(call) => {
                self.attributes.extend(looked_up(call));
                bound(call).into_iter().for_each(|name| self.name(name));
                if let Expr::Name(n) = call.func.as_ref()
                    && matches!(n.id.as_str(), "setattr" | "delattr")
                    && let Some(object) = call.args.first().filter(|object| self.shared(object))
                {
                    self.changes(object);
                    self.mutates = true;
                    self.alters |= self.constructing > 0;
                }
                if self.deferred == 0 {
                    self.calls = true;
                    if let Some(class) = created(expr) {
                        self.built.insert(class.to_owned());
                    } else {
                        let values = call.args.iter().chain(call.keywords.iter().map(|k| &k.value));
                        self.used.extend(values.filter_map(created).map(str::to_owned));
                    }
                } else if self.constructing > 0
                    && let Expr::Attribute(a) = call.func.as_ref()
                    && let Expr::Name(n) = a.value.as_ref()
                {
                    // `self.load()` in a constructor, but not `n.strip()`.
                    self.opens |= self.receives(n);
                }
            }
            _ => {}
        }
    }

    /// Record a module global bound through `globals()`; `*` is any.
    fn name(&mut self, name: Option<String>) {
        let names = if self.deferred == 0 && name.is_some() { &mut self.binds } else { &mut self.sets };
        names.insert(name.unwrap_or_else(|| "*".into()));
    }

    /// Whether `object` is a member of the object under construction, or
    /// belongs to an argument.
    fn held(&self, object: &Expr) -> bool {
        root(object).is_some_and(|name| {
            if self.constructing > 0 && self.receives(name) {
                !matches!(object, Expr::Name(_))
            } else {
                self.argument(name.id.as_str())
            }
        })
    }

    /// Record whose value a change of `object` reaches.
    fn changes(&mut self, object: &Expr) {
        let Some(name) = root(object) else { return };
        if self.constructing > 0 && self.receives(name) {
            // `self.names.append(x)` may change a list of the class.
            let mut member = object;
            while let Expr::Attribute(ast::ExprAttribute { value, .. })
            | Expr::Subscript(ast::ExprSubscript { value, .. }) = member
            {
                if let Expr::Attribute(a) = member
                    && matches!(value.as_ref(), Expr::Name(_))
                {
                    self.own.insert(format!(".{}", a.attr));
                }
                member = value;
            }
        } else if let Some((owner, made)) = self.owner(object) {
            // What a call returns is usually a new object.
            if !made {
                self.patches.insert(owner);
            }
        } else {
            self.argued |= self.argument(name.id.as_str());
        }
    }

    fn receives(&self, name: &ast::ExprName) -> bool {
        self.receiver.as_deref() == Some(name.id.as_str())
    }

    /// Record the members of a class body that run code when a constructor
    /// reads or assigns them: methods, properties and other descriptors.
    pub(super) fn guard(&mut self, body: &[Stmt]) {
        // `x: int = field(...)` leaves a plain member.
        let descriptor = |value: &Expr| match value {
            Expr::Call(call) => match call.func.as_ref() {
                Expr::Name(n) => !n.id.eq_ignore_ascii_case("field"),
                Expr::Attribute(a) => !a.attr.eq_ignore_ascii_case("field"),
                _ => true,
            },
            _ => false,
        };
        let mut share = |target: &Expr, value: &Expr| {
            let mut names = Set::new();
            if !frozen(value) {
                collect_target(target, &mut names);
            }
            self.guards.extend(names.into_iter().map(|name| format!(".{name}")));
        };
        for stmt in body {
            match stmt {
                Stmt::Assign(a) => a.targets.iter().for_each(|target| share(target, &a.value)),
                Stmt::AnnAssign(a) => {
                    if let Some(value) = &a.value {
                        share(&a.target, value);
                    }
                }
                _ => {}
            }
        }
        self.guards.insert(".__class__".into());
        for stmt in body {
            match stmt {
                Stmt::FunctionDef(f) => {
                    let name = f.name.as_str();
                    let every = matches!(name, "__setattr__" | "__getattr__" | "__getattribute__");
                    self.guards.insert(if every { "*" } else { name }.to_owned());
                }
                Stmt::Assign(a) if descriptor(&a.value) => {
                    for target in &a.targets {
                        collect_target(target, &mut self.guards);
                    }
                }
                Stmt::AnnAssign(a) if a.value.as_deref().is_some_and(descriptor) => {
                    collect_target(&a.target, &mut self.guards);
                }
                _ => {}
            }
        }
    }
}
