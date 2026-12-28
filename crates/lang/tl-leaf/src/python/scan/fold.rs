//! The AST fold that normalizes each statement and expression while tracking
//! imports, local bindings and forbidden constructs for the enclosing scan.
use super::*;

impl Scan<'_> {
    fn fold_comp(
        &mut self,
        generators: Vec<ast::Comprehension>,
        fold_inner: impl FnOnce(&mut Self),
    ) -> Vec<ast::Comprehension<()>> {
        let mut out = Vec::with_capacity(generators.len());
        let pushed = generators.len();
        for g in generators {
            let iter = self.fold_expr(g.iter).unwrap();
            let mut scope = Set::new();
            collect_target(&g.target, &mut scope);
            self.locals.push(Scope { bound: scope, ..Default::default() });
            let target = self.fold_expr(g.target).unwrap();
            let ifs = g.ifs.into_iter().map(|e| self.fold_expr(e).unwrap()).collect();
            out.push(ast::Comprehension { target, iter, ifs, is_async: g.is_async, range: ().into() });
        }
        fold_inner(self);
        for _ in 0..pushed {
            self.locals.pop();
        }
        out
    }

    /// A decorator's call registers the function it decorates. It does not make
    /// the whole function count for everybody who reads the registry.
    pub(super) fn decorators(&mut self, list: Vec<Expr>) -> Vec<Expr<()>> {
        let calls = self.calls;
        let folded = list.into_iter().map(|d| self.fold_expr(d).unwrap()).collect();
        self.calls = calls;
        folded
    }
}

impl Fold<TextRange> for Scan<'_> {
    type TargetU = ();
    type UserContext = ();
    type Error = std::convert::Infallible;
    fn will_map_user(&mut self, _: &TextRange) {}
    fn map_user(&mut self, _: TextRange, _: ()) -> std::result::Result<(), Self::Error> {
        Ok(())
    }
    fn fold_stmt(&mut self, stmt: Stmt) -> std::result::Result<Stmt<()>, Self::Error> {
        let outer = self.access.enter(&stmt);
        let result = match stmt {
            Stmt::Import(s) => {
                for alias in &s.names {
                    let top = alias.name.split('.').next().unwrap_or_default();
                    if matches!(top, "importlib" | "runpy" | "imp") {
                        self.ban = Some("dynamic Python imports are forbidden");
                    }
                    self.record_import(Import { module: alias.name.to_string(), level: 0, names: vec![] });
                    self.bind(alias.asname.as_ref().map_or(top, |name| name.as_str()));
                }
                ast::fold::fold_stmt(self, Stmt::Import(s))
            }
            Stmt::ImportFrom(s) => {
                let module = s.module.as_ref().map(ToString::to_string).unwrap_or_default();
                let names = s.names.iter().map(|n| n.name.to_string()).collect::<Vec<_>>();
                if module == "builtins"
                    && names.iter().any(|name| matches!(name.as_str(), "__import__" | "exec" | "eval"))
                {
                    self.ban = Some("dynamic Python imports are forbidden");
                }
                if module == "sys" && names.iter().any(|name| name == "path" || name == "*") {
                    self.ban = Some("sys.path is forbidden");
                }
                self.record_import(Import { module, level: s.level.map_or(0, |l| l.to_usize()), names });
                for alias in &s.names {
                    self.bind(alias.asname.as_ref().unwrap_or(&alias.name).as_str());
                }
                ast::fold::fold_stmt(self, Stmt::ImportFrom(s))
            }
            Stmt::FunctionDef(f) => {
                let member = self.locals.last().is_some_and(|scope| scope.class);
                let constructor = member
                    && matches!(f.name.as_str(), "__new__" | "__init__" | "__post_init__" | "__call__");
                self.constructing += usize::from(constructor);
                if constructor {
                    let first = f.args.posonlyargs.iter().chain(&f.args.args).next();
                    self.receiver = first.map(|a| a.def.arg.to_string());
                    self.bare = 0;
                }
                let p = self.fold_func_parts(f.body, f.decorator_list, *f.args, f.returns, f.type_params);
                self.constructing -= usize::from(constructor);
                self.opens |= constructor && self.bare > 0;
                Ok(Stmt::FunctionDef(ast::StmtFunctionDef {
                    range: (),
                    name: f.name,
                    args: p.args,
                    body: p.body,
                    decorator_list: p.decorator_list,
                    returns: p.returns,
                    type_comment: None,
                    type_params: p.type_params,
                }))
            }
            Stmt::AsyncFunctionDef(f) => {
                let p = self.fold_func_parts(f.body, f.decorator_list, *f.args, f.returns, f.type_params);
                Ok(Stmt::AsyncFunctionDef(ast::StmtAsyncFunctionDef {
                    range: (),
                    name: f.name,
                    args: p.args,
                    body: p.body,
                    decorator_list: p.decorator_list,
                    returns: p.returns,
                    type_comment: None,
                    type_params: p.type_params,
                }))
            }
            Stmt::ClassDef(mut c) => {
                self.strip_docstring(&mut c.body);
                self.guard(&c.body);
                let decorator_list = self.decorators(c.decorator_list);
                self.locals.push(type_scope(&c.type_params));
                let bases = c.bases.into_iter().map(|b| self.fold_expr(b).unwrap()).collect();
                let keywords = c.keywords.into_iter().map(|k| self.fold_keyword(k).unwrap()).collect();
                let type_params =
                    c.type_params.into_iter().map(|t| ast::fold::fold_type_param(self, t).unwrap()).collect();
                let mut scope = Set::new();
                let globals = collect_scope(&c.body, &mut scope);
                let names = if self.deferred == 0 { &mut self.binds } else { &mut self.sets };
                names.extend(globals.iter().cloned());
                // A class body reads a name it assigns from the module until
                // the assignment has run, so `RATE = RATE` copies the global.
                self.locals.push(Scope { globals, class: true, ..Default::default() });
                self.class_targets.push(scope);
                self.classes.push(c.name.to_string());
                let mut body = Vec::with_capacity(c.body.len());
                for stmt in c.body {
                    let mut bound = bound_by(&stmt);
                    let statement = matches!(&stmt, Stmt::Expr(e) if matches!(*e.value, Expr::Call(_)));
                    self.acts |= statement && self.deferred == 0;
                    bound.retain(|name| self.class_targets.last().unwrap().contains(name));
                    body.push(self.fold_stmt(stmt).unwrap());
                    self.locals.last_mut().unwrap().bound.extend(bound);
                }
                self.class_targets.pop();
                self.classes.pop();
                self.locals.pop();
                self.locals.pop();
                Ok(Stmt::ClassDef(ast::StmtClassDef {
                    range: (),
                    name: c.name,
                    bases,
                    keywords,
                    body,
                    decorator_list,
                    type_params,
                }))
            }
            Stmt::Assign(a) => {
                // `Items = list["Item"]` names a type that a class can use.
                if self.deferred == 0 {
                    self.scan_annotation_str(&a.value);
                }
                if let [target] = a.targets.as_slice() {
                    self.alias(target, &a.value);
                }
                ast::fold::fold_stmt(self, Stmt::Assign(a))
            }
            Stmt::TypeAlias(a) => {
                self.scan_annotation_str(&a.value);
                ast::fold::fold_stmt(self, Stmt::TypeAlias(a))
            }
            Stmt::AnnAssign(a) => {
                self.scan_annotation_str(&a.annotation);
                if let Some(value) = &a.value {
                    self.alias(&a.target, value);
                    if self.deferred == 0 {
                        self.scan_annotation_str(value);
                    }
                }
                let target = Box::new(self.fold_expr(*a.target)?);
                self.deferred += 1;
                let annotation = Box::new(self.fold_expr(*a.annotation)?);
                self.deferred -= 1;
                let value = a.value.map(|v| self.fold_expr(*v).map(Box::new)).transpose()?;
                Ok(Stmt::AnnAssign(ast::StmtAnnAssign {
                    range: (),
                    target,
                    annotation,
                    value,
                    simple: a.simple,
                }))
            }
            Stmt::AugAssign(a) => {
                if let Expr::Name(n) = a.target.as_ref() {
                    self.read(n.id.as_str());
                }
                ast::fold::fold_stmt(self, Stmt::AugAssign(a))
            }
            other => ast::fold::fold_stmt(self, other),
        };
        self.access.leave(outer);
        result
    }
    fn fold_expr(&mut self, expr: Expr) -> std::result::Result<Expr<()>, Self::Error> {
        if let Expr::Name(n) = &expr {
            if matches!(n.id.as_str(), "__import__" | "exec" | "eval" | "importlib") {
                self.ban = Some("dynamic Python imports are forbidden");
            }
            if matches!(n.ctx, ast::ExprContext::Load) {
                self.read(n.id.as_str());
            } else if self.assigns_member(n.id.as_str()) {
                self.local_refs.insert(n.id.to_string());
            } else {
                self.refs.insert(n.id.to_string());
                self.bind(n.id.as_str());
            }
        }
        if access::dynamic_import(&expr) {
            self.ban = Some("dynamic Python imports are forbidden");
        }
        self.access.expression(&expr);
        self.observe(&expr);
        self.member(&expr);
        match expr {
            Expr::Lambda(l) => {
                let args = Box::new(self.fold_func_args(*l.args));
                let mut scope = Set::new();
                for a in args.posonlyargs.iter().chain(&args.args).chain(&args.kwonlyargs) {
                    scope.insert(a.def.arg.to_string());
                }
                if let Some(v) = &args.vararg {
                    scope.insert(v.arg.to_string());
                }
                if let Some(k) = &args.kwarg {
                    scope.insert(k.arg.to_string());
                }
                self.locals.push(Scope { bound: scope, ..Default::default() });
                let handing = self.handing;
                self.handing |= self.deferred == 0;
                self.deferred += 1;
                let body = Box::new(self.fold_expr(*l.body).unwrap());
                self.deferred -= 1;
                self.handing = handing;
                self.locals.pop();
                Ok(Expr::Lambda(ast::ExprLambda { range: (), args, body }))
            }
            Expr::ListComp(c) => {
                let mut e = None;
                let g = self.fold_comp(c.generators, |s| e = Some(Box::new(s.fold_expr(*c.elt).unwrap())));
                Ok(Expr::ListComp(ast::ExprListComp { range: (), elt: e.unwrap(), generators: g }))
            }
            Expr::SetComp(c) => {
                let mut e = None;
                let g = self.fold_comp(c.generators, |s| e = Some(Box::new(s.fold_expr(*c.elt).unwrap())));
                Ok(Expr::SetComp(ast::ExprSetComp { range: (), elt: e.unwrap(), generators: g }))
            }
            Expr::GeneratorExp(c) => {
                let mut e = None;
                let g = self.fold_comp(c.generators, |s| e = Some(Box::new(s.fold_expr(*c.elt).unwrap())));
                Ok(Expr::GeneratorExp(ast::ExprGeneratorExp { range: (), elt: e.unwrap(), generators: g }))
            }
            Expr::DictComp(c) => {
                let mut p = None;
                let g = self.fold_comp(c.generators, |s| {
                    p = Some((
                        Box::new(s.fold_expr(*c.key).unwrap()),
                        Box::new(s.fold_expr(*c.value).unwrap()),
                    ))
                });
                let (key, value) = p.unwrap();
                Ok(Expr::DictComp(ast::ExprDictComp { range: (), key, value, generators: g }))
            }
            other => ast::fold::fold_expr(self, other),
        }
    }
    fn fold_pattern(&mut self, pattern: ast::Pattern) -> std::result::Result<ast::Pattern<()>, Self::Error> {
        if let ast::Pattern::MatchClass(p) = &pattern {
            self.attributes.extend(p.kwd_attrs.iter().map(ToString::to_string));
        }
        ast::fold::fold_pattern(self, pattern)
    }
    fn fold_arg(&mut self, arg: ast::Arg) -> std::result::Result<ast::Arg<()>, Self::Error> {
        self.deferred += 1;
        let folded = ast::fold::fold_arg(self, arg);
        self.deferred -= 1;
        folded
    }
    fn fold_keyword(&mut self, k: ast::Keyword) -> std::result::Result<ast::Keyword<()>, Self::Error> {
        if k.arg.as_ref().is_some_and(|a| a.as_str() == "total")
            && matches!(&k.value, Expr::Constant(c) if c.value == Constant::Bool(false))
        {
            self.ban = Some("total=False is forbidden");
        }
        // The generated constructor of a dataclass calls it for every object.
        if let (Some("default_factory" | "factory"), Expr::Name(n)) = (k.arg.as_deref(), &k.value)
            && self.locals.last().is_some_and(|scope| scope.class)
        {
            self.constructs.insert(n.id.to_string());
        }
        ast::fold::fold_keyword(self, k)
    }
}
