//! Folding of function signatures and bodies.
use super::*;

pub(super) struct FuncParts {
    pub body: Vec<Stmt<()>>,
    pub decorator_list: Vec<Expr<()>>,
    pub args: Box<ast::Arguments<()>>,
    pub returns: Option<Box<Expr<()>>>,
    pub type_params: Vec<ast::TypeParam<()>>,
}

impl Scan<'_> {
    pub(super) fn fold_func_args(&mut self, args: ast::Arguments) -> ast::Arguments<()> {
        for a in args.posonlyargs.iter().chain(&args.args).chain(&args.kwonlyargs) {
            if let Some(ann) = &a.def.annotation {
                self.scan_annotation_str(ann);
            }
        }
        for opt in [&args.vararg, &args.kwarg].into_iter().flatten() {
            if let Some(ann) = &opt.annotation {
                self.scan_annotation_str(ann);
            }
        }
        ast::fold::fold_arguments(self, args).unwrap()
    }

    fn fold_function_body(&mut self, args: &ast::Arguments<()>, body: Vec<Stmt>) -> Vec<Stmt<()>> {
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
        let arguments = scope.clone();
        let globals = collect_scope(&body, &mut scope);
        // `def`, `import` and a pattern bind a global as well as `=` does.
        self.sets.extend(globals.iter().cloned());
        self.locals.push(Scope { bound: scope, globals, arguments, ..Default::default() });
        self.deferred += 1;
        let folded = body.into_iter().map(|s| self.fold_stmt(s).unwrap()).collect();
        self.deferred -= 1;
        self.locals.pop();
        folded
    }

    pub(super) fn fold_func_parts(
        &mut self,
        mut body: Vec<Stmt>,
        decorator_list: Vec<Expr>,
        args: ast::Arguments,
        returns: Option<Box<Expr>>,
        type_params: Vec<ast::TypeParam>,
    ) -> FuncParts {
        self.strip_docstring(&mut body);
        if let Some(ret) = &returns {
            self.scan_annotation_str(ret);
        }
        let decorator_list = self.decorators(decorator_list);
        self.locals.push(type_scope(&type_params));
        let args = Box::new(self.fold_func_args(args));
        self.deferred += 1;
        let returns = returns.map(|r| Box::new(self.fold_expr(*r).unwrap()));
        self.deferred -= 1;
        let type_params =
            type_params.into_iter().map(|t| ast::fold::fold_type_param(self, t).unwrap()).collect();
        let body = self.fold_function_body(&args, body);
        self.locals.pop();
        FuncParts { body, decorator_list, args, returns, type_params }
    }
}
