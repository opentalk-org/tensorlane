use super::{
    Annotation, Map, Param, Passing, Repo, Result, Runtime, Signature, TypeSpec, invalid, list, nullable,
};
use rustpython_ast::{self as ast, Expr, Stmt, Visitor};

#[derive(Default)]
struct Imports {
    records: Map<String, String>,
    aliases: Map<String, Annotation>,
}

pub(super) fn records(repo: &mut Repo<'_>, suite: &[Stmt]) -> Result<()> {
    let mut names = Imports::default();
    for stmt in suite {
        if let Stmt::ClassDef(c) = stmt
            && c.decorator_list.iter().any(|d| {
                matches!(d,Expr::Call(call) if name(&call.func)=="dataclass") || name(d) == "dataclass"
            })
        {
            names.records.insert(c.name.to_string(), c.name.to_string());
            repo.records.insert(c.name.to_string());
        }
    }
    for stmt in suite {
        match stmt {
            Stmt::Assign(a) if matches!(a.value.as_ref(),Expr::BinOp(bin) if bin.op==ast::Operator::BitOr) => {
                for target in &a.targets {
                    let Annotation::Union(items) = annotation(&a.value, &names, false)? else {
                        return Err(invalid("expected generated record union"));
                    };
                    repo.unions.insert(name(target).into(), items.into_iter().map(TypeSpec::Named).collect());
                }
            }
            Stmt::ClassDef(c) if names.records.contains_key(c.name.as_str()) => {
                for field in &c.body {
                    if let Stmt::AnnAssign(a) = field {
                        ty(&a.annotation, &names)?;
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Only record names imported from generated modules can stand for structured types.
fn imports(suite: &[Stmt]) -> Imports {
    let mut names = Imports::default();
    for stmt in suite {
        if let Stmt::ImportFrom(data) = stmt
            && data.module.as_ref().is_some_and(|m| m.as_str().rsplit('.').next() == Some("_types"))
        {
            for alias in &data.names {
                names
                    .records
                    .insert(alias.asname.as_ref().unwrap_or(&alias.name).to_string(), alias.name.to_string());
            }
        }
    }
    for stmt in suite {
        let (target, expr) = match stmt {
            Stmt::Assign(a) if a.targets.len() == 1 => (&a.targets[0], a.value.as_ref()),
            Stmt::AnnAssign(a) if name(&a.annotation) == "TypeAlias" => {
                let Some(expr) = a.value.as_deref() else { continue };
                (a.target.as_ref(), expr)
            }
            Stmt::TypeAlias(a) => (a.name.as_ref(), a.value.as_ref()),
            _ => continue,
        };
        if matches!(target, Expr::Name(_))
            && let Ok(union @ Annotation::Union(_)) = annotation(expr, &names, false)
        {
            names.aliases.insert(name(target).to_owned(), union);
        }
    }
    names
}

fn name(expr: &Expr) -> &str {
    match expr {
        Expr::Name(n) => n.id.as_str(),
        Expr::Attribute(a) => a.attr.as_str(),
        _ => "",
    }
}

fn sequence(expr: &Expr, output: bool) -> (&Expr, bool) {
    if let Expr::Subscript(s) = expr
        && (name(&s.value) == "Iterator"
            || output && matches!(name(&s.value), "Generator" | "AsyncIterator" | "AsyncGenerator"))
    {
        if let Expr::Tuple(t) = s.slice.as_ref()
            && matches!((name(&s.value), t.elts.len()), ("Generator", 3) | ("AsyncGenerator", 2))
        {
            return (&t.elts[0], true);
        }
        return (&s.slice, true);
    }
    (expr, false)
}

fn is_none(expr: &Expr) -> bool {
    matches!(expr,Expr::Constant(c) if c.value==ast::Constant::None)
}

fn ty(expr: &Expr, names: &Imports) -> Result<TypeSpec> {
    use TypeSpec::{Blob, Bool, Bytes, Float, Int, Named, Str, Tensor, Timestamp};
    let bad = || invalid(format!("unsupported or ungenerated Python type {expr}"));
    match expr {
        Expr::Name(_) | Expr::Attribute(_) => Ok(match name(expr) {
            "str" => Str,
            "int" => Int,
            "float" => Float,
            "bool" => Bool,
            "bytes" => Bytes,
            "datetime" => Timestamp,
            "Path" | "Blob" => Blob,
            "Tensor" => Tensor(vec![]),
            "dict" | "Dict" | "Any" | "TypedDict" => return Err(bad()),
            n => Named(names.records.get(n).ok_or_else(bad)?.clone()),
        }),
        Expr::Constant(c) if matches!(c.value, ast::Constant::Str(_)) => {
            use rustpython_parser::Parse;
            let ast::Constant::Str(s) = &c.value else { unreachable!() };
            ty(&Expr::parse(s, "type annotation").map_err(|_| bad())?, names)
        }
        Expr::Subscript(s) => match name(&s.value) {
            "List" | "list" => list(ty(&s.slice, names)?),
            "Optional" => nullable(ty(&s.slice, names)?),
            "Tensor" => Ok(Tensor(
                s.slice.to_string().trim_matches(['(', ')']).split(',').map(|s| s.trim().into()).collect(),
            )),
            _ => Err(bad()),
        },
        Expr::BinOp(b) if b.op == ast::Operator::BitOr && is_none(&b.right) => nullable(ty(&b.left, names)?),
        Expr::BinOp(b) if b.op == ast::Operator::BitOr && is_none(&b.left) => nullable(ty(&b.right, names)?),
        _ => Err(bad()),
    }
}

fn annotation(expr: &Expr, names: &Imports, output: bool) -> Result<Annotation> {
    use Annotation::*;
    let parse = |e| annotation(e, names, output);
    if let Some(alias) = names.aliases.get(name(expr)) {
        return Ok(alias.clone());
    }
    if let Expr::Constant(c) = expr
        && let ast::Constant::Str(s) = &c.value
    {
        use rustpython_parser::Parse;
        return parse(&Expr::parse(s, "type annotation").map_err(|_| invalid("invalid annotation"))?);
    }
    let (item, streamed) = sequence(expr, output);
    if streamed {
        return Ok(Iterator(Box::new(parse(item)?)));
    }
    if let Expr::BinOp(b) = expr
        && b.op == ast::Operator::BitOr
        && !is_none(&b.right)
        && !is_none(&b.left)
    {
        return Annotation::alternatives([parse(&b.left)?, parse(&b.right)?]);
    }
    if let Expr::Subscript(s) = expr {
        match name(&s.value) {
            "List" | "list" => return Ok(List(Box::new(parse(&s.slice)?))),
            "Tuple" | "tuple" | "Union" => {
                let Expr::Tuple(t) = s.slice.as_ref() else { return Err(invalid("expected multiple types")) };
                let members = t.elts.iter().map(parse).collect::<Result<Vec<_>>>()?;
                return if name(&s.value) == "Union" {
                    Annotation::alternatives(members)
                } else {
                    Ok(Tuple(members))
                };
            }
            _ => (),
        }
    }
    Ok(Cell(ty(expr, names)?))
}

fn params(parameters: &ast::Arguments, names: &Imports, method: bool) -> Result<Vec<Param>> {
    if parameters.vararg.is_some() || parameters.kwarg.is_some() {
        return Err(invalid("variadic op arguments are forbidden"));
    }
    let mut args = parameters
        .posonlyargs
        .iter()
        .map(|a| (a, Passing::Positional))
        .chain(parameters.args.iter().map(|a| (a, Passing::Either)))
        .chain(parameters.kwonlyargs.iter().map(|a| (a, Passing::Keyword)));
    if method
        && !args
            .next()
            .is_some_and(|(a, mode)| !matches!(mode, Passing::Keyword) && a.def.arg.as_str() == "self")
    {
        return Err(invalid("missing self parameter"));
    }
    args.map(|(arg, passing)| {
        let name = arg.def.arg.to_string();
        let expr =
            arg.def.annotation.as_deref().ok_or_else(|| invalid(format!("missing type for {name}")))?;
        let ty = annotation(expr, names, false)?;
        Ok(Param { name, passing, ty, default: arg.default.is_some() })
    })
    .collect()
}

struct Function<'a> {
    args: &'a ast::Arguments,
    returns: Option<&'a Expr>,
    body: &'a [Stmt],
    asynchronous: bool,
}

fn function<'a>(suite: &'a [Stmt], symbol: &str) -> Option<Function<'a>> {
    suite.iter().find_map(|s| {
        let (args, returns, body, asynchronous) = match s {
            Stmt::FunctionDef(f) if f.name.as_str() == symbol => (&f.args, &f.returns, &f.body, false),
            Stmt::AsyncFunctionDef(f) if f.name.as_str() == symbol => (&f.args, &f.returns, &f.body, true),
            _ => return None,
        };
        Some(Function { args, returns: returns.as_deref(), body, asynchronous })
    })
}

#[derive(Default)]
struct Emissions {
    yields: bool,
}

impl Visitor for Emissions {
    fn visit_stmt_function_def(&mut self, _: ast::StmtFunctionDef) {}
    fn visit_stmt_async_function_def(&mut self, _: ast::StmtAsyncFunctionDef) {}
    fn visit_stmt_class_def(&mut self, _: ast::StmtClassDef) {}
    fn visit_expr_lambda(&mut self, _: ast::ExprLambda) {}
    fn visit_expr_yield(&mut self, _: ast::ExprYield) {
        self.yields = true;
    }
    fn visit_expr_yield_from(&mut self, _: ast::ExprYieldFrom) {
        self.yields = true;
    }
}

fn check_emission(f: &Function<'_>, annotation: &Expr, yields: bool) -> Result<()> {
    if matches!(f.body, [Stmt::Expr(e)] if matches!(&*e.value, Expr::Constant(c) if c.value == ast::Constant::Ellipsis))
    {
        return Ok(());
    }
    let mut body = Emissions::default();
    for stmt in f.body {
        body.visit_stmt(stmt.clone());
    }
    if let Expr::Subscript(s) = annotation
        && body.yields
        && name(&s.value).starts_with("Async") != f.asynchronous
    {
        return Err(invalid("iterator annotation does not match async function"));
    }
    if body.yields && !yields {
        return Err(invalid("yield requires an iterator return annotation"));
    }
    Ok(())
}

pub(super) fn signature(suite: &[Stmt], symbol: &str) -> Result<Signature> {
    let names = imports(suite);
    let (constructor, f) = if let Some(f) = function(suite, symbol) {
        (None, f)
    } else {
        let class = suite
            .iter()
            .find_map(|s| match s {
                Stmt::ClassDef(c) if c.name.as_str() == symbol => Some(c),
                _ => None,
            })
            .ok_or_else(|| invalid(format!("undefined Python op {symbol}")))?;
        let init = function(&class.body, "__init__")
            .map(|f| params(f.args, &names, true))
            .transpose()?
            .unwrap_or_default();
        let call =
            function(&class.body, "__call__").ok_or_else(|| invalid(format!("{symbol} has no __call__")))?;
        (Some(init), call)
    };
    let params = params(f.args, &names, constructor.is_some())?;
    let ret = f.returns.ok_or_else(|| invalid(format!("missing return type for {symbol}")))?;
    let output = annotation(ret, &names, true)?;
    check_emission(&f, ret, matches!(output, Annotation::Iterator(_)))?;
    Ok(Signature { runtime: Runtime::Python, hash: String::new(), params, constructor, output })
}
