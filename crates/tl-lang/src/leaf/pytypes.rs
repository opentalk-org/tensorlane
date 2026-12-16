use super::{Map, Param, Repo, Result, Runtime, Signature, TypeSpec, invalid, list, nullable};
use rustpython_ast::{self as ast, Expr, Stmt};

type Imports = Map<String, String>;

pub(super) fn records(repo: &mut Repo<'_>, suite: &[Stmt]) -> Result<()> {
    let mut names = Map::new();
    for stmt in suite {
        if let Stmt::ClassDef(c) = stmt
            && c.decorator_list.iter().any(|d| {
                matches!(d,Expr::Call(call) if name(&call.func)=="dataclass") || name(d) == "dataclass"
            })
        {
            names.insert(c.name.to_string(), c.name.to_string());
            repo.records.insert(c.name.to_string());
        }
    }
    for stmt in suite {
        match stmt {
            Stmt::Assign(a) if matches!(a.value.as_ref(),Expr::BinOp(bin) if bin.op==ast::Operator::BitOr) => {
                for target in &a.targets {
                    repo.unions.insert(name(target).to_owned(), outputs(&a.value, &names, true)?);
                }
            }
            Stmt::ClassDef(c) if names.contains_key(c.name.as_str()) => {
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
    let mut names = Map::new();
    for stmt in suite {
        if let Stmt::ImportFrom(data) = stmt
            && data.module.as_ref().is_some_and(|m| m.as_str().rsplit('.').next() == Some("_types"))
        {
            for alias in &data.names {
                names
                    .insert(alias.asname.as_ref().unwrap_or(&alias.name).to_string(), alias.name.to_string());
            }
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
        && (matches!(name(&s.value), "Iterator" | "Iterable" | "Generator")
            || output && matches!(name(&s.value), "AsyncIterator" | "AsyncGenerator" | "AsyncIterable"))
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
            n => Named(names.get(n).ok_or_else(bad)?.clone()),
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

fn outputs(expr: &Expr, names: &Imports, yields: bool) -> Result<Vec<TypeSpec>> {
    match expr {
        Expr::Subscript(s) if matches!(name(&s.value), "tuple" | "Tuple" | "Union") => {
            let Expr::Tuple(t) = s.slice.as_ref() else {
                return Err(invalid("expected multiple output types"));
            };
            let types = t.elts.iter().map(|elt| ty(elt, names)).collect::<Result<Vec<_>>>()?;
            if name(&s.value) == "Union" {
                return union(types, yields);
            }
            Ok(types)
        }
        Expr::BinOp(b) if b.op == ast::Operator::BitOr && !is_none(&b.right) && !is_none(&b.left) => {
            let mut types = outputs(&b.left, names, yields)?;
            types.extend(outputs(&b.right, names, yields)?);
            union(types, yields)
        }
        _ => Ok(vec![ty(expr, names)?]),
    }
}
fn union(types: Vec<TypeSpec>, yields: bool) -> Result<Vec<TypeSpec>> {
    if !yields || types.iter().any(|t| !matches!(t, TypeSpec::Named(_))) {
        return Err(invalid("only yielding record unions are supported"));
    }
    Ok(types)
}

fn params(parameters: &ast::Arguments, names: &Imports, method: bool) -> Result<Vec<Param>> {
    if parameters.vararg.is_some() || parameters.kwarg.is_some() {
        return Err(invalid("variadic op arguments are forbidden"));
    }
    let mut args = parameters.posonlyargs.iter().chain(&parameters.args).chain(&parameters.kwonlyargs);
    if method && !args.next().is_some_and(|a| a.def.arg.as_str() == "self") {
        return Err(invalid("missing self parameter"));
    }
    args.map(|arg| {
        let name = arg.def.arg.to_string();
        let annotation =
            arg.def.annotation.as_deref().ok_or_else(|| invalid(format!("missing type for {name}")))?;
        let (expr, stream) = sequence(annotation, false);
        Ok(Param { name, ty: ty(expr, names)?, stream, default: arg.default.is_some() })
    })
    .collect()
}

fn function<'a>(suite: &'a [Stmt], symbol: &str) -> Option<(&'a ast::Arguments, Option<&'a Expr>)> {
    suite.iter().find_map(|s| match s {
        Stmt::FunctionDef(f) if f.name.as_str() == symbol => Some((f.args.as_ref(), f.returns.as_deref())),
        Stmt::AsyncFunctionDef(f) if f.name.as_str() == symbol => {
            Some((f.args.as_ref(), f.returns.as_deref()))
        }
        _ => None,
    })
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
            .map(|f| params(f.0, &names, true))
            .transpose()?
            .unwrap_or_default();
        let call =
            function(&class.body, "__call__").ok_or_else(|| invalid(format!("{symbol} has no __call__")))?;
        (Some(init), call)
    };
    let params = params(f.0, &names, constructor.is_some())?;
    let (ret, yields) =
        sequence(f.1.ok_or_else(|| invalid(format!("missing return type for {symbol}")))?, true);
    let returns = outputs(ret, &names, yields)?;
    Ok(Signature { runtime: Runtime::Python, hash: String::new(), params, constructor, returns, yields })
}
