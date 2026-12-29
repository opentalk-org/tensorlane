//! Public methods of actor classes, read from the source without running it.
use rustpython_ast::{self as ast, Constant, Expr, Stmt, UnaryOp, Visitor};
use serde_json::{Number, Value};
use tl_core::{Map, Result, Set};

use super::{Passing, Sources};

/// Methods that belong to the worker.
const OWN: [&str; 3] = ["stop", "state_dict", "load_state_dict"];
/// Decorators that make something else than a method of the actor.
const UNBOUND: [&str; 3] = ["staticmethod", "classmethod", "property"];

/// A method that a client may call.
#[derive(Clone, Debug)]
pub struct ActorMethod {
    pub params: Vec<ActorParam>,
    /// It is a generator, so its results come one by one.
    pub yields: bool,
}

#[derive(Clone, Debug)]
pub struct ActorParam {
    pub name: String,
    pub passing: Passing,
    /// It takes all arguments that no other parameter has: `*args` or `**kwargs`.
    pub rest: bool,
    /// The annotation as text, or nothing.
    pub ty: String,
    /// The default. One that JSON cannot show is null.
    pub default: Option<Value>,
}

/// The methods of the class `symbol` in `file`, also those of its bases in the same file. The worker offers the
/// same ones.
pub fn actor_methods(sources: &Sources<'_>, file: &str, symbol: &str) -> Result<Map<String, ActorMethod>> {
    let classes = sources.python(file)?.suite.iter().filter_map(|stmt| match stmt {
        Stmt::ClassDef(class) => Some((class.name.as_str(), class)),
        _ => None,
    });
    let mut found = Map::new();
    collect(&classes.collect(), symbol, &mut Set::new(), &mut found);
    Ok(found)
}

fn collect<'a>(
    classes: &Map<&str, &'a ast::StmtClassDef>,
    name: &'a str,
    above: &mut Set<&'a str>,
    found: &mut Map<String, ActorMethod>,
) {
    let Some(class) = classes.get(name) else { return };
    if !above.insert(name) {
        return;
    }
    // The first base wins, so it comes last.
    for base in class.bases.iter().rev() {
        if let Expr::Name(base) = base {
            collect(classes, base.id.as_str(), above, found);
        }
    }
    above.remove(name);
    for stmt in &class.body {
        let (name, args, body, decorators) = match stmt {
            Stmt::FunctionDef(f) => (&f.name, &f.args, &f.body, &f.decorator_list),
            Stmt::AsyncFunctionDef(f) => (&f.name, &f.args, &f.body, &f.decorator_list),
            _ => continue,
        };
        if name.starts_with('_') || OWN.contains(&name.as_str()) {
            continue;
        }
        let unbound = |by: &Expr| matches!(by, Expr::Name(by) if UNBOUND.contains(&by.id.as_str()));
        if decorators.iter().any(unbound) {
            // It still hides a method of a base.
            found.remove(name.as_str());
            continue;
        }
        let mut yields = Yields(false);
        body.iter().for_each(|stmt| yields.visit_stmt(stmt.clone()));
        found.insert(name.to_string(), ActorMethod { params: params(args), yields: yields.0 });
    }
}

/// The parameters without the first one, which is the actor.
fn params(args: &ast::Arguments) -> Vec<ActorParam> {
    let param = |arg: &ast::Arg, passing, rest, default: Option<&Expr>| ActorParam {
        name: arg.arg.to_string(),
        passing,
        rest,
        ty: arg.annotation.as_ref().map(ToString::to_string).unwrap_or_default(),
        default: default.map(|value| literal(value).unwrap_or(Value::Null)),
    };
    let listed = |args: &[ast::ArgWithDefault], passing: Passing| -> Vec<_> {
        args.iter().map(|arg| param(&arg.def, passing, false, arg.default.as_deref())).collect()
    };
    let mut found = listed(&args.posonlyargs, Passing::Positional);
    found.extend(listed(&args.args, Passing::Either));
    found.drain(..1.min(found.len()));
    found.extend(args.vararg.iter().map(|arg| param(arg, Passing::Positional, true, None)));
    found.extend(listed(&args.kwonlyargs, Passing::Keyword));
    found.extend(args.kwarg.iter().map(|arg| param(arg, Passing::Keyword, true, None)));
    found
}

/// The value of a literal as Python writes it in JSON, if it can.
fn literal(value: &Expr) -> Option<Value> {
    let all = |items: &[Expr]| items.iter().map(literal).collect::<Option<Vec<_>>>().map(Value::Array);
    match value {
        Expr::Constant(constant) => match &constant.value {
            Constant::None => Some(Value::Null),
            Constant::Bool(value) => Some(Value::Bool(*value)),
            Constant::Str(value) => Some(Value::String(value.clone())),
            Constant::Int(value) => serde_json::from_str(&value.to_string()).ok(),
            Constant::Float(value) => Number::from_f64(*value).map(Value::Number),
            _ => None,
        },
        Expr::UnaryOp(ast::ExprUnaryOp { op: UnaryOp::USub, operand, .. }) => match literal(operand)? {
            Value::Number(number) => serde_json::from_str(&format!("-{number}")).ok(),
            _ => None,
        },
        Expr::List(list) => all(&list.elts),
        Expr::Tuple(tuple) => all(&tuple.elts),
        Expr::Dict(dict) => {
            let entry = |(key, value): (&Option<Expr>, &Expr)| match literal(key.as_ref()?)? {
                Value::String(key) => Some((key, literal(value)?)),
                _ => None,
            };
            dict.keys.iter().zip(&dict.values).map(entry).collect::<Option<_>>().map(Value::Object)
        }
        _ => None,
    }
}

/// Whether a function itself has a yield, not one that is nested in it.
struct Yields(bool);

impl Visitor for Yields {
    fn visit_expr_yield(&mut self, _: ast::ExprYield) {
        self.0 = true;
    }
    fn visit_expr_yield_from(&mut self, _: ast::ExprYieldFrom) {
        self.0 = true;
    }
    fn visit_expr_lambda(&mut self, _: ast::ExprLambda) {}
    fn visit_stmt_function_def(&mut self, _: ast::StmtFunctionDef) {}
    fn visit_stmt_async_function_def(&mut self, _: ast::StmtAsyncFunctionDef) {}
    fn visit_stmt_class_def(&mut self, _: ast::StmtClassDef) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tl_source::InMemoryVfs;

    fn methods(text: &str, symbol: &str) -> Map<String, ActorMethod> {
        let mut vfs = InMemoryVfs::default();
        vfs.add("a.py", text);
        actor_methods(&Sources::new(&vfs).unwrap(), "a.py", symbol).unwrap()
    }

    #[test]
    fn a_method_shows_its_parameters_and_defaults() {
        let found = methods(
            "class A:\n    def __init__(self, n): ...\n    def _hidden(self): ...\n    def __call__(self): ...\n    def state_dict(self): ...\n    async def run(self, x: list[int], /, y: str = 'a', *rest, z=-1, w={'k': [1.5, None]}, v=f(), **more): ...\n    @staticmethod\n    def free(x): ...\n",
            "A",
        );
        assert_eq!(found.keys().collect::<Vec<_>>(), ["run"]);
        let shown = |name: &str| -> Vec<_> {
            let params = found[name].params.iter();
            params.map(|p| (p.name.clone(), p.ty.clone(), p.rest, p.default.clone())).collect()
        };
        let param = |name: &str, ty: &str, rest, default| (name.to_owned(), ty.to_owned(), rest, default);
        assert_eq!(
            shown("run"),
            [
                param("x", "list[int]", false, None),
                param("y", "str", false, Some(json!("a"))),
                param("rest", "", true, None),
                param("z", "", false, Some(json!(-1))),
                param("w", "", false, Some(json!({"k": [1.5, null]}))),
                param("v", "", false, Some(json!(null))),
                param("more", "", true, None),
            ]
        );
    }

    #[test]
    fn only_an_own_yield_makes_a_generator() {
        let found = methods(
            "class A:\n    def own(self):\n        if True:\n            x = yield 1\n    def nested(self):\n        def inner():\n            yield 1\n        return list(inner())\n    def other(self):\n        return lambda: (yield)\n",
            "A",
        );
        assert_eq!(found.values().map(|method| method.yields).collect::<Vec<_>>(), [false, false, true]);
    }

    #[test]
    fn bases_give_their_methods_in_the_order_of_python() {
        let found = methods(
            "class A:\n    def f(self, a): ...\n    def g(self, a): ...\nclass B:\n    def f(self, b): ...\n    def h(self, b): ...\nclass C(A, B, C):\n    def g(self, c): ...\n",
            "C",
        );
        let first = |name: &str| found[name].params[0].name.clone();
        assert_eq!([first("f"), first("g"), first("h")], ["a", "c", "b"]);
        assert!(methods("x = 1", "Gone").is_empty());
        let hidden = methods(
            "class A:\n    def f(self): ...\nclass B(A):\n    @property\n    def f(self): ...\n",
            "B",
        );
        assert!(hidden.is_empty());
    }
}
