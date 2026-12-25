//! Static contracts shared by both leaf languages. Expected scopes, bindings,
//! and schemas come from the language tables, independently of worker code.
#[path = "../fixtures/mod.rs"]
mod fixtures;
mod inputs;

use tl_core::Result;
use tl_graph::{
    Arg, CallSpec, Compilation, ComputeShape, Delivery, InputOrder, InvocationScope, OpKind, OpNode,
    OutputDelivery, Projection, RankAssignment, Runtime, TypeSpec,
};
use tl_lang::{Frontend, generate};
use tl_source::InMemoryVfs;

const BOTH: [Runtime; 2] = [Runtime::Python, Runtime::Rust];

fn compile(runtime: Runtime, leaves: &str, imports: &str, source: &str) -> Result<Compilation> {
    let (path, header) = match runtime {
        Runtime::Python => ("ops/f.py", "from typing import Iterator\nfrom ._types import A, B, Event"),
        Runtime::Rust => ("ops/src/lib.rs", "mod types; use types::{A,B,Event};"),
    };
    let mut repo = InMemoryVfs::default();
    repo.add(path, format!("{header}\n{leaves}"));
    repo.add(
        "main.tlane",
        format!(
            r#"from "{path}" import {imports}
               type A {{ id:int }} type B {{ id:int }} type Event=A|B
               external a:{{ x:int, k:int, day:int, optional:int? }}
               external b:{{ y:int, uid:int, d:int }}
               external c:{{ z:int, customer:int, date:int }}
               {source}"#
        ),
    );
    for (path, value) in generate(&repo)? {
        repo.add(&path, value);
    }
    Frontend::new(fixtures::no_sql).compile(&repo)
}

fn node<'a>(c: &'a Compilation, name: &str) -> &'a OpNode {
    &c.graph.nodes[&c.names.tables[&format!("main.tlane:{name}")].row.node]
}

fn call(node: &OpNode, runtime: Runtime) -> &CallSpec {
    let OpKind::Compute { call, runtime: actual, .. } = &node.kind else { panic!("expected compute") };
    assert_eq!(*actual, runtime);
    call
}

#[test]
fn single_output_matrix_covers_each_cardinality_and_collection() -> Result<()> {
    use ComputeShape::{Expand1ToN, ManyToMany, Map1To1, Reduce, Source};
    use InvocationScope::{Global, Keyed, Once, Ranks, Row, Window};
    use OutputDelivery::{Iterator, List, Single};
    let ranks = Ranks { count: 8, assignment: RankAssignment::RoundRobinV1 };
    let forms = [
        ("", "", "", Once, ComputeShape::Once, Source),
        ("a.x", "x:int", "x:i64", Row, Map1To1, Expand1ToN),
        ("a.x,a.day", "x:int,y:int", "x:i64,y:i64", Row, Map1To1, Expand1ToN),
        ("a.x group all", "x:list[int]", "x:Vec<i64>", Global, Reduce, ManyToMany),
        ("a.x group all", "x:Iterator[int]", "x:impl Iterator<Item=i64>", Global, Reduce, ManyToMany),
        (
            "a.x,a.day group by a.k",
            "x:list[int],y:Iterator[int]",
            "x:Vec<i64>,y:impl Iterator<Item=i64>",
            Keyed { keys: 1 },
            Reduce,
            ManyToMany,
        ),
        ("a.x group by a.k,a.day", "x:list[int]", "x:Vec<i64>", Keyed { keys: 2 }, Reduce, ManyToMany),
        (
            "a.x,b.y cogroup all",
            "x:Iterator[int],y:list[int]",
            "x:impl Iterator<Item=i64>,y:Vec<i64>",
            Global,
            Reduce,
            ManyToMany,
        ),
        (
            "a.x,b.y cogroup by a.k==b.uid",
            "x:list[int],y:Iterator[int]",
            "x:Vec<i64>,y:impl Iterator<Item=i64>",
            Keyed { keys: 1 },
            Reduce,
            ManyToMany,
        ),
        ("a.x,@batch=5", "x:list[int]", "x:Vec<i64>", Window { keys: 0, count: 5 }, Reduce, ManyToMany),
        (
            "a.x group by a.k,@batch=5",
            "x:list[int]",
            "x:Vec<i64>",
            Window { keys: 1, count: 5 },
            Reduce,
            ManyToMany,
        ),
        ("a.x,@ranks=8", "x:Iterator[int]", "x:impl Iterator<Item=i64>", ranks, Reduce, ManyToMany),
    ];
    for (args, py, rs, scope, single, many) in forms {
        for (py_result, rs_result, expected, delivery) in [
            ("int: return 1", "i64 {1}", single, Single),
            ("list[int]: return [1]", "Vec<i64> {vec![1]}", many, List),
            ("Iterator[int]: yield 1", "impl Iterator<Item=i64> {std::iter::once(1)}", many, Iterator),
        ] {
            for runtime in BOTH {
                let body = match runtime {
                    Runtime::Python => format!("def f({py})->{py_result}"),
                    Runtime::Rust => format!("pub fn f({rs})->{rs_result}"),
                };
                let source = format!("let out=f({args})");
                let c = compile(runtime, &body, "f", &source)?;
                let op = node(&c, "out");
                let spec = call(op, runtime);
                assert_eq!(spec.scope, scope, "{body} {source}");
                assert_eq!(spec.output, delivery, "{body} {source}");
                assert_eq!(op.outputs[""].last().unwrap().ty, TypeSpec::Int);
                assert!(matches!(op.kind,OpKind::Compute{shape,..} if shape == expected), "{body} {source}");
            }
        }
    }
    Ok(())
}

#[test]
fn composite_cogroup_keeps_leftmost_names_and_independent_delivery() -> Result<()> {
    for runtime in BOTH {
        let body = match runtime {
            Runtime::Python => {
                "def f(x:list[int], y:Iterator[int], z:list[int])->tuple[int,int]: return (sum(x)+sum(y),sum(z))"
            }
            Runtime::Rust => {
                "pub fn f(x:Vec<i64>, y:impl Iterator<Item=i64>, z:Vec<i64>)->(i64,i64) { (x.into_iter().chain(y).sum(),z.into_iter().sum()) }"
            }
        };
        let source = r#"let (left,right)=f(a.x,b.y,c.z cogroup by
                c.customer==a.k==b.uid and b.d==c.date==a.day, @order="ready")"#;
        let c = compile(runtime, body, "f", source)?;
        let op = node(&c, "left");
        let spec = call(op, runtime);
        assert_eq!(spec.scope, InvocationScope::Keyed { keys: 2 });
        assert_eq!(spec.order, InputOrder::Ready);
        assert_eq!(spec.args.len(), 3);
        for (index, (table, delivery)) in
            [("a", Delivery::List), ("b", Delivery::Iterator), ("c", Delivery::List)].into_iter().enumerate()
        {
            let slot = format!("pos:{index}");
            let Arg::Input { domain, delivery: actual, .. } = &spec.args[&slot] else {
                panic!("expected input")
            };
            assert_eq!(actual, &delivery);
            assert_eq!(domain, &format!("group:{index}"));
            let root = &node(&c, table).id;
            for (position, name) in
                [slot, format!("{domain}.by:0"), format!("{domain}.by:1")].into_iter().enumerate()
            {
                let input = &op.inputs[&name];
                assert_eq!(&input.node, root);
                assert_eq!(input.column, Some(position));
            }
        }
        for (name, port) in [("left", "0"), ("right", "1")] {
            let binding = &c.names.tables[&format!("main.tlane:{name}")];
            assert_eq!(binding.row.node, op.id);
            assert_eq!(binding.row.port.as_deref(), Some(port));
            assert_eq!(
                binding.schema.iter().map(|field| field.name.as_str()).collect::<Vec<_>>(),
                ["customer", "d", "value"]
            );
        }
        for invalid in [
            source.replace("==a.k", ""),
            source.replace("c.date", "a.day"),
            source.replace("a.k", "a.optional"),
        ] {
            assert!(compile(runtime, body, "f", &invalid).is_err(), "{invalid}");
        }
    }
    Ok(())
}

#[test]
fn union_input_preserves_a_known_generated_return_type() -> Result<()> {
    for runtime in BOTH {
        let body = match runtime {
            Runtime::Python => "def make(x:int)->B: return B(x)\ndef read(x:Event)->int: return x.id",
            Runtime::Rust => {
                "pub fn make(x:i64)->B { B{id:x} }
              pub fn read(x:Event)->i64 {match x {Event::A(a)=>a.id, Event::B(b)=>b.id}}"
            }
        };
        let c = compile(runtime, body, "make, read", "let produced=make(a.x) let out=read(produced)")?;
        let spec = call(node(&c, "out"), runtime);
        let Arg::Input { value: Projection::Record(tag, _), .. } = &spec.args["pos:0"] else {
            panic!("expected a record")
        };
        assert_eq!(tag, "B");
        let invalid = "external unknown: {id:int} let out=read(unknown)";
        let error = compile(runtime, body, "make, read", invalid).expect_err(invalid);
        assert!(error.to_string().contains("unambiguous"), "{error}");
    }
    Ok(())
}

#[test]
fn tuple_and_union_outputs_keep_delivery_and_binding_identity() -> Result<()> {
    use OutputDelivery::{Independent, Iterator, List, Single};
    let python = r#"
def pair(x:int)->tuple[int,int]: return (x,-x)
def split(x:int)->tuple[list[int],list[int]]: return ([x],[])
def pairs(x:int)->list[tuple[int,int]]: return [(x,-x)]
def yield_pairs(x:int)->Iterator[tuple[int,int]]: yield (x,-x)
def nested(x:int)->tuple[list[int],int]: return ([x],x)
def cells(x:int)->list[tuple[list[int],list[int]]]: return [([x],[])]
def one(x:int)->Event: return B(x)
def many(x:int)->list[Event]: return [A(x), B(-x)]
def route(x:int)->Iterator[Event]: yield A(x)"#;
    let rust = r#"
pub fn pair(x:i64)->(i64,i64){(x,-x)}
pub fn split(x:i64)->(Vec<i64>,Vec<i64>){(vec![x],vec![])}
pub fn pairs(x:i64)->Vec<(i64,i64)>{vec![(x,-x)]}
pub fn yield_pairs(x:i64)->impl Iterator<Item=(i64,i64)>{std::iter::once((x,-x))}
pub fn nested(x:i64)->(Vec<i64>,i64){(vec![x],x)}
pub fn cells(x:i64)->Vec<(Vec<i64>,Vec<i64>)>{vec![(vec![x],vec![])]}
pub fn one(x:i64)->Event {Event::B(B{id:x})}
pub fn many(x:i64)->Vec<Event>{vec![Event::A(A{id:x}), Event::B(B{id:-x})]}
pub fn route(x:i64)->impl Iterator<Item=Event>{std::iter::once(Event::A(A{id:x}))}"#;
    let source = r#"
        let (p0,p1)=pair(a.x)
        let (s0,s1)=split(a.x)
        let (l0,l1)=pairs(a.x)
        let (i0,i1)=yield_pairs(a.x)
        let (n0,n1)=nested(a.x)
        let (c0,c1)=cells(a.x)
        let (one_b:B,one_a:A)=one(a.x)
        let (many_b:B,many_a:A)=many(a.x,@key="id")
        let (route_b:B,route_a:A)=route(a.x,@key="id")
    "#;
    let names = "pair,split,pairs,yield_pairs,nested,cells,one,many,route";
    for (runtime, body) in [(Runtime::Python, python), (Runtime::Rust, rust)] {
        let c = compile(runtime, body, names, source)?;
        let scalar = TypeSpec::Int;
        let cell = TypeSpec::List(Box::new(TypeSpec::Int));
        for (binding, mode, first, second) in [
            ("p", Single, &scalar, &scalar),
            ("s", Independent, &scalar, &scalar),
            ("l", List, &scalar, &scalar),
            ("i", Iterator, &scalar, &scalar),
            ("n", Single, &cell, &scalar),
            ("c", List, &cell, &cell),
        ] {
            let left = &c.names.tables[&format!("main.tlane:{binding}0")];
            let right = &c.names.tables[&format!("main.tlane:{binding}1")];
            assert_eq!(left.row.node, right.row.node);
            assert_eq!(left.row.port.as_deref(), Some("0"));
            assert_eq!(right.row.port.as_deref(), Some("1"));
            assert_eq!(&left.schema[0].ty, first);
            assert_eq!(&right.schema[0].ty, second);
            assert_eq!(call(&c.graph.nodes[&left.row.node], runtime).output, mode);
        }
        for (name, mode) in [("one", Single), ("many", List), ("route", Iterator)] {
            let left = &c.names.tables[&format!("main.tlane:{name}_a")];
            let right = &c.names.tables[&format!("main.tlane:{name}_b")];
            assert_eq!(left.row.node, right.row.node);
            assert_eq!(left.row.port.as_deref(), Some("A"));
            assert_eq!(right.row.port.as_deref(), Some("B"));
            let spec = call(&c.graph.nodes[&left.row.node], runtime);
            assert_eq!(spec.output, mode);
            if mode != Single {
                assert_eq!(spec.key, ["id"]);
            }
        }
        let invalid = "let (x:A,y:A)=one(a.x)";
        assert!(compile(runtime, body, names, invalid).is_err());
    }
    Ok(())
}

#[test]
fn vector_outputs_remove_one_envelope_and_require_a_parent_for_each_yield() -> Result<()> {
    let python = r#"
def doubled(x:list[int])->list[int]: return [2*i for i in x]
def expand(x:list[int])->list[list[int]]: return [[i]*i for i in x]
def children(x:list[int])->Iterator[tuple[int,int]]: yield from enumerate(x)
def untagged(x:list[int])->Iterator[int]: yield from x
def wrong(x:list[int])->Iterator[tuple[float,int]]: yield (0.0,x[0])"#;
    let rust = r#"
pub fn doubled(x:Vec<i64>)->Vec<i64>{x.into_iter().map(|n|2*n).collect()}
pub fn expand(x:Vec<i64>)->Vec<Vec<i64>>{x.into_iter().map(|n|vec![n;n as usize]).collect()}
pub fn children(x:Vec<i64>)->impl Iterator<Item=(i64,i64)>{(0..).zip(x)}
pub fn untagged(x:Vec<i64>)->impl Iterator<Item=i64>{x.into_iter()}
pub fn wrong(x:Vec<i64>)->impl Iterator<Item=(f64,i64)>{std::iter::once((0.0,x[0]))}"#;
    let source = "let mapped=doubled(a.x,@batch<=1)
         let lists=expand(a.x,@batch<=1)
         let generated=children(a.x,@batch<=1)";
    let names = "doubled,expand,children,untagged,wrong";
    for (runtime, body) in [(Runtime::Python, python), (Runtime::Rust, rust)] {
        let c = compile(runtime, body, names, source)?;
        let wide = compile(runtime, body, names, &source.replace("<=1", "<=64"))?;
        for (name, mode) in [
            ("mapped", OutputDelivery::Single),
            ("lists", OutputDelivery::List),
            ("generated", OutputDelivery::Iterator),
        ] {
            let op = node(&c, name);
            let spec = call(op, runtime);
            assert_eq!(op.id, node(&wide, name).id);
            assert_eq!(spec.scope, InvocationScope::Row);
            assert_eq!(spec.output, mode);
            assert!(matches!(spec.args["pos:0"], Arg::Input { delivery: Delivery::Batch, .. }));
            assert_eq!(op.outputs[""][0].ty, TypeSpec::Int);
        }
        for invalid in ["untagged", "wrong"] {
            let source = format!("let out={invalid}(a.x,@batch<=4)");
            let error = compile(runtime, body, names, &source).expect_err(&source);
            assert!(error.to_string().contains("parent"), "{error}");
        }
    }
    Ok(())
}

#[test]
fn shared_arguments_add_no_grouping_domains() -> Result<()> {
    let python = r#"
def row(x:int,rates:list[int],last:int,scale:int)->int: return scale*x+last+sum(rates)
def group_sum(x:Iterator[int],rates:list[int],last:int,scale:int)->int: return row(sum(x),rates,last,scale)
def joint(x:list[A],y:Iterator[int])->int: return len(x)+sum(y)"#;
    let rust = r#"
pub fn row(x:i64,rates:Vec<i64>,last:i64,scale:i64)->i64 {scale*x+last+rates.into_iter().sum::<i64>()}
pub fn group_sum(x:impl Iterator<Item=i64>,rates:Vec<i64>,last:i64,scale:i64)->i64 {row(x.sum(),rates,last,scale)}
pub fn joint(x:Vec<A>,y:impl Iterator<Item=i64>)->i64 {x.len() as i64+y.sum::<i64>()}"#;
    let source = "let factor=3
         let plain=row(a.x,broadcast(b.y),latest(c.z),factor)
         let grouped=group_sum(a.x,broadcast(b.y),latest(c.z),factor group by a.k)
         external records:A
         let combined=joint(records,b.y cogroup by records.id==b.uid)";
    for (runtime, body) in [(Runtime::Python, python), (Runtime::Rust, rust)] {
        let c = compile(runtime, body, "row,group_sum,joint", source)?;
        for (name, scope) in
            [("plain", InvocationScope::Row), ("grouped", InvocationScope::Keyed { keys: 1 })]
        {
            let spec = call(node(&c, name), runtime);
            assert_eq!(spec.scope, scope);
            for (slot, expected) in
                [("pos:1", Delivery::Broadcast), ("pos:2", Delivery::Latest), ("pos:3", Delivery::Value)]
            {
                let Arg::Input { delivery, domain, .. } = &spec.args[slot] else {
                    panic!("expected side input")
                };
                assert_eq!(*delivery, expected);
                assert_eq!(domain, &format!("side:{slot}"));
            }
        }
        let op = node(&c, "combined");
        assert_eq!(op.inputs["pos:0.id"], op.inputs["group:0.by:0"]);
        assert_eq!(op.inputs["pos:1"].column, Some(0));
        assert_eq!(op.inputs["group:1.by:0"].column, Some(1));
    }
    Ok(())
}

#[test]
fn list_cells_and_explicit_pairs_keep_their_boundaries() -> Result<()> {
    let python = "def cells(xs:Iterator[list[int]])->Iterator[list[int]]: yield from xs
def add(pair:tuple[int,int])->int: return sum(pair)";
    let rust = "pub fn cells(xs:impl Iterator<Item=Vec<i64>>)->impl Iterator<Item=Vec<i64>>{xs}
pub fn add(pair:(i64,i64))->i64{pair.0+pair.1}";
    let source = "let rows=[[1,2],[3,4]] let out=cells(rows group all) let total=add((a.x,a.day))";
    for (runtime, body) in [(Runtime::Python, python), (Runtime::Rust, rust)] {
        let c = compile(runtime, body, "cells,add", source)?;
        let op = node(&c, "out");
        let spec = call(op, runtime);
        assert!(matches!(spec.args["pos:0"], Arg::Input { delivery: Delivery::Iterator, .. }));
        assert_eq!(spec.output, OutputDelivery::Iterator);
        assert_eq!(op.outputs[""][0].ty, TypeSpec::List(Box::new(TypeSpec::Int)));
        let total = node(&c, "total");
        assert!(matches!(call(total, runtime).args["pos:0"], Arg::Tuple(_)));
        assert_eq!(total.inputs["pos:0.0"].column, Some(0));
        assert_eq!(total.inputs["pos:0.1"].column, Some(2));
        for invalid in
            [source.replace("a.day", "b.y"), source.replace("group all", "group all, @key=\"value\"")]
        {
            assert!(compile(runtime, body, "cells,add", &invalid).is_err(), "{invalid}");
        }
    }
    Ok(())
}
