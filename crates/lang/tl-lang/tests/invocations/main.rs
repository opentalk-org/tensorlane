#[path = "../fixtures/mod.rs"]
mod fixtures;
mod outputs;
use fixtures::no_sql;
use tl_core::Result;
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, InputOrder, InvocationScope, OpKind, OpNode, OutputDelivery,
    TypeSpec,
};
use tl_lang::{Frontend, generate};
use tl_source::InMemoryVfs;

const TABLES: &str = r#"
type Order { user_id:str, amount:float, region:str }
type Payment { user_id:str, amount:float, region:str }
external a: Order
external b: Payment
"#;

fn compile(src: &str, body: &str) -> Result<OpNode> {
    let mut repo = InMemoryVfs::default();
    repo.add("ops/f.py", format!("from typing import Iterator\nfrom ._types import Order, Payment\n{body}"));
    repo.add("main.tlane", format!("from \"ops/f.py\" import f\n{TABLES}\n{src}"));
    for (name, data) in generate(&repo)? {
        repo.add(&name, data);
    }
    let tl_graph::Compilation { graph, names: map } = Frontend::new(no_sql).compile(&repo)?;
    Ok(graph.nodes[&map.tables["main.tlane:out"].row.node].clone())
}

fn call(node: &OpNode) -> &CallSpec {
    let OpKind::Compute { call, .. } = &node.kind else { panic!("expected compute") };
    call
}

fn input(call: &CallSpec, i: usize) -> (&str, Delivery) {
    let Arg::Input { domain, delivery, .. } = &call.args[&format!("pos:{i}")] else { panic!() };
    (domain, *delivery)
}

#[test]
fn keyword_order_and_side_field_names_do_not_change_domains() -> Result<()> {
    let code = "def f(x:list[float], y:Iterator[float])->float: return sum(x)+sum(y)";
    let first = compile("let out=f(x=a.amount,y=b.amount cogroup all)", code)?;
    let reordered = compile("let out=f(y=b.amount,x=a.amount cogroup all)", code)?;
    assert_eq!(first.id, reordered.id);
    let op = compile(
        "type Rate { row:int } let t:Rate=[{row:7}] let out=f(a.amount,broadcast(t))",
        "from ._types import Rate\ndef f(x:float,rates:list[Rate])->float: return x*rates[0].row",
    )?;
    assert_eq!(op.inputs["side:pos:1"].column, None);
    assert_eq!(op.inputs["pos:1.row"].column, Some(0));
    Ok(())
}

#[test]
fn structured_arguments_and_forward_declarations_keep_their_row_domains() -> Result<()> {
    let f = "def f(xs:list[float])->float: return sum(xs)";
    let op = compile("let out=f([a.amount,1.0])", f)?;
    assert_eq!(op.inputs["pos:0.0"].column, Some(1));
    assert!(compile("let out=f([a.amount,b.amount])", f).is_err());
    let f = "def f(x:float)->float: return x";
    for src in [
        "let t=numbers extend { x=f(numbers)} let out=f(t)",
        "let out=f(t) let t=numbers extend { x=f(numbers)}",
    ] {
        assert!(compile(&format!("let numbers=[1.0] {src}"), f).is_err());
    }
    Ok(())
}

#[test]
fn row_preserving_maps_stay_aligned_but_expansion_breaks_alignment() -> Result<()> {
    let source = r#"from "ops/f.py" import transform
        let changed=transform(a.amount)
        let out=f(a.amount,changed)"#;
    let ops = "def transform(x:float)->float: return 2*x\ndef f(x:float,y:float)->float: return x+y";
    let op = compile(source, ops)?;
    assert_eq!(call(&op).scope, InvocationScope::Row);
    let expand = ops.replace("->float: return 2*x", "->Iterator[float]: yield 2*x");
    assert!(compile(source, &expand).is_err());
    let window = source.replace("changed)", "changed, @batch=3)");
    let op = compile(
        &window,
        &ops.replace("x:float,y:float", "x:list[float],y:Iterator[float]").replace("x+y", "sum(x)+sum(y)"),
    )?;
    assert_eq!(input(call(&op), 0).0, input(call(&op), 1).0);
    Ok(())
}

#[test]
fn parameter_kinds_and_output_boundaries_are_checked_before_dispatch() -> Result<()> {
    for (sig, valid, invalid) in
        [("*,x:float", "x=a.amount", "a.amount"), ("x:float,/", "a.amount", "x=a.amount")]
    {
        let body = format!("def f({sig})->float: return x");
        compile(&format!("let out=f({valid})"), &body)?;
        assert!(compile(&format!("let out=f({invalid})"), &body).is_err());
    }
    assert!(compile("let out=f(a)", "def f(x:Order)->Iterator[tuple[Order,Payment]]: ...").is_err());
    assert!(compile("let out=a extend { bad=f(a)}", "def f(x:Order)->Order: return x").is_err());
    let op =
        compile("let (out:Order,other:Payment)=f(a)", "def f(x:Order)->Iterator[Order|Payment]: yield x")?;
    assert_eq!(op.outputs.len(), 2);
    Ok(())
}

#[test]
fn list_cells_and_nested_singleton_inputs_preserve_delivery() -> Result<()> {
    let source = r#"from "ops/f.py" import emit
        let rows=emit(a)
        let out=f(rows)"#;
    let body =
        "def emit(x:Order)->Iterator[list[Order]]: yield [x]\ndef f(xs:list[Order])->int: return len(xs)";
    let op = compile(source, body)?;
    assert_eq!(input(call(&op), 0).1, Delivery::Row);
    assert_eq!(op.id, compile(&source.replace("f(rows)", "f(rows.value)"), body)?.id);

    let source = r#"from "ops/f.py" import total
        let value=total(b.amount group all)
        let out=f([a.amount,value])"#;
    let body =
        "def total(xs:Iterator[float])->float: return sum(xs)\ndef f(xs:list[float])->float: return sum(xs)";
    let op = compile(source, body)?;
    assert!(op.has_side_inputs());
    assert_eq!(op.input_delivery("side:pos:0.1"), Some(Delivery::Value));
    assert_eq!(op.inputs["pos:0.0"].node, op.inputs["row"].node);
    Ok(())
}

#[test]
fn outer_annotation_selects_cardinality_after_scope() -> Result<()> {
    use ComputeShape::*;
    use InvocationScope::*;
    let ranks = Ranks { count: 8, assignment: tl_graph::RankAssignment::RoundRobinV1 };
    let forms = [
        ("", "", InvocationScope::Once, ComputeShape::Once, Source),
        ("a", "x:Order", Row, Map1To1, Expand1ToN),
        ("a.amount,a.region", "x:float,y:str", Row, Map1To1, Expand1ToN),
        ("a group all", "x:list[Order]", Global, Reduce, ManyToMany),
        ("a group all", "x:Iterator[Order]", Global, Reduce, ManyToMany),
        ("a group by a.user_id", "x:list[Order]", Keyed { keys: 1 }, Reduce, ManyToMany),
        ("a group by a.user_id,a.region", "x:Iterator[Order]", Keyed { keys: 2 }, Reduce, ManyToMany),
        ("a.amount, @batch=64", "x:list[float]", Window { keys: 0, count: 64 }, Reduce, ManyToMany),
        (
            "a group by a.region, @batch=64",
            "x:Iterator[Order]",
            Window { keys: 1, count: 64 },
            Reduce,
            ManyToMany,
        ),
        ("a, @ranks=8", "x:Iterator[Order]", ranks, Reduce, ManyToMany),
    ];
    for (args, params, scope, one, many) in forms {
        for (result, expected, output) in [
            ("int: return 1", one, OutputDelivery::Single),
            ("list[int]: return [1]", many, OutputDelivery::List),
            ("Iterator[int]: yield 1", many, OutputDelivery::Iterator),
            ("Iterator[int]: return iter([1])", many, OutputDelivery::Iterator),
            ("Iterator[int]: yield 1; return 42", many, OutputDelivery::Iterator),
        ] {
            let op = compile(&format!("let out=f({args})"), &format!("def f({params})->{result}"))?;
            assert_eq!(call(&op).scope, scope, "{args}");
            assert_eq!(call(&op).output, output);
            assert_eq!(op.outputs[""].last().unwrap().ty, TypeSpec::Int);
            assert!(matches!(op.kind,OpKind::Compute{shape,..} if shape == expected), "{args}");
        }
    }
    Ok(())
}

#[test]
fn independent_collectors_share_a_scope_but_have_distinct_cursors() -> Result<()> {
    for (left, right) in
        [("list", "Iterator"), ("Iterator", "list"), ("list", "list"), ("Iterator", "Iterator")]
    {
        for (keys, clause) in [
            "cogroup all",
            "cogroup by a.user_id==b.user_id",
            "cogroup by a.user_id==b.user_id and a.region==b.region",
        ]
        .into_iter()
        .enumerate()
        {
            let op = compile(
                &format!("let out=f(a.amount,b.amount {clause})"),
                &format!("def f(xs:{left}[float],ys:{right}[float])->float: return sum(xs)-sum(ys)"),
            )?;
            let delivery = |ty| if ty == "list" { Delivery::List } else { Delivery::Iterator };
            assert_eq!(input(call(&op), 0), ("group:0", delivery(left)));
            assert_eq!(input(call(&op), 1), ("group:1", delivery(right)));
            for i in [0, 1] {
                let col = &op.inputs[&format!("pos:{i}")];
                assert_eq!(col.column, Some(1));
                assert_eq!(op.inputs[&format!("group:{i}")].node, col.node);
                for (j, ordinal) in [0, 2].into_iter().take(keys).enumerate() {
                    let key = &op.inputs[&format!("group:{i}.by:{j}")];
                    assert_eq!(key.node, col.node);
                    assert_eq!(key.column, Some(ordinal));
                }
            }
        }
    }
    let whole = compile(
        "let out=f(a,b.amount cogroup by a.user_id==b.user_id)",
        "def f(x:list[Order],y:Iterator[float])->Iterator[float]: yield from y",
    )?;
    assert_eq!(whole.inputs["pos:0.user_id"], whole.inputs["group:0.by:0"]);
    Ok(())
}

#[test]
fn three_domains_require_one_compatible_column_each_per_component() -> Result<()> {
    let source = |clause| {
        format!(
            r#"let c=[{{cid:"z",date:"eu",n:1}}]
        let out=f(a.amount,b.amount,c.n {clause})"#
        )
    };
    let code = "def f(x:list[float], y:Iterator[float], z:list[int])->float: return sum(x)+sum(y)+sum(z)";
    let op =
        compile(&source("cogroup by a.user_id == b.user_id == c.cid and c.date==b.region==a.region"), code)?;
    assert_eq!(call(&op).scope, InvocationScope::Keyed { keys: 2 });
    assert_eq!(op.inputs["group:2.by:1"].column, Some(1));
    for clause in [
        "cogroup by a.user_id==b.user_id",
        "cogroup by a.user_id==b.user_id==c.cid and a.region==b.region",
        "cogroup by a.user_id==b.user_id==a.region",
        "cogroup by a.user_id==b.user_id==c.n",
        "cogroup by a.user_id==b.user_id==c.missing",
        "cogroup by a.user_id>b.user_id==c.cid",
        "cogroup by a.user_id==b.user_id==c.cid or a.region==b.region==c.date",
        "cogroup by a.amount==b.amount==c.n+1",
    ] {
        assert!(compile(&source(clause), code).is_err(), "{clause}");
    }
    Ok(())
}

#[test]
fn aligned_projections_and_side_inputs_preserve_one_domain() -> Result<()> {
    let op = compile(
        "let out=f(a.amount,a.region,broadcast(b.amount),latest(b) group by a.user_id, @batch=4)",
        "def f(x:list[float],y:Iterator[str],rates:list[float],last:Payment)->int: return len(x)",
    )?;
    let spec = call(&op);
    assert_eq!(input(spec, 0).0, input(spec, 1).0);
    assert_eq!(input(spec, 2).1, Delivery::Broadcast);
    assert_eq!(input(spec, 3).1, Delivery::Latest);
    assert_eq!(op.inputs.keys().filter(|s| s.contains(".by:")).count(), 1);
    let op = compile(
        "let out=f(a,broadcast(b),latest(b.amount))",
        "def f(x:Order,rates:list[Payment],last:float)->Iterator[float]: yield x.amount+last",
    )?;
    assert_eq!(call(&op).scope, InvocationScope::Row);
    assert_ne!(op.inputs["row"].node, op.inputs["side:pos:1"].node);
    Ok(())
}

#[test]
fn cells_stay_whole_and_tune_cannot_rekey_a_vectorized_operation() -> Result<()> {
    let scalar = compile("let xs=[[1,2],[3,4]] let out=f(xs)", "def f(x:list[int])->list[int]: return x")?;
    assert_eq!(input(call(&scalar), 0).1, Delivery::Row);
    assert_eq!(scalar.outputs[""][0].ty, TypeSpec::Int);
    let group = compile(
        "let xs=[[1,2],[3,4]] let out=f(xs group all)",
        "def f(x:list[list[int]])->list[int]: return x[0]",
    )?;
    assert_eq!(input(call(&group), 0).1, Delivery::List);
    let batch = |size| {
        compile(
            &format!("let out=f(a.amount) tune f {{batch={size} concurrency=4 replicas=8}}"),
            "def f(x:list[float])->list[list[float]]: return [[v] for v in x]",
        )
    };
    let op = batch(1)?;
    assert_eq!(op.id, batch(64)?.id);
    assert_eq!(op.outputs[""][0].ty, TypeSpec::Float);
    assert_eq!(call(&op).output, OutputDelivery::List);
    assert_eq!(input(call(&op), 0).1, Delivery::Batch);
    let children = compile(
        r#"let out=f(a,@key="user_id") tune f {batch=5}"#,
        "def f(rows:list[Order])->Iterator[tuple[int,Order]]: yield from enumerate(rows)",
    )?;
    assert!(matches!(children.kind, OpKind::Compute { shape: ComputeShape::Expand1ToN, .. }));
    assert_eq!(children.outputs[""][0].name, "user_id");
    Ok(())
}

#[test]
fn semantic_scope_order_and_compound_emitted_key_affect_identity() -> Result<()> {
    let view = |args: &str| {
        compile(
            &format!("type R {{uid:str,r:str}} let out=f(a,scale=2 {args})"),
            "from ._types import R\ndef f(x:Iterator[Order],scale:int)->list[R]: return []",
        )
    };
    let global = view("group all")?;
    let ready = view(r#"group all,@order="ready""#)?;
    assert_eq!(call(&ready).order, InputOrder::Ready);
    assert_ne!(global.id, ready.id);
    assert_eq!(global.id, view(r#"group all,@order="input""#)?.id);
    assert_ne!(view(", @batch=5")?.id, view(", @batch=10")?.id);
    assert_ne!(view(", @ranks=5")?.id, view(", @batch=5")?.id);
    assert_ne!(view(", @ranks=5")?.id, view(", @ranks=6")?.id);
    assert_ne!(view("group by a.region,a.user_id")?.id, view("group by a.user_id,a.region")?.id);
    assert_eq!(view(r#"group by a.region,@key="uid""#)?.id, view(r#"group by a.region,@key=["uid"]"#)?.id);
    assert_ne!(view(r#"group all,@key=["uid","r"]"#)?.id, view(r#"group all,@key=["r","uid"]"#)?.id);
    let renamed = |col: &str| {
        compile(
            &format!(r#"let t=[{{{col}:"uk",n:1}}] let out=f(t.n group by t.{col})"#),
            "def f(xs:Iterator[int])->int: return sum(xs)",
        )
    };
    assert_eq!(renamed("account")?.id, renamed("customer")?.id);
    Ok(())
}

#[test]
fn incompatible_domains_and_delivery_are_rejected() {
    for (args, params) in [
        ("a.amount,b.amount", "x:float,y:float"),
        ("a.amount,b.amount group all", "x:list[float],y:list[float]"),
        ("a.amount,a.amount cogroup all", "x:list[float],y:list[float]"),
        ("a.amount cogroup all", "x:list[float]"),
        ("a.amount,b.amount cogroup all", "x:float,y:list[float]"),
        ("a.amount,b.amount cogroup by a.user_id==b.user_id", "x:float,y:float"),
        ("a.amount,b.amount, @batch=2", "x:list[float],y:list[float]"),
        ("a.amount,b.amount, @ranks=2", "x:list[float],y:Iterator[float]"),
        ("a.amount,b.amount group by a.user_id", "x:list[float],y:list[float]"),
        ("a.amount group by a.absent", "x:list[float]"),
        ("a.amount group by a.region,a.region", "x:list[float]"),
        ("a.amount group by b.region", "x:list[float]"),
        ("a.amount group by a.region, @ranks=8", "x:list[float]"),
        ("a.amount, @ranks=2, @batch=2", "x:list[float]"),
        ("a.amount group all", "x:float"),
        ("a.amount group by a.region", "x:float"),
        ("a.amount", "x:Iterator[float]"),
        ("a.amount,broadcast(b.amount)", "x:float,y:float"),
        ("a.amount,latest(b.amount)", "x:float,y:list[float]"),
        ("a.amount, @batch=0", "x:list[float]"),
        ("a.amount, @ranks=-1", "x:list[float]"),
        ("a.amount,by=[]", "x:list[float]"),
        ("a.amount group all,@order=\"bad\"", "x:list[float]"),
    ] {
        assert!(
            compile(&format!("let out=f({args})"), &format!("def f({params})->Iterator[int]: yield 1"))
                .is_err(),
            "{args}"
        );
    }
}

#[test]
fn incompatible_batch_and_output_identities_are_rejected() {
    for (src, body) in [
        ("let out=f(a.amount) tune f {batch=4}", "def f(x:float)->float: return x"),
        ("let out=f(a.amount)", "def f(x:list[float])->list[float]: return x"),
        ("let out=f(a.amount) tune f {batch=4}", "def f(x:list[float])->int: return 1"),
        ("let out=f(a.amount) tune f {batch=4}", "def f(x:list[float])->Iterator[int]: yield 1"),
        ("let out=f(a.amount group all) tune f {batch=4}", "def f(x:list[float])->list[float]: return x"),
        ("let out=f(a,@key=\"user_id\")", "def f(x:Order)->Order: return x"),
        ("let out=f(a,@key=\"missing\")", "def f(x:Order)->Iterator[Order]: yield x"),
        ("let out=f(a)", "def f(x:Order)->Order: yield x"),
        ("let out=f(a,@key=[])", "def f(x:Order)->list[Order]: return [x]"),
        (r#"let out=f(a,@key=["user_id","user_id"])"#, "def f(x:Order)->list[Order]: return [x]"),
        (r#"let out=f(a,@key=["user_id","no"])"#, "def f(x:Order)->list[Order]: return [x]"),
    ] {
        assert!(compile(src, body).is_err(), "{src} {body}");
    }
}

#[test]
fn identical_input_data_does_not_prove_alignment() -> Result<()> {
    let both = "let l=[{id:1,x:2},{id:2,x:3}] let r=[{uid:1,y:2},{uid:2,y:3}]";
    let row = "def f(x:int, y:int)->int: return x + y";
    assert!(compile(&format!("{both} let out=f(l.x,r.y)"), row).is_err());
    compile(&format!("{both} let z=l let out=f(l.x,z.x)"), row)?;
    let op = compile(
        &format!("{both} let out=f(l.x,r.y cogroup by l.id==r.uid)"),
        "def f(x:list[int], y:list[int])->int: return sum(x)+sum(y)",
    )?;
    assert_ne!(input(call(&op), 0).0, input(call(&op), 1).0);
    Ok(())
}

#[test]
fn generated_union_ports_accept_materialized_emissions() -> Result<()> {
    let code = "from ._types import Event\ndef f(x:Order)->list[Event]: return [x]";
    let op = compile("type Event=Order|Payment let (out:Order,other:Payment)=f(a)", code)?;
    assert_eq!(call(&op).output, OutputDelivery::List);
    assert_eq!(op.outputs.keys().collect::<Vec<_>>(), ["Order", "Payment"]);
    Ok(())
}
