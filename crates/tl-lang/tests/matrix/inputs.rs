//! Exercise the concrete record calls in the scope table. One source snapshot
//! per worker language covers all compatible valid calls in each test.
use super::{BOTH, call, compile, node};
use tl_core::Result;
use tl_graph::{
    Arg, Compilation, ComputeShape, Delivery, InvocationScope, OpKind, OutputDelivery, Projection,
    RankAssignment, Runtime, TypeSpec,
};

const ROOTS: &str = "
    type Order { id:int day:int amount:int }
    type Payment { uid:int date:int paid:int }
    type Customer { customer:int credit:int }
    external orders:Order
    external payments:Payment
    external customers:Customer";

fn records(runtime: Runtime, leaves: &str, imports: &str, bindings: &str) -> Result<Compilation> {
    let uses = match runtime {
        Runtime::Python => "from ._types import Order, Payment, Customer",
        Runtime::Rust => "use types::{Order,Payment,Customer};",
    };
    compile(runtime, &format!("{uses}\n{leaves}"), imports, &format!("{ROOTS}\n{bindings}"))
}

fn projection(
    c: &Compilation,
    runtime: Runtime,
    output: &str,
    index: usize,
    table: &str,
    delivery: Delivery,
) {
    let (ty, fields) = match table {
        "orders" => ("Order", &["id", "day", "amount"][..]),
        "payments" => ("Payment", &["uid", "date", "paid"][..]),
        "customers" => ("Customer", &["customer", "credit"][..]),
        _ => panic!("unexpected source"),
    };
    let slot = format!("pos:{index}");
    let op = node(c, output);
    let Arg::Input { value: Projection::Record(record, columns), domain, delivery: actual } =
        &call(op, runtime).args[&slot]
    else {
        panic!("{slot} in {output} must be a projected record")
    };
    assert_eq!(record, ty);
    assert_eq!(*actual, delivery);
    let expected = match delivery {
        Delivery::Row | Delivery::Batch => "row".into(),
        Delivery::List | Delivery::Iterator => format!("group:{index}"),
        Delivery::Broadcast | Delivery::Latest => format!("side:{slot}"),
        Delivery::Value => panic!("external tables are never singleton constants"),
    };
    assert_eq!(domain, &expected);
    let source = &c.names.tables[&format!("main.tlane:{table}")];
    assert_eq!(op.inputs[domain], source.row);
    assert_eq!(columns.len(), fields.len());
    for (ordinal, field) in fields.iter().enumerate() {
        let field_slot = format!("{slot}.{field}");
        assert_eq!(columns[*field], field_slot);
        assert_eq!(op.inputs[&field_slot], source.columns[*field]);
        assert_eq!(op.inputs[&field_slot].column, Some(ordinal));
    }
}

#[test]
fn record_rows_collections_windows_and_ranks() -> Result<()> {
    use Delivery::{Batch, Iterator, List};
    use InvocationScope::{Keyed, Ranks, Row, Window};
    let python = "
def one(x:Order)->int: return x.amount
def collect(x:list[Order])->int: return len(x)
def stream_total(x:Iterator[Order])->int: return sum(row.amount for row in x)
def vector(x:list[Order])->list[int]: return [row.amount for row in x]";
    let rust = "
pub fn one(x:Order)->i64 {x.amount}
pub fn collect(x:Vec<Order>)->i64 {x.len() as i64}
pub fn stream_total(x:impl Iterator<Item=Order>)->i64 {x.map(|row| row.amount).sum()}
pub fn vector(x:Vec<Order>)->Vec<i64> {x.into_iter().map(one).collect()}";
    let forms = [
        ("one(orders)", Delivery::Row, Row, ComputeShape::Map1To1),
        ("collect(orders group by orders.id,orders.day)", List, Keyed { keys: 2 }, ComputeShape::Reduce),
        ("stream_total(orders,@batch=5)", Iterator, Window { keys: 0, count: 5 }, ComputeShape::Reduce),
        (
            "collect(orders group by orders.id,@batch=5)",
            List,
            Window { keys: 1, count: 5 },
            ComputeShape::Reduce,
        ),
        ("vector(orders,@batch<=10)", Batch, Row, ComputeShape::Map1To1),
        (
            "stream_total(orders,@ranks=8)",
            Iterator,
            Ranks { count: 8, assignment: RankAssignment::RoundRobinV1 },
            ComputeShape::Reduce,
        ),
    ];
    let bindings =
        forms.iter().enumerate().map(|(i, (expr, ..))| format!("let out{i}={expr}\n")).collect::<String>();
    for (runtime, body) in [(Runtime::Python, python), (Runtime::Rust, rust)] {
        let c = records(runtime, body, "one,collect,stream_total,vector", &bindings)?;
        for (i, (expr, delivery, scope, cardinality)) in forms.iter().enumerate() {
            let name = format!("out{i}");
            let op = node(&c, &name);
            let spec = call(op, runtime);
            projection(&c, runtime, &name, 0, "orders", *delivery);
            assert_eq!(spec.scope, *scope, "{expr}");
            assert!(matches!(op.kind,OpKind::Compute {shape,..} if shape == *cardinality), "{expr}");
            assert_eq!(spec.output, OutputDelivery::Single);
            let keys = match scope {
                Keyed { keys } | Window { keys, .. } => *keys as usize,
                _ => 0,
            };
            let fields = &op.outputs[""];
            assert_eq!(fields.len(), keys + 1);
            for (j, key) in ["id", "day"].into_iter().take(keys).enumerate() {
                assert_eq!(fields[j].name, key);
                let slot = format!("group:0.by:{j}");
                assert_eq!(op.inputs[&slot].column, Some(j));
            }
            assert_eq!(fields[keys].ty, TypeSpec::Int);
            if *delivery == Batch {
                assert_eq!(op.hints["batch"], "10");
            }
        }
    }
    Ok(())
}

#[test]
fn standalone_broadcast_and_latest_preserve_record_and_cell_slots() -> Result<()> {
    let python = "
def all_rates(x:Order, rates:list[Payment])->int: return x.amount+len(rates)
def sampled(x:int,last:int)->int: return x+last
def group_rates(x:list[Order],rates:list[int])->int: return len(x)+sum(rates)
def group_last(x:Iterator[Order],last:Payment)->int: return sum(o.amount for o in x)+last.paid";
    let rust = "
pub fn all_rates(x:Order,rates:Vec<Payment>)->i64 {x.amount+rates.len() as i64}
pub fn sampled(x:i64,last:i64)->i64 {x+last}
pub fn group_rates(x:Vec<Order>,rates:Vec<i64>)->i64 {x.len() as i64+rates.into_iter().sum::<i64>()}
pub fn group_last(x:impl Iterator<Item=Order>,last:Payment)->i64 {x.map(|o|o.amount).sum::<i64>()+last.paid}";
    let bindings = "
        let listed=all_rates(orders,broadcast(payments))
        let newest=sampled(orders.amount,latest(payments.paid))
        let totals=group_rates(orders,broadcast(payments.paid) group by orders.id)
        let grouped=group_last(orders,latest(payments) group by orders.id)";
    for (runtime, body) in [(Runtime::Python, python), (Runtime::Rust, rust)] {
        let c = records(runtime, body, "all_rates,sampled,group_rates,group_last", bindings)?;
        for (name, driver, side, grouped) in [
            ("listed", Delivery::Row, Delivery::Broadcast, false),
            ("newest", Delivery::Row, Delivery::Latest, false),
            ("totals", Delivery::List, Delivery::Broadcast, true),
            ("grouped", Delivery::Iterator, Delivery::Latest, true),
        ] {
            let op = node(&c, name);
            let spec = call(op, runtime);
            assert_eq!(
                spec.scope,
                if grouped { InvocationScope::Keyed { keys: 1 } } else { InvocationScope::Row }
            );
            if grouped {
                assert_eq!(op.outputs[""][0].name, "id");
                assert_eq!(op.inputs["group:0.by:0"].column, Some(0));
            }
            let Arg::Input { delivery, domain, .. } = &spec.args["pos:1"] else { panic!() };
            assert_eq!(*delivery, side);
            assert_eq!(domain, "side:pos:1");
            assert_eq!(op.inputs[domain].node, node(&c, "payments").id);
            if name == "newest" {
                assert_eq!(op.inputs["pos:0"], c.names.tables["main.tlane:orders"].columns["amount"]);
            } else {
                projection(&c, runtime, name, 0, "orders", driver);
            }
            if matches!(name, "newest" | "totals") {
                assert_eq!(op.inputs["pos:1"], c.names.tables["main.tlane:payments"].columns["paid"]);
            } else {
                projection(&c, runtime, name, 1, "payments", side);
            }
        }
    }
    Ok(())
}

// The first two inputs vary independently across all four combinations.
// The third domain doubles the number of combinations for the three-way call.
#[test]
fn independent_collectors_cover_each_list_and_iterator_combination() -> Result<()> {
    use Delivery::{Iterator, List};
    let clauses = [
        ("orders,payments cogroup all", InvocationScope::Global),
        ("orders,payments cogroup by orders.id==payments.uid", InvocationScope::Keyed { keys: 1 }),
        (
            "orders,payments cogroup by orders.id==payments.uid and orders.day==payments.date",
            InvocationScope::Keyed { keys: 2 },
        ),
        (
            "orders,payments,customers cogroup by orders.id==payments.uid==customers.customer",
            InvocationScope::Keyed { keys: 1 },
        ),
    ];
    let sources = ["orders", "payments", "customers"];
    for runtime in BOTH {
        let mut leaves = String::new();
        let mut imports = Vec::new();
        let mut bindings = String::new();
        let mut expected = Vec::new();
        for arity in [2, 3] {
            for mode in 0..1 << arity {
                let function = format!("mix{arity}_{mode}");
                let mut params = Vec::new();
                let mut deliveries = Vec::new();
                for (i, name) in ["Order", "Payment", "Customer"].into_iter().take(arity).enumerate() {
                    let delivery = if mode & (1 << i) == 0 { List } else { Iterator };
                    let ty = match (runtime, delivery) {
                        (Runtime::Python, List) => format!("list[{name}]"),
                        (Runtime::Python, Iterator) => format!("Iterator[{name}]"),
                        (Runtime::Rust, List) => format!("Vec<{name}>"),
                        (Runtime::Rust, Iterator) => format!("impl Iterator<Item={name}>"),
                        _ => unreachable!(),
                    };
                    params.push(format!("arg{i}:{ty}"));
                    deliveries.push(delivery);
                }
                let params = params.join(",");
                leaves.push_str(&match runtime {
                    Runtime::Python => format!("def {function}({params})->int: return 1\n"),
                    Runtime::Rust => format!("pub fn {function}({params})->i64 {{1}}\n"),
                });
                imports.push(function.clone());
                let variants = if arity == 3 { &clauses[3..] } else { &clauses[..3] };
                for (args, scope) in variants {
                    let out = format!("out{}", expected.len());
                    bindings.push_str(&format!("let {out}={function}({args})\n"));
                    expected.push((out, deliveries.clone(), *scope));
                }
            }
        }
        let c = records(runtime, &leaves, &imports.join(","), &bindings)?;
        assert_eq!(expected.len(), 20);
        for (name, deliveries, scope) in expected {
            let op = node(&c, &name);
            assert_eq!(call(op, runtime).scope, scope);
            assert!(matches!(op.kind, OpKind::Compute { shape: ComputeShape::Reduce, .. }));
            let n = if let InvocationScope::Keyed { keys } = scope { keys as usize } else { 0 };
            assert_eq!(op.outputs[""].len(), n + 1);
            for (i, delivery) in deliveries.into_iter().enumerate() {
                projection(&c, runtime, &name, i, sources[i], delivery);
                let input = &c.names.tables[&format!("main.tlane:{}", sources[i])];
                for j in 0..n {
                    let key = ["id", "day"][j];
                    let field = &input.schema[j].name;
                    assert_eq!(op.outputs[""][j].name, key);
                    assert_eq!(op.inputs[&format!("group:{i}.by:{j}")], input.columns[field]);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn grouping_and_each_emission_port_require_supported_key_types() -> Result<()> {
    let python = "
from ._types import Tagged
def reduce_rows(xs:list[int])->int: return len(xs)
def partition(x:int)->list[Tagged]: return []";
    let rust = "
use types::Tagged;
pub fn reduce_rows(xs:Vec<i64>)->i64 {xs.len() as i64}
pub fn partition(x:i64)->Vec<Tagged> {vec![]}";
    let declarations = |first: &str, second: &str| {
        format!(
            "type Good {{ token:{first} }} type Other {{ token:{second} }}
         type Tagged=Good|Other
         external rows:{{token:{second}, x:int}}"
        )
    };
    let grouped = "let totals=reduce_rows(rows.x group by rows.token)";
    // Bind Other first so that a check of only the first binding or only
    // the first alphabetic port cannot establish correctness.
    let emitted = r#"let (right:Other,left:Good)=partition(rows.x,@key="token")"#;
    let valid = [
        ("int", TypeSpec::Int),
        ("str", TypeSpec::Str),
        ("bool", TypeSpec::Bool),
        ("float", TypeSpec::Float),
        ("timestamp", TypeSpec::Timestamp),
    ];
    for (runtime, body) in [(Runtime::Python, python), (Runtime::Rust, rust)] {
        let project = |first: &str, second: &str, bindings: &str| {
            let types = declarations(first, second);
            compile(runtime, body, "reduce_rows,partition", &format!("{types}\n{bindings}"))
        };
        for (ty, expected) in &valid {
            let c = project(ty, ty, &format!("{grouped}\n{emitted}"))?;
            let group = node(&c, "totals");
            assert_eq!(group.inputs["group:0.by:0"].column, Some(0));
            assert_eq!(&group.outputs[""][0].ty, expected);
            let out = node(&c, "left");
            assert_eq!(call(out, runtime).key, ["token"]);
            for port in ["Good", "Other"] {
                assert_eq!(&out.outputs[port][0].ty, expected);
            }
        }
        for ty in ["int?", "list[int]", "tensor[f32,2]", "blob", "bytes"] {
            let err = project("int", ty, grouped).expect_err(ty).to_string();
            assert!(err.contains("grouping"), "{ty}: {err}");
            for (first, second) in [("int", ty), (ty, "int")] {
                let err = project(first, second, emitted).expect_err(ty).to_string();
                assert!(err.contains("key") && err.contains("token"), "{ty}: {err}");
            }
        }
    }
    Ok(())
}
