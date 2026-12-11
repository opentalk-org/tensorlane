use super::*;
use crate::catalog::Catalog;
use JobState::*;
use fg_model::record::Time;

fn end(ops: &[(u64, u64)]) -> Event {
    Event::End(ops.iter().map(|&(done, failed)| Count { done, failed, ..Count::default() }).collect())
}

#[tokio::test]
async fn job_state_machine() {
    let fail = || Event::Fail("worker lost".into(), None);
    let cases = [
        (Queued, Event::Start, Running),
        (Running, end(&[(3, 0), (2, 0)]), Succeeded),
        (Running, end(&[]), Succeeded),
        (Running, end(&[(3, 1)]), Partial),
        (Running, end(&[(3, 0), (0, 2)]), Failed), // every row of one op failed
        (Running, fail(), Failed),
        (Queued, fail(), Failed),
        (Queued, Event::Cancel, Cancelled),
        (Running, Event::Cancel, Cancelled),
        (Succeeded, Event::Cancel, Succeeded), // terminal states stay
        (Cancelled, end(&[(1, 0)]), Cancelled),
        (Failed, Event::Start, Failed),
    ];
    for (from, event, to) in cases {
        assert_eq!(next(from, &event), to, "{from:?} on {event:?}");
    }
    // A record that cannot be stored fails the job, and `wait` says why.
    let jobs = Jobs::default();
    let (a, b) = (JobId(1), JobId(2));
    [a, b].into_iter().for_each(|j| jobs.begin(j));
    jobs.settle(a, Succeeded, None, Ok(()));
    jobs.settle(b, Succeeded, None, Err(fg_model::Error::Failed("disk full".into())));
    let (sa, sb) = (jobs.wait(a).await.unwrap(), jobs.wait(b).await.unwrap());
    assert_eq!((sa.state, sa.reason), (Succeeded, None));
    assert!(sb.state == Failed && sb.reason.unwrap().contains("disk full"));
    assert!(jobs.wait(JobId(9)).await.is_none(), "unknown here: the caller asks the catalog");
    // Waiting on a running job returns once it ends.
    let c = JobId(3);
    jobs.begin(c);
    let waiter = jobs.wait(c);
    jobs.settle(c, Partial, None, Ok(()));
    assert_eq!(waiter.await.unwrap().state, Partial);
    // A new host fails the jobs that a killed one left queued or running.
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    catalog.put(&[crate::facts::record(c, Running, Time(1))]).await.unwrap();
    catalog.fail_unfinished().await.unwrap();
    assert_eq!(catalog.job(c).await.unwrap().unwrap().status, Failed);
}

#[tokio::test]
async fn each_gen_gets_fresh_system_blocks() {
    let (c, _store) = crate::leases::tests::coordinator().await;
    let (a, b) = (c.0.system_blocks().await.unwrap(), c.0.system_blocks().await.unwrap());
    let names: Vec<&str> = a.iter().map(|s| s.0.as_str()).collect();
    assert_eq!(names, ["fg.errors", "fg.calls", "fg.logs"]);
    assert_eq!(a[0].1, crate::tables::system_table(&c.0.catalog, "fg.errors").await.unwrap());
    assert!(
        a.iter().zip(&b).all(|(a, b)| a.1 == b.1 && a.2 < b.2),
        "a block per gen: positions never repeat"
    );
}

#[test]
fn a_loop_component_is_one_target() {
    use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param};
    let mut graph = GraphSpec::default();
    for (out, reads) in [("policy", "samples"), ("samples", "policy")] {
        let op = OpSpec::new(out, Key([out.len() as u8; 16]), "python", out);
        let read = Param::Stream { table: reads.into(), column: None, fields: vec![] };
        let params = BTreeMap::from([(reads.to_owned(), read)]);
        let (constants, id_field) = (Key::default(), String::new());
        graph.nodes.insert(
            Name::Rows(out.into()),
            Node::Rows { op, params, constants, over: None, id_field, by: None },
        );
    }
    let target = |table: &str, t| Target {
        table: table.into(),
        t: TableId(t),
        names: vec![Name::Rows(table.into())],
        recipes: vec![],
        also: vec![],
    };
    let mut targets = vec![target("other", 1), target("policy", 2), target("samples", 3)];
    let plan = facts::Plan {
        graph,
        selection: Default::default(),
        heads: BTreeMap::new(),
        views: BTreeMap::new(),
        overlay_keeps: BTreeMap::new(),
    };
    facts::fold_loops(&plan, &mut targets);
    let names: Vec<(TableId, usize)> = targets.iter().map(|t| (t.t, t.names.len())).collect();
    assert_eq!(names, [(TableId(1), 1), (TableId(2), 2)], "one lease writes both members");
    let also: Vec<TableId> = targets[1].also.iter().map(|a| a.t).collect();
    assert_eq!(also, [TableId(3)], "the member keeps its table and recipes");
    let mut targets = vec![target("other", 1), target("policy", 2), target("samples", 3)];
    targets[2].names.push(Name::Column { table: "samples".into(), column: "score".into() });
    facts::fold_loops(&plan, &mut targets);
    let lead: Vec<TableId> = targets.iter().map(|t| t.t).chain(targets[1].also.iter().map(|a| a.t)).collect();
    assert_eq!(lead, [TableId(1), TableId(3), TableId(2)], "a column's table leads: its Cell computes there");
}

#[tokio::test]
async fn a_row_or_value_op_has_a_progress_row() {
    // Only column ops had one: a stream, 1→N or N→1 job's progress was empty, running or ended.
    let (c, _s) = crate::leases::tests::coordinator().await;
    let mut g = fg_logic::ir::GraphSpec::default();
    g.value("v", &fg_logic::ir::OpSpec::new("total", Key([8; 16]), "python", "m:total"), &["t"]);
    let submit = fg_model::rpc::Submit { ir: g.encode(), ..Default::default() };
    let run = c.control(fg_model::rpc::Rpc::Run(Box::new(submit)), vec![]).await.unwrap();
    let fg_model::rpc::Reply::Job(job) = run.reply else { panic!("a job") };
    let rows = c.0.progress(job).await;
    let op = rows.column_by_name("op").unwrap().as_any().downcast_ref::<arrow_array::StringArray>().unwrap();
    assert_eq!(op.iter().collect::<Vec<_>>(), [Some("total")]);
}

#[tokio::test]
async fn a_value_reading_no_table_runs_in_its_ops_hidden_table() {
    let (c, _s) = crate::leases::tests::coordinator().await;
    let mut g = fg_logic::ir::GraphSpec::default();
    g.value("v", &fg_logic::ir::OpSpec::new("const", Key([9; 16]), "python", "m:const"), &[]);
    let submit = fg_model::rpc::Submit { ir: g.encode(), ..Default::default() };
    let run = c.control(fg_model::rpc::Rpc::Run(Box::new(submit)), vec![]).await;
    assert!(matches!(run.unwrap().reply, fg_model::rpc::Reply::Job(_)), "the value runs");
    let hidden = format!("_{}", Key([9; 16]));
    assert!(c.0.catalog.table_id(&hidden).await.unwrap().is_some(), "in table {hidden}");
}

#[test]
fn a_live_reader_is_granted_before_its_writer() {
    use fg_model::ids::{GenId, TableId};
    // Lease g writes table g and reads `reads` live: 1 → 2 → 3, each writer listed before its reader.
    let lease = |g: u64, reads: Option<u64>| {
        let mut l = Lease::new(JobId(1), GenId(g), TableId(g), fg_model::wire::Work::Graph(vec![]), 0..0);
        let input = |t| fg_model::wire::LiveInput { table: TableId(t), ordered: true, producers: vec![] };
        l.inputs = reads.map(input).into_iter().collect();
        vec![(l, ())]
    };
    let groups = vec![lease(1, None), lease(2, Some(1)), lease(4, None), lease(3, Some(2))];
    let order: Vec<u64> = crate::edges::readers_first(groups).iter().map(|g| g[0].0.generation.0).collect();
    assert_eq!(order, [4, 3, 2, 1], "each writer's lease comes after every lease that reads it live");
}

#[test]
fn a_stage_repeating_another_waits_for_it_and_its_readers_wait_too() {
    use fg_logic::ir::{GraphSpec, Name, OpSpec};
    use std::collections::BTreeSet;
    let (double, triple) = (
        OpSpec::new("double", Key([1; 16]), "python", "m:d"),
        OpSpec::new("triple", Key([2; 16]), "python", "m:t"),
    );
    let mut graph = GraphSpec::default();
    graph.column("t", "y", &double, &["x"]);
    graph.write("wired", "t"); // wired.x is t.x: the same cells
    graph.column("wired", "y", &double, &["x"]);
    graph.column("u", "y", &double, &["x"]); // another table's x
    graph.write("tripled", "t");
    graph.column("tripled", "y", &triple, &["x"]); // another op
    graph.view("r", "SELECT * FROM wired");
    let column = |t: &str| Name::Column { table: t.into(), column: "y".into() };
    let writer = |t: &str| Name::Writer { table: t.into(), source: "t".into() };
    let names = |t: &str| match t {
        "t" | "u" => vec![column(t)],
        "r" => vec![Name::View("r".into())],
        _ => vec![writer(t), column(t)],
    };
    let tables = ["t", "wired", "u", "tripled", "r"];
    let targets: Vec<Target> = (0..tables.len())
        .map(|i| Target {
            table: tables[i].into(),
            t: TableId(i as u64),
            names: names(tables[i]),
            recipes: vec![],
            also: vec![],
        })
        .collect();
    let outputs = targets.iter().map(|t| (t.table.clone(), t.t)).collect();
    let views = BTreeMap::from([("r".to_owned(), BTreeSet::from(["wired".to_owned()]))]);
    let plan = facts::Plan {
        graph,
        selection: Default::default(),
        heads: BTreeMap::new(),
        views,
        overlay_keeps: BTreeMap::new(),
    };
    let later = crate::edges::later(&plan, &targets, &outputs, false);
    let key = |i: usize| targets[i].key();
    assert_eq!(later, BTreeSet::from([key(4), key(1)]), "wired.y repeats t.y; r reads wired live");
}

#[test]
fn a_consumer_of_a_value_the_job_computes_waits_for_it() {
    use fg_logic::ir::{GraphSpec, Name, OpSpec, Param};
    use std::collections::BTreeSet;
    let total = OpSpec::new("total", Key([1; 16]), "python", "m:total");
    let mut graph = GraphSpec::default();
    graph.value("total", &total, &["t"]);
    graph.column("t", "z", &OpSpec::new("add", Key([2; 16]), "python", "m:add"), &["x"]);
    graph.column("t", "w", &OpSpec::new("inc", Key([3; 16]), "python", "m:inc"), &["x"]);
    let z = Name::Column { table: "t".into(), column: "z".into() };
    let Some(fg_logic::ir::Node::Column { params, .. }) = graph.nodes.get_mut(&z) else { unreachable!() };
    params.insert("v".into(), Param::Value { value: "total".into(), fields: vec![] });
    let w = Name::Column { table: "t".into(), column: "w".into() };
    let target =
        |names: Vec<Name>| Target { table: "t".into(), t: TableId(1), names, recipes: vec![], also: vec![] };
    let targets = vec![target(vec![Name::Value("total".into()), w]), target(vec![z])];
    let outputs = targets.iter().map(|t| (t.table.clone(), t.t)).collect();
    let plan = facts::Plan {
        graph,
        selection: Default::default(),
        heads: BTreeMap::new(),
        views: BTreeMap::new(),
        overlay_keeps: BTreeMap::new(),
    };
    let later = crate::edges::later(&plan, &targets, &outputs, false);
    assert_eq!(
        later,
        BTreeSet::from([targets[1].key()]),
        "t.z waits for total; t.w on the same table does not"
    );
}

#[test]
fn a_tables_value_consumers_and_their_readers_split_into_a_later_target() {
    use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param};
    let op = |n: &str, b: u8| OpSpec::new(n, Key([b; 16]), "python", "m:f");
    let mut graph = GraphSpec::default();
    graph.value("total", &op("total", 1), &["t"]);
    graph.column("t", "w", &op("inc", 2), &["x"]);
    graph.column("t", "z", &op("add", 3), &["x"]);
    graph.column("t", "q", &op("inc", 2), &["z"]);
    let col = |c: &str| Name::Column { table: "t".into(), column: c.into() };
    let Some(Node::Column { params, .. }) = graph.nodes.get_mut(&col("z")) else { unreachable!() };
    params.insert("v".into(), Param::Value { value: "total".into(), fields: vec![] });
    let names = vec![Name::Value("total".into()), col("w"), col("z"), col("q")];
    let mut plan = facts::Plan {
        graph,
        selection: Default::default(),
        heads: BTreeMap::new(),
        views: BTreeMap::new(),
        overlay_keeps: BTreeMap::new(),
    };
    plan.selection.run = names.iter().cloned().collect();
    let split = crate::edges::split(&plan, names.clone());
    assert_eq!(
        split,
        [vec![names[0].clone(), col("w")], vec![col("z"), col("q")]],
        "z takes total, q reads z"
    );
    plan.selection.run.remove(&names[0]); // total committed earlier: nothing waits
    assert_eq!(crate::edges::split(&plan, names.clone()), [names]);
}

#[test]
fn a_committed_value_becomes_a_constant_keyed_by_its_content() {
    use crate::values::Stored;
    use arrow_array::{ArrayRef, Int64Array, StructArray, cast::AsArray};
    use arrow_schema::{DataType, Field};
    use fg_logic::ir::Param;
    let inline = |n: i64| {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![n]));
        let s = StructArray::from(vec![(Arc::new(Field::new("n", DataType::Int64, false)), a)]);
        let f = Field::new("value", arrow_array::Array::data_type(&s).clone(), false);
        Stored::Inline(f, Arc::new(s))
    };
    let put = |stored: Stored, value: &str, fields: Vec<String>| {
        let (mut p, mut read) = (Param::Value { value: value.into(), fields }, vec![]);
        let stored = BTreeMap::from([("total".to_owned(), stored)]);
        crate::values::put(&mut p, &stored, &mut read).map(|_| (p, read))
    };
    let column = |p: &Param| {
        let Param::Constant { value, .. } = p else { panic!("{p:?}") };
        let bytes = (0..value.len()).step_by(2).map(|i| u8::from_str_radix(&value[i..i + 2], 16).unwrap());
        let bytes: Vec<u8> = bytes.collect();
        let mut ipc =
            lance::deps::datafusion::arrow::ipc::reader::StreamReader::try_new(&bytes[..], None).unwrap();
        let batch = ipc.next().unwrap().unwrap();
        (batch.schema().field(0).clone(), batch.column(0).clone())
    };
    let (p, read) = put(inline(21), "total", vec!["n".into()]).unwrap();
    let Param::Constant { hash, .. } = p else { panic!("{p:?}") };
    assert_eq!(
        (read, hash),
        (vec![hash], fg_logic::keys::value_keys(&Int64Array::from(vec![21])).unwrap()[0])
    );
    assert_eq!(
        column(&p).1.as_primitive::<arrow_array::types::Int64Type>().value(0),
        21,
        "through the field path"
    );
    assert_ne!(
        put(inline(22), "total", vec!["n".into()]).unwrap().1,
        vec![hash],
        "another value, another key"
    );
    let (p, read) = put(inline(21), "other", vec![]).unwrap();
    assert!(matches!(p, Param::Value { .. }) && read.is_empty(), "a value not committed stays");
    assert!(put(inline(21), "total", vec!["m".into()]).is_err(), "no field m");
    // A blob value travels as its address, its field path for the node to follow, keyed by its hash.
    let blob = |h: &str| Stored::Blob(h.into(), [7; 16]);
    let (p, read) = put(blob("ab"), "total", vec!["n".into()]).unwrap();
    let (field, at) = column(&p);
    assert_eq!(field.metadata()[fg_model::formats::VALUE], r#"["n"]"#);
    assert!(fg_model::formats::is_blob(at.as_struct().fields()), "{field:?}");
    assert_eq!(at.as_struct().column_by_name("at").unwrap().as_fixed_size_binary().value(0), [7; 16]);
    assert_ne!(put(blob("cd"), "total", vec!["n".into()]).unwrap().1, read, "another blob, another key");
    assert_ne!(put(blob("ab"), "total", vec![]).unwrap().1, read, "another field, another key");
}

#[tokio::test]
async fn a_value_over_a_column_and_its_consumer_on_the_same_table_are_two_targets() {
    use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param};
    let (c, _s) = crate::leases::tests::coordinator().await;
    let mut g = GraphSpec::default();
    g.column("t", "z", &OpSpec::new("add", Key([2; 16]), "python", "m:add"), &["x"]);
    let z = Name::Column { table: "t".into(), column: "z".into() };
    let Some(Node::Column { params, .. }) = g.nodes.get_mut(&z) else { unreachable!() };
    params.insert("v".into(), Param::Value { value: "total".into(), fields: vec![] });
    g.value("total", &OpSpec::new("total", Key([1; 16]), "python", "m:total"), &["t"]);
    let Some(Node::Value { params, .. }) = g.nodes.get_mut(&Name::Value("total".into())) else {
        unreachable!()
    };
    params.insert("t".into(), Param::Stream { table: "t".into(), column: Some("x".into()), fields: vec![] });
    g.targets = [fg_logic::ir::Target::Column { table: "t".into(), column: "z".into() }].into();
    let submit = Submit { ir: g.encode(), ..Submit::default() };
    let (plan, targets, _) = c.0.targets(&submit).await.unwrap();
    let names: Vec<_> = targets.iter().map(|t| (t.table.as_str(), t.names.clone())).collect();
    assert_eq!(
        names,
        [("t", vec![Name::Value("total".into())]), ("t", vec![z])],
        "no loop: total reads t.x only"
    );
    assert_eq!(crate::edges::waiting(&plan, &targets), [false, true], "t.z waits for total to commit");
}

#[tokio::test]
async fn a_lease_of_a_column_beside_a_value_keeps_the_columns_coverage() {
    use fg_logic::ir::{GraphSpec, OpSpec};
    use fg_model::{
        record::Coverage,
        wire::{Reply, Rpc},
    };
    let (c, _s) = crate::leases::tests::coordinator().await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let head = c.0.catalog.head(t).await.unwrap().unwrap();
    let fragment = c.0.catalog.files(t, head).await.unwrap()[0].id;
    let (column_name, op_key, files_read) = ("y".to_owned(), Key([7; 16]), format!("f{}", fragment.0));
    let (table_id, sample, recipe) = (t, None, op_key);
    let row = Coverage { table_id, fragment, column_name, op_key, files_read, sample, recipe };
    c.0.catalog.put(&[row]).await.unwrap();
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("f", op_key, "python", "m:f"), &["x"]);
    g.value("total", &OpSpec::new("total", Key([1; 16]), "python", "m:total"), &["t"]);
    let submit = Box::new(Submit { ir: g.encode(), ..Submit::default() });
    let Reply::Job(job) = c.control(Rpc::Run(submit), vec![]).await.unwrap().reply else { panic!() };
    let fleet = c.0.fleet.lock().unwrap();
    let lease = fleet.waiting.iter().flatten().find(|l| l.job == job).expect("the value runs");
    assert!(lease.state.coverage.iter().any(|c| c.column_name == "y"), "its covered rows are not run again");
}

#[tokio::test]
async fn an_expansion_is_unchanged_until_a_column_it_reads_is_redefined() {
    use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param};
    use fg_logic::keys::{binding, recipe_at, recipe_key};
    use fg_model::record::{Args, Coverage, Recipe};
    let (c, _s) = crate::leases::tests::coordinator().await;
    let cat = &c.0.catalog;
    let t = cat.table_id("t").await.unwrap().unwrap();
    let head = cat.head(t).await.unwrap().unwrap();
    let lance = facts::lance(cat, &[("t".into(), t, Some(head))]).await.unwrap()[0].1;
    let (args, column_name) = (Args::default(), "x".to_owned());
    let recipe = |k: u8, at: i64| Recipe {
        table_id: t,
        column_name: column_name.clone(),
        op_key: Key([k; 16]),
        job: None,
        defined: Time(at),
        args: args.clone(),
        recipe: Key([k; 16]),
        removed: None,
    };
    cat.put(&[recipe(1, 1)]).await.unwrap(); // `x` as a computed column
    let (op, kids) = (OpSpec::new("kids", Key([9; 16]), "python", "m:kids"), Name::Rows("kids".into()));
    let params = BTreeMap::from([("x".to_owned(), Param::Column { column: "x".into(), fields: vec![] })]);
    let read = recipe_at(recipe_key(&op.op_key, &[0; 16], &binding(params.values())), &[Key([1; 16])]);
    let (constants, over, id_field) = (Key::default(), Some("t".to_owned()), String::new());
    let mut graph = GraphSpec::default();
    graph.nodes.insert(kids.clone(), Node::Rows { op, params, constants, over, id_field, by: None });
    let (selection, heads, views) = Default::default();
    let plan = facts::Plan { graph, selection, heads, views, overlay_keeps: BTreeMap::new() };
    for f in cat.files(t, head).await.unwrap().into_iter().filter(|f| f.column_name.is_none()) {
        let (column_name, op_key, files_read) = ("kids".to_owned(), Key([9; 16]), format!("v{lance}"));
        let (table_id, fragment, sample) = (t, f.id, None);
        let row = Coverage { table_id, fragment, column_name, op_key, files_read, sample, recipe: read };
        cat.put(&[row]).await.unwrap();
    }
    let (at, run) = ((TableId(99), std::slice::from_ref(&kids)), fg_model::rpc::RunOptions::default());
    let unchanged = || crate::options::unchanged(cat, &plan, at, &run);
    assert!(unchanged().await.unwrap(), "expanded under the current recipe of the column it reads");
    cat.put(&[recipe(2, 2)]).await.unwrap(); // redefined: a new recipe, at the same Lance version of t
    assert!(!unchanged().await.unwrap(), "the expansion runs again");
}

#[tokio::test]
async fn a_lease_reads_the_recipes_of_an_input_with_no_head_yet() {
    use fg_model::record::{Args, Recipe};
    let (c, _s) = crate::leases::tests::coordinator().await;
    let t = c.0.catalog.table_id("t").await.unwrap().unwrap();
    let (column_name, op_key, args, defined) = ("y".to_owned(), Key([3; 16]), Args::default(), Time(1));
    let r =
        Recipe { table_id: t, column_name, op_key, job: None, defined, args, recipe: op_key, removed: None };
    c.0.catalog.put(std::slice::from_ref(&r)).await.unwrap();
    let heads = [("t".to_owned(), t, None)]; // made in this job: its recipes are defined, no rows yet
    let state = facts::lease_state(&c.0.catalog, TableId(99), &heads, &[], &[]).await.unwrap();
    assert!(state.recipes.contains(&r), "a 1→N op over it keys its expansion by them (`read_recipes`)");
}
