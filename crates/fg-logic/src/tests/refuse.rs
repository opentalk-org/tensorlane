use super::*;
use crate::ir::OpSpec;

/// A change to the base plan.
type Change = fn(&mut GraphSpec, &mut Facts);

fn op(name: &str, k: u8) -> OpSpec {
    OpSpec::new(name, Key([k; 16]), "python", name)
}

fn t(c: &str) -> (String, String) {
    ("t".into(), c.into())
}

/// Adds a parameter `p` to column `t.c`.
fn arg(g: &mut GraphSpec, c: &str, arg: Param) {
    let Some(Node::Column { params, .. }) =
        g.nodes.get_mut(&Name::Column { table: "t".into(), column: c.into() })
    else {
        panic!()
    };
    params.insert("p".into(), arg);
}

#[test]
fn core_refusal_rules() {
    let cases: [(Change, &str); 13] = [
        (|_, _| {}, ""),
        (
            |_, f| _ = f.columns.insert(t("d"), Recorded::Computed(Key([9; 16]))),
            "t.d was stored by other code than op double",
        ),
        (|_, f| _ = f.columns.remove(&t("d")), "t.d has no recorded code or stored output"),
        (
            |_, f| _ = f.columns.insert(t("d"), Recorded::Sampled(Key([1; 16]))),
            "t.d was computed on a limit= sample only",
        ),
        (|g, _| g.column("t", "z", &op("z", 3), &["nope"]), "t.z reads t.nope, which is neither"),
        (
            |g, _| _ = g.targets.insert(Target::Table("s".into())),
            "table s is listed, but nothing listed reads it",
        ),
        (
            |g, _| {
                g.targets.insert(Target::Table("s".into()));
                g.write("m", "s")
            },
            "",
        ),
        (|g, _| g.column("t", "y", &op("double", 7), &["x"]), "two different ops are named \"double\""),
        (
            |g, _| {
                g.targets.insert(Target::Table("t".into())); // t is live, m's writer from t is not listed
                let writer = Name::Writer { table: "m".into(), source: "t".into() };
                g.nodes.insert(writer, Node::Writer { column: None, rank: None });
                g.value("v", &op("total", 4), &["t", "m"]);
            },
            "v reads live table t directly and through m, which is not listed",
        ),
        (
            |g, _| {
                g.value("v", &op("total", 4), &["t"]);
                g.column("t", "y", &op("y", 5), &[]);
                arg(g, "y", Param::Value { value: "v".into(), fields: vec![] });
            },
            "t.y waits on value v, which reads its own table t",
        ),
        (
            |g, _| {
                // a value over an input column of t (no column of t this run computes) is no cycle
                g.value("v", &op("total", 4), &["t"]);
                let Some(Node::Value { params, .. }) = g.nodes.get_mut(&Name::Value("v".into())) else {
                    unreachable!()
                };
                params.insert(
                    "t".into(),
                    Param::Stream { table: "t".into(), column: Some("x".into()), fields: vec![] },
                );
                g.column("t", "y", &op("y", 5), &[]);
                arg(g, "y", Param::Value { value: "v".into(), fields: vec![] });
            },
            "",
        ),
        (
            |g, _| {
                // an unnamed expansion `o = fe(t.nope)`: the error names its op, not its node `_h`
                let params = [("p".into(), Param::Column { column: "nope".into(), fields: vec![] })].into();
                let (constants, over, id_field) = (Key::default(), Some("t".into()), "id".into());
                let rows = Node::Rows { op: op("fe", 6), params, constants, over, id_field, by: None };
                g.nodes.insert(Name::Rows("_h".into()), rows);
                g.write("o", "_h");
            },
            "op fe reads t.nope, which is neither",
        ),
        (
            |g, f| {
                // a listed s read by an expansion over it (`over`, no stream parameter) is read
                f.columns.insert(("s".into(), "x".into()), Recorded::Input);
                g.targets.insert(Target::Table("s".into()));
                let params = [("p".into(), Param::Column { column: "x".into(), fields: vec![] })].into();
                let (constants, over, id_field) = (Key::default(), Some("s".into()), "id".into());
                let rows = Node::Rows { op: op("fe", 6), params, constants, over, id_field, by: None };
                g.nodes.insert(Name::Rows("o".into()), rows);
                g.targets.insert(Target::Table("o".into()));
            },
            "",
        ),
    ];
    for (i, (change, want)) in cases.iter().enumerate() {
        // `t.d = double(x)` is stored and recorded; `t.e = plus(d)` is listed.
        let (mut g, mut facts) = (GraphSpec::default(), Facts::default());
        g.column("t", "d", &op("double", 1), &["x"]);
        g.column("t", "e", &op("plus", 2), &["d"]);
        g.targets.pop_first();
        facts.columns = [(t("x"), Recorded::Input), (t("d"), Recorded::Computed(Key([1; 16])))].into();
        change(&mut g, &mut facts);
        let got = check(&g, &g.select(), &facts).err().map(|e| e.to_string()).unwrap_or_default();
        assert!(got.starts_with(want) && got.is_empty() == want.is_empty(), "case {i}: {got:?}");
    }
}

#[test]
fn plan_error_texts_are_golden() {
    let s = |x: &str| x.to_owned();
    let all = [
        PlanError::NameClash { name: s("clash") },
        PlanError::ChangedUpstream { column: s("t.d"), op: s("double") },
        PlanError::NoRecordedCode { column: s("t.d") },
        PlanError::Sampled { column: s("t.d") },
        PlanError::MissingInput { column: s("t.d"), by: s("t.e") },
        PlanError::UnreadTable { table: s("t") },
        PlanError::Diamond { consumer: s("v"), table: s("t"), via: s("m") },
        PlanError::WaitsOnOwnTable { column: s("t.y"), value: s("v"), table: s("t") },
        PlanError::KeepWithRefresh { op: s("double") },
        PlanError::KeepNotRun { op: s("double") },
        PlanError::NothingToKeep { op: s("double") },
        PlanError::RefreshNotRun { op: s("double") },
        PlanError::SliceNotView { op: s("double") },
        PlanError::ResultOfRows { table: s("y"), why: s("an expansion") },
        PlanError::UnknownCost { op: s("cost"), column: s("n") },
        PlanError::WriterTypes { table: s("m"), column: s("x"), writers: s("a and b") },
        PlanError::SelfCopy { table: s("a") },
        PlanError::EndlessView { view: s("v"), what: s("LIMIT") },
        PlanError::CompletionWait { name: s("val"), table: s("s") },
        PlanError::OwnStream { table: s("r") },
        PlanError::OwnTableLive { table: s("e") },
        PlanError::InitWaits { name: s("a"), value: s("val") },
    ];
    let texts = Vec::from_iter(all.iter().map(PlanError::to_string)).join("\n");
    assert_eq!(texts, include_str!("testdata/plan_errors.txt").trim_end());
}

#[test]
fn column_level_value_dag_allowed_but_cycles_refused() {
    let base = || {
        let (mut g, mut facts) = (GraphSpec::default(), Facts::default());
        facts.columns.insert(t("x"), Recorded::Input);
        g.column("t", "a", &op("fa", 1), &["x"]);
        g.value("v", &op("fv", 2), &["t"]);
        g.column("t", "b", &op("fb", 3), &[]);
        arg(&mut g, "b", Param::Value { value: "v".into(), fields: vec![] });
        (g, facts)
    };
    let set_stream_col = |g: &mut GraphSpec, col: &str| {
        let Some(Node::Value { params, .. }) = g.nodes.get_mut(&Name::Value("v".into())) else {
            unreachable!()
        };
        params.insert(
            "t".into(),
            Param::Stream { table: "t".into(), column: Some(col.into()), fields: vec![] },
        );
    };

    // t.a -> v(stream(t.a)) -> t.b: acyclic column DAG on same table -> allowed.
    let (mut g, facts) = base();
    set_stream_col(&mut g, "a");
    assert_eq!(check(&g, &g.select(), &facts), Ok(()));

    // t.b -> v(stream(t.b)) -> t.b: direct self-cycle -> refused.
    let (mut g, facts) = base();
    set_stream_col(&mut g, "b");
    assert!(matches!(check(&g, &g.select(), &facts), Err(PlanError::WaitsOnOwnTable { .. })));

    // t.b -> t.c -> v(stream(t.c)) -> t.b: transitive cycle -> refused.
    let (mut g, facts) = base();
    g.column("t", "c", &op("fc", 4), &["b"]);
    set_stream_col(&mut g, "c");
    assert!(matches!(check(&g, &g.select(), &facts), Err(PlanError::WaitsOnOwnTable { .. })));
}
