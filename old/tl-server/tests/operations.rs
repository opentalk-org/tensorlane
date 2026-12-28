//! One line for every operation: who may submit it. `V` is a viewer of the
//! whole project, `C` the `client` preset, `T` everything but only one
//! table, and `B` everything but only some branches. `seen` fails until a new
//! operation has a line.
use tl_api::{Access, Operation, Permission};
use tl_core::{Map, Set};

const TABLE: &str = "a.tlane:t";

fn tokens() -> [(char, Access); 4] {
    let mut table = Access::everything();
    // `code` needs every table, so no such token can exist with it.
    table.allow.remove(&Permission::Code);
    table.allow.insert(Permission::Read, Some(Set::from([TABLE.into()])));
    let branch = Access { branches: Some(Set::from(["exp/*".into()])), ..Access::everything() };
    let tokens = [
        ('V', Access::preset("viewer").unwrap()),
        ('C', Access::preset("client").unwrap()),
        ('T', table),
        ('B', branch),
    ];
    tokens.iter().for_each(|(_, token)| token.check().unwrap());
    tokens
}

/// The operation's name, exhaustively: a new one does not compile here.
fn name(operation: &Operation) -> &'static str {
    macro_rules! names {
        ($($name:ident),* $(,)?) => {{
            const ALL: &[&str] = &[$(stringify!($name)),*];
            let name = match operation { $(Operation::$name { .. } => stringify!($name)),* };
            assert_eq!(ALL.len(), COUNT);
            name
        }};
    }
    names!(
        Delegate,
        Receive,
        ExportSource,
        Tracked,
        Pull,
        Federated,
        Offer,
        Import,
        Promote,
        Track,
        StageSource,
        Maintenance,
        Ui,
        App,
        Doctor,
        Resources,
        Permissions,
        Inspect,
        PlanInputs,
        Plan,
        Run,
        OpenActor,
        Retry,
        Edit,
        Observe,
        CancelRun,
        SnapshotTables,
        Tags,
        Failures,
        ChangeTag,
        Branches,
        ChangeBranch,
        Log,
        Sql,
        Health,
        Cancel,
        StepDown,
        Schema,
        Subscribe,
        Watch,
        BlobPut,
        BlobSign,
        RunContinuous,
        Telemetry,
        OnlineServices,
        PlanFingerprint,
        PlanFiles,
        Editor,
        Changes,
        BranchHeads,
        Storage,
        Service,
        Program,
        Remove,
        Tokens,
        Secrets,
    )
}
const COUNT: usize = 56;

/// Operations that carry a sealed pack or origin, which only a transfer
/// between two stores makes. The rules for them are in `tl_api::needs`.
const SEALED: [&str; 5] = ["Import", "Promote", "Track", "Delegate", "Pull"];

/// A token without one permission the operation needs is refused by that
/// permission's name, and one with nothing else is allowed.
fn only_what_it_needs(operation: &Operation, json: &str) {
    let without = |missing: Permission| {
        let mut token = Access::everything();
        token.allow.remove(&missing);
        token.allows(operation).err().map(|error| (missing, error.to_string()))
    };
    let needed: Vec<_> = Permission::ALL.into_iter().filter_map(without).collect();
    for (permission, error) in &needed {
        let named = error.contains(permission.name()) || error.contains("only an admin token without limits");
        assert!(named, "{json} without {}: {error}", permission.name());
    }
    let open = matches!(operation, Operation::Cancel | Operation::Permissions);
    assert_eq!(needed.is_empty(), open, "{json}");
    let allow = needed.into_iter().map(|(permission, _)| (permission, None)).collect();
    assert!(Access { allow, ..Access::default() }.allows(operation).is_ok(), "{json}");
}

#[test]
fn every_operation_states_who_may_submit_it() {
    let git = "\"1111111111111111111111111111111111111111\"";
    let plan = |source: &str, overrides: &str| {
        format!(
            r#"{{"source":{source},"overrides":{overrides},"selection":{{"target":{{"File":{{"path":"a.tlane","names":["t"]}}}},"from_ref":null,"cache":null}},"branch":"exp/a","local_branch":null,"user_branch":null}}"#
        )
    };
    let run =
        |plan: String| format!(r#"{{"plan":{plan},"expected_plan_hash":null,"message":"","detach":false}}"#);
    let (current, commit, tree) =
        ("\"Current\"".to_string(), format!("{{\"Commit\":{git}}}"), format!("{{\"Tree\":{git}}}"));
    let query = r#"{"statement":"SELECT 1","parameters":{"positional":[],"named":{}}}"#;
    let edit = |table: &str| {
        format!(
            r#"{{"Edit":{{"path":"a.tlane","name":"{table}","branch":"exp/a","local_branch":null,"user_branch":null,"action":"Append"}}}}"#
        )
    };
    let read = |commit: &str| {
        format!(
            r#"{{"Inspect":{{"branch":"exp/a","query":{query},"read":{{"commit":"{commit}","live":false,"block":null,"position":null}}}}}}"#
        )
    };
    let changes = |to: &str| format!(r#"{{"Changes":{{"branch":"exp/a","from":"Empty","to":{to}}}}}"#);
    let editor = |at: &str| format!(r#"{{"Editor":{{"branch":"exp/a","at":{at},"requests":[]}}}}"#);
    let lines: Vec<(String, &str)> = vec![
        ("\"Cancel\"".into(), "VCTB"),
        ("\"Permissions\"".into(), "VCTB"),
        // Reads the owner limits to what the token names.
        (format!(r#"{{"Sql":{{"branch":"exp/a","query":{query}}}}}"#), "VCTB"),
        (format!(r#"{{"Sql":{{"branch":"main","query":{query}}}}}"#), "VCT"),
        (format!(r#"{{"Sql":{{"branch":"exp/a","query":{query},"pin":[null,"c1"]}}}}"#), "VCT"),
        (format!(r#"{{"Sql":{{"branch":"exp/a","query":{query},"pin":[null,"c2"]}}}}"#), "VCT"),
        (read("c1"), "VCT"),
        (read("c2"), "VCT"),
        (r#"{"Schema":{"branch":"exp/a"}}"#.into(), "VCTB"),
        (r#"{"Schema":{"branch":"exp/a","commit":"c1"}}"#.into(), "VCT"),
        (r#"{"Schema":{"branch":"exp/a","commit":"c2"}}"#.into(), "VCT"),
        (r#"{"SnapshotTables":{"branch":"exp/a","commit":"c1","after":null}}"#.into(), "VCT"),
        (r#"{"SnapshotTables":{"branch":"exp/a","commit":"c2","after":null}}"#.into(), "VCT"),
        ("\"Branches\"".into(), "VCTB"),
        (r#"{"Tags":{"after":null}}"#.into(), "VCT"),
        (r#"{"Log":{"branch":"exp/a","limit":1}}"#.into(), "VCTB"),
        (r#"{"Log":{"branch":"exp/a","start":"c1","limit":1}}"#.into(), "VCT"),
        (r#"{"Observe":{"branch":"exp/a","run":null,"mode":"Once"}}"#.into(), "VCTB"),
        (r#"{"Failures":{"branch":"exp/a","prefix":"","after":null}}"#.into(), "VCTB"),
        (r#"{"Health":{"watch":false}}"#.into(), "VCTB"),
        ("\"OnlineServices\"".into(), "VCTB"),
        (r#"{"PlanFingerprint":{"branch":"exp/a"}}"#.into(), "VCTB"),
        (r#"{"PlanFiles":{"branch":"exp/a"}}"#.into(), "CB"),
        (r#"{"PlanFiles":{"branch":"exp/a","commit":"c1"}}"#.into(), "C"),
        (r#"{"Maintenance":{"Diff":{"range":"a..b"}}}"#.into(), "VCT"),
        (format!(r#"{{"Subscribe":{{"branch":"exp/a","table":"{TABLE}"}}}}"#), "VCTB"),
        (r#"{"Subscribe":{"branch":"exp/a","table":"a.tlane:u"}}"#.into(), "VCB"),
        (format!(r#"{{"Watch":[{{"Subscribe":{{"branch":"exp/a","table":"{TABLE}"}}}}]}}"#), "VCTB"),
        // Following one table that is not allowed refuses them all.
        (
            format!(
                r#"{{"Watch":[{{"Subscribe":{{"branch":"exp/a","table":"{TABLE}"}}}},{{"Subscribe":{{"branch":"exp/a","table":"a.tlane:u"}}}}]}}"#
            ),
            "VCB",
        ),
        (r#"{"Subscribe":{"branch":"main","table":"a.tlane:u"}}"#.into(), "VC"),
        (r#"{"Subscribe":{"branch":"exp/a","table":"a.tlane:t","since":"c1"}}"#.into(), "VCTB"),
        // Reads of the whole project.
        ("\"Resources\"".into(), "VCB"),
        ("\"Telemetry\"".into(), "VCB"),
        (r#"{"Tracked":""}"#.into(), "VC"),
        (r#"{"BranchHeads":{"branch":"exp/a"}}"#.into(), "VCB"),
        (r#"{"Doctor":{"branch":"exp/a"}}"#.into(), "VCB"),
        (r#"{"Storage":{"Usage":{"branch":"exp/a"}}}"#.into(), "VCB"),
        (r#"{"Storage":{"Evicted":{"commit":"c1"}}}"#.into(), "VC"),
        // For `T`, the owner then checks the file itself: `identity/files.rs`.
        (r#"{"BlobSign":{"descriptor":[]}}"#.into(), "VCTB"),
        (r#"{"Maintenance":"Pins"}"#.into(), "VC"),
        (r#"{"Maintenance":{"Policy":null}}"#.into(), "T"),
        (changes("\"Head\""), "VCB"),
        (changes(r#"{"Commit":"c1"}"#), "VC"),
        (changes(&format!(r#"{{"Proposed":[{commit},{{}}]}}"#)), "VCB"),
        (changes(&format!(r#"{{"Proposed":[{tree},{{}}]}}"#)), "CB"),
        (changes(&format!(r#"{{"Proposed":[{commit},{{"dep":{commit}}}]}}"#)), "CB"),
        (editor("\"Head\""), "VCB"),
        (editor(&format!(r#"{{"Proposed":[{tree},{{}}]}}"#)), "CB"),
        // Plans and runs.
        (format!(r#"{{"PlanInputs":{}}}"#, plan(&current, "{}")), "VCB"),
        (format!(r#"{{"Plan":{}}}"#, plan(&current, "{}")), "VCTB"),
        (format!(r#"{{"Plan":{}}}"#, plan(&tree, "{}")), "CB"),
        (format!(r#"{{"Plan":{}}}"#, plan(&current, &format!(r#"{{"dep":{commit}}}"#))), "CB"),
        (format!(r#"{{"Run":{}}}"#, run(plan(&current, "{}"))), "CTB"),
        (format!(r#"{{"Run":{}}}"#, run(plan(&commit, "{}"))), "CTB"),
        (format!(r#"{{"Run":{}}}"#, run(plan(&tree, "{}"))), "CB"),
        (format!(r#"{{"Run":{}}}"#, run(plan(r#"{"Recorded":"c1"}"#, "{}"))), "CT"),
        (format!(r#"{{"Run":{}}}"#, run(plan(&current, &format!(r#"{{"dep":{commit}}}"#)))), "CB"),
        (
            format!(
                r#"{{"RunContinuous":{{"run":{},"options":{{"debounce_ms":1}}}}}}"#,
                run(plan(&current, "{}"))
            ),
            "CTB",
        ),
        (
            r#"{"Retry":{"branch":"exp/a","run":null,"workers":null,"only_errors":false,"filter":null}}"#
                .into(),
            "CTB",
        ),
        (r#"{"CancelRun":"r"}"#.into(), "CTB"),
        (format!(r#"{{"StageSource":{tree}}}"#), "CB"),
        (format!(r#"{{"StageSource":{commit}}}"#), "CB"),
        // Changes.
        (edit("t"), "TB"),
        (r#"{"BlobPut":{"length":1}}"#.into(), "TB"),
        (r#"{"ChangeBranch":{"branch":"exp/a","change":"Delete"}}"#.into(), "TB"),
        (r#"{"ChangeBranch":{"branch":"exp/a","change":{"Reset":"main"}}}"#.into(), "T"),
        (r#"{"ChangeTag":{"name":"v","commit":"c1","change":{"Create":{"run":"r"}}}}"#.into(), "T"),
        (r#"{"Maintenance":{"Unpin":"x"}}"#.into(), "T"),
        (r#"{"Receive":{"remote":"r","ticket":"t"}}"#.into(), "T"),
        (r#"{"Maintenance":{"Gc":{"dry_run":true,"drop":null,"branch":"exp/a"}}}"#.into(), "TB"),
        (r#"{"Maintenance":{"Policy":"x"}}"#.into(), "T"),
        (r#"{"Service":{"name":"s","change":"Drain"}}"#.into(), "TB"),
        (r#"{"Program":{"branch":"exp/a","name":"p","change":"Start"}}"#.into(), "TB"),
        (r#"{"Program":{"branch":"exp/a","name":"p","change":"Status"}}"#.into(), "VCTB"),
        (r#"{"Remove":{}}"#.into(), "T"),
        (
            r#"{"OpenActor":{"lifetime":"l","resume":false,"name":"a","branch":"exp/a","user_branch":null}}"#
                .into(),
            "TB",
        ),
        // Only a token without any limit manages tokens.
        (r#"{"Tokens":"List"}"#.into(), ""),
        (r#"{"Secrets":"List"}"#.into(), "TB"),
        (r#"{"Secrets":{"Get":{"name":"s"}}}"#.into(), "TB"),
        // All data and source, or a whole session.
        (r#"{"ExportSource":"exp/a"}"#.into(), "VCB"),
        (r#"{"Offer":"exp/a"}"#.into(), "VCB"),
        (format!(r#"{{"Federated":["exp/a",{query},[]]}}"#), "VCB"),
        (r#"{"Ui":{"listen":"","branch":"exp/a","visitors":{"open":null,"hosts":[]}}}"#.into(), "B"),
        (r#"{"App":{"name":"a","access":{},"branch":"exp/a","token":null,"gateways":{}}}"#.into(), "B"),
        ("\"StepDown\"".into(), ""),
    ];
    let mut seen: Map<&str, usize> = SEALED.into_iter().map(|name| (name, 0)).collect();
    for (json, expected) in lines {
        let operation: Operation = serde_json::from_str(&json).unwrap_or_else(|e| panic!("{json}: {e}"));
        *seen.entry(name(&operation)).or_default() += 1;
        let allowed: String =
            tokens().iter().filter(|(_, t)| t.allows(&operation).is_ok()).map(|(name, _)| *name).collect();
        assert_eq!(allowed, expected, "{json}");
        assert!(Access::everything().allows(&operation).is_ok(), "{json}");
        only_what_it_needs(&operation, &json);
        let nothing = Access::preset("worker").unwrap().allows(&operation).is_ok();
        assert_eq!(
            nothing,
            matches!(operation, Operation::Cancel | Operation::Permissions),
            "a worker only joins: {json}"
        );
    }
    assert_eq!(seen.len(), COUNT, "an operation has no line: {seen:?}");
}
