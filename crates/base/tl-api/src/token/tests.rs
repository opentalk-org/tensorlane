use tl_run::Preview;

use super::*;
use crate::{Operation, Parameters, Query, SubscribeRequest};

fn sql(branch: &str) -> Operation {
    let query = Query { statement: "SELECT 1".into(), parameters: Parameters::default() };
    Operation::Sql { branch: branch.into(), query, pin: None }
}

#[test]
fn a_narrowed_token_does_only_what_it_names() -> Result<()> {
    let mut access = Access::default();
    access.grant(Permission::Read, Some("flow.tlane:a".into()));
    access.branches = Some(Set::from(["exp/*".into()]));
    access.check()?;
    let watch = |table: &str| {
        Operation::Subscribe(SubscribeRequest { branch: "exp/a".into(), table: table.into(), since: None })
    };
    access.allows(&watch("flow.tlane:a"))?;
    access.allows(&sql("exp/a"))?;
    for refused in [
        watch("flow.tlane:b"),
        sql("main"),
        Operation::Doctor { branch: "exp/a".into() },
        Operation::Resources,
        Operation::Tokens(Tokens::List),
        Operation::Schema { branch: "exp/a".into(), commit: Some("c1".into()) },
        Operation::Watch(vec![watch("flow.tlane:a"), watch("flow.tlane:b")]),
        Operation::Tags { after: None },
        Operation::BlobPut(crate::BlobPutRequest { length: 1, ttl_s: None }),
    ] {
        assert!(matches!(access.allows(&refused), Err(Error::PermissionDenied(_))));
    }
    // An omitted branch would be chosen by the project, not by the token.
    let mut run = Access::preset("client")?;
    run.branches = Some(Set::from(["exp/*".into()]));
    let selection =
        crate::Selection { target: crate::Target::Preset("nightly".into()), from_ref: None, cache: None };
    let mut plan = Plan {
        source: crate::Source::Current,
        overrides: Default::default(),
        selection,
        branch: None,
        local_branch: None,
        user_branch: None,
        locked: false,
    };
    assert!(run.allows(&Operation::Plan(Box::new(plan.clone()))).is_err());
    plan.branch = Some("exp/a".into());
    run.allows(&Operation::Plan(Box::new(plan)))
}

#[test]
fn an_actor_opens_by_a_short_name_but_not_by_a_commit_of_another_branch() -> Result<()> {
    let open = |source| {
        Operation::OpenActor(Box::new(crate::OpenActor {
            name: "counter".into(),
            source,
            branch: Some("exp/a".into()),
            lifetime: "x".into(),
            resume: None,
            user_branch: None,
            locked: false,
        }))
    };
    let mut access = Access::default();
    access.grant(Permission::Call, Some("a.tlane:counter".into()));
    access.allows(&open(crate::Source::Current))?;
    access.allows(&open(crate::Source::Recorded("c1".into())))?;
    access.branches = Some(Set::from(["exp/*".into()]));
    access.allows(&open(crate::Source::Current))?;
    for refused in [access.clone(), Access::preset("viewer")?] {
        let denied = refused.allows(&open(crate::Source::Recorded("c1".into())));
        assert!(matches!(denied, Err(Error::PermissionDenied(_))), "{denied:?}");
    }
    Ok(())
}

#[test]
fn unsafe_and_unusable_tokens_are_refused() {
    let with = |change: fn(&mut Access)| {
        let mut access = Access::preset("client").unwrap();
        change(&mut access);
        access.check()
    };
    assert!(with(|_| {}).is_ok());
    assert!(with(|a| drop(a.allow.insert(Permission::Read, Some(Set::from(["t".into()]))))).is_err());
    assert!(with(|a| drop(a.allow.insert(Permission::Storage, Some(Set::from(["t".into()]))))).is_err());
    assert!(with(|a| a.branches = Some(Set::from(["*/x".into()]))).is_err());
    for origin in
        ["*", "https://*.a.com", "https://a.com/", "https://a.com/x", "ftp://a.com", "https://u@a.com"]
    {
        let mut access = Access::preset("client").unwrap();
        access.origins = Set::from([origin.to_string()]);
        assert!(access.check().is_err(), "{origin}");
    }
    assert!(with(|a| drop(a.allow.insert(Permission::Call, Some(Set::new())))).is_err());
    // An app that declares nothing has a token too, which allows nothing.
    assert!(Access::default().check().is_ok());
    assert!(Access::default().allows(&Operation::Branches).is_err());
}

use crate::Plan;

#[test]
fn cleaning_up_and_pinning_need_more_than_reading() -> Result<()> {
    use crate::{
        Gc,
        Maintenance::{Pin, Pins, Policy, Unpin},
        Storage,
    };
    let main = || "main".to_owned();
    let gc = |dry_run| {
        Operation::Maintenance(crate::Maintenance::Gc(Gc { dry_run, branch: main(), ..Default::default() }))
    };
    let viewer = Access::preset("viewer")?;
    for read in [Operation::Storage(Storage::Usage { branch: main() }), Operation::Maintenance(Pins)] {
        viewer.allows(&read)?;
    }
    let pin = || Operation::Maintenance(Pin { target: "flow.tlane:a".into(), reference: None });
    let unpin = || Operation::Maintenance(Unpin("pin/a".into()));
    let policy = |value: Option<String>| Operation::Maintenance(Policy(value));
    for refused in [gc(true), gc(false), policy(None), policy(Some("{}".into())), pin(), unpin()] {
        assert!(matches!(viewer.allows(&refused), Err(Error::PermissionDenied(_))));
    }
    // One of the two permissions does not stand in for the other.
    let mut storage = Access::default();
    storage.grant(Permission::Storage, None);
    storage.allows(&gc(false))?;
    storage.allows(&policy(None))?;
    assert!(storage.allows(&pin()).is_err());
    let mut branches = Access::default();
    branches.grant(Permission::Branches, None);
    branches.allows(&pin())?;
    branches.allows(&unpin())?;
    assert!(branches.allows(&gc(true)).is_err());
    Ok(())
}

#[test]
fn code_by_its_git_name_needs_the_right_to_all_code() -> Result<()> {
    use crate::{EditAction, EditRequest, Program, ProgramChange, Revision, Source};
    let sha = || tl_run::GitRevision::parse(&"1".repeat(40)).unwrap();
    let plan = |source: Source| Plan {
        source,
        overrides: Default::default(),
        selection: crate::Selection {
            target: crate::Target::Preset("quick".into()),
            from_ref: None,
            cache: None,
        },
        branch: Some("main".into()),
        local_branch: None,
        user_branch: None,
        locked: false,
    };
    let edit = |source: Source| EditRequest {
        source,
        path: "a.tlane".into(),
        name: "numbers".into(),
        branch: Some("main".into()),
        local_branch: None,
        user_branch: None,
        locked: false,
        action: EditAction::Append,
        data_only: true,
        coalesce_ms: None,
    };
    let open = |source: Source| crate::OpenActor {
        name: "counter".into(),
        source,
        branch: Some("main".into()),
        lifetime: "x".into(),
        resume: None,
        user_branch: None,
        locked: false,
    };
    let with = |source: &Source| {
        [
            Operation::Plan(Box::new(plan(source.clone()))),
            Operation::PlanInputs(Box::new(plan(source.clone()))),
            Operation::Edit(Box::new(edit(source.clone()))),
            Operation::OpenActor(Box::new(open(source.clone()))),
        ]
    };
    let proposed = |preview| {
        let at = Revision::Proposed(preview, Default::default());
        let editor = Operation::Editor { branch: "main".into(), at: at.clone(), requests: Vec::new() };
        let between = |from, to| {
            Operation::Changes(Box::new(crate::ChangesRequest {
                branch: "main".into(),
                from,
                to,
                file: None,
            }))
        };
        [editor, between(at.clone(), Revision::Head), between(Revision::Head, at)]
    };
    let mut access = Access::default();
    for permission in [Permission::Read, Permission::Edit, Permission::Call, Permission::Run] {
        access.grant(permission, None);
    }
    let mut coder = access.clone();
    coder.grant(Permission::Code, None);
    let mut limited = coder.clone();
    limited.branches = Some(Set::from(["main".into()]));

    let mut overridden = plan(Source::Current);
    overridden.overrides.insert("lib".into(), Preview::Commit(sha()));
    let more = [
        Operation::Plan(Box::new(overridden.clone())),
        Operation::PlanInputs(Box::new(overridden)),
        Operation::StageSource(Preview::Commit(sha())),
        Operation::StageSource(Preview::Tree(sha())),
    ];
    let named =
        [Source::Commit(sha()), Source::Tree(sha())].iter().flat_map(with).chain(more).collect::<Vec<_>>();
    let sent = [Preview::Commit(sha()), Preview::Tree(sha())].map(proposed).into_iter().flatten();
    for (at, operation) in named.into_iter().chain(sent).enumerate() {
        coder.allows(&operation)?;
        for refused in [&access, &limited] {
            let denied = refused.allows(&operation);
            assert!(matches!(denied, Err(Error::PermissionDenied(_))), "{at}: {denied:?}");
        }
    }
    for operation in with(&Source::Current) {
        access.allows(&operation)?;
        limited.allows(&operation)?;
    }
    // Where an app answers is enough to use it.
    for change in [ProgramChange::Status, ProgramChange::Start, ProgramChange::Stop] {
        let program = Operation::Program(Program { branch: "main".into(), name: "page".into(), change });
        assert!(coder.allows(&program).is_err(), "{change:?}");
        Access::everything().allows(&program)?;
    }
    Ok(())
}

#[test]
fn naming_the_source_of_a_checkout_needs_what_its_plans_need() -> Result<()> {
    let ask = |branch: &str, commit: Option<&str>| Operation::PlanFiles {
        branch: branch.into(),
        commit: commit.map(Into::into),
        source_only: true,
    };
    let viewer = Access::preset("viewer")?;
    let mut whole = viewer.clone();
    whole.grant(Permission::Code, None);
    whole.allows(&ask("main", None))?;
    whole.allows(&ask("main", Some("c1")))?;
    let limited = Access { branches: Some(Set::from(["exp/*".into()])), ..whole.clone() };
    let mut narrow = Access::default();
    narrow.grant(Permission::Read, Some("a.tlane:x".into()));
    narrow.grant(Permission::Code, None);
    for (access, operation) in
        [(&viewer, ask("main", None)), (&limited, ask("main", None)), (&narrow, ask("main", None))]
    {
        assert!(matches!(access.allows(&operation), Err(Error::PermissionDenied(_))));
    }
    Ok(())
}
