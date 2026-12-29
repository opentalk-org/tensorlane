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
