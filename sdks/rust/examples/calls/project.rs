//! The cases about actors, versions and the project itself.
use super::*;

pub async fn actors(Context { db, .. }: &Context) -> Checked {
    let echo = db.actor("sdk.tlane:echo");
    let (one, two) = futures::join!(echo.call::<i64>("add", (1,)), echo.call::<i64>("add", (2,)));
    same!((one?, two?), (1, 3), "calls keep their order");
    same!(collect(echo.stream::<i64>("count", (3,)).await?).await?, vec![0, 1, 2], "yielded values");
    let raised = fails(echo.call::<i64>("fail", ()).await, Kind::Actor, "a method that raises")?;
    same!(
        (raised.raised.as_deref(), raised.message.contains("three")),
        (Some("ValueError"), true),
        "what it raised"
    );
    same!(echo.call::<i64>("add", (1,)).await?, 4, "the session goes on");
    let twice =
        echo.method("twice", ()).input(stream::iter([4, 5, 6])).named("plus", 1).stream::<i64>().await?;
    same!(collect(twice).await?, vec![9, 11, 13], "streamed both ways");
    let broken = echo.method("twice", ()).input(stream::iter([1.0, f64::NAN])).stream::<f64>().await?;
    fails(collect(broken).await, Kind::Schema, "input that fails")?;
    echo.close().await?;
    let other = db.actor("sdk.tlane:echo");
    fails(other.call::<i64>("absent", ()).await, Kind::NotFound, "a method that does not exist")?;
    fails(other.call::<i64>("add", (f64::NAN,)).await, Kind::Schema, "a value JSON would change")?;
    same!(other.call::<i64>("add", (1,)).await?, 1, "a first call that was refused leaves the actor usable");
    other.close().await?;
    same!(other.call::<i64>("add", (1,)).await?, 2, "a closed session is taken up again");
    other.close().await?;
    Ok(())
}

pub async fn versions(Context { db, branch, .. }: &Context) -> Checked {
    let at = branch.as_str();
    let log = db.log(None, 2).await?;
    let (head, before) = (&log[0].commit, &log[1].commit);
    let one = |ask: Sql| async { ask.first::<Row>().await.map(|row| row.and_then(|row| row["n"].as_i64())) };
    same!(&db.log(Some(before), 1).await?[0].commit, before, "history from a commit");
    let count = "SELECT count(*) AS n FROM \"sdk.tlane:clips\"";
    same!(one(db.sql(count).at(before)).await?.is_some_and(|n| n > 0), true, "an older version");
    db.diff(before, head).await?;
    let revision = |commit: &String| Revision::Commit(commit.clone());
    same!(db.changes(revision(before), revision(head), None).await?["files"].is_array(), true, "changes");
    let read = Inspection {
        commit: head.clone(),
        live: false,
        block: Some(0),
        position: None,
        trace: false,
        trace_column: None,
    };
    let block = db.inspect(count, read).rows::<Row>().await?;
    same!(block.snapshot.as_ref().map(|snapshot| &snapshot.commit), Some(head), "one block of a version");
    let planned = db.plan_files(None).await?;
    let path = &planned.plans[0].file;
    let source = db.code().at(planned.source.clone()).read(path).await?;
    same!(source, db.code().read(path).await?, "the code it planned");
    same!(
        db.plan_files(Some(head.clone())).await?.fingerprint,
        None,
        "what each file of a version would run"
    );
    let compared = db.changes(revision(head), planned.source, None).await;
    same!(compared.is_err(), planned.hosted, "changes of the planned code, which only a checkout has");
    same!(db.branches().await?.iter().any(|branch| branch.name == at), true, "branches");
    db.compare_branches(at).await?;
    let mut run = db.run("sdk.tlane:result").start().await?;
    let made = commit(run.wait().await?);
    db.tag("sdk-tag", &run).await?;
    let names = |page: Vec<_>| page.into_iter().map(|tag: tl_api::RunTag| tag.name).collect::<Vec<_>>();
    same!(names(db.tags(None).await?.entries), vec!["sdk-tag".to_owned()], "tags");
    let count = "SELECT count(*) AS n FROM \"sdk.tlane:result\"";
    same!(one(db.sql(count).at("sdk-tag")).await?, Some(2), "a query at a tag");
    same!(db.log(Some("sdk-tag"), 1).await?[0].commit.clone(), made.clone(), "history at a tag");
    same!(db.schema(Some("sdk-tag")).await?.commit, Some(made), "the schema at a tag");
    let source = db.code().at("sdk-tag").read("sdk_calls.py").await?;
    same!(source.as_str().is_some_and(|text| text.contains("def double")), true, "source at a tag");
    db.untag("sdk-tag").await?;
    same!(db.tags(None).await?.entries.len(), 0, "no tags");
    let pinned = db.pin("sdk.tlane:result", Some(head)).await?;
    let Some(Change::Pin { id, .. }) = pinned.first() else { return Err("expected a pin".into()) };
    same!(db.pins().await?.len(), 1, "pins");
    db.unpin(id).await?;
    same!(db.pins().await?.len(), 0, "no pins");
    let moved = db.branch(at).reset(before).await?;
    same!(moved.as_ref(), Some(before), "moving a branch back");
    let mut ahead = db.run("sdk.tlane:result").branch("exp/ahead").from(at).start().await?;
    let made = commit(ahead.wait().await?);
    let moved = db.branch(at).fast_forward("exp/ahead").await?;
    same!(moved, Some(made), "and forward");
    db.branch("exp/ahead").delete().await?;
    let trace = db.table("sdk.tlane:result").trace(0, Some("value")).await?;
    let seed = trace.lineage.iter().flatten().any(|row| row.table == "sdk.tlane:seed");
    same!(seed, true, "what made a value");
    Ok(())
}

pub async fn code(Context { db, .. }: &Context) -> Checked {
    let code = db.code();
    same!(code.files().await?.contains(&"sdk.tlane".to_owned()), true, "files");
    same!(
        code.read("sdk.tlane").await?.as_str().is_some_and(|text| text.contains("external clips")),
        true,
        "source"
    );
    same!(code.check().await?.len(), 0, "no diagnostics");
    same!(code.format("sdk.tlane").await?.is_array(), true, "formatting");
    same!(code.types("rust").await?.contains("pub count: Option<i64>"), true, "row types");
    same!((db.apps().list().await?.len(), db.apps().views().await?.len()), (0, 0), "apps and views");
    same!(db.apps().at(Revision::Checkout).list().await?.len(), 0, "apps of the checkout");
    Ok(())
}

pub async fn the_project(Context { db, server, branch, .. }: &Context) -> Checked {
    let schema = db.schema(None).await?;
    let clips = schema.tables.iter().any(|table| table.target == "sdk.tlane:clips");
    same!((clips, schema.actors.is_empty()), (true, false), "schema");
    db.health().await?;
    db.resources().await?;
    db.telemetry().await?;
    db.services().await?;
    db.doctor().await?;
    let storage = db.storage();
    storage.usage().await?;
    storage.evicted(None).await?;
    storage.candidates().await?;
    let policy = storage.policy().await?;
    let Some(Change::Policy(policy)) = policy.first() else { return Err("expected the policy".into()) };
    storage.set_policy(&serde_json::to_string(policy)?).await?;
    let ttl = json!({ "mode": "ttl", "ttl": 86400 }).to_string();
    let seen = storage.collect(Gc { dry_run: true, policy: Some(ttl), ..Gc::default() }).await?;
    let Some(Change::Collection { dry_run: true, stamp, .. }) = seen else {
        return Err(format!("what a cleanup would do: {seen:?}").into());
    };
    let changed = storage.collect(Gc { stamp: Some(stamp - 1), ..Gc::default() }).await;
    same!(changed.is_err(), true, "a cleanup of a store that changed");
    fails(db.service("absent").scale(2).await, Kind::NotFound, "an unknown service")?;
    same!(db.apps().start("page").await.is_err(), true, "an app without a window");
    if let Some(server) = server {
        let listed = server.projects().await?;
        let name = listed[0]["name"].as_str().ok_or("no name")?;
        same!(
            server.project(name).await?.on(branch).schema(None).await?.tables.is_empty(),
            false,
            "a listed project"
        );
        let gone = db.delete(None, false).await?.ok_or("nothing to remove")?;
        same!(gone.project.as_str(), name, "what a removal deletes");
        same!(db.delete(Some(("other", &gone)), false).await.is_err(), true, "a removal under another name");
    } else {
        same!(db.delete(None, false).await.is_err(), true, "removal without a window");
    }
    let (secrets, word) = (db.secrets(), "SDK_WORD".to_owned());
    secrets.set(&word, "hidden").await?;
    same!(
        (secrets.list().await?.contains(&word), secrets.get(&word).await?),
        (true, "hidden".to_owned()),
        "a secret"
    );
    secrets.remove(&word).await?;
    same!(secrets.list().await?.contains(&word), false, "a removed secret");
    Ok(())
}

pub async fn tokens(Context { db, connect, .. }: &Context) -> Checked {
    let access: Access =
        serde_json::from_value(json!({ "allow": { "read": ["sdk.tlane:result"] }, "limits": {} }))?;
    let (token, secret) = db.tokens().create("sdk reader", None, access).await?;
    let reader = connect.clone().token(secret).open().await?;
    let page = reader.table("sdk.tlane:result").rows::<Value>(Select::default()).await?;
    same!(page.rows.len(), 2, "what it may read");
    let other = reader.sql("SELECT * FROM \"sdk.tlane:clips\"").all::<Row>().await;
    fails(other, Kind::PermissionDenied, "another table")?;
    fails(reader.run("sdk.tlane:result").start().await, Kind::PermissionDenied, "a run")?;
    same!(db.tokens().list().await?.iter().any(|one| one.id == token.id), true, "tokens");
    db.tokens().revoke(&token.id).await?;
    fails(reader.schema(None).await, Kind::PermissionDenied, "a revoked token")?;
    Ok(())
}

pub async fn a_window_over_several_projects(Context { db, window, .. }: &Context) -> Checked {
    let Some((server, address)) = window else { return Ok(()) };
    let listed = server.projects().await?;
    let name = listed[0]["name"].as_str().ok_or("no name")?;
    // The token that the project takes opens it, also a narrow one, which lists no project.
    let access: Access =
        serde_json::from_value(json!({ "allow": { "read": ["sdk.tlane:result"] }, "limits": {} }))?;
    let (token, secret) = db.tokens().create("sdk narrow", None, access).await?;
    let narrow = server_at(address, &["tl_wrong", &secret], None)?.project(name).await?;
    same!(narrow.permissions().await?.len(), 1, "the token of a project");
    db.tokens().revoke(&token.id).await?;
    let found = loop {
        let found = server.search("clips").await?;
        if found["pending"] == 0 {
            break found;
        }
    };
    same!((found["results"].is_array(), &found["failed"]), (true, &json!([])), "a search");
    same!(
        (server.dependencies().await?.is_object(), server.impact(name).await?.is_object()),
        (true, true),
        "who uses whom"
    );
    same!(server.screen().tabs().await?.len(), 0, "open tabs");
    fails(server.screen().state(None, false).await, Kind::NotFound, "no open tab")?;
    Ok(())
}
