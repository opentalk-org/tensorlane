//! The Storage page's numbers, the daily cleanup, and a cleanup that stops
//! halfway. Time is supplied, so no test waits for a day.
use super::{fixture::Fixture, *};

const DAY: u64 = 86_400;

fn flow(factor: u32) -> String {
    format!(
        "let values = [1, 2, 3]\n\
         let scaled = sql`SELECT value * {factor} AS n FROM ${{values}}`\n"
    )
}

fn table<'a>(answer: &'a Value, name: &str) -> &'a Value {
    let tables = answer["tables"].as_array().unwrap();
    tables.iter().find(|t| t["name"] == name).unwrap_or_else(|| panic!("{name}: {answer}"))
}

/// Three runs, each with other code for `scaled`.
async fn edited() -> Result<Fixture> {
    let project = Fixture::new(&flow(2))?;
    project.run(&[], "one").await?;
    for (factor, title) in [(3, "two"), (4, "three\nmore")] {
        project.write(&flow(factor));
        project.run(&[], title).await?;
    }
    Ok(project)
}

fn now() -> u64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_secs()
}

#[test]
fn tables_list_their_versions_across_code_edits_and_sizes_add_up() -> Result<()> {
    on_worker_stack(async {
        let project = edited().await?;
        let answer = project.usage().await?;
        let scaled = table(&answer, "flow.tlane:scaled");
        let versions = scaled["versions"].as_array().unwrap();
        let titles: Vec<_> = versions.iter().map(|v| v["title"].as_str().unwrap()).collect();
        assert_eq!(titles, ["three", "two", "one"], "{answer}");
        assert_eq!(versions.iter().map(|v| v["current"] == true).collect::<Vec<_>>(), [true, false, false]);
        assert_eq!(versions[0]["keep"], json!([{"kind": "branch", "name": "main", "path": null}]));
        assert!(versions.iter().all(|v| v["rows"] == 3 && v["own_bytes"].as_u64() > Some(0)), "{answer}");
        assert_eq!((&scaled["droppable"], &scaled["source"]), (&json!(true), &json!(false)));
        assert_eq!(table(&answer, "flow.tlane:values")["source"], true, "{answer}");
        assert_eq!(table(&answer, "flow.tlane:values")["droppable"], false);

        let sum = |values: &Value, field: &str| -> u64 {
            values.as_array().unwrap().iter().map(|v| v[field].as_u64().unwrap()).sum()
        };
        assert_eq!(
            sum(&scaled["versions"], "own_bytes") + scaled["shared_bytes"].as_u64().unwrap(),
            scaled["bytes"].as_u64().unwrap()
        );
        assert_eq!(
            sum(&answer["tables"], "bytes") + answer["other_bytes"].as_u64().unwrap(),
            answer["stored"].as_u64().unwrap()
        );
        // Without a rule a cleanup frees nothing and no version is marked.
        assert_eq!((&answer["free"]["bytes"], &answer["auto"]), (&json!(0), &Value::Null));

        // A saved rule changes the answer at once: too young, and until when.
        project.rule(json!({"mode": "ttl", "ttl": 30 * DAY})).await?;
        let answer = project.usage().await?;
        let old = &table(&answer, "flow.tlane:scaled")["versions"][2];
        assert_eq!(old["free_bytes"], 0, "{old}");
        assert_eq!(old["eligible_at"].as_u64(), old["seen_at"].as_u64().map(|at| at + 30 * DAY), "{old}");

        // Deleted code: the table keeps its name from the run that made it.
        project.write("let values = [1, 2, 3]\n");
        project.run(&[], "gone").await?;
        let answer = project.usage().await?;
        let scaled = table(&answer, "flow.tlane:scaled");
        assert_eq!((&scaled["in_code"], &scaled["droppable"]), (&json!(false), &json!(false)), "{scaled}");
        Ok(())
    })
}

#[test]
fn a_daily_cleanup_runs_when_due_and_only_while_its_policy_asks_for_it() -> Result<()> {
    on_worker_stack(async {
        let project = edited().await?;
        let start = now();
        assert!(!project.owner.clean_if_due(start + 90 * DAY).await?, "off without a policy");
        let refused = project.rule(json!({"mode": "manual", "auto": true})).await.unwrap_err();
        assert!(refused.to_string().contains("needs a mode or keep_failed"), "{refused}");

        let daily = json!({"mode": "ttl", "ttl": DAY, "auto": true});
        project.rule(daily.clone()).await?;
        // Saving never deletes by itself: the first cleanup is a day away.
        assert!(!project.owner.clean_if_due(now()).await?);
        assert!(!project.owner.clean_if_due(start + DAY - 1).await?);
        // Turned off again before it was due.
        project.rule(json!({"mode": "ttl", "ttl": DAY})).await?;
        assert!(!project.owner.clean_if_due(start + 90 * DAY).await?);

        project.rule(daily).await?;
        let late = now() + 3 * DAY;
        assert!(project.owner.clean_if_due(late).await?);
        let answer = project.usage().await?;
        let versions = &table(&answer, "flow.tlane:scaled")["versions"];
        assert_eq!(versions.as_array().map(Vec::len), Some(1), "{answer}");
        assert_eq!(versions[0]["title"], "three");
        assert_eq!(answer["auto"], json!({"next_at": late + DAY, "failures": 0, "error": null}));
        let log = answer["collections"].as_array().unwrap();
        assert_eq!(log.len(), 1, "{answer}");
        assert_eq!((&log[0]["scheduled"], &log[0]["selected"]), (&json!(true), &json!(2)));
        assert_eq!(log[0]["principal"], "daily cleanup");

        // One that finds nothing moves on without filling the log.
        assert!(!project.owner.clean_if_due(late + 1).await?);
        assert!(project.owner.clean_if_due(late + DAY).await?);
        let answer = project.usage().await?;
        assert_eq!(answer["collections"].as_array().map(Vec::len), Some(1), "{answer}");
        Ok(())
    })
}

/// Regression: a cleanup that failed after withdrawing data left neither a
/// log record nor the notes that say why that data is gone.
#[test]
fn a_cleanup_that_stops_halfway_records_what_it_did_and_why_it_stopped() -> Result<()> {
    on_worker_stack(async {
        use std::os::unix::fs::PermissionsExt;
        let project = edited().await?;
        let first = project.owner.log(&project.caller, "main".into(), None, 3)?.page()?.pop().unwrap().commit;
        project.rule(json!({"mode": "ttl", "ttl": DAY, "auto": true})).await?;
        let due = now() + 2 * DAY;
        // Objects cannot be unlinked, so the cleanup fails after withdrawing.
        let folders = folders(&project.dir.path().join("objects"));
        let seal = |mode| {
            for folder in &folders {
                std::fs::set_permissions(folder, std::fs::Permissions::from_mode(mode)).unwrap();
            }
        };
        seal(0o500);
        let ran = project.owner.clean_if_due(due).await;
        seal(0o700);
        assert!(ran?);

        let answer = project.usage().await?;
        let log = &answer["collections"][0];
        assert_eq!((&log["selected"], &log["deleted_bytes"]), (&json!(2), &json!(0)), "{answer}");
        assert!(log["error"].as_str().is_some_and(|e| !e.is_empty()), "{log}");
        assert_eq!(answer["auto"]["error"], log["error"], "{answer}");
        assert_eq!(answer["auto"]["next_at"], due + 600);
        let gone = project.owner.evicted(&project.caller, first.clone()).await?;
        assert_eq!(gone["evicted"].as_array().map(Vec::len), Some(1), "{gone}");
        assert_eq!(gone["evicted"][0]["note"]["reason"], "ttl", "{gone}");
        assert_eq!(gone["evicted"][0]["note"]["gc_run"], log["id"]);

        // The retry deletes what was left.
        assert!(project.owner.clean_if_due(due + 600).await?);
        let answer = project.usage().await?;
        assert_eq!(answer["auto"]["error"], Value::Null, "{answer}");
        assert_eq!(answer["collections"].as_array().map(Vec::len), Some(2), "{answer}");
        assert!(answer["collections"][0]["deleted_bytes"].as_u64() > Some(0), "{answer}");
        Ok(())
    })
}

/// What old code computed may go. Everything the current code has must stay,
/// whichever run made it: the next plan still finds all of it.
#[test]
fn a_cleanup_keeps_all_that_the_code_or_another_branch_still_has() -> Result<()> {
    on_worker_stack(async {
        const LOOP: &str = "let start = [5]\n\
            let ramp = loop(max_iters = 3) {\n\
            let state = [...start, ...next_val]\n\
            let current = sql`SELECT max(value) AS value FROM ${state}`\n\
            let next_val = sql`SELECT value * 2 AS value FROM ${current}`\n\
            return current\n\
            }\n";
        let other =
            |n: u32| format!("let side = [7, 8]\nlet other = sql`SELECT value + {n} AS n FROM ${{side}}`\n");
        let project = Fixture::new(&format!("{LOOP}{}{}", flow(2), other(1)))?;
        let first = project.run(&[], "one").await?;
        // `dev` still has the first version of `scaled` and `other`.
        use tl_store::{RefEdit, References};
        let head = project.store.head("dev")?;
        project.store.edit_ref(RefEdit::Branch { head, from: first }).await?;
        project.write(&format!("{LOOP}{}{}", flow(3), other(1)));
        project.run(&["scaled"], "two").await?;
        project.write(&format!("{LOOP}{}{}", flow(4), other(1)));
        project.run(&["scaled"], "three").await?;
        let rows = |table: &'static str| {
            let project = &project;
            async move {
                let sql = format!("SELECT * FROM \"flow.tlane:{table}\"");
                Ok::<_, tl_core::Error>(project.read(sql, None).await?["rows"].clone())
            }
        };
        let before = [rows("scaled").await?, rows("ramp").await?, rows("other").await?];
        assert_eq!(before[0], json!([{"n": 4}, {"n": 8}, {"n": 12}]));

        project.rule(json!({"mode": "ttl", "ttl": DAY, "auto": true})).await?;
        assert!(project.owner.clean_if_due(now() + 3 * DAY).await?);
        let answer = project.usage().await?;
        assert_eq!(answer["collections"][0]["selected"], 1, "only the second `scaled`: {answer}");
        let versions = table(&answer, "flow.tlane:scaled")["versions"].as_array().unwrap();
        let titles: Vec<_> = versions.iter().map(|v| v["title"].as_str().unwrap()).collect();
        assert_eq!(titles, ["three", "one"], "{answer}");
        assert_eq!(versions[1]["keep"], json!([{"kind": "branch", "name": "dev", "path": null}]));
        assert_eq!([rows("scaled").await?, rows("ramp").await?, rows("other").await?], before);
        let states = |plan: Value| -> Vec<Value> {
            let nodes = plan["nodes"].as_array().unwrap().iter();
            nodes.filter(|n| n["state"] != "Cached").cloned().collect()
        };
        let plan = json!(project.owner.plan(&project.caller, project.plan(&["ramp", "other"])?).await?);
        assert_eq!(states(plan), Vec::<Value>::new());

        // Back to the second code: its result was freed, so it runs again.
        project.write(&format!("{LOOP}{}{}", flow(3), other(1)));
        project.run(&["scaled"], "back").await?;
        assert_eq!(rows("scaled").await?, json!([{"n": 3}, {"n": 6}, {"n": 9}]));
        Ok(())
    })
}

/// Later runs carry an old result along. Its age still counts from the last
/// run whose code had it, and a preview agrees with the stored rule.
#[test]
fn an_old_result_ages_from_its_last_code_and_protected_branches_keep_it() -> Result<()> {
    on_worker_stack(async {
        let project = edited().await?;
        let answer = project.usage().await?;
        let versions = &table(&answer, "flow.tlane:scaled")["versions"];
        let seen = versions[2]["seen_at"].as_u64().unwrap();
        let titled = |title: &str| {
            let versions = versions.as_array().unwrap().iter();
            versions.filter(|v| v["title"] == title).count()
        };
        assert_eq!((titled("one"), titled("two")), (1, 1));
        assert!(seen <= versions[0]["seen_at"].as_u64().unwrap());
        // The minimum age is an hour, so nothing is old enough yet; a rule
        // that names `main` keeps old results however old they are.
        let ttl = json!({"mode": "ttl", "ttl": 0});
        let (considered, preview) = project.preview(Some(ttl.clone())).await?;
        assert_eq!((considered, &preview["selected"]), (2, &json!(0)), "{preview}");
        let guarded = json!({"mode": "ttl", "ttl": 0, "protect_branches": ["main"]});
        assert_eq!(project.preview(Some(guarded.clone())).await?.0, 0);
        for policy in [ttl, guarded] {
            let proposed = project.preview(Some(policy.clone())).await?.0;
            project.rule(policy).await?;
            assert_eq!(proposed, project.preview(None).await?.0);
        }
        Ok(())
    })
}

fn folders(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut found = vec![root.to_owned()];
    let mut next = 0;
    while next < found.len() {
        let children = std::fs::read_dir(&found[next]).unwrap().map(|e| e.unwrap().path());
        found.extend(children.filter(|p| p.is_dir()).collect::<Vec<_>>());
        next += 1;
    }
    found
}

/// Nobody asked for a daily cleanup, so it must not fail what they ask for
/// meanwhile. It makes way and finishes later.
#[test]
fn queries_and_runs_during_a_daily_cleanup_succeed() -> Result<()> {
    on_worker_stack(async {
        let flow = |k: u32| -> String {
            let table = |t| {
                format!("let r{t} = [1, {t}]\nlet s{t} = sql`SELECT value * {k} + {t} AS n FROM ${{r{t}}}`\n")
            };
            (0..20).map(table).collect()
        };
        let project = Fixture::new(&flow(2))?;
        project.run(&[], "one").await?;
        for k in [3, 4] {
            project.write(&flow(k));
            project.run(&[], "more").await?;
        }
        project.rule(json!({"mode": "ttl", "ttl": DAY, "auto": true})).await?;
        let owner = &project.owner;
        let mut time = now() + 2 * DAY;
        let query = async |_: u32| {
            let sql = "SELECT n FROM \"flow.tlane:s7\"";
            project.read(sql, None).await.map(|_| ())
        };
        let cleaning = async |time| {
            let mut cleanup = std::pin::pin!(owner.clean_if_due(time));
            let mut asked = 0;
            loop {
                tokio::select! {
                    done = &mut cleanup => return done.map(|done| (done, asked)),
                    answer = query(asked) => answer?,
                }
                asked += 1;
            }
        };
        let (cleaned, _) = cleaning(time).await?;
        assert!(cleaned);
        // Runs start at any moment of a cleanup, new ones and full hits.
        for k in 5..11 {
            project.write(&flow(5 + k / 2));
            time += 2 * DAY;
            let start = async {
                tokio::time::sleep(std::time::Duration::from_millis(u64::from(k - 5) * 40)).await;
                project.run(&[], "during").await
            };
            let (cleaned, ran) = tokio::join!(owner.clean_if_due(time), start);
            cleaned?;
            ran?;
        }
        // Nothing of that counts as a failure, and the rest goes later.
        for _ in 0..20 {
            time += DAY;
            assert!(owner.clean_if_due(time).await?);
        }
        let answer = project.usage().await?;
        assert_eq!((&answer["auto"]["failures"], &answer["auto"]["error"]), (&json!(0), &Value::Null));
        let tables = answer["tables"].as_array().expect("tables");
        let left = tables.iter().flat_map(|t| t["versions"].as_array().expect("versions"));
        let old = left.filter(|v| v["current"] == false && v["evicted"].is_null() && v["own_bytes"] != 0);
        assert_eq!(old.count(), 0);
        Ok(())
    })
}

/// An edit that does not change the result leaves two versions with one
/// table. Neither frees anything alone, so a cleanup takes both.
#[test]
fn old_versions_with_one_table_leave_together() -> Result<()> {
    on_worker_stack(async {
        let project = Fixture::new(&flow(2))?;
        project.run(&[], "one").await?;
        project.write(&flow(2).replace("value * 2", "value + value"));
        project.run(&["scaled"], "two").await?;
        project.rule(json!({"mode": "ttl", "ttl": DAY, "auto": true})).await?;
        // The current code has the same table, so nothing can go yet.
        assert!(project.owner.clean_if_due(now() + 3 * DAY).await?);
        let sql = "SELECT * FROM \"flow.tlane:scaled\"";
        let rows = project.read(sql, None).await?["rows"].clone();
        assert_eq!(rows, json!([{"n": 2}, {"n": 4}, {"n": 6}]));

        project.write(&flow(5));
        project.run(&["scaled"], "three").await?;
        assert!(project.owner.clean_if_due(now() + 6 * DAY).await?);
        let answer = project.usage().await?;
        assert_eq!(answer["collections"][0]["selected"], 2, "{answer}");
        assert!(answer["collections"][0]["deleted_bytes"].as_u64().unwrap() > 0, "{answer}");
        let versions = table(&answer, "flow.tlane:scaled")["versions"].as_array().unwrap();
        assert_eq!(versions.len(), 1, "{answer}");
        let rows = project.read(sql, None).await?["rows"].clone();
        assert_eq!(rows, json!([{"n": 5}, {"n": 10}, {"n": 15}]));
        Ok(())
    })
}
