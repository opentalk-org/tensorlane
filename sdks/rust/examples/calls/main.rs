//! Every call of the SDK against a real project: the cases of
//! `sdks/js/tests/calls.js` and `sdks/python/tests/sdk/calls.py`. `crates/tl/tests/api/sdk.py`
//! starts it with `{"address":…,"token":…,"ca":…,"branch":…}` on a branch of its own.
use futures::{future::BoxFuture, stream};
use serde_json::{Map, Value, json};
use std::{num::NonZeroU64, time::Duration};
use tl_client::{server as server_at, *};

type Row = Map<String, Value>;
type Checked = std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>;

pub struct Context {
    db: Project,
    server: Option<Server>,
    window: Option<(Server, String)>,
    connect: Connect,
    branch: String,
}

macro_rules! same {
    ($got:expr, $expected:expr, $what:literal) => {{
        let (got, expected) = ($got, $expected);
        if got != expected {
            return Err(format!("{}: got {got:?}, expected {expected:?}", $what).into());
        }
    }};
}
mod edges;
mod project;
use edges::{pages_that_end_on_hard_values, what_is_refused};
use project::{a_window_over_several_projects, actors, code, the_project, tokens, versions};

fn fails<T>(done: Result<T>, kind: Kind, what: &str) -> std::result::Result<Error, String> {
    match done {
        Ok(_) => Err(format!("{what}: expected {kind:?}")),
        Err(error) if error.kind == kind => Ok(error),
        Err(error) => Err(format!("{what}: expected {kind:?}, got {error:?}")),
    }
}
async fn collect<R: serde::de::DeserializeOwned>(mut values: Yielded<R>) -> Result<Vec<R>> {
    let mut all = Vec::new();
    while let Some(value) = values.next().await {
        all.push(value?);
    }
    Ok(all)
}
fn clip(id: i64, text: &str) -> Value {
    json!({ "id": id, "text": text, "size": 1, "sound": null })
}
fn commit(run: &RunInfo) -> String {
    match &run.progress.state {
        RunState::Succeeded(commit) => commit.clone(),
        other => panic!("expected a complete run, got {other:?}"),
    }
}

async fn rows_types_and_parameters(Context { db, .. }: &Context) -> Checked {
    #[derive(serde::Deserialize)]
    struct Values {
        big: i64,
        nan: f64,
        list: Vec<i64>,
        tensor: Vec<i64>,
        word: String,
    }
    let ask =
        "SELECT 9007199254740993 AS big, CAST('NaN' AS DOUBLE) AS nan, make_array(9007199254740993) AS list,
        arrow_cast(make_array(9007199254740993), 'FixedSizeList(1, Int64)') AS tensor, :word AS word";
    let mut rows = db.sql(ask).set("word", "é").rows::<Values>().await?;
    let row = rows.next().await.ok_or("no row")??;
    let big = 9007199254740993;
    same!(
        (row.big, row.nan.is_nan(), row.list, row.tensor, row.word.as_str()),
        (big, true, vec![big], vec![big], "é"),
        "values"
    );
    same!(
        rows.columns()[2].of.clone(),
        Type::Nested(Nested::List(Box::new(Type::Plain("Int64".into())))),
        "a type"
    );
    same!(rows.next().await.is_none(), true, "the end");
    same!(
        db.sql("SELECT ? AS n").bind(2).first::<Value>().await?,
        Some(json!({ "n": 2 })),
        "a list of parameters"
    );
    fails(db.sql("SELECT * FROM nothing").all::<Row>().await, Kind::Schema, "an unknown table")?;
    let mut batches = db.sql("SELECT value FROM \"sdk.tlane:seed\"").arrow().await?;
    let (mut count, mut names) = (0, Vec::new());
    while let Some(batch) = batches.next().await {
        let batch = batch?;
        count += batch.num_rows();
        names = batch.schema().fields().iter().map(|field| field.name().clone()).collect();
    }
    same!((count, names), (2, vec!["value".to_owned()]), "Arrow");
    Ok(())
}

async fn runs(Context { db, .. }: &Context) -> Checked {
    let plan = db.plan("sdk.tlane:result").show().await?;
    let mut run = db.run("sdk.tlane:result").expect(&plan).message("from the SDK").start().await?;
    let (mut states, mut last) = (run.watch(), None);
    while let Some(state) = states.next().await {
        last = Some(state?);
    }
    same!(
        last.is_some_and(|last| matches!(last.progress.state, RunState::Succeeded(_))),
        true,
        "the last state"
    );
    let done = run.wait_for(Some(Duration::from_secs(1))).await?.clone();
    same!((done.run_message.as_str(), commit(&done).len()), ("from the SDK", 64), "a finished run");
    let rows = db.sql("SELECT value FROM \"sdk.tlane:result\" ORDER BY value").all::<Value>().await?;
    same!(rows, vec![json!({ "value": 62 }), json!({ "value": 64 })], "its rows");
    same!(db.runs().latest().await?.id().clone(), run.id().clone(), "the latest run");
    same!(commit(&db.runs().get(run.id()).await?.info), commit(&done), "a run by its ID");
    let printed = run.logs().all::<Row>().await?;
    let printed =
        printed.iter().filter(|row| row["line"].as_str().is_some_and(|line| line.contains("doubling")));
    same!(printed.count(), 2, "what it printed");
    same!((run.errors().await?.len(), run.cancel().await?), (0, false), "a finished run");
    same!(db.runs().failed(None).await?.entries.len(), 0, "failed runs");
    same!(db.run("sdk.tlane:absent").start().await.is_err(), true, "an unknown target");
    fails(db.run("sdk.tlane:result other").start().await, Kind::Definition, "names of no file")?;
    db.plan_fingerprint().await?;
    let mut tried = db.run("sdk.tlane:result").try_rows(NonZeroU64::MIN).start().await?;
    let trial = tried.info.branch.clone();
    same!(
        (trial.starts_with("try/"), tried.wait().await?.progress.completed_rows <= 1),
        (true, true),
        "a try"
    );
    same!(
        db.run("sdk.tlane").try_rows(NonZeroU64::MIN).start().await.is_err(),
        true,
        "a try without a table"
    );
    let copy = db.run("sdk.tlane:result").commit(commit(&done)).from(commit(&done)).branch("exp/sdk-copy");
    let mut copy = copy.start().await?;
    same!(copy.info.branch.as_str(), "exp/sdk-copy", "a version on another branch");
    commit(copy.wait().await?);
    db.branch("exp/sdk-copy").delete().await?;
    db.branch(&trial).delete().await?;
    same!(db.permissions().await?.contains(&Permission::Run), true, "what this token may do");
    let mut again = db.run("sdk.tlane:result").follow(Duration::from_millis(50), None).await?;
    same!(&again.status().await?.progress.state, &RunState::Running, "the state of a continuous run");
    same!(again.cancel().await?, true, "stopping a continuous run");
    Ok(())
}

async fn edits_and_pages(Context { db, .. }: &Context) -> Checked {
    let clips = db.table("sdk.tlane:clips");
    same!(
        clips.append(&[clip(1, "a"), clip(2, "b"), clip(9007199254740993, "big")]).await?.rows,
        3,
        "appended"
    );
    clips.upsert(&[clip(2, "B")]).await?;
    clips.delete(&[json!({ "id": 1 })]).await?;
    let rows = db.sql("SELECT id, text FROM \"sdk.tlane:clips\" ORDER BY id").all::<(i64, String)>().await;
    same!(rows.is_err(), true, "a row is a record, not a list");
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Clip {
        id: i64,
        text: String,
    }
    let rows = db.sql("SELECT id, text FROM \"sdk.tlane:clips\" ORDER BY id").all::<Clip>().await?;
    let expected = [(2, "B"), (9007199254740993, "big")].map(|(id, text)| Clip { id, text: text.into() });
    same!(rows, expected, "edited rows");
    clips.append(&[clip(3, "x"), clip(4, "x"), clip(5, "x")]).await?;
    let (mut pages, mut after) = (Vec::new(), None);
    loop {
        let select = Select {
            sort: Some("-id".into()),
            columns: Some(vec!["id".into()]),
            filter: Some("id < :most".into()),
            parameters: [("most".to_owned(), 100.into())].into(),
            limit: Some(2),
            after,
            at: None,
        };
        let page = clips.rows::<Value>(select).await?;
        pages.push(page.rows.iter().map(|row| row["id"].as_i64().unwrap_or(0)).collect::<Vec<_>>());
        after = page.next;
        if after.is_none() {
            break;
        }
    }
    same!(pages, vec![vec![5, 4], vec![3, 2], vec![]], "sorted pages");
    let first = clips.rows::<Value>(Select { limit: Some(3), ..Select::default() }).await?;
    let second =
        clips.rows::<Value>(Select { limit: Some(3), after: first.next, ..Select::default() }).await?;
    same!(second.rows.len(), 2, "pages in stored order");
    same!(clips.append(&[clip(3, "again")]).await.is_err(), true, "a duplicate key");
    Ok(())
}

async fn files(Context { db, .. }: &Context) -> Checked {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Clip {
        id: i64,
        text: String,
        size: i64,
        sound: File,
    }
    let bytes: Vec<u8> = (0..2_500_000u32).map(|i| (i * 7) as u8).collect();
    let (clips, stored) = (db.table("sdk.tlane:clips"), db.files().put(bytes.clone()).await?);
    let row = |id, sound| Clip { id, text: "file".into(), size: 1, sound };
    clips.append(&[row(50, stored.into()), row(51, File::Inline(vec![1, 2, 3]))]).await?;
    let ask = "SELECT * FROM \"sdk.tlane:clips\" WHERE id >= 50 AND id < 60 ORDER BY id";
    let rows = db.sql(ask).all::<Clip>().await?;
    same!(db.files().read(&rows[1].sound, None).await?, vec![1, 2, 3], "bytes sent in the row");
    let File::Stored(stored) = &rows[0].sound else { return Err("expected a stored file".into()) };
    same!(db.files().read(&rows[0].sound, None).await? == bytes, true, "an uploaded file");
    let text: FileRef = stored.to_string().parse()?;
    same!(db.files().read(&text.into(), Some(5..8)).await?, bytes[5..8].to_vec(), "a range, by its text");
    let absent: FileRef = format!("00000000{}", &stored.to_string()[8..]).parse()?;
    fails(clips.append(&[row(52, absent.into())]).await, Kind::NotFound, "a file that nobody stored")?;
    Ok(())
}

async fn watching(Context { db, .. }: &Context) -> Checked {
    let clips = db.table("sdk.tlane:clips");
    let first = clips.watch(None).await?.next().await.ok_or("no change")??;
    same!(first.rows_added, 3, "the first change of the table");
    let before = db.log(None, 1).await?.remove(0).commit;
    let (mut one, mut two) =
        (clips.watch(Some(before.clone())).await?, clips.watch(Some(before.clone())).await?);
    let made = clips.append(&[clip(70, "seen")]).await?.commit;
    let (first, second) = futures::join!(one.next(), two.next());
    let (first, second) = (first.ok_or("ended")??, second.ok_or("ended")??);
    same!((&first.commit_id, &second.commit_id, first.rows_added), (&made, &made, 1), "both see the change");
    drop(one);
    let later = clips.append(&[clip(71, "later")]).await?.commit;
    same!(two.next().await.ok_or("ended")??.commit_id, later.clone(), "the other goes on");
    let mut resumed = clips.watch(Some(before)).await?;
    let (first, second) = (resumed.next().await.ok_or("ended")??, resumed.next().await.ok_or("ended")??);
    same!((first.commit_id, second.commit_id), (made, later), "resuming catches up");
    Ok(())
}

type Case = for<'a> fn(&'a Context) -> BoxFuture<'a, Checked>;
macro_rules! cases {
    ($($name:ident),*) => { [$((stringify!($name), (|context| Box::pin($name(context))) as Case)),*] };
}

#[tokio::main]
async fn main() -> Checked {
    let given: Value = serde_json::from_str(&std::env::args().nth(1).ok_or("expected the options as JSON")?)?;
    let text = |name: &str| given[name].as_str();
    let address = text("address").ok_or("no address")?;
    let mut options = connect(address);
    for (name, set) in [
        ("token", Connect::token as fn(Connect, String) -> Connect),
        ("project", Connect::project),
        ("branch", Connect::branch),
    ] {
        if let Some(value) = text(name) {
            options = set(options, value.to_owned());
        }
    }
    // A login keeps it as bytes.
    let ca: Option<Vec<u8>> = serde_json::from_value(given["ca"].clone())?;
    if let Some(ca) = &ca {
        options = options.ca(ca.clone());
    }
    let known: Vec<_> = text("token").into_iter().collect();
    let hosted = address.starts_with("http").then(|| address.rsplit_once('/')).flatten();
    let server = hosted.map(|(origin, _)| server(origin, &known, ca.as_deref())).transpose()?;
    let window = text("window")
        .map(|address| server_at(address, &[], None).map(|server| (server, address.to_owned())))
        .transpose()?;
    let context = Context {
        window,
        db: options.clone().open().await?,
        server,
        connect: options,
        branch: text("branch").ok_or("no branch")?.to_owned(),
    };
    let mut failed = 0;
    // In order, since later ones use what earlier ones made.
    let cases = cases![
        runs,
        rows_types_and_parameters,
        edits_and_pages,
        files,
        watching,
        actors,
        versions,
        code,
        the_project,
        tokens,
        pages_that_end_on_hard_values,
        what_is_refused,
        a_window_over_several_projects
    ];
    for (name, case) in cases {
        match case(&context).await {
            Ok(()) => println!("ok {name}"),
            Err(error) => {
                failed += 1;
                println!("FAILED {name}: {error}");
            }
        }
    }
    std::process::exit(i32::from(failed > 0))
}
