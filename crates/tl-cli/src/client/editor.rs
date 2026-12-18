//! Read-only JSON lines adapter for IDEs. Reuse authenticated session
//! streams. Execution stays behind the normal, explicit CLI commands.
use super::{JsonArray, Query, Session, WriterBuilder, local, plan};
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::{self, BufRead, Read, Write};
use tl_core::{Error, Result, invalid, runtime};
use tokio::sync::mpsc;

#[derive(Deserialize)]
struct Message {
    id: u64,
    #[serde(flatten)]
    request: ReadRequest,
}

#[derive(Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
enum ReadRequest {
    Project,
    History { branches: Vec<String> },
    Plan { target: String, cache: Option<String>, from: Option<String> },
    Status { run: Option<String> },
    Source { run: String, file: String },
    Inspect { statement: String, read: tl_api::Inspection },
}

struct Buffer(Vec<u8>);
impl Write for Buffer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.0.len() + data.len() > 8 << 20 {
            return Err(io::Error::other("result exceeds 8 MiB, project fewer fields or reduce LIMIT"));
        }
        self.0.extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

async fn inspect(
    session: &Session,
    branch: String,
    statement: String,
    read: tl_api::Inspection,
) -> Result<Value> {
    let query = Query { statement, parameters: Default::default() };
    let (snapshot, mut batches) = session.inspect(branch, query, read).await?;
    let mut buffer = Buffer(Vec::new());
    let mut writer = WriterBuilder::new().with_explicit_nulls(true).build::<_, JsonArray>(&mut buffer);
    let mut columns = Vec::new();
    let mut count = 0;
    while let Some(batch) = batches.next().await? {
        if columns.is_empty() {
            for field in batch.schema().fields() {
                let ty = field.data_type().to_string();
                if ty.contains("FixedSizeBinary") {
                    return Err(invalid(
                        "external object references require a media read grant, project other columns",
                    ));
                }
                columns.push(json!({"name":field.name(),"type":ty}));
            }
        }
        count += batch.num_rows();
        if count > 501 || batch.get_array_memory_size() > 32 << 20 {
            return Err(invalid(
                "result too large for interactive inspection, use LIMIT 500 or fewer columns",
            ));
        }
        writer.write(&batch).map_err(runtime)?;
    }
    writer.finish().map_err(runtime)?;
    drop(writer);
    let rows: Value = serde_json::from_slice(&buffer.0).map_err(runtime)?;
    Ok(json!({"snapshot":snapshot,"columns":columns,"rows":rows}))
}

async fn answer(session: &Session, store: Option<String>, branch: String, req: ReadRequest) -> Result<Value> {
    match req {
        ReadRequest::Plan { target, cache, from } => {
            let (_, _, request) = tokio::task::spawn_blocking(move || {
                plan::prepare(store, Some(branch), (target, Vec::new()), from, cache, false)
            })
            .await
            .map_err(runtime)??;
            serde_json::to_value(session.plan(request).await?).map_err(runtime)
        }
        ReadRequest::Inspect { statement, read } => inspect(session, branch, statement, read).await,
        ReadRequest::Status { run } => {
            serde_json::to_value(session.observe(branch, run, tl_api::Observe::Once, |_| Ok(())).await?)
                .map_err(runtime)
        }
        ReadRequest::Source { run, file } => {
            use tl_repo::Repository;
            tl_core::repo_path(&file)?;
            if ![".tlane", ".py", ".rs"].iter().any(|suffix| file.ends_with(suffix)) {
                return Err(invalid("expected a pipeline or operator source file"));
            }
            let info = session.observe(branch, Some(run), tl_api::Observe::Once, |_| Ok(())).await?;
            let git = tl_run::GitRevision::parse(&info.git_sha)?;
            tokio::task::spawn_blocking(move || {
                let repo = tl_repo::GitRepository::open(&std::env::current_dir().map_err(runtime)?)?;
                let revision = repo.at_commit(&git, &Default::default())?;
                let mut out = Vec::new();
                revision.copy_file(&file, 1 << 20, &mut out)?;
                Ok(Value::String(String::from_utf8(out).map_err(runtime)?))
            })
            .await
            .map_err(runtime)?
        }
        ReadRequest::History { branches } => {
            if branches.len() > 8 {
                return Err(invalid("select at most eight additional branches"));
            }
            let mut rows = Vec::new();
            for name in branches {
                session
                    .log(name, 40, |entry| {
                        rows.push(json!({"commit":entry.commit,"parent":entry.parent,
                        "run_message":entry.run_message,"branch":entry.branch,"status":entry.status,
                        "completed_rows":entry.completed_rows,"created_at":entry.created_at,
                        "git_sha":entry.git_sha,"run_id":entry.run_id}));
                        Ok(())
                    })
                    .await?;
            }
            Ok(Value::Array(rows))
        }
        ReadRequest::Project => {
            let mut refs = Vec::new();
            session
                .refs(|head| {
                    if refs.len() >= 256 {
                        return Err(invalid("more than 256 refs, use tl branch"));
                    }
                    refs.push(json!(head));
                    Ok(())
                })
                .await?;
            let mut history = Vec::new();
            if refs.iter().any(|r| r["name"] == branch) {
                session
                    .log(branch.clone(), 40, |entry| {
                        history.push(json!(entry));
                        Ok(())
                    })
                    .await?;
            }
            let status = match session.observe(branch.clone(), None, tl_api::Observe::Once, |_| Ok(())).await
            {
                Ok(info) => Some(info),
                Err(Error::NotFound(_)) => None,
                Err(e) => return Err(e),
            };
            let resources = session.resources().await?;
            Ok(json!({"branch":branch,"refs":refs,"history":history,"status":status,
            "health":resources.health,"capacity":{
                "execution":resources.execution_slots,"available":resources.available_slots,
                "queries":resources.query_slots,"available_queries":resources.available_queries
            }}))
        }
    }
}

pub(crate) fn serve(store: Option<String>, branch: Option<String>) -> Result<u8> {
    local(store.clone(), branch, |session, branch| async move {
        // A blocked stdin read must not stall the network driver.
        let (send, mut lines) = mpsc::channel(4);
        std::thread::spawn(move || {
            let mut reader = io::stdin().lock();
            loop {
                let mut line = String::new();
                match reader.by_ref().take(1 << 20).read_line(&mut line) {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {
                        if !line.ends_with('\n') || send.blocking_send(line).is_err() {
                            return;
                        }
                    }
                }
            }
        });
        while let Some(line) = lines.recv().await {
            let Message { id, request } =
                serde_json::from_str(&line).map_err(|_| invalid("invalid editor request"))?;
            let reply = match answer(&session, store.clone(), branch.clone(), request).await {
                Ok(result) => json!({"id":id,"result":result}),
                // Do not keep using the old owner's interrupted streams. Let the
                // host establish a fresh session on its next request, without replay.
                Err(error) => json!({"id":id,"error":error.to_string(),
                    "reconnect":matches!(error, Error::Runtime(_))}),
            };
            let mut out = io::stdout().lock();
            serde_json::to_writer(&mut out, &reply).map_err(runtime)?;
            writeln!(out).map_err(runtime)?;
        }
        Ok(0)
    })
}
