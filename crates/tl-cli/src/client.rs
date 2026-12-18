//! Local SQL selection and incremental stdout formatting.
use crate::{Format, Session};
use arrow_json::{
    WriterBuilder,
    writer::{JsonArray, LineDelimited},
};
use serde_json::Value;
use std::{
    env, fs,
    io::{self, Write},
    path::Path,
};
use tl_api::{Parameters, Query, Scalar};
use tl_core::{Result, invalid, runtime};

fn scalar(value: Value) -> Result<Scalar> {
    Ok(match value {
        Value::Null => Scalar::Null,
        Value::Bool(v) => Scalar::Bool(v),
        Value::String(v) => Scalar::Text(v),
        Value::Number(v) if v.is_i64() => Scalar::Int(v.as_i64().unwrap()),
        Value::Number(v) if v.is_f64() => Scalar::Float(v.as_f64().unwrap()),
        _ => return Err(invalid("expected a scalar SQL parameter within range")),
    })
}

fn parameters(text: Option<String>) -> Result<Parameters> {
    let mut params = Parameters::default();
    let Some(text) = text else { return Ok(params) };
    match serde_json::from_str(&text).map_err(|_| invalid("invalid SQL parameter JSON"))? {
        Value::Array(values) => {
            params.positional = values.into_iter().map(scalar).collect::<Result<_>>()?;
        }
        Value::Object(values) => {
            for (name, value) in values {
                params.named.insert(name, scalar(value)?);
            }
        }
        _ => return Err(invalid("expected a SQL parameter list or object")),
    }
    Ok(params)
}

fn settings(path: &Path) -> Result<toml::Value> {
    use std::{io::Read, os::unix::fs::OpenOptionsExt};
    let flags = rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK;
    let mut file = match fs::OpenOptions::new().read(true).custom_flags(flags.bits() as i32).open(path) {
        Ok(file) if file.metadata().map_err(runtime)?.is_file() => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(toml::Value::Table(Default::default())),
        _ => return Err(invalid("expected a regular settings file")),
    };
    let mut text = String::new();
    file.read_to_string(&mut text).map_err(runtime)?;
    toml::from_str(&text).map_err(|_| invalid("invalid project or user settings"))
}

fn setting(values: &toml::Value, key: &str) -> Result<Option<String>> {
    values
        .get(key)
        .map(|v| v.as_str().map(String::from).ok_or_else(|| invalid(format!("invalid {key} setting"))))
        .transpose()
}

fn environment(key: &str) -> Result<Option<String>> {
    env::var_os(key).map(|s| s.into_string().map_err(|_| invalid(format!("invalid {key}")))).transpose()
}

mod edit;
pub(super) mod editor;
pub(super) mod observation;
pub use edit::local_edit;
mod plan;
pub use plan::{RunOptions, local_plan, local_run};
struct Settings {
    store: std::path::PathBuf,
    branch: Option<String>,
    local_branch: Option<String>,
    user_branch: Option<String>,
}

fn configuration(root: &Path, store: Option<String>, branch: Option<String>) -> Result<Settings> {
    let local = settings(&root.join("tl.local.toml"))?;
    let user = env::var_os("HOME")
        .map(|dir| settings(&Path::new(&dir).join(".config/tl/config.toml")))
        .transpose()?;
    let default = |key| user.as_ref().map(|u| setting(u, key)).transpose().map(Option::flatten);
    let explicit = store.or(environment("TL_STORE")?);
    let path = explicit
        .clone()
        .or(setting(&local, "store")?)
        .or(default("store")?)
        .unwrap_or_else(|| ".tensorlane".into());
    if path.is_empty() || path.contains(':') {
        return Err(invalid("expected a local store path, hosted stores are unavailable"));
    }
    let store = if explicit.is_some() { path.into() } else { root.join(path) };
    Ok(Settings {
        store,
        branch: branch.or(environment("TL_BRANCH")?),
        local_branch: setting(&local, "branch")?,
        user_branch: default("branch")?,
    })
}

fn local<T, F: std::future::Future<Output = Result<T>>>(
    store: Option<String>,
    branch: Option<String>,
    handler: impl FnOnce(Session, String) -> F,
) -> Result<T> {
    let cwd = env::current_dir().map_err(runtime)?;
    let repo = tl_repo::GitRepository::open(&cwd).ok();
    let root = repo.as_ref().map_or(cwd.as_path(), |repo| repo.root());
    let Settings { store, branch, local_branch, user_branch } = configuration(root, store, branch)?;
    let project = settings(&root.join("tl.toml"))?;
    let tracked = project.get("project").map(|p| setting(p, "branch")).transpose()?.flatten();
    let branch = branch.or(local_branch).or(tracked).or(user_branch).unwrap_or_else(|| "main".into());
    tl_core::repo_path(&branch)?;
    plan::submit(&store, root, |session| handler(session, branch))
}

pub fn local_sql(
    store: Option<String>,
    branch: Option<String>,
    statement: String,
    params: Option<String>,
    format: Format,
) -> Result<u8> {
    let query = Query { statement, parameters: parameters(params)? };
    local(store, branch, |session, branch| async move {
        let mut rows = session.sql(branch, query).await?;
        let mut out = io::stdout().lock();
        let builder = WriterBuilder::new().with_explicit_nulls(true);
        match format {
            Format::Json => {
                let mut writer = builder.build::<_, JsonArray>(&mut out);
                while let Some(batch) = rows.next().await? {
                    writer.write(&batch).map_err(runtime)?;
                }
                writer.finish().map_err(runtime)?;
                writeln!(out).map_err(runtime)?;
            }
            Format::Ndjson => {
                let mut writer = builder.build::<_, LineDelimited>(&mut out);
                while let Some(batch) = rows.next().await? {
                    writer.write(&batch).map_err(runtime)?;
                }
                writer.finish().map_err(runtime)?;
            }
            Format::Csv => {
                let mut writer = arrow_csv::Writer::new(&mut out);
                while let Some(batch) = rows.next().await? {
                    writer.write(&batch).map_err(runtime)?;
                }
            }
            Format::Table => {
                while let Some(batch) = rows.next().await? {
                    let table = arrow_cast::pretty::pretty_format_batches(&[batch]).map_err(runtime)?;
                    writeln!(out, "{table}").map_err(runtime)?;
                }
            }
        }
        out.flush().map_err(runtime)?;
        Ok(0)
    })
}

pub(super) fn actor(
    store: Option<String>,
    branch: Option<String>,
    target: String,
    locked: bool,
) -> Result<u8> {
    let (store, root, plan) = plan::prepare(store, branch, (target, Vec::new()), None, None, locked)?;
    if !plan.overrides.is_empty() {
        return Err(invalid("actor sources require pinned dependencies"));
    }
    let name = match plan.selection.target {
        tl_api::Target::Preset(name) => name,
        tl_api::Target::File { path, names } if names.len() == 1 => format!("{path}:{}", names[0]),
        _ => return Err(invalid("expected an actor name or file.tlane:actor")),
    };
    // Keep the capability off argv, the environment, and diagnostic output.
    let mut credentials = [0; 33];
    std::io::Read::read_exact(&mut std::io::stdin().lock(), &mut credentials).map_err(runtime)?;
    let resume = match credentials[0] {
        b'N' => false,
        b'R' => true,
        _ => return Err(invalid("invalid actor bootstrap")),
    };
    let lifetime =
        std::str::from_utf8(&credentials[1..]).map_err(|_| invalid("invalid actor lifetime"))?.to_owned();
    let request = tl_api::OpenActor {
        lifetime,
        resume,
        name,
        source: plan.source,
        branch: plan.branch.or(plan.local_branch),
        user_branch: plan.user_branch,
        locked,
    };
    plan::submit(&store, &root, |session| async move { session.actor(request).await })?;
    Ok(0)
}
