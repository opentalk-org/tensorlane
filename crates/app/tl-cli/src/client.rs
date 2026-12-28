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

/// Bind clients to the local launcher's chosen payload location. The host
/// owns credentials. Never include them in the handshake or its hash.
pub fn payload_profile() -> Result<Option<String>> {
    let mut fields = Vec::new();
    for key in ["TL_R2_BUCKET", "TL_R2_ACCOUNT_ID", "TL_R2_ENDPOINT"] {
        if let Some(mut value) = environment(key)? {
            if key == "TL_R2_ACCOUNT_ID" {
                value.make_ascii_lowercase();
            }
            fields.push(key.to_owned());
            fields.push(value);
        }
    }
    if fields.is_empty() {
        if ["TL_R2_ACCESS_KEY_ID", "TL_R2_SECRET_ACCESS_KEY", "TL_R2_SESSION_TOKEN"]
            .iter()
            .any(|key| env::var_os(key).is_some())
        {
            return Err(invalid("set TL_R2_BUCKET and TL_R2_ACCOUNT_ID for R2 storage"));
        }
        return Ok(None);
    }
    Ok(Some(tl_core::digest("host-location", fields)))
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

mod api;
pub(crate) mod boundary;
mod discover;
mod doctor;
mod edit;
pub(crate) use api::api;
pub use boundary::{AppLaunch, resolve_app_launch};
pub use discover::{Discovered, discover, neighbours};
pub(crate) use doctor::doctor;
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
    if path.is_empty() || path.contains(':') && !tl_run::remote_name(&path) {
        return Err(invalid("expected a local path or alias:project"));
    }
    let store = if explicit.is_some() || path.contains(':') { path.into() } else { root.join(path) };
    Ok(Settings {
        store,
        branch: branch.or(environment("TL_BRANCH")?),
        local_branch: setting(&local, "branch")?,
        user_branch: default("branch")?,
    })
}

pub(super) mod scratch;
mod trial;

pub(super) fn local<T, F: std::future::Future<Output = Result<T>>>(
    store: Option<String>,
    branch: Option<String>,
    handler: impl FnOnce(Session, String) -> F,
) -> Result<T> {
    let (store, root, branch) = selected(store, branch)?;
    plan::submit(&store, &root, |session| handler(session, branch))
}

pub(super) fn selected(
    store: Option<String>,
    branch: Option<String>,
) -> Result<(std::path::PathBuf, std::path::PathBuf, String)> {
    selected_in(&env::current_dir().map_err(runtime)?, store, branch)
}

/// The store, project root and branch that a command run in `dir` selects.
pub(super) fn selected_in(
    dir: &Path,
    store: Option<String>,
    branch: Option<String>,
) -> Result<(std::path::PathBuf, std::path::PathBuf, String)> {
    let repo = tl_repo::GitRepository::open(dir).ok();
    let root = repo.as_ref().map_or(dir, |repo| repo.root());
    let Settings { store, branch, local_branch, user_branch } = configuration(root, store, branch)?;
    let project = settings(&root.join("tl.toml"))?;
    let tracked = project.get("project").map(|p| setting(p, "branch")).transpose()?.flatten();
    let branch = branch.or(local_branch).or(tracked).or(user_branch).unwrap_or_else(|| "main".into());
    tl_core::repo_path(&branch)?;
    Ok((store, root.to_owned(), branch))
}

fn workers(out: &mut dyn Write, nodes: &tl_core::Map<String, tl_api::NodeCapacity>) -> io::Result<()> {
    if nodes.is_empty() {
        return writeln!(out, "No execution node is connected.");
    }
    for (id, node) in nodes {
        write!(
            out,
            "Worker {id}  {:?}  {} of {} slots free  {} mCPU  {} bytes RAM  {} bytes disk  {} mGPU",
            node.health,
            node.available,
            node.slots,
            node.cpu_millis,
            node.ram_bytes,
            node.disk_bytes,
            node.gpu_millis
        )?;
        match node.vram_bytes {
            Some(vram) => writeln!(out, "  {vram} bytes VRAM")?,
            None => writeln!(out)?,
        }
        let sample = &node.usage;
        write!(
            out,
            "  Resident {} bytes  free RAM {} bytes  free disk {} bytes",
            sample.resident_bytes, sample.available_ram_bytes, sample.free_disk_bytes
        )?;
        if let Some(cpu) = sample.cpu_time_us {
            write!(out, "  CPU {cpu} µs")?;
        }
        if let Some(cpu) = sample.throttled_us {
            write!(out, "  throttled {cpu} µs")?;
        }
        writeln!(out, "  peer cache {} bytes", sample.peer_cache_bytes)?;
        writeln!(
            out,
            "  Network frames {} bytes received  {} sent",
            sample.channel_read_bytes, sample.channel_written_bytes
        )?;
        if let Some(cache) = &sample.build_cache {
            if cache.complete {
                writeln!(
                    out,
                    "  Build cache {} binaries ({} bytes), {} unreferenced ({} bytes), {} missing, {} invalid references",
                    cache.binaries,
                    cache.bytes,
                    cache.orphaned,
                    cache.orphaned_bytes,
                    cache.missing_binaries,
                    cache.invalid_references
                )?;
            } else {
                writeln!(out, "  Build cache scan incomplete after 65,536 entries")?;
            }
        }
        writeln!(
            out,
            "  Payload {} bytes read  {} cached  {} written  {} uploads pending  {} queued  {} ms upload wait  {} ms transferring",
            sample.payload_read_bytes,
            sample.cache_read_bytes,
            sample.payload_written_bytes,
            sample.pending_uploads,
            sample.queued_uploads,
            sample.upload_wait_ms,
            sample.upload_time_ms
        )?;
    }
    Ok(())
}

pub(crate) fn tag(
    store: Option<String>,
    branch: Option<String>,
    name: String,
    commit: String,
    change: tl_api::TagChange,
    json: bool,
) -> Result<u8> {
    local(store, branch, |session, _| async move { session.change_tag(name, commit, change).await })?;
    if json {
        crate::tools::emit(|out| writeln!(out, "{{\"applied\":true}}"))?;
    }
    Ok(0)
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
    let name = match &plan.selection.target {
        tl_api::Target::Preset(name) => name.clone(),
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
    plan::submit(&store, &root, |session| async move {
        session.stage_source(&plan).await?;
        let request = tl_api::OpenActor {
            lifetime,
            resume: Some(resume),
            name,
            source: plan.source,
            branch: plan.branch.or(plan.local_branch),
            user_branch: plan.user_branch,
            locked,
        };
        session.actor(request).await
    })?;
    Ok(0)
}
