//! Local CLI handlers for outer-boundary commands: `schema`, `watch`,
//! `run --continuous`, `ui --view`, and `app list/run`.
use super::{local, observation, plan, selected};
use crate::args_ext::{AppCommand, RunFlags};
use arrow_array::{ArrayRef, BooleanArray, RecordBatch, StringArray, UInt64Array};
use arrow_ipc::writer::StreamWriter;
use std::{
    fs,
    io::{self, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use tl_api::{CommitDelta, ContinuousOptions, ContinuousRun, ProjectSchema, SubscribeRequest};
use tl_core::{Result, invalid, repo_path, runtime};
use tl_lang::parse_manifest;

pub(crate) fn schema(
    store: Option<String>,
    branch: Option<String>,
    commit: Option<String>,
    json: bool,
) -> Result<u8> {
    let report = local(store, branch, |session, branch| async move { session.schema(branch, commit).await })?;
    crate::tools::emit(|out| {
        if json {
            serde_json::to_writer(&mut *out, &report)?;
            writeln!(out)
        } else {
            format_schema(out, &report)
        }
    })?;
    Ok(0)
}

fn format_schema(out: &mut dyn Write, schema: &ProjectSchema) -> io::Result<()> {
    writeln!(out, "Branch {}  Commit {}", schema.branch, schema.commit.as_deref().unwrap_or("empty"))?;
    if !schema.branches.is_empty() {
        writeln!(out, "Branches  {}", schema.branches.join(", "))?;
    }
    for table in &schema.tables {
        let kind = if table.external { "external" } else { "table" };
        writeln!(out, "{kind}  {}", table.target)?;
        for col in &table.columns {
            let mut tags = Vec::new();
            if col.is_key {
                tags.push("key");
            }
            if col.is_media {
                tags.push("media");
            }
            if col.nullable {
                tags.push("nullable");
            }
            let suffix = if tags.is_empty() { String::new() } else { format!("  [{}]", tags.join(", ")) };
            writeln!(out, "  {}  {}{suffix}", col.name, col.ty)?;
        }
    }
    for actor in &schema.actors {
        writeln!(out, "actor  {}  methods {}", actor.target, actor.methods.join(", "))?;
    }
    for app in &schema.apps {
        writeln!(
            out,
            "app  {}  entry {}  read {}  write {}  actors {}  secrets {}",
            app.name,
            app.entry.as_deref().unwrap_or("-"),
            app.read.len(),
            app.write.len(),
            app.actors.len(),
            app.secrets.len()
        )?;
    }
    Ok(())
}

pub(crate) fn watch(
    store: Option<String>,
    branch: Option<String>,
    target: String,
    since: Option<String>,
    format: String,
    json: bool,
) -> Result<u8> {
    if !target.contains(':') {
        return Err(invalid("expected a table target formatted as file.tlane:table"));
    }
    let arrow_mode = format == "arrow" && !json;
    local(store, branch, |session, branch| async move {
        let mut feed = session.subscribe(SubscribeRequest { branch, table: target, since }).await?;
        let mut out = io::stdout().lock();
        if arrow_mode {
            let empty = empty_delta_batch()?;
            let mut writer = StreamWriter::try_new(&mut out, empty.schema_ref()).map_err(runtime)?;
            while let Some(delta) = feed.next().await? {
                let batch = delta_batch(&delta)?;
                writer.write(&batch).map_err(runtime)?;
                writer.flush().map_err(runtime)?;
            }
            writer.finish().map_err(runtime)?;
        } else {
            while let Some(delta) = feed.next().await? {
                serde_json::to_writer(&mut out, &delta).map_err(runtime)?;
                writeln!(out).map_err(runtime)?;
                out.flush().map_err(runtime)?;
            }
        }
        Ok(0)
    })
}

fn empty_delta_batch() -> Result<RecordBatch> {
    let cols: Vec<(&str, ArrayRef, bool)> = vec![
        ("commit_id", Arc::new(StringArray::from(Vec::<&str>::new())), false),
        ("parent_commit_id", Arc::new(StringArray::from(Vec::<Option<&str>>::new())), true),
        ("table", Arc::new(StringArray::from(Vec::<&str>::new())), false),
        ("rows_added", Arc::new(UInt64Array::from(Vec::<u64>::new())), false),
        ("rows_updated", Arc::new(UInt64Array::from(Vec::<u64>::new())), false),
        ("rows_deleted", Arc::new(UInt64Array::from(Vec::<u64>::new())), false),
        ("lagged", Arc::new(BooleanArray::from(Vec::<bool>::new())), false),
    ];
    RecordBatch::try_from_iter_with_nullable(cols).map_err(runtime)
}

fn delta_batch(delta: &CommitDelta) -> Result<RecordBatch> {
    let cols: Vec<(&str, ArrayRef, bool)> = vec![
        ("commit_id", Arc::new(StringArray::from(vec![delta.commit_id.as_str()])), false),
        ("parent_commit_id", Arc::new(StringArray::from(vec![delta.parent_commit_id.as_deref()])), true),
        ("table", Arc::new(StringArray::from(vec![delta.table.as_str()])), false),
        ("rows_added", Arc::new(UInt64Array::from(vec![delta.rows_added])), false),
        ("rows_updated", Arc::new(UInt64Array::from(vec![delta.rows_updated])), false),
        ("rows_deleted", Arc::new(UInt64Array::from(vec![delta.rows_deleted])), false),
        ("lagged", Arc::new(BooleanArray::from(vec![delta.lagged])), false),
    ];
    RecordBatch::try_from_iter_with_nullable(cols).map_err(runtime)
}

pub(crate) fn run_continuous(
    store: Option<String>,
    branch: Option<String>,
    args: crate::SelectionArgs,
    flags: RunFlags,
    locked: bool,
    json: bool,
) -> Result<u8> {
    let (store, root, plan) =
        plan::prepare(store, branch, (args.target, args.names), args.from, args.cache, locked)?;
    let run = tl_api::Run {
        plan,
        expected_plan_hash: flags.plan,
        trial: None,
        message: flags.message.unwrap_or_default(),
        detach: false,
    };
    let request = ContinuousRun {
        run,
        options: ContinuousOptions { debounce_ms: flags.debounce.unwrap_or(500), idle_ttl_s: None },
    };
    let info = plan::submit(&store, &root, |session| async move { session.run_continuous(request).await })?;
    observation::display(&info, json, &Default::default(), false)?;
    Ok(crate::wait_exit(&info.progress.state, false).unwrap_or(0))
}

pub(crate) fn ui(
    store: Option<String>,
    branch: Option<String>,
    listen: SocketAddr,
    view: Option<PathBuf>,
    visitors: tl_api::Visitors,
    json: bool,
) -> Result<u8> {
    visitors.access()?;
    let (store_path, root, resolved_branch) = selected(store, branch)?;
    let view_param = match view {
        Some(path) => Some(validate_view(&root, &path)?),
        None => None,
    };
    plan::submit(&store_path, &root, |session| async move {
        session.ui(listen, resolved_branch, view_param, visitors, json).await
    })
}

fn validate_view(root: &Path, path: &Path) -> Result<String> {
    let resolved = if path.is_absolute() { path.to_path_buf() } else { root.join(path) };
    let meta =
        fs::metadata(&resolved).map_err(|_| invalid(format!("view file not found: {}", path.display())))?;
    if !meta.is_file() {
        return Err(invalid(format!("view path must be a regular file: {}", path.display())));
    }
    let canonical_root = root.canonicalize().map_err(runtime)?;
    let canonical_view = resolved.canonicalize().map_err(runtime)?;
    let display = canonical_view
        .strip_prefix(&canonical_root)
        .unwrap_or(&canonical_view)
        .to_str()
        .ok_or_else(|| invalid("view path must be valid UTF-8"))?;
    Ok(display.to_owned())
}

pub struct AppLaunch {
    pub name: String,
    pub root: PathBuf,
    pub store: PathBuf,
    pub branch: String,
    pub entry: Option<PathBuf>,
    pub access: tl_api::Access,
}

pub fn resolve_app_launch(store: Option<String>, branch: Option<String>, name: &str) -> Result<AppLaunch> {
    let (store_path, root, resolved_branch) = selected(store, branch)?;
    let source = match fs::read_to_string(root.join("tl.toml")) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => String::new(),
        Err(err) => return Err(runtime(err)),
    };
    let manifest = parse_manifest(&source)?;
    let cfg =
        manifest.app.get(name).ok_or_else(|| invalid(format!("app `{name}` is not declared in tl.toml")))?;
    let entry = match cfg.entry.as_deref() {
        Some(path) => Some(root.join(repo_path(path)?)),
        None => None,
    };
    if store_path.to_str().is_some_and(|name| name.contains(':')) {
        return Err(invalid("apps run beside a local store; this project is on a server"));
    }
    let declared = tl_api::SchemaApp {
        name: name.to_owned(),
        entry: cfg.entry.clone(),
        read: cfg.read.clone(),
        write: cfg.write.clone(),
        actors: cfg.actors.clone(),
        secrets: cfg.secrets.clone(),
        allowed_origins: cfg.allowed_origins.clone(),
    };
    Ok(AppLaunch {
        name: name.to_owned(),
        root,
        store: store_path,
        branch: resolved_branch,
        entry,
        access: declared.access(),
    })
}

pub(crate) fn app(
    store: Option<String>,
    branch: Option<String>,
    action: AppCommand,
    json: bool,
) -> Result<u8> {
    let (_store_path, root, _resolved_branch) = selected(store, branch)?;
    let manifest_path = root.join("tl.toml");
    let source = match fs::read_to_string(&manifest_path) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => String::new(),
        Err(err) => return Err(runtime(err)),
    };
    let manifest = parse_manifest(&source)?;
    match action {
        AppCommand::List => {
            crate::tools::emit(|out| {
                if json {
                    let entries: Vec<_> = manifest
                        .app
                        .iter()
                        .map(|(name, cfg)| {
                            serde_json::json!({
                                "name": name,
                                "entry": cfg.entry,
                                "read": cfg.read,
                                "write": cfg.write,
                                "actors": cfg.actors,
                                "secrets": cfg.secrets,
                                "allowed_origins": cfg.allowed_origins,
                            })
                        })
                        .collect();
                    serde_json::to_writer(&mut *out, &entries)?;
                    writeln!(out)
                } else if manifest.app.is_empty() {
                    writeln!(out, "No apps declared in tl.toml.")
                } else {
                    for (name, cfg) in &manifest.app {
                        writeln!(
                            out,
                            "{name}  entry={}  read={}  write={}  actors={}  secrets={}",
                            cfg.entry.as_deref().unwrap_or("-"),
                            cfg.read.len(),
                            cfg.write.len(),
                            cfg.actors.len(),
                            cfg.secrets.len()
                        )?;
                    }
                    Ok(())
                }
            })?;
            Ok(0)
        }
        AppCommand::Run { name, .. } => Err(invalid(format!(
            "app `{name}` must be launched via the `tl` binary (`tl app run {name}`) using the sandboxed AppRunner"
        ))),
    }
}
