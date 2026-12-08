//! PEP 723 (`# /// script`) per-file Python dependency extraction, greedy `uv` env auto-merging,
//! and lockfile bundling. Strictly per-file: files without `# /// script` never fall back to an
//! enclosing `pyproject.toml`.

use fg_lane::CheckReport;
use fg_model::rpc::{Listing, WorkerDef};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptDeps {
    pub requires_python: Option<String>,
    pub dependencies: Vec<String>,
    pub tool_uv: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergedEnv {
    pub key: String,
    pub ops: Vec<String>,
    pub pyproject: String,
    pub uv_lock: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnvSummary {
    pub key: String,
    pub source: String,
    pub requires_python: Option<String>,
    pub dep_count: usize,
    pub ops: Vec<String>,
}

/// Extracts a standard PEP 723 `# /// script` ... `# ///` metadata block from Python source.
/// Returns `None` if no `# /// script` block is present (never falls back to `pyproject.toml`).
pub fn parse_pep723(src: &str) -> Option<ScriptDeps> {
    let (mut in_block, mut body) = (false, Vec::new());
    for line in src.lines() {
        let trimmed = line.trim_end();
        if !in_block {
            in_block = trimmed == "# /// script";
            continue;
        }
        if trimmed == "# ///" {
            break;
        }
        body.push(line.strip_prefix("# ").or_else(|| (line == "#").then_some(""))?);
    }
    if !in_block {
        return None;
    }
    let (mut requires_python, mut dependencies, mut tool_uv) = (None, Vec::new(), String::new());
    let (mut in_deps, mut in_uv) = (false, false);
    for raw in body {
        let t = raw.trim();
        if t.starts_with('[') && t.ends_with(']') {
            in_deps = false;
            in_uv = t == "[tool.uv]" || t.starts_with("[tool.uv.") || t.starts_with("[[tool.uv.");
            if in_uv && t != "[tool.uv]" {
                tool_uv.push_str(&format!("{raw}\n"));
            }
        } else if in_uv {
            if !t.is_empty() && !t.starts_with('#') {
                tool_uv.push_str(&format!("{raw}\n"));
            }
        } else if let Some(v) = t.strip_prefix("requires-python").and_then(|r| r.split_once('=')).map(|x| x.1)
        {
            requires_python = Some(unquote(v));
        } else if let Some(v) =
            t.strip_prefix("dependencies").and_then(|r| r.split_once('=')).map(|x| x.1.trim())
        {
            extract_quoted_items(v, &mut dependencies);
            in_deps = v.contains('[') && !v.contains(']');
        } else if in_deps {
            extract_quoted_items(t, &mut dependencies);
            in_deps = !t.contains(']');
        }
    }
    Some(ScriptDeps { requires_python, dependencies, tool_uv })
}
fn unquote(s: &str) -> String {
    let s = s.trim();
    let u = |q: char| s.strip_prefix(q).and_then(|x| x.strip_suffix(q));
    u('"').or_else(|| u('\'')).unwrap_or(s).to_owned()
}
fn extract_quoted_items(line: &str, out: &mut Vec<String>) {
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == '#' {
            break;
        }
        if matches!(c, '"' | '\'') {
            let item: String = chars.by_ref().take_while(|&ch| ch != c).collect();
            if !item.is_empty() {
                out.push(item);
            }
        }
    }
}

/// Synthesizes a valid `uv` `pyproject.toml` from a merged `ScriptDeps`.
pub fn synthesize_pyproject(deps: &ScriptDeps) -> String {
    let mut out = String::from("[project]\nname = \"fg-auto-env\"\nversion = \"0.1.0\"\n");
    if let Some(rp) = &deps.requires_python {
        out.push_str(&format!("requires-python = \"{rp}\"\n"));
    }
    let uniq: BTreeSet<&str> = deps.dependencies.iter().map(String::as_str).collect();
    out.push_str("dependencies = [\n");
    uniq.into_iter().for_each(|d| out.push_str(&format!("  \"{d}\",\n")));
    out.push_str("]\n\n[tool.uv]\npackage = false\n");
    if !deps.tool_uv.trim().is_empty() {
        out.push_str(&format!("{}\n", deps.tool_uv.trim_end()));
    }
    out
}

/// Resolves `pyproject.toml` to a `uv.lock` via `uv lock`, cached on disk by content hash.
pub fn uv_lock_cached(pyproject: &str) -> Result<String> {
    let err = |m: &'static str| move |e: std::io::Error| Error::Failed(format!("{m}: {e}"));
    let cache_dir = lock_cache_root().join(fg_store::store::blob_hash(pyproject.as_bytes()));
    let (lock_p, conf_p) = (cache_dir.join("uv.lock"), cache_dir.join("conflict"));
    if lock_p.is_file() {
        return std::fs::read_to_string(&lock_p).map_err(err("read cached uv.lock"));
    }
    if conf_p.is_file() {
        return Err(Error::Failed(
            std::fs::read_to_string(&conf_p).unwrap_or_else(|_| "cached conflict".into()),
        ));
    }
    let tmp = tempfile::tempdir().map_err(err("uv lock tempdir"))?;
    std::fs::write(tmp.path().join("pyproject.toml"), pyproject).map_err(err("write pyproject.toml"))?;
    let mut cmd = Command::new("uv");
    cmd.args(["lock", "--no-config", "--no-python-downloads", "--project"]).arg(tmp.path());
    if pyproject.contains("file://") && !pyproject.contains("http://") && !pyproject.contains("https://") {
        cmd.arg("--offline");
    }
    let out = cmd.output().map_err(err("spawn uv lock"))?;
    let _ = std::fs::create_dir_all(&cache_dir);
    if !out.status.success() {
        let msg = format!("uv lock failed: {}", String::from_utf8_lossy(&out.stderr).trim());
        let _ = std::fs::write(&conf_p, &msg);
        return Err(Error::Failed(msg));
    }
    let lock = std::fs::read_to_string(tmp.path().join("uv.lock")).map_err(err("read generated uv.lock"))?;
    let _ = std::fs::write(cache_dir.join("pyproject.toml"), pyproject);
    let _ = std::fs::write(&lock_p, &lock);
    Ok(lock)
}
fn lock_cache_root() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CACHE_HOME")
        && !xdg.is_empty()
    {
        return PathBuf::from(xdg).join("fieldgraph/uv-locks");
    }
    PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/tmp".into())).join(".cache/fieldgraph/uv-locks")
}

type ScriptBucket = BTreeMap<(Option<String>, String), Vec<(String, ScriptDeps)>>;

/// Greedily merges ops with compatible PEP 723 dependencies into the fewest possible `uv` envs.
pub fn merge_script_envs<F: FnMut(&str) -> Result<String>>(
    ops: &BTreeMap<String, ScriptDeps>,
    mut locker: F,
) -> Result<Vec<MergedEnv>> {
    let mut by_bucket: ScriptBucket = BTreeMap::new();
    for (op, d) in ops {
        by_bucket
            .entry((d.requires_python.clone(), d.tool_uv.trim().to_owned()))
            .or_default()
            .push((op.clone(), d.clone()));
    }
    let mut out = Vec::new();
    for ((req_py, tool_uv), group) in by_bucket {
        let mut clusters: Vec<(Vec<String>, Vec<String>, String, String)> = Vec::new();
        for (op_name, deps) in group {
            let mut placed = false;
            for (c_ops, c_deps, c_pyp, c_lock) in &mut clusters {
                let mut combined = c_deps.clone();
                combined.extend(deps.dependencies.iter().cloned());
                let cand = synthesize_pyproject(&ScriptDeps {
                    requires_python: req_py.clone(),
                    dependencies: combined.clone(),
                    tool_uv: tool_uv.clone(),
                });
                if let Ok(lock) = locker(&cand) {
                    c_ops.push(op_name.clone());
                    (*c_deps, *c_pyp, *c_lock, placed) = (combined, cand, lock, true);
                    break;
                }
            }
            if !placed {
                let pyproject = synthesize_pyproject(&deps);
                let lock = locker(&pyproject).map_err(|e| {
                    Error::Failed(format!("op '{op_name}' PEP 723 dependencies failed to resolve: {e}"))
                })?;
                clusters.push((vec![op_name], deps.dependencies, pyproject, lock));
            }
        }
        for (ops, _, pyproject, uv_lock) in clusters {
            let key = fg_store::store::blob_hash(uv_lock.as_bytes())[..16].to_owned();
            out.push(MergedEnv { key, ops, pyproject, uv_lock });
        }
    }
    Ok(out)
}
fn find_proj_root(base: &Path) -> PathBuf {
    let c = std::fs::canonicalize(base).unwrap_or_else(|_| base.to_path_buf());
    c.ancestors()
        .find(|a| a.join("fg.toml").is_file())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| base.to_path_buf())
}
fn find_env_lock_dir(env: &str, root: &Path, base: &Path) -> Option<PathBuf> {
    [PathBuf::from(env), root.join(env), base.join(env)].into_iter().find(|p| p.join("uv.lock").is_file())
}
fn collect_pep_ops(report: &CheckReport, explicit: &BTreeSet<String>) -> BTreeMap<String, ScriptDeps> {
    let mut out = BTreeMap::new();
    for (op, info) in &report.ops {
        if !explicit.contains(op)
            && !info.resolved_path.as_os_str().is_empty()
            && info.resolved_path.is_file()
            && let Ok(src) = std::fs::read_to_string(&info.resolved_path)
            && let Some(d) = parse_pep723(&src)
        {
            out.insert(op.clone(), d);
        }
    }
    out
}
fn explicit_env_str(w: &WorkerDef) -> Option<&str> {
    w.env.as_deref().filter(|s| !s.is_empty() && !s.starts_with("docker://"))
}

type Bundle = Vec<(String, Vec<u8>)>;

/// Resolves PEP 723 per-file deps (auto-merged) AND bundles any explicit `env = "..."` lockfiles
/// into `_fg_envs/<key>/{pyproject.toml,uv.lock}` entries ready to embed in the job bundle.
pub fn resolve_job_envs(base: &Path, report: &CheckReport, workers: &mut Vec<WorkerDef>) -> Result<Bundle> {
    let (mut files, mut explicit, root) = (Vec::new(), BTreeSet::new(), find_proj_root(base));
    for w in workers.iter_mut() {
        let Some(env_str) = explicit_env_str(w) else { continue };
        explicit.extend(w.ops.iter().map(|l| l.op.clone()));
        let Some(dir) = find_env_lock_dir(env_str, &root, base) else { continue };
        let lock = std::fs::read(dir.join("uv.lock"))
            .map_err(|e| Error::Failed(format!("read {}/uv.lock: {e}", dir.display())))?;
        let rel = format!("_fg_envs/{}", &fg_store::store::blob_hash(&lock)[..16]);
        files.push((format!("{rel}/uv.lock"), lock));
        if let Ok(pyp) = std::fs::read(dir.join("pyproject.toml")) {
            files.push((format!("{rel}/pyproject.toml"), pyp));
        }
        w.env = Some(rel);
    }
    let pep_ops = collect_pep_ops(report, &explicit);
    if pep_ops.is_empty() {
        return Ok(files);
    }
    for env in merge_script_envs(&pep_ops, uv_lock_cached)? {
        let rel = format!("_fg_envs/{}", env.key);
        files.extend([
            (format!("{rel}/pyproject.toml"), env.pyproject.into_bytes()),
            (format!("{rel}/uv.lock"), env.uv_lock.into_bytes()),
        ]);
        let mut by_res: BTreeMap<String, (WorkerDef, Vec<Listing>)> = BTreeMap::new();
        for op in &env.ops {
            let tmpl = workers
                .iter()
                .find(|w| w.env.is_none() && w.ops.iter().any(|l| l.op == *op))
                .or_else(|| workers.iter().find(|w| w.env.is_none() && w.ops.is_empty()));
            let bw = match tmpl {
                Some(t) => WorkerDef {
                    name: format!("{}_{}", t.name, env.key),
                    ops: vec![],
                    env: Some(rel.clone()),
                    ..t.clone()
                },
                None => WorkerDef {
                    name: format!("auto_{}", env.key),
                    ops: vec![],
                    env: Some(rel.clone()),
                    cpu: 1.0,
                    gpu: 0.0,
                    vram: None,
                    memory: String::new(),
                    count: 1,
                    hosts: vec![],
                },
            };
            by_res
                .entry(bw.name.clone())
                .or_insert_with(|| (bw, vec![]))
                .1
                .push(Listing { op: op.clone(), graph: None });
        }
        for w in workers.iter_mut().filter(|w| w.env.is_none()) {
            w.ops.retain(|l| !env.ops.contains(&l.op));
        }
        workers.extend(by_res.into_values().map(|(w, ops)| WorkerDef { ops, ..w }));
    }
    Ok(files)
}

/// Resolves and summarizes every worker environment (explicit `env = "..."` + auto-merged PEP 723).
pub fn inspect_job_envs(base: &Path, report: &CheckReport, workers: &[WorkerDef]) -> Result<Vec<EnvSummary>> {
    let (mut out, mut explicit, root) = (Vec::new(), BTreeSet::new(), find_proj_root(base));
    let mut seen: BTreeMap<String, (String, Vec<String>)> = BTreeMap::new();
    for w in workers {
        let Some(env_str) = explicit_env_str(w) else { continue };
        explicit.extend(w.ops.iter().map(|l| l.op.clone()));
        let key = find_env_lock_dir(env_str, &root, base)
            .and_then(|d| std::fs::read(d.join("uv.lock")).ok())
            .map(|b| fg_store::store::blob_hash(&b)[..16].to_owned())
            .unwrap_or_else(|| env_str.to_owned());
        seen.entry(key)
            .or_insert_with(|| (env_str.to_owned(), vec![]))
            .1
            .extend(w.ops.iter().map(|l| l.op.clone()));
    }
    for (key, (source, mut ops)) in seen {
        ops.sort();
        ops.dedup();
        out.push(EnvSummary { key, source, requires_python: None, dep_count: 0, ops });
    }
    let pep_ops = collect_pep_ops(report, &explicit);
    if !pep_ops.is_empty() {
        for env in merge_script_envs(&pep_ops, uv_lock_cached)? {
            let requires_python =
                env.ops.first().and_then(|o| pep_ops.get(o)).and_then(|d| d.requires_python.clone());
            let deps: BTreeSet<&str> = env
                .ops
                .iter()
                .filter_map(|o| pep_ops.get(o))
                .flat_map(|d| d.dependencies.iter().map(String::as_str))
                .collect();
            out.push(EnvSummary {
                key: env.key,
                source: "pep723".into(),
                requires_python,
                dep_count: deps.len(),
                ops: env.ops,
            });
        }
    }
    Ok(out)
}

#[cfg(test)]
#[path = "tests/py_deps.rs"]
mod tests;
