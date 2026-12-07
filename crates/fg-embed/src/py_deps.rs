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

/// Extracts a standard PEP 723 `# /// script` ... `# ///` metadata block from Python source.
/// Returns `None` if no `# /// script` block is present (never falls back to `pyproject.toml`).
pub fn parse_pep723(src: &str) -> Option<ScriptDeps> {
    let mut lines = src.lines();
    let mut in_block = false;
    let mut body = Vec::new();
    for line in &mut lines {
        let trimmed = line.trim_end();
        if !in_block {
            if trimmed == "# /// script" {
                in_block = true;
            }
            continue;
        }
        if trimmed == "# ///" {
            break;
        }
        if let Some(rest) = line.strip_prefix("# ") {
            body.push(rest);
        } else if line == "#" {
            body.push("");
        } else {
            return None;
        }
    }
    if !in_block {
        return None;
    }

    let mut requires_python = None;
    let mut dependencies = Vec::new();
    let mut tool_uv = String::new();
    let mut in_deps = false;
    let mut in_tool_uv = false;

    for raw in body {
        let t = raw.trim();
        if t.starts_with('[') && t.ends_with(']') {
            in_deps = false;
            in_tool_uv = t == "[tool.uv]"
                || t.starts_with("[tool.uv.")
                || t.starts_with("[[tool.uv.");
            if in_tool_uv && t != "[tool.uv]" {
                tool_uv.push_str(raw);
                tool_uv.push('\n');
            }
            continue;
        }
        if in_tool_uv {
            if !t.is_empty() && !t.starts_with('#') {
                tool_uv.push_str(raw);
                tool_uv.push('\n');
            }
            continue;
        }
        if let Some(rest) = t.strip_prefix("requires-python")
            && let Some((_, val)) = rest.split_once('=')
        {
            requires_python = Some(unquote(val.trim()));
            continue;
        }
        if let Some(rest) = t.strip_prefix("dependencies")
            && let Some((_, val)) = rest.split_once('=')
        {
            let v = val.trim();
            extract_quoted_items(v, &mut dependencies);
            in_deps = v.contains('[') && !v.contains(']');
            continue;
        }
        if in_deps {
            extract_quoted_items(t, &mut dependencies);
            if t.contains(']') {
                in_deps = false;
            }
        }
    }

    Some(ScriptDeps { requires_python, dependencies, tool_uv })
}

fn unquote(s: &str) -> String {
    let s = s.trim();
    if (s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')) {
        s[1..s.len() - 1].to_owned()
    } else {
        s.to_owned()
    }
}

fn extract_quoted_items(line: &str, out: &mut Vec<String>) {
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '#' {
            break;
        }
        if c == '"' || c == '\'' {
            let quote = c;
            let mut item = String::new();
            for ch in chars.by_ref() {
                if ch == quote {
                    break;
                }
                item.push(ch);
            }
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
    let mut uniq: BTreeSet<&str> = BTreeSet::new();
    for d in &deps.dependencies {
        uniq.insert(d.as_str());
    }
    out.push_str("dependencies = [\n");
    for d in uniq {
        out.push_str(&format!("  \"{d}\",\n"));
    }
    out.push_str("]\n\n[tool.uv]\npackage = false\n");
    if !deps.tool_uv.trim().is_empty() {
        out.push_str(deps.tool_uv.trim_end());
        out.push('\n');
    }
    out
}

/// Resolves `pyproject.toml` to a `uv.lock` via `uv lock`, cached on disk by content hash.
pub fn uv_lock_cached(pyproject: &str) -> Result<String> {
    let digest = fg_store::blobs::hash(pyproject.as_bytes());
    let cache_dir = lock_cache_root().join(&digest);
    let lock_path = cache_dir.join("uv.lock");
    let conflict_path = cache_dir.join("conflict");
    if lock_path.is_file() {
        return std::fs::read_to_string(&lock_path)
            .map_err(|e| Error::Failed(format!("read cached uv.lock: {e}")));
    }
    if conflict_path.is_file() {
        let msg = std::fs::read_to_string(&conflict_path).unwrap_or_else(|_| "cached conflict".into());
        return Err(Error::Failed(msg));
    }
    let tmp = tempfile::tempdir().map_err(|e| Error::Failed(format!("uv lock tempdir: {e}")))?;
    std::fs::write(tmp.path().join("pyproject.toml"), pyproject)
        .map_err(|e| Error::Failed(format!("write pyproject.toml: {e}")))?;
    let out = Command::new("uv")
        .args(["lock", "--project"])
        .arg(tmp.path())
        .output()
        .map_err(|e| Error::Failed(format!("spawn uv lock: {e}")))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let msg = format!("uv lock failed: {}", stderr.trim());
        let _ = std::fs::create_dir_all(&cache_dir);
        let _ = std::fs::write(&conflict_path, &msg);
        return Err(Error::Failed(msg));
    }
    let lock = std::fs::read_to_string(tmp.path().join("uv.lock"))
        .map_err(|e| Error::Failed(format!("read generated uv.lock: {e}")))?;
    let _ = std::fs::create_dir_all(&cache_dir);
    let _ = std::fs::write(cache_dir.join("pyproject.toml"), pyproject);
    let _ = std::fs::write(&lock_path, &lock);
    Ok(lock)
}

fn lock_cache_root() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CACHE_HOME")
        && !xdg.is_empty()
    {
        return PathBuf::from(xdg).join("fieldgraph/uv-locks");
    }
    PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/tmp".into()))
        .join(".cache/fieldgraph/uv-locks")
}

/// Greedily merges ops with compatible PEP 723 dependencies into the fewest possible `uv` envs.
/// Ops with different `requires-python` or `[tool.uv]` sections stay separate; conflicting deps
/// inside the same bucket split automatically when `locker` rejects the union.
pub fn merge_script_envs<F>(ops: &BTreeMap<String, ScriptDeps>, mut locker: F) -> Result<Vec<MergedEnv>>
where
    F: FnMut(&str) -> Result<String>,
{
    let mut by_bucket: BTreeMap<(Option<String>, String), Vec<(String, ScriptDeps)>> = BTreeMap::new();
    for (op, deps) in ops {
        by_bucket
            .entry((deps.requires_python.clone(), deps.tool_uv.trim().to_owned()))
            .or_default()
            .push((op.clone(), deps.clone()));
    }

    let mut out = Vec::new();
    for ((req_py, tool_uv), group) in by_bucket {
        let mut clusters: Vec<(Vec<String>, Vec<String>, String, String)> = Vec::new();
        for (op_name, deps) in group {
            let mut placed = false;
            for (c_ops, c_deps, c_pyp, c_lock) in &mut clusters {
                let mut combined = c_deps.clone();
                combined.extend(deps.dependencies.iter().cloned());
                let candidate = synthesize_pyproject(&ScriptDeps {
                    requires_python: req_py.clone(),
                    dependencies: combined.clone(),
                    tool_uv: tool_uv.clone(),
                });
                if let Ok(lock) = locker(&candidate) {
                    c_ops.push(op_name.clone());
                    *c_deps = combined;
                    *c_pyp = candidate;
                    *c_lock = lock;
                    placed = true;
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
        for (c_ops, _, pyproject, uv_lock) in clusters {
            let key = fg_store::blobs::hash(uv_lock.as_bytes())[..16].to_owned();
            out.push(MergedEnv { key, ops: c_ops, pyproject, uv_lock });
        }
    }
    Ok(out)
}

/// Resolves PEP 723 per-file deps (auto-merged) AND bundles any explicit `env = "..."` lockfiles
/// into `_fg_envs/<key>/{pyproject.toml,uv.lock}` entries ready to embed in the job bundle.
pub fn resolve_job_envs(
    base_dir: &Path,
    report: &CheckReport,
    workers: &mut Vec<WorkerDef>,
) -> Result<Vec<(String, Vec<u8>)>> {
    let mut bundle_files: Vec<(String, Vec<u8>)> = Vec::new();
    let mut explicit_ops: BTreeSet<String> = BTreeSet::new();

    // 1. Bundle any explicit `env = "..."` worker lockfiles and rewrite them to `_fg_envs/<key>`.
    let proj_root = std::fs::canonicalize(base_dir)
        .unwrap_or_else(|_| base_dir.to_path_buf())
        .ancestors()
        .find(|a| a.join("fg.toml").is_file())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| base_dir.to_path_buf());

    for w in workers.iter_mut() {
        let Some(env_str) = w.env.as_deref().filter(|s| !s.is_empty() && !s.starts_with("docker://")) else {
            continue;
        };
        for l in &w.ops {
            explicit_ops.insert(l.op.clone());
        }
        let dir = [PathBuf::from(env_str), proj_root.join(env_str), base_dir.join(env_str)]
            .into_iter()
            .find(|p| p.join("uv.lock").is_file());
        let Some(dir) = dir else { continue };
        let lock_bytes = std::fs::read(dir.join("uv.lock"))
            .map_err(|e| Error::Failed(format!("read {}/uv.lock: {e}", dir.display())))?;
        let key = fg_store::blobs::hash(&lock_bytes)[..16].to_owned();
        let rel = format!("_fg_envs/{key}");
        bundle_files.push((format!("{rel}/uv.lock"), lock_bytes));
        if let Ok(pyp) = std::fs::read(dir.join("pyproject.toml")) {
            bundle_files.push((format!("{rel}/pyproject.toml"), pyp));
        }
        w.env = Some(rel);
    }

    // 2. Collect PEP 723 `# /// script` blocks for ops without an explicit worker `env`.
    let mut pep_ops: BTreeMap<String, ScriptDeps> = BTreeMap::new();
    for (op_name, info) in &report.ops {
        if explicit_ops.contains(op_name) {
            continue;
        }
        let path = if !info.resolved_path.as_os_str().is_empty() && info.resolved_path.is_file() {
            info.resolved_path.clone()
        } else {
            continue;
        };
        let Ok(src) = std::fs::read_to_string(&path) else { continue };
        if let Some(deps) = parse_pep723(&src) {
            pep_ops.insert(op_name.clone(), deps);
        }
    }

    if pep_ops.is_empty() {
        return Ok(bundle_files);
    }

    let merged = merge_script_envs(&pep_ops, uv_lock_cached)?;
    for env in merged {
        let rel = format!("_fg_envs/{}", env.key);
        bundle_files.push((format!("{rel}/pyproject.toml"), env.pyproject.into_bytes()));
        bundle_files.push((format!("{rel}/uv.lock"), env.uv_lock.into_bytes()));

        // Attach to matching `.trun` worker resource specs (vram/ram/cpu/count/hosts) or default.
        let mut by_resource: BTreeMap<String, (WorkerDef, Vec<Listing>)> = BTreeMap::new();
        for op_name in &env.ops {
            let tmpl = workers
                .iter()
                .find(|w| w.env.is_none() && w.ops.iter().any(|l| l.op == *op_name))
                .or_else(|| workers.iter().find(|w| w.env.is_none() && w.ops.is_empty()));
            let base_w = match tmpl {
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
            let bucket_key = base_w.name.clone();
            by_resource
                .entry(bucket_key)
                .or_insert_with(|| (base_w, vec![]))
                .1
                .push(Listing { op: op_name.clone(), graph: None });
        }
        // Remove these ops from env-less `.trun` templates so `select` never sees an ambiguity.
        for w in workers.iter_mut().filter(|w| w.env.is_none()) {
            w.ops.retain(|l| !env.ops.contains(&l.op));
        }
        for (_, (mut w, listings)) in by_resource {
            w.ops = listings;
            workers.push(w);
        }
    }

    Ok(bundle_files)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnvSummary {
    pub key: String,
    pub source: String,
    pub requires_python: Option<String>,
    pub dep_count: usize,
    pub ops: Vec<String>,
}

/// Resolves and summarizes every worker environment (explicit `env = "..."` + auto-merged PEP 723).
pub fn inspect_job_envs(
    base_dir: &Path,
    report: &CheckReport,
    workers: &[WorkerDef],
) -> Result<Vec<EnvSummary>> {
    let mut out = Vec::new();
    let mut explicit_ops: BTreeSet<String> = BTreeSet::new();
    let mut explicit_seen: BTreeMap<String, (String, Vec<String>)> = BTreeMap::new();
    let proj_root = std::fs::canonicalize(base_dir)
        .unwrap_or_else(|_| base_dir.to_path_buf())
        .ancestors()
        .find(|a| a.join("fg.toml").is_file())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| base_dir.to_path_buf());

    for w in workers {
        let Some(env_str) = w.env.as_deref().filter(|s| !s.is_empty() && !s.starts_with("docker://")) else {
            continue;
        };
        for l in &w.ops {
            explicit_ops.insert(l.op.clone());
        }
        let dir = [PathBuf::from(env_str), proj_root.join(env_str), base_dir.join(env_str)]
            .into_iter()
            .find(|p| p.join("uv.lock").is_file());
        let key = dir
            .as_ref()
            .and_then(|d| std::fs::read(d.join("uv.lock")).ok())
            .map(|b| fg_store::blobs::hash(&b)[..16].to_owned())
            .unwrap_or_else(|| env_str.to_owned());
        let entry = explicit_seen.entry(key).or_insert_with(|| (env_str.to_owned(), vec![]));
        entry.1.extend(w.ops.iter().map(|l| l.op.clone()));
    }
    for (key, (source, mut ops)) in explicit_seen {
        ops.sort();
        ops.dedup();
        out.push(EnvSummary { key, source, requires_python: None, dep_count: 0, ops });
    }

    let mut pep_ops: BTreeMap<String, ScriptDeps> = BTreeMap::new();
    for (op_name, info) in &report.ops {
        if explicit_ops.contains(op_name) {
            continue;
        }
        if !info.resolved_path.as_os_str().is_empty()
            && info.resolved_path.is_file()
            && let Ok(src) = std::fs::read_to_string(&info.resolved_path)
            && let Some(deps) = parse_pep723(&src)
        {
            pep_ops.insert(op_name.clone(), deps);
        }
    }
    if !pep_ops.is_empty() {
        let merged = merge_script_envs(&pep_ops, uv_lock_cached)?;
        for env in merged {
            let first = env.ops.first().and_then(|o| pep_ops.get(o));
            let req_py = first.and_then(|d| d.requires_python.clone());
            let dep_set: BTreeSet<&str> = env
                .ops
                .iter()
                .filter_map(|o| pep_ops.get(o))
                .flat_map(|d| d.dependencies.iter().map(String::as_str))
                .collect();
            out.push(EnvSummary {
                key: env.key,
                source: "pep723".into(),
                requires_python: req_py,
                dep_count: dep_set.len(),
                ops: env.ops,
            });
        }
    }
    Ok(out)
}

#[cfg(test)]
#[path = "tests/py_deps.rs"]
mod tests;
