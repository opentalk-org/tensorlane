//! Starting worker processes in a machine's deployment mode (design §7): a subprocess in
//! its own cgroup (`process`), a container (`docker`) or a pod on this machine (`k3s`). The
//! same worker definition and env give the same command in every mode; only the wrapper
//! differs.

use std::collections::BTreeMap;
use std::path::PathBuf;

use fg_core::{Error, Result};
use serde_json::{Value, json};

/// `fg node --runtime`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Process,
    Docker,
    K3s,
}

impl Mode {
    pub fn parse(s: &str) -> Result<Mode> {
        match s {
            "process" => Ok(Mode::Process),
            "docker" => Ok(Mode::Docker),
            "k3s" => Ok(Mode::K3s),
            other => Err(Error::Definition(format!(
                "--runtime {other:?}: expected process, docker or k3s"
            ))),
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Process => "process",
            Mode::Docker => "docker",
            Mode::K3s => "k3s",
        }
    }
}

/// One worker process to start.
#[derive(Clone, Debug)]
pub struct Launch {
    /// `<project>-<worker>-<index>`, unique on this machine.
    pub id: String,
    /// The program and its arguments, as run inside the env.
    pub argv: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cpu: f64,
    pub gpu: f64,
    pub memory_bytes: u64,
    /// The machine's uv cache and env cache (mounted as is in containers and pods).
    pub uv_cache: PathBuf,
    pub envs: PathBuf,
    /// Directory holding the node's worker socket.
    pub socket_dir: PathBuf,
    /// A `docker://` image the worker runs in (container modes), else the base image.
    pub image: Option<String>,
    /// In `process` mode, the unpacked image the worker runs inside (`image::chroot_argv`),
    /// with the host paths it sees.
    pub rootfs: Option<PathBuf>,
    pub binds: Vec<PathBuf>,
    /// The node's parent cgroup (`node_slice`) its process scope goes in.
    pub slice: Option<String>,
}

/// The small image container and pod workers start from when their env is a uv lockfile:
/// Python and the CUDA runtime; packages come from the mounted env.
pub const BASE_IMAGE: &str = "ghcr.io/fieldgraph/worker-base:py3.13-cuda12";

/// `docker://<image>@sha256:<digest>` → `<image>@sha256:<digest>`. Images without a
/// digest are rejected: the image is part of the worker's identity.
pub fn docker_image(env: &str) -> Result<Option<String>> {
    let Some(img) = env.strip_prefix("docker://") else {
        return Ok(None);
    };
    match img.split_once("@sha256:") {
        Some((name, digest))
            if !name.is_empty()
                && digest.len() == 64
                && digest.chars().all(|c| c.is_ascii_hexdigit()) =>
        {
            Ok(Some(img.to_string()))
        }
        _ => Err(Error::Definition(format!(
            "env={env:?}: a docker env names an image by digest, docker://<image>@sha256:<64 hex>"
        ))),
    }
}

/// Docker Engine API `POST /containers/create` body for a worker.
pub fn docker_create(l: &Launch) -> Value {
    let mounts = [&l.uv_cache, &l.envs, &l.socket_dir];
    let binds: Vec<String> = mounts
        .iter()
        .map(|p| format!("{0}:{0}", p.display()))
        .collect();
    let mut host = json!({
        "IpcMode": "host",
        "NetworkMode": "host",
        "Binds": binds,
        "NanoCpus": (l.cpu * 1e9) as i64,
        "Memory": l.memory_bytes,
        "AutoRemove": true,
    });
    if l.gpu > 0.0 {
        host["DeviceRequests"] = json!([{
            "Driver": "nvidia",
            "Count": l.gpu.ceil() as i64,
            "Capabilities": [["gpu"]],
        }]);
    }
    json!({
        "Image": l.image.clone().unwrap_or_else(|| BASE_IMAGE.to_string()),
        "Cmd": l.argv,
        "Env": l.env.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>(),
        "Labels": {"fieldgraph.worker": l.id},
        "HostConfig": host,
    })
}

/// Kubernetes Pod for a worker, pinned to this machine (`node_name`).
pub fn k3s_pod(l: &Launch, node_name: &str, namespace: &str) -> Value {
    let vols = [
        ("uv-cache", &l.uv_cache),
        ("envs", &l.envs),
        ("node-socket", &l.socket_dir),
    ];
    let mut limits = json!({
        "cpu": format!("{}m", (l.cpu * 1000.0) as i64),
        "memory": l.memory_bytes.to_string(),
    });
    if l.gpu > 0.0 {
        limits["nvidia.com/gpu"] = json!(l.gpu.ceil() as i64);
    }
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": l.id.to_ascii_lowercase().replace('_', "-"),
            "namespace": namespace,
            "labels": {"app.kubernetes.io/name": "fieldgraph-worker", "fieldgraph.worker": l.id},
        },
        "spec": {
            "nodeName": node_name,
            "hostIPC": true,
            "hostNetwork": true,
            "restartPolicy": "Never",
            "containers": [{
                "name": "worker",
                "image": l.image.clone().unwrap_or_else(|| BASE_IMAGE.to_string()),
                "command": l.argv,
                "env": l.env.iter().map(|(k, v)| json!({"name": k, "value": v})).collect::<Vec<_>>(),
                "resources": {"limits": limits.clone(), "requests": limits},
                "volumeMounts": vols.iter().map(|(n, p)| json!({"name": n, "mountPath": p})).collect::<Vec<_>>(),
            }],
            "volumes": vols.iter().map(|(n, p)| json!({
                "name": n,
                "hostPath": {"path": p, "type": "DirectoryOrCreate"},
            })).collect::<Vec<_>>(),
        },
    })
}

/// The node runtime as a DaemonSet: one per machine, host IPC, the machine caches and
/// socket directory as `hostPath` volumes.
pub fn k3s_daemonset(image: &str, coordinator: &str, cache_root: &str, namespace: &str) -> Value {
    json!({
        "apiVersion": "apps/v1",
        "kind": "DaemonSet",
        "metadata": {"name": "fieldgraph-node", "namespace": namespace},
        "spec": {
            "selector": {"matchLabels": {"app.kubernetes.io/name": "fieldgraph-node"}},
            "template": {
                "metadata": {"labels": {"app.kubernetes.io/name": "fieldgraph-node"}},
                "spec": {
                    "hostIPC": true,
                    "hostNetwork": true,
                    "serviceAccountName": "fieldgraph-node",
                    "containers": [{
                        "name": "node",
                        "image": image,
                        "args": ["node", "--connect", coordinator, "--runtime", "k3s"],
                        "env": [{"name": "FG_NODE_NAME", "valueFrom": {"fieldRef": {"fieldPath": "spec.nodeName"}}}],
                        "volumeMounts": [{"name": "fg-cache", "mountPath": cache_root}],
                    }],
                    "volumes": [{"name": "fg-cache", "hostPath": {"path": cache_root, "type": "DirectoryOrCreate"}}],
                },
            },
        },
    })
}

/// The coordinator as a Deployment with Postgres (`FG_CATALOG`).
pub fn k3s_coordinator(image: &str, store: &str, namespace: &str) -> Value {
    json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "fieldgraph-coordinator", "namespace": namespace},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": {"app.kubernetes.io/name": "fieldgraph-coordinator"}},
            "template": {
                "metadata": {"labels": {"app.kubernetes.io/name": "fieldgraph-coordinator"}},
                "spec": {"containers": [{
                    "name": "coordinator",
                    "image": image,
                    "args": ["server", "--store", store],
                    "env": [{"name": "FG_CATALOG", "valueFrom": {"secretKeyRef": {"name": "fieldgraph-postgres", "key": "url"}}}],
                    "ports": [{"containerPort": 7333}],
                }]},
            },
        },
    })
}

/// The `systemd-run` wrapper that puts a process worker in its own cgroup with the
/// worker's CPU and memory limits, when this machine delegates cgroups to the user.
pub fn cgroup_wrapper(l: &Launch) -> Option<Vec<String>> {
    if !cgroups_delegated() {
        return None;
    }
    let mut w = vec![
        "systemd-run".to_string(),
        "--user".into(),
        "--scope".into(),
        "--quiet".into(),
        format!("--unit={}", cgroup_unit(l)),
        format!("--property=CPUQuota={}%", (l.cpu * 100.0).round() as i64),
    ];
    if let Some(slice) = &l.slice {
        w.push(format!("--slice={slice}"));
    }
    if l.memory_bytes > 0 {
        w.push(format!("--property=MemoryMax={}", l.memory_bytes));
        w.push("--property=MemorySwapMax=0".into());
    }
    w.push("--".into());
    Some(w)
}

/// `oom_score_adj` of worker processes: under memory pressure the kernel kills a worker,
/// never the node runtime (`fg node` lowers its own score as far as it may).
pub const WORKER_OOM_SCORE: i32 = 800;

/// The prefix that starts a process worker with `WORKER_OOM_SCORE` (`choom`, util-linux),
/// when the machine has it.
pub fn oom_score_wrapper() -> Vec<String> {
    match which("choom") {
        Some(c) => vec![
            c.display().to_string(),
            "-n".into(),
            WORKER_OOM_SCORE.to_string(),
            "--".into(),
        ],
        None => Vec::new(),
    }
}

/// The parent cgroup of this node's process workers, its memory capped at the node limit,
/// so the kernel enforces the total while each worker keeps its own `memory=` limit.
/// `FG_NO_CGROUP` runs workers without limits (`None`); otherwise a machine that gives the
/// user no cgroups is an error, rather than workers running unlimited.
pub fn node_slice(limit: u64) -> Result<Option<String>> {
    if std::env::var_os("FG_NO_CGROUP").is_some() {
        return Ok(None);
    }
    let no_limits = |why: String| {
        Error::Worker(format!(
            "fg node: worker processes cannot get memory limits ({why}); set FG_NO_CGROUP=1 to run them without"
        ))
    };
    if !cgroups_delegated() {
        return Err(no_limits("`systemd-run --user --scope` fails".into()));
    }
    stop_dead_slices();
    let slice = format!("fg-node-{}.slice", std::process::id());
    let ok = |args: &[&str]| {
        std::process::Command::new(args[0])
            .args(&args[1..])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    };
    let created = ok(&[
        "systemd-run",
        "--user",
        &format!("--slice={slice}"),
        "--scope",
        "--quiet",
        "true",
    ]);
    let max = format!("MemoryMax={limit}");
    if !(created
        && ok(&[
            "systemctl",
            "--user",
            "set-property",
            "--runtime",
            &slice,
            &max,
            "MemorySwapMax=0",
        ]))
    {
        return Err(no_limits(format!("cannot create {slice}")));
    }
    Ok(Some(slice))
}

/// Stop the slices of node runtimes that died without stopping theirs.
fn stop_dead_slices() {
    let Ok(out) = std::process::Command::new("systemctl")
        .args([
            "--user",
            "list-units",
            "fg-node-*.slice",
            "--plain",
            "--no-legend",
            "--all",
        ])
        .output()
    else {
        return;
    };
    for unit in String::from_utf8_lossy(&out.stdout).split_whitespace() {
        let dead = unit
            .strip_prefix("fg-node-")
            .and_then(|r| r.strip_suffix(".slice"))
            .and_then(|pid| pid.parse::<u32>().ok())
            .is_some_and(|pid| !std::path::Path::new(&format!("/proc/{pid}")).exists());
        if dead {
            let _ = std::process::Command::new("systemctl")
                .args(["--user", "stop", unit])
                .status();
        }
    }
}

/// Whether this machine gives the user transient scopes with resource limits (checked once).
fn cgroups_delegated() -> bool {
    static OK: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *OK.get_or_init(|| {
        std::env::var_os("FG_NO_CGROUP").is_none()
            && which("systemd-run").is_some()
            && std::process::Command::new("systemd-run")
                .args([
                    "--user",
                    "--scope",
                    "--quiet",
                    "--property=MemoryMax=1G",
                    "true",
                ])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .is_ok_and(|s| s.success())
    })
}

/// The systemd scope a process worker runs in.
pub fn cgroup_unit(l: &Launch) -> String {
    format!("fg-{}-{}", l.id, std::process::id())
}

/// The peak memory of a process worker's scope, when the process exited because its memory
/// limit killed it. A failed scope keeps its result and peak until `reset_unit`; its cgroup
/// (with `memory.events`) is removed as soon as the process is gone.
pub(crate) async fn oom_killed(l: &Launch) -> Option<u64> {
    cgroup_wrapper(l)?;
    let out = tokio::process::Command::new("systemctl")
        .args([
            "--user",
            "show",
            "--property=Result",
            "--property=MemoryPeak",
            &format!("{}.scope", cgroup_unit(l)),
        ])
        .stderr(std::process::Stdio::null())
        .output()
        .await
        .ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let prop = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix('='))
            .map(str::trim)
    };
    (prop("Result") == Some("oom-kill"))
        .then(|| prop("MemoryPeak").and_then(|p| p.parse().ok()).unwrap_or(0))
}

/// Forget a finished scope (a failed one stays to keep its `memory.events`), so the slot's
/// next process can take the same name.
pub(crate) fn reset_unit(l: &Launch) {
    let _ = std::process::Command::new("systemctl")
        .args([
            "--user",
            "reset-failed",
            &format!("{}.scope", cgroup_unit(l)),
        ])
        .stderr(std::process::Stdio::null())
        .status();
}

pub(crate) fn which(program: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join(program))
        .find(|p| p.is_file())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn launch(gpu: f64) -> Launch {
        Launch {
            id: "speech-asr-0".into(),
            argv: vec![
                "/envs/abc/bin/python".into(),
                "-m".into(),
                "fieldgraph.worker".into(),
            ],
            env: [("FG_WORKER_NAME".to_string(), "asr".to_string())].into(),
            cpu: 2.0,
            gpu,
            memory_bytes: 4 << 30,
            uv_cache: "/var/cache/fg/uv".into(),
            envs: "/var/cache/fg/envs".into(),
            socket_dir: "/run/fg".into(),
            image: None,
            rootfs: None,
            binds: vec![],
            slice: None,
        }
    }

    #[test]
    fn docker_spec_shares_ipc_caches_and_socket() {
        let c = docker_create(&launch(1.0));
        assert_eq!(c["HostConfig"]["IpcMode"], "host");
        let binds: Vec<&str> = c["HostConfig"]["Binds"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b.as_str().unwrap())
            .collect();
        assert!(binds.contains(&"/var/cache/fg/uv:/var/cache/fg/uv"));
        assert!(binds.contains(&"/var/cache/fg/envs:/var/cache/fg/envs"));
        assert!(binds.contains(&"/run/fg:/run/fg"));
        assert_eq!(c["HostConfig"]["DeviceRequests"][0]["Count"], 1);
        assert_eq!(c["Image"], BASE_IMAGE);
        assert!(docker_create(&launch(0.0))["HostConfig"]["DeviceRequests"].is_null());
        assert_eq!(c["Cmd"][2], "fieldgraph.worker");
    }

    #[test]
    fn pod_spec_is_pinned_with_host_ipc_and_host_paths() {
        let p = k3s_pod(&launch(1.0), "gpu-box-1", "fg");
        assert_eq!(p["spec"]["nodeName"], "gpu-box-1");
        assert_eq!(p["spec"]["hostIPC"], true);
        let paths: Vec<&str> = p["spec"]["volumes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["hostPath"]["path"].as_str().unwrap())
            .collect();
        assert_eq!(paths, ["/var/cache/fg/uv", "/var/cache/fg/envs", "/run/fg"]);
        assert_eq!(
            p["spec"]["containers"][0]["resources"]["limits"]["nvidia.com/gpu"],
            1
        );
        let ds = k3s_daemonset("fg:1", "fg://coord:7333", "/var/cache/fg", "fg");
        assert_eq!(ds["kind"], "DaemonSet");
        assert_eq!(ds["spec"]["template"]["spec"]["hostIPC"], true);
        assert_eq!(
            k3s_coordinator("fg:1", "s3://b", "fg")["kind"],
            "Deployment"
        );
    }

    #[test]
    fn docker_envs_need_a_digest() {
        let d = "a".repeat(64);
        assert_eq!(
            docker_image(&format!("docker://python:3.12-slim@sha256:{d}")).unwrap(),
            Some(format!("python:3.12-slim@sha256:{d}"))
        );
        assert!(docker_image("docker://python:3.12-slim").is_err());
        assert_eq!(docker_image("envs/hf").unwrap(), None);
    }

    #[test]
    fn same_command_in_every_mode() {
        let l = launch(0.0);
        assert_eq!(docker_create(&l)["Cmd"], json!(l.argv));
        assert_eq!(
            k3s_pod(&l, "n", "fg")["spec"]["containers"][0]["command"],
            json!(l.argv)
        );
    }
}
