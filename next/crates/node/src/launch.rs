//! Starting worker processes in a machine's deployment mode (design §7): a subprocess in
//! its own cgroup (`process`), a container (`docker`) or a pod on this machine (`k3s`). The
//! same worker definition and env give the same command in every mode; only the wrapper
//! differs.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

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
    /// `<project>-<worker>-<index>-<launch number>`, unique on this machine.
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
    let mut mounts: Vec<&PathBuf> = vec![&l.uv_cache, &l.envs, &l.socket_dir];
    for b in &l.binds {
        if !mounts.contains(&b) {
            mounts.push(b);
        }
    }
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
    let mut vols: Vec<(String, &PathBuf)> = vec![
        ("uv-cache".into(), &l.uv_cache),
        ("envs".into(), &l.envs),
        ("node-socket".into(), &l.socket_dir),
    ];
    for (i, b) in l.binds.iter().enumerate() {
        if !vols.iter().any(|(_, p)| *p == b) {
            vols.push((format!("bind-{i}"), b));
        }
    }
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
            "name": crate::kube::pod_name(&l.id),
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

/// The `systemd-run` wrapper that puts a process worker in its own cgroup with the
/// worker's CPU and memory limits, when this machine delegates cgroups to the user.
pub fn cgroup_wrapper(l: &Launch) -> Option<Vec<String>> {
    if !cgroups_delegated() {
        return None;
    }
    let mut w: Vec<String> = user_runtime_dir()
        .map(|d| {
            vec![
                "env".to_string(),
                format!("XDG_RUNTIME_DIR={}", d.display()),
            ]
        })
        .unwrap_or_default();
    w.extend([
        "systemd-run".to_string(),
        "--user".into(),
        "--scope".into(),
        "--quiet".into(),
        format!("--unit={}", cgroup_unit(l)),
        format!("--property=CPUQuota={}%", (l.cpu * 100.0).round() as i64),
    ]);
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

/// The user's runtime directory when the environment does not name it but systemd made one:
/// a node runtime started outside a login session (cron, ssh without PAM) still reaches the
/// user's systemd manager through its bus there.
fn user_runtime_dir() -> Option<std::path::PathBuf> {
    use std::os::unix::fs::MetadataExt;
    if std::env::var_os("XDG_RUNTIME_DIR").is_some() {
        return None;
    }
    let uid = std::fs::metadata("/proc/self").ok()?.uid();
    let dir = std::path::PathBuf::from(format!("/run/user/{uid}"));
    dir.join("bus").exists().then_some(dir)
}

/// `systemd-run` or `systemctl`, run against the user's systemd manager.
fn systemd(program: &str) -> std::process::Command {
    let mut c = std::process::Command::new(program);
    if let Some(dir) = user_runtime_dir() {
        c.env("XDG_RUNTIME_DIR", dir);
    }
    c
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
        systemd(args[0])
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
    let Ok(out) = systemd("systemctl")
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
            let _ = systemd("systemctl").args(["--user", "stop", unit]).status();
        }
    }
}

/// Whether this machine gives the user transient scopes with resource limits (checked once).
fn cgroups_delegated() -> bool {
    static OK: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *OK.get_or_init(|| {
        std::env::var_os("FG_NO_CGROUP").is_none()
            && which("systemd-run").is_some()
            && systemd("systemd-run")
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

/// The `Launch` id of a new process of slot `<project>/<worker>/<index>`: numbered, so it
/// gets its own scope and container name while the slot's stopped process still holds its
/// own (that one's cleanup would otherwise stop the new process).
pub(crate) fn launch_id(slot: &str) -> String {
    static LAUNCHES: AtomicU64 = AtomicU64::new(0);
    let n = LAUNCHES.fetch_add(1, Ordering::SeqCst);
    format!("{}-{n}", slot.replace('/', "-"))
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
    let out = tokio::process::Command::from(systemd("systemctl"))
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

/// Kill the processes left in a process worker's scope once its main process exited:
/// children it forked would keep its GPU memory and the scope's name.
pub(crate) async fn kill_scope(l: &Launch) {
    if cgroup_wrapper(l).is_none() {
        return;
    }
    let _ = tokio::process::Command::from(systemd("systemctl"))
        .args([
            "--user",
            "kill",
            "--signal=SIGKILL",
            &format!("{}.scope", cgroup_unit(l)),
        ])
        .stderr(std::process::Stdio::null())
        .status()
        .await;
}

/// Forget a finished scope (a failed one stays to keep its `memory.events`), so the
/// restarted process can take the same name. A scope whose killed process systemd missed stays
/// active with no tasks: it is stopped first.
pub(crate) fn reset_unit(l: &Launch) {
    if cgroup_wrapper(l).is_none() {
        return;
    }
    let unit = format!("{}.scope", cgroup_unit(l));
    for verb in ["stop", "reset-failed"] {
        let _ = systemd("systemctl")
            .args(["--user", verb, &unit])
            .stderr(std::process::Stdio::null())
            .status();
    }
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
                "fieldgraph.workers".into(),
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
        assert_eq!(c["Cmd"][2], "fieldgraph.workers");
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

    /// A process's previous scope still active (systemd missed its killed process) would
    /// refuse its restart the name forever.
    #[test]
    fn reset_unit_frees_the_name_of_a_scope_still_active() {
        if !cgroups_delegated() {
            return;
        }
        let l = Launch {
            id: format!("reset-test-{}", std::process::id()),
            ..launch(0.0)
        };
        let unit = format!("{}.scope", cgroup_unit(&l));
        let mut old = systemd("systemd-run")
            .args(["--user", "--scope", "--quiet"])
            .arg(format!("--unit={}", cgroup_unit(&l)))
            .args(["sleep", "60"])
            .spawn()
            .unwrap();
        let active = || {
            systemd("systemctl")
                .args(["--user", "is-active", "--quiet", &unit])
                .status()
                .is_ok_and(|s| s.success())
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !active() {
            assert!(std::time::Instant::now() < deadline, "{unit} never started");
        }
        reset_unit(&l);
        assert!(!active(), "{unit} is still active");
        let _ = old.wait();
    }

    /// A slot's stopped process cleans up its scope after the slot's next process started:
    /// that cleanup must not stop the next one.
    #[test]
    fn the_next_process_of_a_slot_has_its_own_scope() {
        if !cgroups_delegated() {
            return;
        }
        let slot = format!("next-test/w/{}", std::process::id());
        let [stopped, next] =
            [launch_id(&slot), launch_id(&slot)].map(|id| Launch { id, ..launch(0.0) });
        let unit = format!("{}.scope", cgroup_unit(&next));
        let mut running = systemd("systemd-run")
            .args(["--user", "--scope", "--quiet"])
            .arg(format!("--unit={}", cgroup_unit(&next)))
            .args(["sleep", "60"])
            .spawn()
            .unwrap();
        let active = || {
            systemd("systemctl")
                .args(["--user", "is-active", "--quiet", &unit])
                .status()
                .is_ok_and(|s| s.success())
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !active() {
            assert!(std::time::Instant::now() < deadline, "{unit} never started");
        }
        reset_unit(&stopped);
        let alive = active();
        reset_unit(&next);
        let _ = running.wait();
        assert!(
            alive,
            "stopping the previous process's scope stopped {unit}"
        );
    }
}
