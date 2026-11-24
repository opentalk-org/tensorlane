use super::*;
use crate::budget::{Hold, Unit, entries, used};

/// How often the node checks its caches against `FG_DISK_CACHE`.
const SWEEP_EVERY: Duration = Duration::from_secs(60);

/// Bytes the node's caches keep unless `FG_DISK_CACHE` says otherwise.
const DISK_CACHE: u64 = 64 << 30;

impl NodeHost {
    /// Keep the node's caches within `FG_DISK_CACHE`, now and every `SWEEP_EVERY`.
    pub(super) fn sweep_disk_every(self: Arc<Self>) -> Result<()> {
        let budget = match std::env::var("FG_DISK_CACHE") {
            Ok(v) => fg_core::parse_size(&v)?,
            Err(_) => DISK_CACHE,
        };
        tokio::spawn(async move {
            loop {
                let units = self.disk_units().await;
                let now = std::time::SystemTime::now();
                let swept =
                    tokio::task::spawn_blocking(move || crate::budget::sweep(units, budget, now))
                        .await;
                if let Ok(gone) = swept
                    && !gone.is_empty()
                {
                    tracing::info!("disk budget: evicted {} cache entries", gone.len());
                }
                tokio::time::sleep(SWEEP_EVERY).await;
            }
        });
        Ok(())
    }

    /// Every cache unit of this node, with what holds it.
    async fn disk_units(&self) -> Vec<Unit> {
        let mut units = Vec::new();
        // Blobs and Lance blocks of every project's store: waiting blobs are pinned, those
        // a `disk_cache=True` table or call value names are kept.
        let open: Vec<Arc<ProjectNode>> = self.projects.lock().await.values().cloned().collect();
        let mut seen = HashSet::new();
        for pn in open {
            let (root, pinned, transient) = pn.store.disk_cache_state();
            for path in ["blobs", "blocks"]
                .iter()
                .flat_map(|k| entries(&root.join(k)))
                .filter(|p| p.extension().is_none_or(|e| e != "meta"))
            {
                let hold = if pinned.contains(&path) {
                    Hold::Pinned
                } else if transient.contains(&path) {
                    Hold::Cache
                } else {
                    Hold::Kept
                };
                units.push(Unit {
                    used: used(&path),
                    path,
                    hold,
                });
            }
            seen.insert(root);
        }
        // Caches of projects not open since the node started: nothing waits in them.
        for project in entries(&self.opts.run_dir.join("cache")) {
            if seen.contains(&project) {
                continue;
            }
            for path in ["blobs", "blocks"]
                .iter()
                .flat_map(|k| entries(&project.join(k)))
                .filter(|p| p.extension().is_none_or(|e| e != "meta"))
            {
                units.push(Unit {
                    used: used(&path),
                    path,
                    hold: Hold::Kept,
                });
            }
        }
        let (in_use, busy, bundles) = {
            let procs = self.procs.lock().unwrap();
            let in_use: Vec<PathBuf> = procs
                .values()
                .flat_map(|p| p.uses.lock().unwrap().clone())
                .collect();
            let bundles: HashSet<String> = self
                .jobs
                .lock()
                .unwrap()
                .values()
                .map(|j| j.plan.bundle.clone())
                .collect();
            (in_use, !procs.is_empty(), bundles)
        };
        // Mark what this node's processes use as used now: the machine cache is shared by
        // every node of the machine, whose sweeps keep what was used recently.
        for u in &in_use {
            crate::budget::touch(&u.join(".fg-ready"));
            crate::budget::touch(&u.join("rootfs"));
        }
        let root = &self.opts.cache_root;
        // Envs, by their `.fg-ready` marker (one without it is being built).
        let mut envs = entries(&root.join("envs"));
        for p in entries(&root.join("projects")) {
            envs.extend(entries(&p.join("envs")));
        }
        for path in envs.into_iter().filter(|p| p.is_dir()) {
            let ready = path.join(".fg-ready");
            let hold = if !ready.exists() || in_use.iter().any(|u| u.starts_with(&path)) {
                Hold::Pinned
            } else {
                Hold::Cache
            };
            units.push(Unit {
                used: used(&ready),
                path,
                hold,
            });
        }
        // Unpacked images, by their `rootfs`.
        for path in entries(&root.join("images"))
            .into_iter()
            .filter(|p| p.is_dir())
        {
            let rootfs = path.join("rootfs");
            let hold = if !rootfs.exists() || in_use.iter().any(|u| u.starts_with(&path)) {
                Hold::Pinned
            } else {
                Hold::Cache
            };
            units.push(Unit {
                used: used(&rootfs),
                path,
                hold,
            });
        }
        // Code bundles of jobs that ended.
        for path in entries(&self.opts.run_dir.join("bundles")) {
            let running = path
                .file_name()
                .is_some_and(|n| bundles.contains(&*n.to_string_lossy()));
            units.push(Unit {
                used: used(&path),
                hold: if running { Hold::Pinned } else { Hold::Cache },
                path,
            });
        }
        // Model weights (HF_HOME, TORCH_HOME of workers): only while no worker runs, since a
        // running one may have any of them open.
        for path in ["hf", "torch"]
            .iter()
            .flat_map(|k| entries(&root.join(k)))
            .flat_map(|d| entries(&d))
        {
            units.push(Unit {
                used: crate::budget::newest(&path),
                path,
                hold: if busy { Hold::Pinned } else { Hold::Cache },
            });
        }
        units
    }
}
