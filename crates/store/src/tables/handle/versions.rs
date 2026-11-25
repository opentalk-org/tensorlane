use super::*;

impl Tables {
    /// The latest version of `table`, or `None` if it has never been written. A table opened
    /// or committed before steps from the version it had then. On an object store that is
    /// one listing of its versions, and the manifest is read only when another process
    /// committed since. In a local directory listing reads every version, so it probes for a
    /// newer manifest instead, and reads one manifest per version committed since. Versions
    /// above it are contiguous unless GC removed some since, which changes the store's GC
    /// marker first (`removing_versions`); then the versions are listed.
    pub async fn latest(&self, table: &str) -> Result<Option<Dataset>> {
        let dir = self.with_store(table, |s| s.local_dir().map(Path::to_path_buf))?;
        let opened = self.opened.lock().unwrap().get(table).cloned();
        if let Some((mut ds, marker)) = opened {
            let fresh = match dir.as_deref() {
                Some(dir) => step_to_latest(ds)
                    .await
                    .filter(|_| gc_marker(dir) == marker),
                None => ds.checkout_latest().await.is_ok().then_some(ds),
            };
            if let Some(ds) = fresh {
                self.hold(table, &ds, marker);
                return Ok(Some(ds));
            }
        }
        let marker = dir.as_deref().map(gc_marker).unwrap_or_default();
        let ds = self.open_latest(table).await?;
        match &ds {
            Some(ds) => self.hold(table, ds, marker),
            None => {
                self.opened.lock().unwrap().remove(table);
            }
        }
        Ok(ds)
    }

    /// Keep `ds` as the latest version of `table` known here, unless a later one is.
    pub(super) fn hold(&self, table: &str, ds: &Dataset, marker: String) {
        let mut opened = self.opened.lock().unwrap();
        if opened
            .get(table)
            .is_none_or(|(held, _)| held.version().version <= ds.version().version)
        {
            opened.insert(table.to_string(), (ds.clone(), marker));
        }
    }

    /// The rows version `version` of `name` holds (deleted ones too), when this process holds
    /// that version: read from its manifest, no request.
    pub fn held_rows(&self, name: &str, version: u64) -> Option<u64> {
        let ds = self
            .opened
            .lock()
            .unwrap()
            .get(name)
            .map(|(ds, _)| ds.clone())?;
        if ds.version().version != version {
            return None;
        }
        ds.manifest()
            .fragments
            .iter()
            .map(|f| f.physical_rows.map(|n| n as u64))
            .sum()
    }

    /// The manifest of version `version` of `name`, protobuf-encoded, when this process
    /// holds it and it is small (the coordinator, for a job's plan).
    pub fn held_manifest(&self, name: &str, version: u64) -> Option<Vec<u8>> {
        use prost::Message;
        const MAX: usize = 256 << 10;
        let ds = self
            .opened
            .lock()
            .unwrap()
            .get(name)
            .map(|(ds, _)| ds.clone())?;
        if ds.version().version != version {
            return None;
        }
        let bytes = lance_table::format::pb::Manifest::from(ds.manifest()).encode_to_vec();
        (bytes.len() <= MAX).then_some(bytes)
    }

    /// A job's plan carried the manifest of version `version` of `name` (`held_manifest`).
    pub fn know_manifest_bytes(&self, name: &str, version: u64, bytes: Vec<u8>) {
        self.planned
            .lock()
            .unwrap()
            .insert(name.to_string(), (version, bytes));
    }

    /// The version of `table` to prepare writes on: the newest this process opened, saw
    /// built, or has the manifest of (a plan's head, a log reply's), opened with no request
    /// when it has; else the latest. An older one than the latest is safe: a write it makes
    /// stale is refused and prepared again (`forget_held`).
    pub async fn for_writes(&self, table: &str) -> Result<Option<Dataset>> {
        let held = self
            .opened
            .lock()
            .unwrap()
            .get(table)
            .map(|(ds, _)| ds.clone());
        let built = self.built.lock().unwrap().get(table).copied();
        let planned = self.planned.lock().unwrap().get(table).map(|(v, _)| *v);
        let newest = held
            .as_ref()
            .map(|d| d.version().version)
            .max(built)
            .max(planned);
        match held {
            Some(ds) if Some(ds.version().version) == newest => Ok(Some(ds)),
            _ if planned.is_some() && planned == newest => {
                Ok(Some(self.at(table, newest.unwrap()).await?))
            }
            _ => self.latest(table).await,
        }
    }

    /// Whether this process holds a version of `table`.
    pub fn holds(&self, table: &str) -> bool {
        self.opened.lock().unwrap().contains_key(table)
    }

    /// A commit built version `version` of `table` for this process (`for_writes`).
    pub fn note_built(&self, table: &str, version: u64) {
        let mut built = self.built.lock().unwrap();
        let b = built.entry(table.to_string()).or_default();
        *b = (*b).max(version);
    }

    /// Writes prepared on the held version of `table` were stale: the next list the latest
    /// (neither the held version nor a known manifest's is the one to prepare on).
    pub fn forget_held(&self, table: &str) {
        self.opened.lock().unwrap().remove(table);
        self.planned.lock().unwrap().remove(table);
    }

    /// [`Tables::hold`] for a version this process just committed.
    pub(crate) fn committed(&self, table: &str, ds: &Dataset) {
        let marker = self
            .with_store(table, |s| s.local_dir().map(gc_marker))
            .ok()
            .flatten()
            .unwrap_or_default();
        self.hold(table, ds, marker);
    }

    /// Change the store's GC marker: called before versions of a table are removed, so no
    /// process steps over the gap they leave (`latest`).
    pub fn removing_versions(&self, table: &str) -> Result<()> {
        // The held version may be among them: the next use lists the latest.
        self.forget_held(table);
        let Some(dir) = self.with_store(table, |s| s.local_dir().map(Path::to_path_buf))? else {
            return Ok(());
        };
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let marker = format!("{nanos}.{}", std::process::id());
        let tmp = dir.join(format!("{GC_MARKER}.{marker}"));
        std::fs::write(&tmp, marker)?;
        std::fs::rename(tmp, dir.join(GC_MARKER))?;
        Ok(())
    }

    pub(super) async fn open_latest(&self, table: &str) -> Result<Option<Dataset>> {
        let placed = self.store_of(table)?;
        let store = placed.as_deref().unwrap_or(&self.store);
        let mut open = lance::dataset::builder::DatasetBuilder::from_uri(self.uri(table))
            .with_session(store.lance().session())
            .with_store_params(store.object_params().await?);
        if let Some(h) = store.lance().commit_handler() {
            open = open.with_commit_handler(h);
        }
        match open.load().await {
            Ok(ds) => {
                store.lance().hold(&ds).await;
                Ok(Some(ds))
            }
            Err(lance::Error::DatasetNotFound { .. }) | Err(lance::Error::NotFound { .. }) => {
                Ok(None)
            }
            Err(e) => {
                let s = e.to_string();
                if s.contains("not found") || s.contains("NotFound") || s.contains("does not exist")
                {
                    Ok(None)
                } else {
                    Err(lerr(e))
                }
            }
        }
    }

    /// URIs of the data files of `ds` (table `table`) holding any of `columns`, or `_id`
    /// (every reader of a row reads it); `None`: all of them.
    pub fn data_files(&self, table: &str, ds: &Dataset, columns: Option<&[&str]>) -> Vec<String> {
        let mut wanted: HashSet<i32> = HashSet::new();
        fn ids(f: &lance::datatypes::Field, out: &mut HashSet<i32>) {
            out.insert(f.id);
            for c in &f.children {
                ids(c, out);
            }
        }
        for f in &ds.schema().fields {
            if columns.is_none_or(|cs| f.name == "_id" || cs.contains(&f.name.as_str())) {
                ids(f, &mut wanted);
            }
        }
        let dir = self.uri(table);
        ds.get_fragments()
            .iter()
            .flat_map(|f| f.metadata().files.iter())
            .filter(|df| df.fields.iter().any(|i| wanted.contains(i)))
            .map(|df| format!("{dir}/data/{}", df.path))
            .collect()
    }

    pub async fn latest_version(&self, table: &str) -> Result<Option<u64>> {
        Ok(self.latest(table).await?.map(|d| d.version().version))
    }

    /// A past version. A version removed by GC is `VersionGone`, never another version.
    /// Reached from the version held here when there is one: a fixed version needs no
    /// listing of the latest.
    pub async fn at(&self, table: &str, version: u64) -> Result<Dataset> {
        let gone = |e: lance::Error| Error::VersionGone(format!("{table} version {version}: {e}"));
        let held = self
            .opened
            .lock()
            .unwrap()
            .get(table)
            .map(|(ds, _)| ds.clone());
        let planned = self
            .planned
            .lock()
            .unwrap()
            .get(table)
            .filter(|(v, _)| *v == version)
            .map(|(_, b)| b.clone());
        if let Some(ds) = held.filter(|_| planned.is_none()) {
            if ds.version().version == version {
                return Ok(ds);
            }
            let ds = ds.checkout_version(version).await.map_err(gone)?;
            self.committed(table, &ds);
            return Ok(ds);
        }
        // Opened at the version: no listing of the latest; from the plan's manifest, no read.
        let placed = self.store_of(table)?;
        let store = placed.as_deref().unwrap_or(&self.store);
        let mut open = lance::dataset::builder::DatasetBuilder::from_uri(self.uri(table))
            .with_session(store.lance().session())
            .with_store_params(store.object_params().await?)
            .with_version(version);
        if let Some(bytes) = planned {
            open = open.with_serialized_manifest(&bytes).map_err(gone)?;
        }
        if let Some(h) = store.lance().commit_handler() {
            open = open.with_commit_handler(h);
        }
        match open.load().await {
            Ok(ds) => {
                // The newest version seen here, until a later one is (`for_writes`).
                self.committed(table, &ds);
                Ok(ds)
            }
            Err(lance::Error::DatasetNotFound { .. }) => {
                Err(Error::NotFound(format!("table {table}")))
            }
            Err(e) => Err(gone(e)),
        }
    }

    /// The version tagged with a job or call id.
    pub async fn at_tag(&self, table: &str, tag: &str) -> Result<Dataset> {
        let ds = self
            .handle(table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
        ds.checkout_version(Ref::Tag(tag.to_string()))
            .await
            .map_err(|e| Error::VersionGone(format!("{table} at {tag}: {e}")))
    }

    pub async fn tag_version(&self, table: &str, tag: &str) -> Result<Option<u64>> {
        let Some(ds) = self.handle(table).await? else {
            return Ok(None);
        };
        Ok(ds.tags().get_version(tag).await.ok())
    }

    /// Every version of `table` with the tags (job and call ids) on it, oldest first.
    pub async fn history(&self, table: &str) -> Result<Vec<(u64, Vec<String>)>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(Vec::new());
        };
        let mut tags: HashMap<u64, Vec<String>> = HashMap::new();
        for (name, t) in ds.tags().list().await.map_err(lerr)? {
            tags.entry(t.version).or_default().push(name);
        }
        let mut out: Vec<(u64, Vec<String>)> = ds
            .versions()
            .await
            .map_err(lerr)?
            .into_iter()
            .map(|v| (v.version, tags.remove(&v.version).unwrap_or_default()))
            .collect();
        out.sort_by_key(|(v, _)| *v);
        Ok(out)
    }

    /// Tag `version` with a job or call id (the reading contract: `lance.dataset(path,
    /// version="<job id>")`). Re-tagging the same id moves it, also when another tagger
    /// creates it between this one's update and create.
    pub async fn tag(&self, table: &str, tag: &str, version: u64) -> Result<()> {
        let Some(ds) = self.handle(table).await? else {
            return Ok(());
        };
        // Most tags are new (a job's, a call's): create first, move an existing one.
        let tags = ds.tags();
        match tags.create(tag, version).await {
            Err(lance::Error::RefConflict { .. }) => tags.update(tag, version).await.map_err(lerr),
            r => r.map_err(lerr),
        }
    }

    /// A version of `table` to reach its tags through: the one held here, else the latest.
    /// Tags are files beside the versions, so any version reads and writes the current ones.
    pub(super) async fn handle(&self, table: &str) -> Result<Option<Dataset>> {
        let held = self
            .opened
            .lock()
            .unwrap()
            .get(table)
            .map(|(ds, _)| ds.clone());
        match held {
            Some(ds) => Ok(Some(ds)),
            None => self.latest(table).await,
        }
    }
}
