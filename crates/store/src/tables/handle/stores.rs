use super::*;

impl Tables {
    /// Wait for the hash index updates of the blob packs committed in each store root.
    pub async fn blobs_indexed(&self) {
        let mut stores = vec![self.store.blobs().clone()];
        stores.extend(
            self.placed
                .read()
                .unwrap()
                .values()
                .filter_map(|p| match p {
                    Placed::In(s) => Some(s.blobs().clone()),
                    Placed::Lost { .. } => None,
                }),
        );
        futures::future::join_all(stores.iter().map(BlobStore::indexed)).await;
    }

    /// Read from the catalog which datasets live in other store roots, and open those
    /// roots, each checked against its store_id and never created here. A root this
    /// process does not see fails each use of its datasets, with the reason.
    /// Whether any dataset is placed in a store root other than the project's.
    pub fn has_placement(&self) -> bool {
        !self.placed.read().unwrap().is_empty()
    }

    pub async fn load_placement(&self, catalog: &crate::catalog::Catalog) -> Result<()> {
        let _ = self.catalog.set(catalog.clone());
        let (stores, locations) =
            futures::future::try_join(catalog.stores(), catalog.locations()).await?;
        let ids: HashMap<String, String> = stores.into_iter().collect();
        let mut placed = HashMap::new();
        for (name, uri) in locations {
            let at = match ids.get(&uri) {
                Some(id) => match self.attach(&uri, Some(id), catalog.project()).await {
                    Ok(s) => Placed::In(s),
                    Err(e) => Placed::Lost {
                        uri,
                        why: e.to_string(),
                    },
                },
                None => Placed::Lost {
                    why: format!("store {uri} is not in the catalog"),
                    uri,
                },
            };
            placed.insert(name, at);
        }
        let mut old = self.placed.write().unwrap();
        let mut opened = self.opened.lock().unwrap();
        for name in old.keys().chain(placed.keys()) {
            if old.get(name).map(Placed::uri) != placed.get(name).map(Placed::uri) {
                opened.remove(name);
            }
        }
        *old = placed;
        Ok(())
    }

    /// The store root at `uri` of `project`, opened once per process. `id`: its store_id
    /// from the catalog; `None` creates the root if needed (when a definition names it).
    pub async fn attach(&self, uri: &str, id: Option<&str>, project: &str) -> Result<Arc<Store>> {
        let mut others = self.others.lock().await;
        if let Some(s) = others.get(uri)
            && id.is_none_or(|id| id == s.id())
            && s.verify().is_ok()
        {
            return Ok(s.clone());
        }
        let s = Arc::new(self.store.open_other(uri, id, project).await?);
        others.insert(uri.to_string(), s.clone());
        others.insert(s.uri().to_string(), s.clone());
        Ok(s)
    }

    /// The store root holding `name` (a table or `cache:<op>`) when it is not the
    /// project's store; system tables are always there.
    pub fn store_of(&self, name: &str) -> Result<Option<Arc<Store>>> {
        match self.placed.read().unwrap().get(name) {
            None => Ok(None),
            Some(Placed::In(s)) => {
                s.verify()?;
                Ok(Some(s.clone()))
            }
            Some(Placed::Lost { why, .. }) => Err(Error::Storage(why.clone())),
        }
    }

    /// Before a commit of `batches` to `name`: every blob they name is durable in the store
    /// holding `name` (design §8). Blobs waiting for other commits keep waiting: their
    /// commits decide where they go.
    pub async fn settle_blobs(&self, name: &str, batches: &[&RecordBatch]) -> Result<()> {
        self.settle_blobs_of(&[(name, batches)]).await
    }

    /// `settle_blobs` for the writes of several tables at once: one pack per store root.
    pub async fn settle_blobs_of(&self, writes: &[(&str, &[&RecordBatch])]) -> Result<()> {
        let mut roots: Vec<(Option<Arc<Store>>, Vec<fg_core::Key>)> = Vec::new();
        for (name, batches) in writes {
            let root = self.store_of(name)?;
            let at = match roots
                .iter()
                .position(|(r, _)| r.as_ref().map(|s| s.uri()) == root.as_ref().map(|s| s.uri()))
            {
                Some(i) => i,
                None => {
                    roots.push((root, Vec::new()));
                    roots.len() - 1
                }
            };
            for b in *batches {
                crate::batch_blobs(b, &mut roots[at].1);
            }
        }
        for (root, named) in roots {
            let hashes: Vec<String> = named.iter().map(fg_core::Key::to_hex).collect();
            match root {
                Some(s) => self.store.blobs().settle_into(s.blobs(), &hashes).await?,
                None => self.store.blobs().settle_these(&hashes).await?,
            }
        }
        Ok(())
    }

    /// A local path holding the blob, from whichever of the project's store roots has it
    /// (a hash names no table, so the project's store is asked first).
    pub async fn blob_path(&self, hash: &str) -> Result<std::path::PathBuf> {
        let first = self.store.blobs().path(hash).await;
        if first.is_ok() {
            return first;
        }
        for s in self.other_stores() {
            if let Ok(p) = s.blobs().path(hash).await {
                return Ok(p);
            }
        }
        first
    }

    /// Whether any of the project's store roots holds the blob (or has it waiting).
    pub async fn blob_exists(&self, hash: &str) -> Result<bool> {
        if self.store.blobs().exists(hash).await? {
            return Ok(true);
        }
        for s in self.other_stores() {
            if s.blobs().exists(hash).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// `tables/<t>.lance` or `cache/<op>.lance`: where `name` is under its store root.
    pub(super) fn dataset_rel(name: &str) -> String {
        match name.strip_prefix("cache:") {
            Some(op) => format!("cache/{op}.lance"),
            None => format!("tables/{name}.lance"),
        }
    }

    /// Keep `name` (a table or `cache:<op>`) in `to` from now on (`None`: the project's
    /// store). What it holds moves along: its files, so every version and tag, and the
    /// blobs its latest and tagged versions name. The old copy stays where it was until
    /// `fg gc`. Returns the bytes of files copied.
    pub async fn relocate(&self, name: &str, to: Option<Arc<Store>>) -> Result<u64> {
        let lock = self.lock(name);
        let _one = lock.lock().await;
        let from = self.store_of(name)?;
        let from_store = from.as_deref().unwrap_or(&self.store);
        let to_store = to.as_deref().unwrap_or(&self.store);
        let rel = Tables::dataset_rel(name);
        let mut copied = 0;
        if from_store.uri() != to_store.uri()
            && let Some(ds) = self.latest(name).await?
        {
            let mut versions = vec![ds.clone()];
            for (_, t) in ds.tags().list().await.map_err(lerr)? {
                if t.version != ds.version().version
                    && let Ok(v) = ds.checkout_version(t.version).await
                {
                    versions.push(v);
                }
            }
            for v in &versions {
                let cols: Vec<String> = Schema::from(v.schema())
                    .fields()
                    .iter()
                    .filter(|f| crate::has_blob_fields(f))
                    .map(|f| f.name().clone())
                    .collect();
                if cols.is_empty() {
                    continue;
                }
                let mut stream = self.scan_stream(v, Some(&cols), None, 8192).await?;
                while let Some(b) = stream.try_next().await? {
                    let mut named = Vec::new();
                    crate::batch_blobs(&b, &mut named);
                    let hashes: Vec<String> = named.iter().map(fg_core::Key::to_hex).collect();
                    from_store
                        .blobs()
                        .settle_into(to_store.blobs(), &hashes)
                        .await?;
                }
            }
            copied = from_store.copy_tree(&rel, to_store).await?;
        }
        let mut placed = self.placed.write().unwrap();
        match to {
            Some(s) if s.uri() != self.store.uri() => {
                placed.insert(name.to_string(), Placed::In(s))
            }
            _ => placed.remove(name),
        };
        self.opened.lock().unwrap().remove(name);
        Ok(copied)
    }

    /// Delete the copy of `name` that `root` keeps although `name` lives in another root:
    /// what a move left behind. Returns whether there was one.
    pub async fn remove_moved_copy(&self, name: &str, root: &Store) -> Result<bool> {
        let lock = self.lock(name);
        let _one = lock.lock().await;
        let here = self.store_of(name)?;
        if here.as_deref().unwrap_or(&self.store).uri() == root.uri() {
            return Ok(false);
        }
        let rel = Tables::dataset_rel(name);
        if root.list_objects(&rel).await?.is_empty() {
            return Ok(false);
        }
        root.delete_tree(&rel).await?;
        Ok(true)
    }

    /// The project's other store roots in use, each once.
    pub fn other_stores(&self) -> Vec<Arc<Store>> {
        let mut out: Vec<Arc<Store>> = Vec::new();
        for p in self.placed.read().unwrap().values() {
            if let Placed::In(s) = p
                && !out.iter().any(|o| o.uri() == s.uri())
            {
                out.push(s.clone());
            }
        }
        out
    }

    /// Run `f` with the store holding `name`, failing if its root is not seen here.
    pub(crate) fn with_store<T>(&self, name: &str, f: impl FnOnce(&Store) -> T) -> Result<T> {
        Ok(match self.store_of(name)? {
            Some(s) => f(&s),
            None => f(&self.store),
        })
    }

    /// Parameters for creating a dataset of `table`: with its store's object-store
    /// parameters (writes to an opened dataset use the store it was opened with).
    pub(crate) async fn create_params(&self, table: &str) -> Result<WriteParams> {
        let store = self.store_of(table)?;
        let store = store.as_deref().unwrap_or(&self.store);
        let mut params = write_params();
        params.session = Some(store.lance().session());
        params.store_params = Some(store.object_params().await?);
        params.commit_handler = store.lance().commit_handler();
        Ok(params)
    }

    /// The manifest size of version `version` of `name` (a table or `cache:<op>`), when it
    /// is the latest this process committed or saw (the coordinator).
    pub fn manifest_size(&self, name: &str, version: u64) -> Option<u64> {
        let placed = self.store_of(name).ok()?;
        let store = placed.as_deref().unwrap_or(&self.store);
        let (v, size) = store.lance().head_size(&Tables::dataset_rel(name))?;
        (v == version).then_some(size)
    }

    /// Version `version` of `name` has a manifest of `size` bytes: opening it needs no
    /// HEAD (a node, from its job's plan).
    pub fn know_manifest(&self, name: &str, version: u64, size: u64) {
        if let Ok(placed) = self.store_of(name) {
            let store = placed.as_deref().unwrap_or(&self.store);
            store
                .lance()
                .know_size(&Tables::dataset_rel(name), version, size);
        }
    }

    /// The tables and caches kept in another store root.
    pub(crate) fn placed_names(&self) -> Vec<String> {
        self.placed.read().unwrap().keys().cloned().collect()
    }
}
