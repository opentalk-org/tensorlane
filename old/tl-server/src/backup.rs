//! Offline owner operations. Only the authenticated final record permits activation.
mod publish;
use super::{
    identity::{Config, Control, verify_record},
    local, secret,
};
use aws_lc_rs::aead::LessSafeKey;
use serde::Deserialize;
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};
use tl_coord::Project;
use tl_core::{Result, digest, invalid, runtime};
use tl_storage::Provider;
use tl_store::Store;

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Backup {
    Export(PathBuf),
    Copy { export: PathBuf, bucket: String },
    Expire(PathBuf),
    Restore(PathBuf),
}

const BLOCK: usize = 1 << 20;
struct Archive {
    file: File,
    key: LessSafeKey,
    sequence: u64,
}

impl Archive {
    fn next(&mut self) -> String {
        self.sequence += 1;
        self.sequence.to_string()
    }
    fn put(&mut self, data: Vec<u8>) -> Result<()> {
        let context = self.next();
        let data = secret::seal(&self.key, &context, data)?;
        self.file.write_all(&(data.len() as u32).to_be_bytes()).map_err(runtime)?;
        self.file.write_all(&data).map_err(runtime)
    }
    fn get(&mut self) -> Result<Vec<u8>> {
        let mut length = [0; 4];
        self.file.read_exact(&mut length).map_err(runtime)?;
        let n = u32::from_be_bytes(length) as usize;
        if n > BLOCK + 28 {
            return Err(invalid("invalid backup block size"));
        }
        let mut bytes = vec![0; n];
        self.file.read_exact(&mut bytes).map_err(runtime)?;
        let context = self.next();
        let len = secret::open(&self.key, &context, &mut bytes)?.len();
        bytes.truncate(len);
        Ok(bytes)
    }
    fn append(&mut self, path: &Path, name: &str) -> Result<()> {
        if !fs::symlink_metadata(path).map_err(runtime)?.is_file() {
            return Err(invalid("expected a regular backup input"));
        }
        let src = File::open(path).map_err(runtime)?;
        let size = src.metadata().map_err(runtime)?.len();
        self.member(src, name, size)
    }
    fn member(&mut self, mut src: impl Read, name: &str, mut size: u64) -> Result<()> {
        self.put(serde_json::to_vec(&(name, size)).map_err(runtime)?)?;
        while size > 0 {
            let mut chunk = vec![0; size.min(BLOCK as u64) as usize];
            src.read_exact(&mut chunk).map_err(runtime)?;
            size -= chunk.len() as u64;
            self.put(chunk)?;
        }
        Ok(())
    }
}

fn grant(name: &str) -> bool {
    name.strip_prefix("grant-").is_some_and(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn scope_key(scope: &str, watermark: &[u8]) -> String {
    digest("catalog-backup-v1", [scope.as_bytes(), watermark])
}

fn write(
    mut file: File,
    root: &Path,
    db: &Path,
    scope: &str,
    principal: &str,
    id: &[u8; 32],
    control: Option<&Control>,
) -> Result<()> {
    let raw = secret::random::<32>()?;
    let wrapped = secret::seal(&secret::wrapping_key()?, &scope_key(scope, id), raw.to_vec())?;
    file.write_all(id).and_then(|_| file.write_all(&wrapped)).map_err(runtime)?;
    let mut archive = Archive { file, key: secret::key(&raw)?, sequence: 0 };
    archive.append(&db.join("catalog.sqlite"), "catalog.sqlite")?;
    // Carry only the digest. A restored installation must reject both the
    // old bootstrap and an old bearer repurposed as an external bootstrap.
    archive.member(&br#""owner""#[..], &format!("grant-{principal}"), 7)?;
    let revoked = root.join("revoked");
    if revoked.try_exists().map_err(runtime)? {
        for item in fs::read_dir(revoked).map_err(runtime)? {
            let item = item.map_err(runtime)?;
            let name = item.file_name().into_string().map_err(|_| invalid("invalid revoked grant"))?;
            if !grant(&name) {
                return Err(invalid("unexpected revoked grant"));
            }
            archive.append(&item.path(), &name)?;
        }
    }
    if let Some(db) = control {
        if let Some(bytes) = db.secrets()? {
            archive.member(&*bytes, "secrets.enc", bytes.len() as u64)?;
        }
        db.visit_grants(|id, role| archive.member(&*role, &format!("grant-{id}"), role.len() as u64))?;
    }
    for item in fs::read_dir(root).map_err(runtime)? {
        let item = item.map_err(runtime)?;
        let name = item.file_name().into_string().map_err(|_| invalid("invalid backup input"))?;
        if name == "scope" || control.is_none() && (grant(&name) || name == "secrets.enc") {
            archive.append(&item.path(), &name)?;
        }
    }
    archive.put(Vec::new())?;
    archive.file.sync_all().map_err(runtime)
}

/// Bind the exact verified ciphertext to the latest successful export. The
/// operator key must still unwrap this installation's data key on takeover.
pub(crate) fn proof(path: &Path, scope: &str) -> Result<String> {
    let mut file = File::open(path).map_err(runtime)?;
    let mut id = [0; 32];
    let mut wrapped = [0; 60];
    file.read_exact(&mut id).and_then(|_| file.read_exact(&mut wrapped)).map_err(runtime)?;
    let watermark = scope_key(scope, &id);
    let mut digest = tl_core::Digest::new("recovery-archive");
    digest.add(watermark.as_bytes());
    digest.add(&wrapped);
    secret::open(&secret::wrapping_key()?, &watermark, &mut wrapped)?;
    let mut size = file
        .metadata()
        .map_err(runtime)?
        .len()
        .checked_sub(92)
        .ok_or_else(|| invalid("missing archive header"))?;
    let mut block = vec![0; BLOCK];
    while size > 0 {
        block.truncate(size.min(BLOCK as u64) as usize);
        file.read_exact(&mut block).map_err(runtime)?;
        digest.add(&block);
        size -= block.len() as u64;
    }
    Ok(digest.finish())
}

fn extract(mut file: File, root: &Path, db: &Path, scope: &str) -> Result<String> {
    let mut id = [0; 32];
    let mut wrapped = [0; 60];
    file.read_exact(&mut id).and_then(|_| file.read_exact(&mut wrapped)).map_err(runtime)?;
    let key = secret::key(secret::open(&secret::wrapping_key()?, &scope_key(scope, &id), &mut wrapped)?)?;
    let mut archive = Archive { file, key, sequence: 0 };
    let revoked = root.join("revoked");
    fs::create_dir(&revoked).map_err(runtime)?;
    loop {
        let record = archive.get()?;
        if record.is_empty() {
            break;
        }
        let (name, mut size): (&str, u64) = serde_json::from_slice(&record).map_err(runtime)?;
        let path = match name {
            "scope" | "secrets.enc" => root.join(name),
            "catalog.sqlite" => db.join(name),
            _ if grant(name) && size <= 8192 => revoked.join(name),
            _ => return Err(invalid("unexpected backup member")),
        };
        let mut file = File::create_new(&path).map_err(runtime)?;
        while size > 0 {
            let bytes = archive.get()?;
            if bytes.len() as u64 != size.min(BLOCK as u64) {
                return Err(invalid("unexpected backup length"));
            }
            file.write_all(&bytes).map_err(runtime)?;
            size -= bytes.len() as u64;
        }
        file.sync_all().map_err(runtime)?;
        if grant(name) {
            verify_record(&fs::read(&path).map_err(runtime)?)?;
        }
    }
    if archive.file.read(&mut [0]).map_err(runtime)? != 0
        || fs::read_to_string(root.join("scope")).map_err(runtime)? != scope
    {
        return Err(invalid("backup scope or end marker mismatch"));
    }
    secret::validate(root, scope, None)?;
    Ok(scope_key(scope, &id))
}

fn sync(path: &Path) -> Result<()> {
    File::open(path).and_then(|f| f.sync_all()).map_err(runtime)
}

async fn restore(
    file: File,
    root: &Path,
    scope: &str,
    name: &str,
    objects: Provider,
    check: bool,
) -> Result<String> {
    let dir = root.join("stores").join(name);
    let db = dir.join("catalog");
    fs::create_dir_all(&db).map_err(runtime)?;
    fs::create_dir(dir.join("objects")).map_err(runtime)?;
    let watermark = extract(file, root, &db, scope)?;
    let mut store = Store::open(&db, objects)?;
    store.history().verify_snapshot()?;
    if check {
        store.admin().backup_inventory(&watermark, false).await?;
    }
    store.rotate_authority()?;
    let repo = root.join("repositories").join(name);
    let project = Project::new(store, repo, dir.clone())?;
    project.sync_sources(Some(&watermark))?;
    drop(project);
    for path in [&db, &dir, &root.join("stores"), &root.join("revoked"), root] {
        sync(path)?
    }
    Ok(watermark)
}

pub(crate) async fn run(config: Config, backup: Backup, remote: bool) -> Result<()> {
    let scope = config.scope()?;
    let root = &config.root;
    let name = config.project.keys().next().unwrap();
    let objects = Provider::R2(Box::new(
        config.objects(remote)?.ok_or_else(|| invalid("backup requires shared payload storage"))?,
    ));
    let watermark = match backup {
        op @ (Backup::Export(_) | Backup::Copy { .. } | Backup::Expire(_)) => {
            config.external_keys()?;
            if fs::read_to_string(root.join("scope")).map_err(runtime)? != scope {
                return Err(invalid("backup scope mismatch"));
            }
            let dir = root.join("stores").join(name);
            let _lock = local::acquire(&dir)?.ok_or_else(|| invalid("stop the owner before exporting"))?;
            let db = dir.join("catalog");
            let store = match config.postgres.as_ref() {
                Some(cfg) if db.join("postgres").is_file() => Store::postgres(&db, objects.clone(), cfg)?,
                Some(_) => return Err(invalid("migration must be separate from backup")),
                None => Store::open(&db, objects.clone())?,
            };
            let control = store.admin().control();
            let principal = config.bootstrap(false)?.principal;
            if let Some(db) = &control {
                let identity = digest("hosted-control", [&scope, &principal]);
                db.bind(&identity, || Err(invalid("missing PostgreSQL control state")))?;
            }
            secret::validate(root, &scope, control.as_ref())?;
            let repo = root.join("repositories").join(name);
            tl_coord::recover_backup(&store, &repo)?;
            let (path, mirror) = match op {
                Backup::Expire(path) => {
                    let mut id = [0; 32];
                    File::open(&path).and_then(|mut file| file.read_exact(&mut id)).map_err(runtime)?;
                    let watermark = scope_key(&scope, &id);
                    tl_coord::expire_backup(&store, &repo, &watermark, &proof(&path, &scope)?)?;
                    eprintln!("expired backup watermark {watermark}");
                    return Ok(());
                }
                Backup::Export(path) => (path, None),
                Backup::Copy { export, bucket } => {
                    (export, Some(Provider::R2(Box::new(config.bucket(&bucket)?))))
                }
                Backup::Restore(_) => unreachable!(),
            };
            let path = std::path::absolute(path).map_err(runtime)?;
            let target = mirror.as_ref().unwrap_or(&objects);
            let dest = publish::Destination::new(&path, root, &store, target)?;
            if let Some(mark) = dest.resume(root, &scope, name, target).await? {
                eprintln!("verified backup watermark {mark}");
                return Ok(());
            }
            store.recover_local_runs()?;
            let id = secret::random::<32>()?;
            let watermark = scope_key(&scope, &id);
            store.admin().backup_inventory(&watermark, true).await?;
            let tmp = tempfile::tempdir_in(root).map_err(runtime)?;
            let objects = if let Some(target) = mirror {
                store.admin().mirror_snapshot(tmp.path(), &target, &watermark).await?;
                target
            } else {
                store.admin().backup_snapshot(tmp.path())?;
                objects
            };
            let snapshot = Store::open(tmp.path(), objects.clone())?;
            Project::new(snapshot.clone(), repo.clone(), dir)?.sync_sources(Some(&watermark))?;
            store.admin().backup_revisions(snapshot.admin(), &watermark)?;
            drop(snapshot);
            let file = dest.temp()?;
            write(
                file.reopen().map_err(runtime)?,
                root,
                tmp.path(),
                &scope,
                &principal,
                &id,
                control.as_ref(),
            )?;
            let verify = tempfile::tempdir_in(root).map_err(runtime)?;
            if restore(file.reopen().map_err(runtime)?, verify.path(), &scope, name, objects, false).await?
                != watermark
            {
                return Err(invalid("backup verification failed"));
            }
            dest.publish(file, &watermark, &scope)?;
            watermark
        }
        Backup::Restore(path) => {
            if root.try_exists().map_err(runtime)? || config.postgres.is_some() || config.token_file.is_some()
            {
                return Err(invalid("restore to a new root without postgres or token_file"));
            }
            let root = std::path::absolute(root).map_err(runtime)?;
            let parent = root.parent().ok_or_else(|| invalid("missing target parent directory"))?;
            let tmp = tempfile::tempdir_in(parent).map_err(runtime)?;
            let watermark =
                restore(File::open(&path).map_err(runtime)?, tmp.path(), &scope, name, objects.clone(), true)
                    .await?;
            let dir = tmp.path().join("stores").join(name).join("catalog");
            let restored = Store::open(&dir, objects)?;
            restored.admin().register_backup(&watermark, &proof(&path, &scope)?)?;
            drop(restored);
            use rustix::fs::{CWD, RenameFlags, renameat_with};
            renameat_with(CWD, tmp.path(), CWD, &root, RenameFlags::NOREPLACE).map_err(runtime)?;
            sync(parent)?;
            watermark
        }
    };
    eprintln!("verified backup watermark {watermark}");
    Ok(())
}
