//! `docker://` envs in `process` mode (design §7): the image is pulled from its registry by
//! digest, without a Docker daemon, unpacked once per machine into
//! `<cache root>/images/<digest>/rootfs`, and the worker runs as a process inside it (a user
//! namespace and `chroot`, no root needed). Every blob is checked against its digest.
//!
//! Its Python gets the worker's packages (pyarrow, pandas, cloudpickle) in
//! `/opt/fieldgraph/env`, installed by uv from the machine's uv cache; the `fieldgraph`
//! package itself, the uv cache, `/nix` and the node's sockets are bind-mounted.

use std::path::{Path, PathBuf};
use std::process::Command;

use fg_core::{Error, Result};
use futures::StreamExt;
use serde_json::Value;
use tokio::io::AsyncWriteExt;

const INDEX_TYPES: &str = "application/vnd.oci.image.index.v1+json, \
    application/vnd.docker.distribution.manifest.list.v2+json, \
    application/vnd.oci.image.manifest.v1+json, \
    application/vnd.docker.distribution.manifest.v2+json";

/// Where an image reference points.
#[derive(Debug, PartialEq, Eq)]
pub struct ImageRef {
    pub registry: String,
    pub repository: String,
    pub digest: String,
}

impl ImageRef {
    /// `<image>@sha256:<64 hex>` (what `launch::docker_image` checked): a name with a
    /// registry host (`ghcr.io/org/img`), or a Docker Hub name (`python`, `org/img`).
    pub fn parse(image: &str) -> Result<ImageRef> {
        let (name, digest) = image
            .split_once('@')
            .ok_or_else(|| Error::Planning(format!("{image}: no @sha256:<digest>")))?;
        let name = match name.rsplit_once(':') {
            Some((n, tag)) if !tag.contains('/') => n,
            _ => name,
        };
        let (registry, repository) = match name.split_once('/') {
            Some((host, rest)) if host.contains('.') || host.contains(':') => {
                (host.to_string(), rest.to_string())
            }
            Some(_) => ("registry-1.docker.io".to_string(), name.to_string()),
            None => (
                "registry-1.docker.io".to_string(),
                format!("library/{name}"),
            ),
        };
        Ok(ImageRef {
            registry,
            repository,
            digest: digest.to_string(),
        })
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest;
    let d = sha2::Sha256::digest(bytes);
    d.iter().map(|b| format!("{b:02x}")).collect()
}

struct Registry {
    http: reqwest::Client,
    image: ImageRef,
    token: Option<String>,
}

impl Registry {
    async fn connect(image: ImageRef) -> Result<Registry> {
        let http = reqwest::Client::builder().build().map_err(Error::worker)?;
        let mut r = Registry {
            http,
            image,
            token: None,
        };
        // Anonymous pull: the registry names its token service in `WWW-Authenticate`.
        let probe = r
            .http
            .get(format!("https://{}/v2/", r.image.registry))
            .send()
            .await
            .map_err(Error::worker)?;
        if probe.status() == reqwest::StatusCode::UNAUTHORIZED
            && let Some(h) = probe.headers().get("www-authenticate")
        {
            let h = h.to_str().unwrap_or_default();
            let param = |k: &str| {
                h.split(&format!("{k}=\""))
                    .nth(1)
                    .and_then(|s| s.split('"').next())
                    .map(str::to_string)
            };
            if let Some(realm) = param("realm") {
                let mut url = reqwest::Url::parse(&realm).map_err(Error::worker)?;
                url.query_pairs_mut()
                    .append_pair("service", &param("service").unwrap_or_default())
                    .append_pair("scope", &format!("repository:{}:pull", r.image.repository));
                let v: Value = r
                    .http
                    .get(url)
                    .send()
                    .await
                    .map_err(Error::worker)?
                    .json()
                    .await
                    .map_err(Error::worker)?;
                r.token = v["token"]
                    .as_str()
                    .or(v["access_token"].as_str())
                    .map(str::to_string);
            }
        }
        Ok(r)
    }

    fn get(&self, path: &str) -> reqwest::RequestBuilder {
        let url = format!(
            "https://{}/v2/{}/{path}",
            self.image.registry, self.image.repository
        );
        let req = self.http.get(url);
        match &self.token {
            Some(t) => req.bearer_auth(t),
            None => req,
        }
    }

    /// A manifest by digest, checked against it.
    async fn manifest(&self, digest: &str) -> Result<Value> {
        let resp = self
            .get(&format!("manifests/{digest}"))
            .header("Accept", INDEX_TYPES)
            .send()
            .await
            .map_err(Error::worker)?;
        if !resp.status().is_success() {
            return Err(Error::Worker(format!(
                "{}/{}: manifest {digest}: {}",
                self.image.registry,
                self.image.repository,
                resp.status()
            )));
        }
        let body = resp.bytes().await.map_err(Error::worker)?;
        check_digest(digest, &format!("sha256:{}", sha256_hex(&body)))?;
        serde_json::from_slice(&body).map_err(Error::worker)
    }

    /// A blob into `dest`, checked against its digest.
    async fn blob(&self, digest: &str, dest: &Path) -> Result<()> {
        use sha2::Digest;
        let resp = self
            .get(&format!("blobs/{digest}"))
            .send()
            .await
            .map_err(Error::worker)?;
        if !resp.status().is_success() {
            return Err(Error::Worker(format!("blob {digest}: {}", resp.status())));
        }
        let mut file = tokio::fs::File::create(dest).await?;
        let mut hash = sha2::Sha256::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(Error::worker)?;
            hash.update(&chunk);
            file.write_all(&chunk).await?;
        }
        file.flush().await?;
        let got: String = hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
        check_digest(digest, &format!("sha256:{got}"))
    }
}

fn check_digest(want: &str, got: &str) -> Result<()> {
    if want == got {
        Ok(())
    } else {
        Err(Error::Worker(format!(
            "image content does not match its digest: want {want}, got {got}"
        )))
    }
}

fn safe_layer_path(entry: &str) -> Result<PathBuf> {
    use std::path::Component;
    if entry.starts_with('/') {
        return Err(Error::Worker(format!(
            "image layer entry {entry:?} is an absolute path"
        )));
    }
    let trimmed = entry.trim_start_matches("./");
    let mut out = PathBuf::new();
    for c in Path::new(trimmed).components() {
        match c {
            Component::Normal(n) => out.push(n),
            Component::CurDir => {}
            _ => {
                return Err(Error::Worker(format!(
                    "image layer entry {entry:?} escapes the rootfs"
                )));
            }
        }
    }
    Ok(out)
}

/// Apply a layer's whiteouts (`.wh.<name>` deletes `<name>`; `.wh..wh..opq` empties its
/// directory of what lower layers put there), then extract it over `root`.
fn apply_layer(layer: &Path, media: &str, root: &Path) -> Result<()> {
    let z = if media.ends_with("zstd") {
        "--zstd"
    } else {
        "-z"
    };
    let list = Command::new("tar").args([z, "-tf"]).arg(layer).output()?;
    if !list.status.success() {
        return Err(Error::Worker(format!(
            "listing layer {}: {}",
            layer.display(),
            String::from_utf8_lossy(&list.stderr)
        )));
    }
    let mut whiteouts = Vec::new();
    let mut markers = Vec::new();
    for raw in String::from_utf8_lossy(&list.stdout).lines() {
        if raw.is_empty() {
            continue;
        }
        let rel = safe_layer_path(raw)?;
        let Some(name) = rel.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let parent = rel.parent().unwrap_or(Path::new(""));
        if name == ".wh..wh..opq" {
            whiteouts.push((parent.to_path_buf(), None));
            markers.push(root.join(&rel));
        } else if let Some(gone) = name.strip_prefix(".wh.") {
            if gone.is_empty() || gone == "." || gone == ".." || gone.contains('/') {
                return Err(Error::Worker(format!(
                    "image layer whiteout {raw:?} escapes the rootfs"
                )));
            }
            whiteouts.push((parent.to_path_buf(), Some(gone.to_string())));
            markers.push(root.join(&rel));
        }
    }
    for (parent, gone) in whiteouts {
        let dir = root.join(&parent);
        match gone {
            None => {
                if let Ok(rd) = std::fs::read_dir(&dir) {
                    for e in rd.flatten() {
                        remove(&e.path())?;
                    }
                }
            }
            Some(gone) => remove(&dir.join(gone))?,
        }
    }
    let out = Command::new("tar")
        .args([z, "-xf"])
        .arg(layer)
        .args([
            "--no-same-owner",
            "--no-same-permissions",
            "--delay-directory-restore",
            "-C",
        ])
        .arg(root)
        .output()?;
    if !out.status.success() {
        return Err(Error::Worker(format!(
            "extracting layer {}: {}",
            layer.display(),
            String::from_utf8_lossy(&out.stderr)
        )));
    }
    for m in markers {
        remove(&m)?;
    }
    Ok(())
}

fn remove(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => std::fs::remove_dir_all(path)?,
        Ok(_) => std::fs::remove_file(path)?,
        Err(_) => {}
    }
    Ok(())
}

/// The unpacked image (pulled on first use): its root directory and the image config.
pub async fn unpack(cache_root: &Path, image: &str) -> Result<(PathBuf, Value)> {
    let r = ImageRef::parse(image)?;
    let dir = cache_root.join("images").join(r.digest.replace(':', "-"));
    let root = dir.join("rootfs");
    let config_path = dir.join("config.json");
    if dir.join(".fg-unpacked").exists() {
        let config =
            serde_json::from_slice(&std::fs::read(&config_path)?).map_err(Error::worker)?;
        return Ok((root, config));
    }
    tokio::fs::create_dir_all(&dir).await?;
    let lock_path = dir.join(".lock");
    let _lock = tokio::task::spawn_blocking(move || crate::env::FileLock::acquire(&lock_path))
        .await
        .map_err(Error::worker)??;
    if dir.join(".fg-unpacked").exists() {
        let config = serde_json::from_slice(&tokio::fs::read(&config_path).await?)
            .map_err(Error::worker)?;
        return Ok((root, config));
    }
    let reg = Registry::connect(r).await?;
    let mut manifest = reg.manifest(&reg.image.digest).await?;
    if let Some(list) = manifest["manifests"].as_array() {
        let pick = list
            .iter()
            .find(|m| m["platform"]["os"] == "linux" && m["platform"]["architecture"] == "amd64")
            .and_then(|m| m["digest"].as_str())
            .ok_or_else(|| Error::Worker(format!("{image}: no linux/amd64 image")))?
            .to_string();
        manifest = reg.manifest(&pick).await?;
    }
    let config_digest = manifest["config"]["digest"]
        .as_str()
        .ok_or_else(|| Error::Worker(format!("{image}: manifest without config")))?;
    reg.blob(config_digest, &config_path).await?;
    let config: Value =
        serde_json::from_slice(&tokio::fs::read(&config_path).await?).map_err(Error::worker)?;
    let root_reset = root.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        remove(&root_reset)?;
        std::fs::create_dir_all(&root_reset)?;
        Ok(())
    })
    .await
    .map_err(Error::worker)??;
    for layer in manifest["layers"].as_array().cloned().unwrap_or_default() {
        let digest = layer["digest"].as_str().unwrap_or_default();
        let media = layer["mediaType"].as_str().unwrap_or_default().to_string();
        let file = dir.join("layer.tar");
        reg.blob(digest, &file).await?;
        let (f, r) = (file.clone(), root.clone());
        tokio::task::spawn_blocking(move || apply_layer(&f, &media, &r))
            .await
            .map_err(Error::worker)??;
        let _ = tokio::fs::remove_file(&file).await;
    }
    tokio::fs::File::create(dir.join(".fg-unpacked")).await?;
    Ok((root, config))
}

/// The image's `python3`, as its config's `PATH` finds it.
pub fn python_in(root: &Path, config: &Value) -> Result<String> {
    let path = config["config"]["Env"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str())
        .find_map(|e| e.strip_prefix("PATH="))
        .unwrap_or("/usr/local/bin:/usr/bin:/bin")
        .to_string();
    path.split(':')
        .map(|d| format!("{d}/python3"))
        .find(|p| root.join(p.trim_start_matches('/')).exists())
        .ok_or_else(|| Error::Worker("the image has no python3 on its PATH".into()))
}

/// The command running `argv` inside `root`: one `sh -c` script, in a new user and mount
/// namespace (`unshare -r -m`), that mounts `/proc`, `/dev`, `/sys` and `binds` (host paths,
/// at the same path inside) and then `chroot`s.
pub fn chroot_argv(root: &Path, binds: &[PathBuf], argv: &[String]) -> Vec<String> {
    let q = |s: &str| format!("'{}'", s.replace('\'', "'\\''"));
    let r = root.display().to_string();
    let mut script = String::from("set -e\n");
    for d in ["proc", "dev", "sys"] {
        script.push_str(&format!(
            "mkdir -p {r}/{d} && mount --rbind /{d} {r}/{d}\n",
            r = q(&r)
        ));
    }
    script.push_str(&format!(
        "cp /etc/resolv.conf {}/etc/resolv.conf || true\n",
        q(&r)
    ));
    for b in binds {
        let b = b.display().to_string();
        let target = format!("{r}{b}");
        script.push_str(&format!(
            "if [ -d {b} ]; then mkdir -p {t}; else mkdir -p \"$(dirname {t})\" && touch {t}; fi && mount --rbind {b} {t}\n",
            b = q(&b),
            t = q(&target)
        ));
    }
    script.push_str(&format!(
        "exec chroot {} {}\n",
        q(&r),
        argv.iter().map(|a| q(a)).collect::<Vec<_>>().join(" ")
    ));
    ["unshare", "-r", "-m", "--", "sh", "-c", &script]
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// Install the worker's Python packages for the image's Python, once per image, into
/// `/opt/fieldgraph/env` inside it.
pub fn worker_env(root: &Path, python: &str, uv: &Path, uv_cache: &Path) -> Result<String> {
    let env = "/opt/fieldgraph/env";
    let marker = root.join("opt/fieldgraph/.fg-env");
    if marker.exists() {
        return Ok(format!("{env}/bin/python"));
    }
    let _lock = crate::env::FileLock::acquire(&root.join("../env.lock"))?;
    if marker.exists() {
        return Ok(format!("{env}/bin/python"));
    }
    std::fs::create_dir_all(uv_cache)?;
    let uv_s = uv.display().to_string();
    let install = |args: &[&str]| -> Result<()> {
        let argv: Vec<String> = std::iter::once(uv_s.clone())
            .chain(args.iter().map(|s| s.to_string()))
            .collect();
        let mut binds = vec![PathBuf::from("/nix"), uv_cache.to_path_buf()];
        binds.extend(uv.parent().map(Path::to_path_buf));
        let argv = chroot_argv(root, &binds, &argv);
        let mut c = Command::new(&argv[0]);
        crate::processes::strip_sensitive_env(&mut c);
        c.args(&argv[1..]).env("UV_CACHE_DIR", uv_cache);
        let out = c.output()?;
        if !out.status.success() {
            return Err(Error::Worker(format!(
                "building the worker env inside the image: {}",
                String::from_utf8_lossy(&out.stderr)
            )));
        }
        Ok(())
    };
    install(&["venv", "--python", python, env])?;
    let python = format!("{env}/bin/python");
    let mut args = vec!["pip", "install", "--python", &python];
    args.extend(crate::env::WORKER_PACKAGES);
    install(&args)?;
    std::fs::File::create(&marker)?;
    Ok(format!("{env}/bin/python"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn references_name_their_registry_and_repository() {
        let d = format!("sha256:{}", "a".repeat(64));
        let r = ImageRef::parse(&format!("python:3.13-slim@{d}")).unwrap();
        assert_eq!(
            (r.registry.as_str(), r.repository.as_str()),
            ("registry-1.docker.io", "library/python")
        );
        let r = ImageRef::parse(&format!("ghcr.io/org/img:v1@{d}")).unwrap();
        assert_eq!(
            (r.registry.as_str(), r.repository.as_str()),
            ("ghcr.io", "org/img")
        );
        let r = ImageRef::parse(&format!("localhost:5000/img@{d}")).unwrap();
        assert_eq!(
            (r.registry.as_str(), r.repository.as_str()),
            ("localhost:5000", "img")
        );
        assert_eq!(r.digest, d);
    }

    #[test]
    fn whiteouts_remove_lower_files() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root");
        std::fs::create_dir_all(root.join("etc/old")).unwrap();
        std::fs::write(root.join("etc/gone"), "x").unwrap();
        std::fs::write(root.join("etc/old/a"), "x").unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir_all(src.join("etc/old")).unwrap();
        std::fs::write(src.join("etc/.wh.gone"), "").unwrap();
        std::fs::write(src.join("etc/old/.wh..wh..opq"), "").unwrap();
        std::fs::write(src.join("etc/old/b"), "y").unwrap();
        let layer = dir.path().join("layer.tar.gz");
        assert!(
            Command::new("tar")
                .args(["-czf"])
                .arg(&layer)
                .arg("-C")
                .arg(&src)
                .arg("etc")
                .status()
                .unwrap()
                .success()
        );
        apply_layer(&layer, "application/vnd.oci.image.layer.v1.tar+gzip", &root).unwrap();
        assert!(!root.join("etc/gone").exists());
        assert!(!root.join("etc/.wh.gone").exists());
        assert!(!root.join("etc/old/a").exists(), "opaque dir emptied first");
        assert_eq!(
            std::fs::read_to_string(root.join("etc/old/b")).unwrap(),
            "y"
        );
    }
}
