//! `--runtime docker`: workers run as containers created through the Docker Engine API
//! on `/var/run/docker.sock` (or `FG_DOCKER_SOCKET`).

use fg_core::{Error, Result};
use serde_json::Value;

use crate::http;

pub fn socket() -> String {
    std::env::var("FG_DOCKER_SOCKET").unwrap_or_else(|_| "/var/run/docker.sock".into())
}

/// The name of the container of the worker launch `id`.
pub fn container_name(id: &str) -> String {
    format!("fg-{id}-{}", std::process::id())
}

/// Create and start a container from a `docker_create` body. Returns its id.
pub async fn run(create: &Value) -> Result<String> {
    run_at(&socket(), create).await
}

async fn run_at(sock: &str, create: &Value) -> Result<String> {
    let name = container_name(
        create["Labels"]["fieldgraph.worker"]
            .as_str()
            .unwrap_or("worker"),
    );
    let r = http::unix(
        sock,
        "POST",
        &format!("/v1.43/containers/create?name={name}"),
        Some(create),
    )
    .await?;
    if r.status != 201 {
        return Err(Error::Worker(format!(
            "docker create failed ({}): {}",
            r.status, r.body
        )));
    }
    let id = serde_json::from_str::<Value>(&r.body)
        .ok()
        .and_then(|v| v["Id"].as_str().map(str::to_string))
        .ok_or_else(|| Error::Worker(format!("docker create returned {}", r.body)))?;
    let r = http::unix(sock, "POST", &format!("/v1.43/containers/{id}/start"), None).await?;
    if !(r.status == 204 || r.status == 304) {
        return Err(Error::Worker(format!(
            "docker start failed ({}): {}",
            r.status, r.body
        )));
    }
    Ok(id)
}

/// Kill container `name` (it removes itself, `AutoRemove`); one already gone is no error.
pub async fn kill(name: &str) -> Result<()> {
    kill_at(&socket(), name).await
}

async fn kill_at(sock: &str, name: &str) -> Result<()> {
    let r = http::unix(
        sock,
        "POST",
        &format!("/v1.43/containers/{name}/kill"),
        None,
    )
    .await?;
    match r.status {
        204 | 404 | 409 => Ok(()),
        s => Err(Error::Worker(format!(
            "docker kill {name} failed ({s}): {}",
            r.body
        ))),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::launch::{Launch, docker_create};

    /// A stand-in API server: records each request line and JSON body, answers `answer`.
    pub(crate) async fn mock(
        listener: impl Fn() -> futures::future::BoxFuture<'static, Option<Box<dyn Conn>>>
        + Send
        + 'static,
        answer: fn(&str) -> (u16, String),
        seen: Arc<Mutex<Vec<(String, Value)>>>,
    ) {
        while let Some(mut c) = listener().await {
            let mut buf = vec![0u8; 1 << 20];
            let mut got = Vec::new();
            loop {
                let n = c.read(&mut buf).await.unwrap();
                got.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&got).to_string();
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let len: usize = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse().unwrap())
                        })
                        .unwrap_or(0);
                    if body.len() >= len {
                        let line = head.lines().next().unwrap().to_string();
                        let json = serde_json::from_str(body).unwrap_or(Value::Null);
                        let (status, reply) = answer(&line);
                        seen.lock().unwrap().push((line, json));
                        let resp = format!(
                            "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n{reply}",
                            reply.len()
                        );
                        c.write_all(resp.as_bytes()).await.unwrap();
                        break;
                    }
                }
                if n == 0 {
                    break;
                }
            }
        }
    }

    pub(crate) trait Conn:
        tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send
    {
    }
    impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Conn for T {}

    #[tokio::test]
    async fn creates_and_starts_a_container_through_the_engine_api() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("docker.sock");
        let l = Arc::new(tokio::net::UnixListener::bind(&sock).unwrap());
        let seen: Arc<Mutex<Vec<(String, Value)>>> = Arc::default();
        tokio::spawn(mock(
            move || {
                let l = l.clone();
                Box::pin(async move { Some(Box::new(l.accept().await.ok()?.0) as Box<dyn Conn>) })
            },
            |line| {
                if line.contains("/create") {
                    (201, r#"{"Id":"c0ffee"}"#.into())
                } else {
                    (204, String::new())
                }
            },
            seen.clone(),
        ));
        let launch = Launch {
            id: "p-gpu-0".into(),
            argv: vec!["python".into(), "-c".into(), "x".into()],
            env: Default::default(),
            cpu: 1.0,
            gpu: 1.0,
            memory_bytes: 1 << 30,
            uv_cache: "/var/cache/fg/uv".into(),
            envs: "/var/cache/fg/envs".into(),
            socket_dir: "/run/fg".into(),
            image: None,
            rootfs: None,
            binds: vec![],
            slice: None,
        };
        let id = run_at(sock.to_str().unwrap(), &docker_create(&launch))
            .await
            .unwrap();
        assert_eq!(id, "c0ffee");
        {
            let seen = seen.lock().unwrap();
            assert!(seen[0].0.starts_with("POST /v1.43/containers/create"));
            let body = &seen[0].1;
            assert_eq!(body["HostConfig"]["IpcMode"], "host");
            assert_eq!(
                body["HostConfig"]["DeviceRequests"][0]["Capabilities"][0][0],
                "gpu"
            );
            assert!(seen[1].0.starts_with("POST /v1.43/containers/c0ffee/start"));
        }
        kill_at(sock.to_str().unwrap(), &container_name("p-gpu-0"))
            .await
            .unwrap();
        assert_eq!(
            seen.lock().unwrap().last().unwrap().0,
            format!(
                "POST /v1.43/containers/fg-p-gpu-0-{}/kill HTTP/1.1",
                std::process::id()
            )
        );
    }
}
