//! `tl server`, with `tl` as its client and the gateways beside it.
use std::path::Path;

use serde_json::json;

use crate::desk::{Desk, LEAF, PYTHON, SQL, Service, python};
use crate::soon;
use crate::wire::Client;

pub const CONFIG: &str = "root = \"./state\"\nlisten = \"127.0.0.1:0\"\n[project.audio]\nsource = \"work\"\n";

/// A server for the project of the desk, and a login for it with the name `c`.
pub fn hosted(desk: &Desk, config: &str, env: &[(&str, &str)]) -> Service {
    let path = desk.folder().join("server.toml");
    std::fs::write(&path, config).unwrap();
    let mut command = desk.command("--json server --config");
    command.arg(path).envs(env.iter().copied());
    let server = desk.serve(command);
    let url = server.said["url"].as_str().unwrap();
    let mut login = desk.command(&format!("auth --name c login {url} --token-file"));
    login.arg(desk.folder().join("state/bootstrap.token"));
    if url.starts_with("https:") {
        login.arg("--ca").arg(desk.folder().join("cert.pem"));
    }
    crate::desk::finish(login, "").ok();
    server
}

fn token(root: &Path) -> String {
    std::fs::read_to_string(root.join("state/bootstrap.token")).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remote_project_answers_like_a_local_one() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    let gateways = [("TL_SQL_WIRE_LISTEN", "127.0.0.1:0"), ("TL_METRICS_LISTEN", "127.0.0.1:0")];
    let server = hosted(&desk, CONFIG, &gateways);
    let on = "--store c:audio";
    assert!(desk.tl(&format!("plan q.tlane:big {on}")).ok().contains("2 stages"));
    assert_eq!(desk.run(&format!("q.tlane:big {on}"))["leases"], 2);
    assert_eq!(desk.run(&format!("q.tlane:big {on}"))["leases"], 0);
    let rows = desk.sql("SELECT id, m FROM \"q.tlane:big\"", &["--store", "c:audio"]);
    assert_eq!(rows, json!([{"id": 2, "m": 50}]));
    desk.tl(&format!("doctor {on}")).ok();
    assert!(!desk.root().join(".tensorlane").exists(), "the data is on the server");

    let sql = server.said["sql"].as_str().unwrap().parse().unwrap();
    let mut client = soon("the answer", Client::sign_in(sql, "audio", &token(desk.folder()))).await;
    let reply = soon("the answer", client.query("SELECT m FROM \"q.tlane:big\"")).await;
    let row = reply.iter().find(|(tag, _)| *tag == b'D').expect("a row");
    assert!(row.1.ends_with(b"50"), "{reply:?}");
    let mut refused = soon("the answer", Client::knock(sql, "audio", "wrong")).await;
    assert_eq!(soon("the answer", refused.frame()).await.0, b'E');

    let text = metrics(&server).await;
    assert!(text.contains("tensorlane_active_runs 0"), "{text}");

    // The tokens of the server are those of the gateway, for as long as nobody revokes them.
    let make =
        |more: &str| desk.tl(&format!("--json auth --name c token create {more} --store c:audio")).json();
    let (all, limited) = (make("viewer --preset viewer"), make("raw --role viewer --only-branch exp/*"));
    let secret = |made: &serde_json::Value| made["token"].as_str().unwrap().to_owned();
    let mut reader = soon("the answer", Client::sign_in(sql, "audio", &secret(&all))).await;
    let reply = soon("the answer", reader.query("SELECT m FROM \"q.tlane:big\"")).await;
    assert!(reply.iter().any(|(tag, _)| *tag == b'D'), "{reply:?}");
    let mut refused = soon("the answer", Client::knock(sql, "audio", &secret(&limited))).await;
    assert_eq!(soon("the answer", refused.frame()).await.0, b'E', "main is not for it");
    let id = all["id"].as_str().unwrap_or_else(|| panic!("no ID: {:?}", all.as_object().unwrap().keys()));
    desk.tl(&format!("auth --name c token revoke {id} --store c:audio")).ok();
    let refused = soon("the answer", reader.query("SELECT m FROM \"q.tlane:big\"")).await;
    assert!(!refused.iter().any(|(tag, _)| *tag == b'D'), "an open connection ends with its token");
    assert_eq!(server.stop(), Some(0));
}

#[test]
fn a_token_allows_only_what_it_names() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    // A server with a cluster, so that only the token can be the reason to refuse a worker.
    let server = hosted(&desk, &format!("{CONFIG}[worker.preview]\n"), &[]);
    desk.run("q.tlane:big --store c:audio");
    let made = desk.tl("--json auth --name c token create --preset viewer --store c:audio").json();
    let url = server.said["url"].as_str().unwrap();
    let secret = made["token"].as_str().unwrap();
    desk.feed(&format!("auth --name viewer login {url}"), secret).ok();
    let rows = desk.sql("SELECT m FROM \"q.tlane:big\"", &["--store", "viewer:audio"]);
    assert_eq!(rows, json!([{"m": 50}]));
    let refused = desk.tl("run q.tlane:big --store viewer:audio");
    assert_ne!(refused.code, 0);
    // Neither is a way into the cluster, whose members see everything.
    let branches =
        desk.tl("--json auth --name c token create w --role node --only-branch main --store c:audio");
    for credential in [made, branches.json()] {
        let path = desk.folder().join("limited.token");
        std::fs::write(&path, credential.to_string()).unwrap();
        let mut command = desk.command("node --join-token-file");
        command.arg(&path);
        let refused = crate::desk::finish(command, "").failed();
        assert!(refused.contains("does not let this node in"), "{refused}");
    }
    let workers = desk.sql("SELECT count(*) AS n FROM workers", &["--store", "c:audio"]);
    assert_eq!(workers, json!([{"n": 1}]), "only the server itself");
}

#[test]
fn code_that_is_pushed_to_the_server_runs_there() {
    let desk = Desk::new();
    let config = "root = \"./state\"\nlisten = \"127.0.0.1:0\"\n[project.audio]\n";
    let _server = hosted(&desk, config, &[]);
    let refused = desk.tl("run q.tlane:big --store c:audio").failed();
    assert!(refused.contains("push"), "{refused}");
    desk.write("q.tlane", SQL);
    let source = desk.folder().join("state/repositories/audio");
    desk.commit();
    desk.git(&["push", "-q", source.to_str().unwrap(), "HEAD:refs/heads/main"]);
    let refs = || desk.git(&["--git-dir", source.to_str().unwrap(), "for-each-ref", "--format=%(refname)"]);
    let before = refs();
    desk.tl("plan q.tlane:big --store c:audio").ok();
    assert_eq!(refs(), before, "a plan keeps nothing");
    assert_eq!(desk.run("q.tlane:big --store c:audio")["status"], "succeeded");
}

#[test]
fn an_unsafe_configuration_does_not_start() {
    let desk = Desk::new();
    let open = CONFIG.replace("127.0.0.1", "0.0.0.0");
    std::fs::write(desk.root().join("server.toml"), open).unwrap();
    assert!(desk.tl("server").failed().contains("tls_cert"));
    assert!(!desk.root().join("state").exists());
}

/// Text of the metrics of a server.
async fn metrics(server: &Service) -> String {
    let address = format!("http://{}/metrics", server.said["metrics"].as_str().unwrap());
    reqwest::get(address).await.unwrap().text().await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_runs_code_of_projects_only_when_it_may() {
    if python().is_none() {
        return;
    }
    let desk = Desk::new();
    desk.write("leaf.py", LEAF);
    desk.write("p.tlane", PYTHON);
    desk.commit();
    let gateway = [("TL_METRICS_LISTEN", "127.0.0.1:0")];
    let server = hosted(&desk, CONFIG, &gateway);
    let refused = desk.tl("run p.tlane:answer --store c:audio").failed();
    assert!(refused.contains("no worker is available"), "{refused}");
    assert_eq!(server.stop(), Some(0));

    let server = hosted(&desk, &format!("compute = true\n{CONFIG}"), &gateway);
    assert_eq!(desk.run("p.tlane:answer --store c:audio")["status"], "succeeded");
    let text = metrics(&server).await;
    let calls = text.lines().find_map(|line| line.strip_prefix("tensorlane_worker_calls_total ")).unwrap();
    assert!(calls.parse::<u64>().unwrap() > 0, "the worker counted its calls: {text}");
    assert_eq!(server.stop(), Some(0));
}
