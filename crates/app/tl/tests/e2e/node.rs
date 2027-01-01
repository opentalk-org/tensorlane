//! A worker that joins a server, takes work over the mesh, and leaves.
use std::time::Duration;

use serde_json::json;

use crate::desk::{Desk, LEAF, python};
use crate::server::{CONFIG, hosted};

const SOURCE: &str = "from \"leaf.py\" import double\nlet n = [1, 2, 3]\nlet t0 = double(n.value)\n";

#[test]
fn a_node_joins_works_and_drains() {
    if python().is_none() {
        return;
    }
    let desk = Desk::new();
    desk.write("leaf.py", LEAF);
    desk.write("p.tlane", SOURCE);
    desk.commit();
    let config = format!("{CONFIG}[worker.preview]\nlabels = [\"cpu\"]\n");
    let server = hosted(&desk, &config, &[]);
    let made = desk.tl("--json auth --name c token create --role node --store c:audio").ok();
    let credential = desk.folder().join("node.token");
    std::fs::write(&credential, made).unwrap();
    let mut command = desk.command("--json node --join-token-file");
    command.arg(&credential);
    let node = desk.serve(command);
    let peer = node.said["peer"].as_str().unwrap().to_owned();
    let workers = desk.sql("SELECT id, labels FROM workers", &["--store", "c:audio"]);
    let known = workers.as_array().unwrap().iter().find(|worker| worker["id"] == peer.as_str());
    assert_eq!(known.expect("the node is a member")["labels"], "[\"cpu\"]");

    assert_eq!(desk.run("p.tlane:t0 --store c:audio")["status"], "succeeded");
    let calls = desk.sql("SELECT DISTINCT worker FROM calls", &["--store", "c:audio"]);
    assert_eq!(calls, json!([{ "worker": peer }]), "the server ran no code itself");

    desk.tl("node --scale ops=1").ok();
    assert!(desk.tl("node --scale ops=0").code != 0);
    desk.tl("node --drain").ok();
    assert_eq!(node.wait(), Some(0));
    assert!(desk.tl("node --drain").failed().contains("no node runs"));
    let workers = desk.sql("SELECT id FROM workers", &["--store", "c:audio"]);
    assert!(!workers.to_string().contains(&peer), "it is no member any more");
    desk.write("p.tlane", &format!("{SOURCE}let last = double(t0.value)\n"));
    desk.commit();
    let refused = desk.tl("run p.tlane:last --store c:audio").failed();
    assert!(refused.contains("worker"), "nobody is left to run code: {refused}");
    assert_eq!(server.stop(), Some(0));
}

#[test]
fn a_node_that_nobody_can_reach_works_through_the_relay_of_a_tls_server() {
    if python().is_none() {
        return;
    }
    let desk = Desk::new();
    desk.write("leaf.py", LEAF);
    desk.write("p.tlane", SOURCE);
    desk.commit();
    let pair = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    std::fs::write(desk.folder().join("cert.pem"), pair.cert.pem()).unwrap();
    let key = desk.folder().join("key.pem");
    std::fs::write(&key, pair.signing_key.serialize_pem()).unwrap();
    std::fs::set_permissions(&key, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
    let config = format!("tls_cert = \"cert.pem\"\ntls_key = \"key.pem\"\n{CONFIG}[worker.preview]\n");
    let server = hosted(&desk, &config, &[]);
    assert!(server.said["url"].as_str().unwrap().starts_with("https://"));
    let made = desk.tl("--json auth --name c token create --role node --store c:audio").ok();
    let credential = desk.folder().join("node.token");
    std::fs::write(&credential, made).unwrap();
    let mut command = desk.command("--json node --join-token-file");
    command.arg(&credential).env("TL_PEER_RELAY", "1");
    let node = desk.serve(command);
    let peer = node.said["peer"].as_str().unwrap().to_owned();
    let workers = desk.sql("SELECT id, addr FROM workers", &["--store", "c:audio"]);
    let known = workers.as_array().unwrap().iter().find(|worker| worker["id"] == peer.as_str());
    assert!(known.unwrap()["addr"].as_str().unwrap().starts_with("relay-"), "{workers}");
    assert_eq!(desk.run("p.tlane:t0 --store c:audio")["status"], "succeeded");
    let calls = desk.sql("SELECT DISTINCT worker FROM calls", &["--store", "c:audio"]);
    assert_eq!(calls, json!([{ "worker": peer }]));
    assert_eq!(node.stop(), Some(0));
    assert_eq!(server.stop(), Some(0));
}

#[test]
fn a_node_leaves_at_once_when_it_is_terminated() {
    if python().is_none() {
        return;
    }
    let desk = Desk::new();
    desk.commit();
    let config = format!("{CONFIG}[worker.preview]\n");
    let server = hosted(&desk, &config, &[]);
    let made = desk.tl("--json auth --name c token create --role node --store c:audio").ok();
    let credential = desk.folder().join("node.token");
    std::fs::write(&credential, made).unwrap();
    // The second one finds nothing in its way that the first one left.
    for _ in 0..2 {
        let mut command = desk.command("--json node --join-token-file");
        command.arg(&credential);
        let node = desk.serve(command);
        let peer = node.said["peer"].as_str().unwrap().to_owned();
        let members = || desk.sql("SELECT id FROM workers", &["--store", "c:audio"]).to_string();
        assert!(members().contains(&peer));
        // Idle, it has no reason to use up the time that running work would get.
        assert_eq!(node.stop_within(Duration::from_secs(5)), Some(0));
        assert!(!members().contains(&peer), "it is no member any more");
    }
    assert_eq!(server.stop(), Some(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_access_to_the_storage_works_through_the_server() {
    if python().is_none() {
        return;
    }
    let desk = Desk::new();
    desk.write("leaf.py", LEAF);
    desk.write("p.tlane", SOURCE);
    desk.commit();
    let server = hosted(&desk, &format!("{CONFIG}[worker.preview]\n"), &[]);
    let made = desk.tl("--json auth --name c token create --role node --store c:audio").ok();
    let credential = desk.folder().join("node.token");
    std::fs::write(&credential, &made).unwrap();
    let home = desk.folder().join("elsewhere");
    std::fs::create_dir(&home).unwrap();
    let mut command = desk.command("--json node --join-token-file");
    command.arg(&credential).env("HOME", &home).env("TL_OBJECT_PROXY", "1");
    let node = desk.serve(command);
    let peer = node.said["peer"].as_str().unwrap().to_owned();
    assert_eq!(desk.run("p.tlane:t0 --store c:audio")["status"], "succeeded");
    let calls = desk.sql("SELECT DISTINCT worker FROM calls", &["--store", "c:audio"]);
    assert_eq!(calls, json!([{ "worker": peer }]), "the server ran no code itself");
    let rows = desk.sql("SELECT count(*) AS n FROM \"p.tlane:t0\"", &["--store", "c:audio"]);
    assert_eq!(rows, json!([{ "n": 3 }]));

    let made: serde_json::Value = serde_json::from_str(&made).unwrap();
    let token = made["token"].as_str().unwrap();
    let url = server.said["url"].as_str().unwrap();
    let get = async |path: &str| {
        let asked = reqwest::Client::new().get(format!("{url}/v1/audio/objects{path}")).bearer_auth(token);
        let said = asked.send().await.unwrap();
        (said.status().as_u16(), said.text().await.unwrap())
    };
    assert_eq!(get("/store.toml").await.0, 200);
    assert_eq!(get("/refs/control/secrets").await.0, 403);
    assert_eq!(get("?prefix=refs/control/").await.0, 403);
    let (status, listed) = get("?prefix=refs/").await;
    assert!(status == 200 && listed.contains("refs/heads/") && !listed.contains("refs/control"), "{listed}");
    let id = made["id"].as_str().unwrap();
    desk.tl(&format!("auth --name c token revoke {id} --store c:audio")).ok();
    assert_eq!(get("/store.toml").await.0, 401);
    assert_eq!(get("?prefix=refs/").await.0, 401);
    drop(node);
    assert_eq!(server.stop(), Some(0));
}
