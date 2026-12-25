use std::{
    fs,
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
};
use tl_server::Authority;

/// A running `tl server`, stopped with the test.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn tl(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tl"));
    command.current_dir(root).env_clear().env("HOME", root).env("TMPDIR", root);
    command.env("PATH", std::env::var_os("PATH").unwrap());
    command
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn login_pins_the_server_and_each_token_opens_only_what_it_allows() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let file = root.join("server.toml");
    let config = "listen='127.0.0.1:0'\nroot='state'\n[project.demo]\norg='test'\ndurability='local'\n";
    fs::write(&file, config).unwrap();
    let mut server = Server(tl(root).arg("server").stderr(Stdio::piped()).spawn().unwrap());
    let mut lines = BufReader::new(server.0.stderr.take().unwrap()).lines();
    let line = lines.next().unwrap().unwrap();
    let url = format!("http://{}", line.strip_prefix("listening on ").expect(&line));
    let auth = |args: &[&str]| {
        let out = tl(root).arg("auth").args(args).output().unwrap();
        assert!(out.stderr.len() < 1024);
        out
    };
    let login = |name: &str, file: &str| auth(&["--name", name, "login", &url, "--token-file", file]);
    let create = |by: &str, name: &str, preset: &str| {
        auth(&["--name", by, "token", "create", name, "--preset", preset])
    };
    let result = login("a", "state/bootstrap.token");
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let client = create("a", "reader", "client");
    assert!(client.status.success(), "{}", String::from_utf8_lossy(&client.stderr));
    fs::write(root.join("client"), client.stdout).unwrap();
    assert!(login("b", "client").status.success());
    assert!(!create("b", "node", "worker").status.success());
    assert!(tl_cli::join(&root.join("client"), None).await.is_err());

    let node = create("a", "node", "worker");
    assert!(node.status.success());
    let mut broken: serde_json::Value = serde_json::from_slice(&node.stdout).unwrap();
    let expected = tl_net::ca_pin(&fs::read(root.join("state/server.der")).unwrap()).unwrap().unwrap();
    assert_eq!(broken["ca_pin"], expected);
    broken["ca_pin"] = "0".repeat(64).into();
    let wrong = root.join("bad-pin");
    fs::write(&wrong, serde_json::to_vec(&broken).unwrap()).unwrap();
    assert!(tl_cli::join(&wrong, None).await.is_err());
    let token = root.join("node");
    fs::write(&token, node.stdout).unwrap();
    assert!(!login("b", "node").status.success());
    assert!(tl_cli::join(&token, Some("https://elsewhere")).await.is_err());
    tl_cli::join(&token, None).await.unwrap();

    let listed = auth(&["--name", "a", "token", "ls"]);
    let listed = String::from_utf8(listed.stdout).unwrap();
    assert!(listed.contains("reader") && listed.contains("node"), "{listed}");
    assert!(auth(&["--name", "a", "token", "revoke", "node"]).status.success());
    assert!(tl_cli::join(&token, None).await.is_err());
    assert!(auth(&["--name", "a", "token", "revoke", "reader"]).status.success());
    assert!(!login("b", "client").status.success());
    assert!(auth(&["--name", "a", "logout"]).status.success());
    assert!(!create("a", "late", "worker").status.success());
    drop(server);

    let rooted = config.replace("root='state'", &format!("root='{}'", root.join("state").display()));
    fs::write(&file, &rooted).unwrap();
    assert!(Authority::open(&file).is_ok());
    fs::write(&file, rooted.replace("org='test'", "org='changed'")).unwrap();
    assert!(Authority::open(&file).is_err());
}

#[test]
fn hosted_plan_binds_the_uploaded_tree_and_project() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    use std::{io::Write, os::unix::fs::PermissionsExt};
    let kek = root.join("kek");
    fs::write(&kek, [5; 32]).unwrap();
    fs::set_permissions(&kek, fs::Permissions::from_mode(0o600)).unwrap();
    let cli = || {
        let mut c = Command::new(env!("CARGO_BIN_EXE_tl"));
        c.env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", root)
            .env("TMPDIR", root)
            .env("TL_KEK_FILE", &kek)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .current_dir(root);
        c
    };
    fs::write(
        root.join("server.toml"),
        "listen='127.0.0.1:0'\nroot='state'\n[project.demo]\norg='test'\ndurability='local'\n[project.demo_2]\norg='other'\ndurability='local'\n",
    )
    .unwrap();
    let mut server = Server(cli().arg("server").stderr(Stdio::piped()).spawn().unwrap());
    let mut lines = BufReader::new(server.0.stderr.take().unwrap()).lines();
    let line = lines.next().unwrap().unwrap();
    let addr = line.strip_prefix("listening on ").expect(&line);
    let login = |name: &str, file: &str| {
        cli()
            .args(["auth", "--name", name, "login", &format!("http://{addr}"), "--token-file", file])
            .output()
            .unwrap()
            .status
            .success()
    };
    let demo = "state/projects/demo/bootstrap.token";
    assert!(login("test", demo));
    assert!(login("second", "state/projects/demo_2/bootstrap.token"));
    let mut wrong: serde_json::Value = serde_json::from_slice(&fs::read(root.join(demo)).unwrap()).unwrap();
    wrong["project"] = "demo_2".into();
    fs::write(root.join("wrong"), serde_json::to_vec(&wrong).unwrap()).unwrap();
    assert!(!login("wrong", "wrong"));
    assert!(Command::new("git").current_dir(root).args(["init", "-q", "client"]).status().unwrap().success());
    assert!(cli().args(["init", "client"]).status().unwrap().success());
    let client = root.join("client");
    let plan = |store: &str| {
        cli()
            .current_dir(&client)
            .args(["plan", "pipeline.tlane", "--store", store, "--json"])
            .output()
            .unwrap()
    };
    assert!(!plan("test:other").status.success());
    assert!(!plan("test:demo_2").status.success());
    assert!(!plan("second:demo").status.success());
    for (role, preset) in [("node", "worker"), ("client", "client")] {
        let create = ["auth", "--name", "test", "token", "create", role, "--preset", preset];
        let out = cli().args(create).output().unwrap();
        assert!(out.status.success());
        let alias = root.join(".config/tl/logins").join(tl_core::digest("alias", [role]));
        fs::write(alias, out.stdout).unwrap();
    }
    assert!(!plan("node:demo").status.success());
    let policy = |store: &str, args: &[&str]| {
        cli()
            .current_dir(&client)
            .args(["--store", store, "--json", "gc", "--config"])
            .args(args)
            .output()
            .unwrap()
    };
    let ttl = ["set", r#"{"mode":"ttl","ttl":3600}"#];
    assert!(!policy("client:demo", &ttl).status.success());
    assert!(!policy("client:demo", &["get"]).status.success());
    assert!(policy("test:demo", &ttl).status.success());
    let other = policy("second:demo_2", &["get"]);
    assert!(other.status.success());
    assert_ne!(other.stdout, policy("test:demo", &["get"]).stdout);
    assert!(!policy("client:demo", &["set", r#"{"mode":"manual"}"#]).status.success());
    let saved = policy("test:demo", &["get"]);
    assert!(saved.status.success());
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&saved.stdout).unwrap()[0]["Policy"]["ttl"], 3600);
    assert!(!root.join("state/projects/demo/repositories/demo/refs/tl/staged").exists());
    for (store, secrets) in
        [("test:demo", "state/projects/demo/secrets.enc"), ("local", ".config/tl/secrets.enc")]
    {
        let secret = |args: &[&str]| {
            let mut c = cli();
            c.args(["--store", store, "secret"]).args(args);
            c
        };
        let escaped = "\0".repeat(16384);
        for text in ["first-test-value", "replacement-test-value", escaped.as_str()] {
            let mut child =
                secret(&["set", "TEST"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
            child.stdin.take().unwrap().write_all(text.as_bytes()).unwrap();
            let out = child.wait_with_output().unwrap();
            assert!(out.status.success() && out.stdout.is_empty());
            let saved = fs::read_to_string(root.join(secrets)).unwrap();
            assert!(!saved.contains(text));
            assert_eq!(secret(&["ls"]).output().unwrap().stdout, b"TEST\n");
            let other = cli().args(["--store", "second:demo_2", "secret", "ls"]).output().unwrap();
            assert!(other.status.success() && other.stdout.is_empty());
        }
        assert!(secret(&["rm", "TEST"]).status().unwrap().success());
        assert!(secret(&["ls"]).output().unwrap().stdout.is_empty());
    }
    assert!(!cli().args(["--store", "client:demo", "secret", "ls"]).output().unwrap().status.success());

    let preview = || {
        let out = plan("test:demo");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stdout));
        let view: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(view["nodes"][0]["name"], "pipeline.tlane:samples");
        view["plan_hash"].as_str().unwrap().to_owned()
    };
    let source = client.join("pipeline.tlane");
    let starter = fs::read(&source).unwrap();
    for path in ["file:///private/rows", "/tmp/rows", "C:/users/rows"] {
        fs::write(&source, format!(r#"let samples:int=jsonl("{path}")"#)).unwrap();
        let rejected = plan("test:demo");
        assert!(!rejected.status.success());
        assert!(String::from_utf8_lossy(&rejected.stdout).contains("remote URLs"));
        assert!(!root.join("state/projects/demo/repositories/demo/refs/tl/staged").exists());
    }
    fs::write(&source, starter).unwrap();
    let hash = preview();
    assert_eq!(hash, preview());
    fs::write(client.join("pipeline.tlane"), "let samples = [1,2,4]\n").unwrap();
    assert_ne!(hash, preview());
    assert!(!root.join("state/projects/demo_2/repositories/demo_2/refs/tl/staged").exists());
    assert!(plan("second:demo_2").status.success());
    assert!(!client.join("test:demo").exists());
    assert!(root.join("state/projects/demo/repositories/demo/refs/tl/staged").is_dir());
}
