use tl_core::Error;

#[test]
fn payload_namespace_survives_reopen() -> tl_core::Result<()> {
    use crate::Owner;
    use std::{env, io::ErrorKind, net::TcpListener, process::Command};
    use tl_storage::{Local, Provider, R2};

    // R2 reads configuration from the environment. Isolate each configuration
    // in the actual test executable, without mutating other tests' environment.
    if let Some(root) = env::var_os("TL_TEST_CATALOG_DIR") {
        let path = std::path::Path::new(&root);
        let remote = Provider::R2(Box::new(R2::open(1, 1024)?));
        let catalog = path.join("remote");
        match env::var("TL_TEST_REOPEN").unwrap().as_str() {
            "create" => {
                assert!(matches!(Owner::open(path.join("local"), remote.clone()),
                    Err(Error::Definition(msg)) if msg.contains("payload location")));
                assert_eq!(Owner::create(catalog, remote)?.head("main")?.owner_term, 1);
            }
            "mismatch" => assert!(matches!(Owner::open(catalog, remote),
                Err(Error::Definition(msg)) if msg.contains("payload location"))),
            "reopen" => assert_eq!(Owner::open(catalog, remote)?.head("main")?.owner_term, 2),
            _ => unreachable!(),
        }
        return Ok(());
    }

    let root = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(root.path().join("objects"), 1, 1024)?;
    let local = Provider::Local(objects.clone());
    let dir = root.path().join("local");
    drop(Owner::create(&dir, local.clone())?);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let check = |mode: &str, bucket: &str| {
        let result = Command::new(env::current_exe().unwrap())
            .args(["--exact", "admin::tests::payload_namespace_survives_reopen"])
            .env_clear()
            .env("TL_TEST_CATALOG_DIR", root.path())
            .env("TL_TEST_REOPEN", mode)
            .env("TL_R2_ENDPOINT", &endpoint)
            .env("TL_R2_BUCKET", bucket)
            .env("TL_R2_ACCESS_KEY_ID", mode)
            .env("TL_R2_SECRET_ACCESS_KEY", "synthetic")
            .output()
            .unwrap();
        assert!(
            result.status.success() && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
            "{mode} {result:?}"
        );
    };
    check("create", "first");
    assert_eq!(Owner::open(dir, local.clone())?.head("main")?.owner_term, 2);
    assert!(matches!(Owner::open(root.path().join("remote"), local),
        Err(Error::Definition(msg)) if msg.contains("payload location")));
    check("mismatch", "second");
    // Only the two valid owner acquisitions may advance the term.
    check("reopen", "first");
    assert_eq!(objects.traffic().requests, 0);
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    Ok(())
}
