use super::*;

#[test]
fn a_seat_belongs_to_one_process_part() {
    let id = StoreId(format!("test-{}", std::process::id()));
    let files = Files::of(&id).unwrap();
    let long = Files::of(&StoreId("s".repeat(200))).unwrap();
    assert_eq!(long.place.as_os_str().len(), files.place.as_os_str().len(), "a socket has a short name");
    let seat = Seat::take(&id).unwrap().unwrap();
    assert!(Seat::take(&id).unwrap().is_none(), "the seat is taken");
    assert!(files.owner().unwrap().is_none(), "it has not opened yet");
    let record = |store: &StoreId| Record {
        pid: 1,
        store: store.clone(),
        build: String::new(),
        window: false,
        root: PathBuf::new(),
        project: "demo".into(),
        token: "t".into(),
    };
    let say = |store| {
        write_private(&files.with("json"), &serde_json::to_vec(&record(store)).unwrap()).unwrap();
        files.owner()
    };
    assert_eq!(say(&id).unwrap().unwrap().project, "demo");
    assert!(say(&StoreId("other".into())).err().unwrap().to_string().contains("another store"));
    drop(seat);
    assert!(Seat::take(&id).unwrap().is_some());
    std::fs::remove_file(files.with("lock")).unwrap();
}

#[test]
fn an_app_gets_nothing_from_an_answer_with_an_error() {
    let error = serde_json::to_vec(&Error::PermissionDenied("no".into())).unwrap();
    assert_eq!(granted(403, &error), Err(Error::PermissionDenied("no".into())));
    assert!(granted(502, b"{\"App\":{}}").unwrap_err().to_string().contains("502"));
    assert!(granted(200, b"").is_err());
}

/// The ID of an owner that crashed may belong to any other process by now.
#[cfg(target_os = "linux")]
#[test]
fn only_the_process_that_wrote_a_record_is_told_to_stop() {
    let asked = |name: &str| LocalProject {
        name: name.into(),
        root: "/work".into(),
        store: "/work/.tensorlane".into(),
        branch: "main".into(),
        bucket: None,
    };
    let started = |variable: Option<String>| {
        let mut command = std::process::Command::new("sleep");
        command.arg("60").env_remove(ASKED).envs(variable.map(|value| (ASKED, value)));
        command.spawn().unwrap()
    };
    let told = |variable| {
        let mut child = started(variable);
        // For a moment after it starts, a process has no variables yet.
        let variables = format!("/proc/{}/environ", child.id());
        while std::fs::read(&variables).unwrap().is_empty() {
            std::thread::yield_now();
        }
        let record = Record {
            pid: i32::try_from(child.id()).unwrap(),
            store: StoreId("s".into()),
            build: String::new(),
            window: false,
            root: "/work".into(),
            project: "demo".into(),
            token: String::new(),
        };
        let dummy = Files { store: StoreId("s".into()), place: PathBuf::new() };
        let told = control::terminate(&record, &dummy).unwrap();
        if !told {
            assert!(child.try_wait().unwrap().is_none(), "it still runs");
            child.kill().unwrap();
        }
        child.wait().unwrap();
        assert!(!control::terminate(&record, &dummy).unwrap(), "it is gone");
        told
    };
    let described = |name| Some(serde_json::to_string(&asked(name)).unwrap());
    assert_eq!([told(None), told(described("other")), told(described("demo"))], [false, false, true]);
}

#[test]
fn long_socket_paths_fall_back_to_a_private_short_directory() {
    let short = PathBuf::from("/tmp/owner-short");
    assert_eq!(control::short_socket_path(&short, "sock").unwrap(), PathBuf::from("/tmp/owner-short.sock"));
    let long_a = PathBuf::from(format!("/{}/a/owner", "d".repeat(100)));
    let long_b = PathBuf::from(format!("/{}/b/owner", "d".repeat(100)));
    let sock_a = control::short_socket_path(&long_a, "sock").unwrap();
    let sock_b = control::short_socket_path(&long_b, "sock").unwrap();
    assert!(sock_a.as_os_str().len() < 104, "{}", sock_a.display());
    assert_ne!(sock_a, sock_b, "distinct homes do not collide");
    assert_eq!(sock_a.extension().and_then(|e| e.to_str()), Some("sock"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn control_socket_stops_only_for_the_matching_token() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owner.ctl");
    assert!(!control::request_stop(&path, "secret").unwrap(), "missing socket reports gone");
    let listener = private_socket(&path).unwrap();
    let waiter = tokio::spawn(control::wait_stop(listener, "expected-token".into()));
    assert!(control::request_stop(&path, "wrong-token").unwrap());
    assert!(control::request_stop(&path, "expected-token-extra").unwrap());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "wrong tokens do not stop the owner");
    assert!(control::request_stop(&path, "expected-token").unwrap());
    tokio::time::timeout(Duration::from_secs(2), waiter).await.unwrap().unwrap();
}
