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
    let asked = |name: &str| Asked {
        name: name.into(),
        root: "/work".into(),
        store: "/work/.tensorlane".into(),
        branch: "main".into(),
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
        let told = record.terminate().unwrap();
        if !told {
            assert!(child.try_wait().unwrap().is_none(), "it still runs");
            child.kill().unwrap();
        }
        child.wait().unwrap();
        assert!(!record.terminate().unwrap(), "it is gone");
        told
    };
    let described = |name| Some(serde_json::to_string(&asked(name)).unwrap());
    assert_eq!([told(None), told(described("other")), told(described("demo"))], [false, false, true]);
}
