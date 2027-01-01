//! What `tl ui tabs|state|show` say to a window, which is plain HTTP on some machine.
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde_json::{Value, json};

use crate::tl::{Desk, Said};

type Seen = Arc<Mutex<Vec<String>>>;

/// A window with these tabs that records every request with its headers. `slow` tabs take a while to answer.
fn window(tabs: &[(&str, &str)], slow: Duration) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let tab = |(id, person): &(&str, &str)| json!({"tab": id, "person": person, "focused_s": 1});
    let tabs = json!({ "tabs": tabs.iter().map(tab).collect::<Vec<_>>() });
    let (seen, asked) = (Seen::default(), Seen::default());
    let kept = seen.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let (tabs, asked) = (tabs.clone(), asked.clone());
            let seen = seen.clone();
            std::thread::spawn(move || {
                let mut stream = BufReader::new(stream.unwrap());
                loop {
                    let (mut head, mut length) = (String::new(), 0);
                    loop {
                        let start = head.len();
                        if stream.read_line(&mut head).unwrap_or(0) == 0 {
                            return;
                        }
                        let line = head[start..].trim().to_lowercase();
                        if let Some(value) = line.strip_prefix("content-length: ") {
                            length = value.parse().unwrap();
                        }
                        if line.is_empty() {
                            break;
                        }
                    }
                    let mut body = vec![0; length];
                    stream.read_exact(&mut body).unwrap();
                    let body = String::from_utf8(body).unwrap();
                    seen.lock().unwrap().push(format!("{head}{body}"));
                    let answer = if head.contains("/screen/tabs") {
                        tabs.clone()
                    } else if head.contains("/screen/page") {
                        json!({ "page": 7 })
                    } else {
                        std::thread::sleep(slow);
                        let ask: Value = serde_json::from_str(&body).unwrap();
                        asked.lock().unwrap().push(body);
                        let id = ask["tabs"][0].as_str().unwrap();
                        json!({ "answers": { id: { "page": "graph" } } })
                    }
                    .to_string();
                    let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", answer.len());
                    stream.get_mut().write_all((head + &answer).as_bytes()).unwrap();
                }
            });
        }
    });
    (address, kept)
}

fn with_token(desk: &Desk, args: &[&str]) -> Said {
    let mut command = desk.command(args);
    command.env("TL_TOKEN", "secret");
    Desk::finish(command, "")
}

#[test]
fn a_window_never_gets_the_token_of_the_environment() {
    let desk = Desk::empty();
    desk.write("page.html", "<p>hi</p>");
    let (url, seen) = window(&[("t1", "Ada")], Duration::ZERO);
    for args in [
        &["ui", "tabs"][..],
        &["ui", "state"],
        &["ui", "show", "a.tlane:a"],
        &["ui", "show", "page.html"],
        &["ui", "link", "Ada"],
    ] {
        with_token(&desk, &[args, &["--url", &url]].concat()).ok();
    }
    // The same for the windows of this machine, by their records.
    let records = desk.home().join(".config/tensorlane/ui");
    std::fs::remove_file(records.join("link.json")).unwrap();
    let port = url.rsplit_once(':').unwrap().1;
    std::fs::write(records.join(format!("127.0.0.1-{port}.json")), json!({ "url": url }).to_string())
        .unwrap();
    assert!(with_token(&desk, &["ui", "tabs"]).ok().contains("Ada"));

    let seen = seen.lock().unwrap();
    assert!(seen.len() >= 9, "{seen:?}");
    for request in seen.iter() {
        let lower = request.to_lowercase();
        assert!(!lower.contains("authorization") && !lower.contains("secret"), "{request}");
        let html = lower.contains("content-type: text/html; charset=utf-8");
        assert_eq!(html, request.contains("/screen/page"), "{request}");
    }
}

#[test]
fn every_persons_tab_is_asked_at_the_same_time() {
    let desk = Desk::empty();
    let people = [("t1", "Ada"), ("t2", "Bo"), ("t3", "Cy"), ("t4", "Di")];
    let (url, _) = window(&people, Duration::from_secs(1));
    let start = Instant::now();
    let answers = desk.args(&["--json", "ui", "state", "--all", "--url", &url]).json();
    assert_eq!(answers["tabs"].as_array().unwrap().len(), 4);
    assert!(start.elapsed() < Duration::from_secs(3), "{:?}", start.elapsed());
}

#[test]
fn an_empty_list_of_tabs_says_whose_it_is() {
    let desk = Desk::empty();
    let (url, _) = window(&[("t1", "Ada")], Duration::ZERO);
    let bo = desk.args(&["ui", "tabs", "--as", "Bo", "--url", &url]);
    assert!(bo.code == 1 && bo.out.starts_with("Bo has no open Workbench tab"), "{}", bo.out);
    let bo = desk.args(&["--json", "ui", "tabs", "--as", "Bo", "--url", &url]);
    let said: Value = serde_json::from_str(&bo.out).unwrap();
    assert_eq!((bo.code, &said["tabs"]), (1, &json!([])));

    let (url, _) = window(&[], Duration::ZERO);
    assert!(desk.args(&["ui", "tabs", "--url", &url]).failed().contains("No Workbench tab is open"));
    let none = desk.args(&["--json", "ui", "tabs", "--url", &url]);
    let said: Value = serde_json::from_str(&none.out).unwrap();
    assert_eq!((none.code, &said["tabs"]), (1, &json!([])));
}

#[test]
fn only_this_account_may_use_the_records_of_windows() {
    use std::os::unix::fs::PermissionsExt;
    let desk = Desk::empty();
    let records = desk.home().join(".config/tensorlane/ui");
    std::fs::create_dir_all(&records).unwrap();
    std::fs::set_permissions(&records, std::fs::Permissions::from_mode(0o755)).unwrap();
    let refused = desk.tl("ui tabs").failed();
    assert!(refused.contains("other accounts can use tensorlane/ui"), "{refused}");
}
