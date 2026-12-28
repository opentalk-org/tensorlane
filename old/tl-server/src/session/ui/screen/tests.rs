use super::*;

fn report(client: &str, browser: &str, name: Option<&str>, tabs: &[(&str, u32)]) -> Report {
    let tabs: Vec<_> =
        tabs.iter().map(|(id, idle)| json!({"id": id, "idle_ms": idle, "page": "graph"})).collect();
    let label = format!("Chrome {browser}");
    serde_json::from_value(
        json!({"client": client, "browser": browser, "name": name, "label": label, "tabs": tabs}),
    )
    .unwrap()
}

fn listed(screen: &Screen) -> Vec<(String, String)> {
    let tabs = screen.tabs(&Reach::All);
    let text = |tab: &Value, key: &str| tab[key].as_str().unwrap().to_owned();
    tabs["tabs"].as_array().unwrap().iter().map(|t| (text(t, "tab"), text(t, "person"))).collect()
}

fn poll(client: &str, received: u64) -> Poll {
    Poll { client: client.into(), received }
}

const SHORT: Duration = Duration::from_millis(20);

/// Two people, several tabs: a question reaches one tab, and its answer the asker.
#[tokio::test]
async fn a_command_reaches_its_tab_and_the_answer_returns() {
    let screen = Screen::default();
    screen.report(report("w1", "b1", Some("anna"), &[("a1", 1), ("a2", 2)]), Some("ui:1".into())).unwrap();
    screen.report(report("w2", "b2", None, &[("t3", 1)]), None).unwrap();
    let people: Vec<_> = listed(&screen);
    assert_eq!(
        people,
        [("a1", "anna"), ("a2", "anna"), ("t3", "Chrome b2")].map(|(a, b)| (a.into(), b.into()))
    );
    assert_eq!(screen.tabs(&Reach::All)["host"], "ui:1");

    let ask = Ask { tabs: vec!["a2".into(), "gone".into()], ask: json!({"kind": "state"}), wait_ms: 5000 };
    let browser = async {
        // The other browser hears nothing.
        assert_eq!(screen.poll(poll("w2", 0), SHORT).await["commands"], json!([]));
        let first = screen.poll(poll("w1", 0), POLL).await;
        let id = first["commands"][0]["id"].as_u64().unwrap();
        assert_eq!(first["commands"][0]["tab"], "a2");
        // Another browser cannot answer for it.
        let mut forged = report("w2", "b2", None, &[("t3", 1)]);
        forged.answers = vec![(id, json!({"page": "forged"}))];
        screen.report(forged, None).unwrap();
        // A reply lost on the way is sent again until the browser confirms it.
        assert_eq!(screen.poll(poll("w1", 0), POLL).await, first);
        assert_eq!(screen.poll(poll("w1", id), SHORT).await["commands"], json!([]));
        let mut answered = report("w1", "b1", Some("anna"), &[("a1", 1), ("a2", 2)]);
        answered.answers = vec![(id, json!({"page": "table"}))];
        screen.report(answered, None).unwrap();
    };
    let (found, ()) = tokio::join!(screen.ask(ask, &Reach::All), browser);
    assert_eq!(found["answers"]["a2"], json!({"page": "table"}));
    assert_eq!(found["answers"]["gone"]["closed"], true);
    assert!(screen.open().waiting.is_empty());
}

/// A browser keeps polling with the last ID it saw when the server restarts.
#[tokio::test]
async fn a_restarted_server_is_not_mistaken_for_old_commands() {
    let screen = Screen::default();
    // A server that started an hour ago and sent a hundred commands.
    let last = screen.open().serial - 3_600_000 + 100;
    screen.report(report("w1", "b1", None, &[("t1", 1)]), None).unwrap();
    let ask = Ask { tabs: vec!["t1".into()], ask: json!({}), wait_ms: 1 };
    screen.ask(ask, &Reach::All).await;
    assert_eq!(screen.poll(poll("w1", last), SHORT).await["commands"][0]["tab"], "t1");
    assert_eq!(screen.page(last), None);
}

/// A waiting poll wakes for a command that arrives after it.
#[tokio::test]
async fn a_waiting_poll_wakes_and_a_newer_one_replaces_it() {
    let screen = Screen::default();
    assert_eq!(screen.poll(poll("w1", 0), POLL).await["unknown"], true);
    screen.report(report("w1", "b1", None, &[("t1", 1)]), None).unwrap();
    let ask = Ask { tabs: vec!["t1".into()], ask: json!({}), wait_ms: 1 };
    let (old, new, silent) =
        tokio::join!(screen.poll(poll("w1", 0), POLL), screen.poll(poll("w1", 0), POLL), async {
            tokio::task::yield_now().await;
            screen.ask(ask, &Reach::All).await
        });
    assert_eq!(old["commands"], json!([]));
    assert_eq!(new["commands"][0]["tab"], "t1");
    assert_eq!(silent["answers"]["t1"]["silent"], true);
}

/// Opening another project may start a new worker: the tab moves, once.
#[test]
fn a_tab_belongs_to_the_client_that_reported_it_last() {
    let screen = Screen::default();
    screen.report(report("w1", "b1", None, &[("t1", 1), ("t2", 1)]), None).unwrap();
    screen.report(report("w2", "b1", None, &[("t1", 1)]), None).unwrap();
    assert_eq!(listed(&screen).iter().filter(|(tab, _)| tab == "t1").count(), 1);
    // Closing a tab reports the rest.
    screen.report(report("w1", "b1", None, &[]), None).unwrap();
    assert_eq!(listed(&screen).len(), 1);
}

#[test]
fn a_browser_that_stopped_polling_is_dropped() {
    let screen = Screen::default();
    screen.report(report("w1", "b1", None, &[("t1", 1)]), None).unwrap();
    let mut open = screen.open();
    open.prune(Instant::now() + GONE / 2);
    assert_eq!(open.clients.len(), 1);
    open.clients.get_mut("w1").unwrap().polling = true;
    open.prune(Instant::now() + GONE * 2);
    assert_eq!(open.clients.len(), 1);
    open.clients.get_mut("w1").unwrap().polling = false;
    open.prune(Instant::now() + GONE * 2);
    assert!(open.clients.is_empty());
}

#[test]
fn pages_and_tabs_are_bounded() {
    let screen = Screen::default();
    let ids: Vec<_> = (0..MAX_PAGES + 1).map(|n| screen.keep(format!("<p>{n}")).unwrap()).collect();
    assert_eq!(screen.page(ids[0]), None);
    assert_eq!(screen.page(ids[MAX_PAGES]).as_deref(), Some(format!("<p>{MAX_PAGES}").as_str()));
    let many: Vec<_> = (0..=MAX_TABS).map(|n| (format!("t{n}"), 1)).collect();
    let many: Vec<_> = many.iter().map(|(id, f)| (id.as_str(), *f)).collect();
    assert!(screen.report(report("w1", "b1", None, &many), None).is_err());
}
