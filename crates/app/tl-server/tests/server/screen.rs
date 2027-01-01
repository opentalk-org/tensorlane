//! `tl ui tabs|state|show`, with a tab that behaves like the one in a browser.
use serde_json::{Value, json};

use crate::host::{Host, OPERATOR, may};
use crate::rig::soon;

async fn send(host: &Host, token: &str, route: &str, body: &Value) -> Value {
    let (status, answer) = host.post(Some(token), &format!("/screen/{route}"), body.to_string()).await;
    assert_eq!(status, 200, "{answer}");
    serde_json::from_str(&answer).unwrap()
}

fn report(answers: &Value) -> Value {
    report_of("demo", answers)
}

fn report_of(project: &str, answers: &Value) -> Value {
    let tab = json!({"id": "t1", "idle_ms": 5, "project": project, "view": "tables"});
    json!({"client": "c1", "browser": "Firefox", "name": "Ada", "label": "laptop", "tabs": [tab], "answers": answers})
}

/// Answer the next command.
async fn answer(host: &Host, value: Value) -> Value {
    let polled = send(host, OPERATOR, "poll", &json!({"client": "c1", "received": 0})).await;
    let command = polled["commands"].as_array().unwrap().last().unwrap().clone();
    send(host, OPERATOR, "report", &report(&json!([[command["id"], value]]))).await;
    command["ask"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_command_line_sees_and_moves_an_open_tab() {
    let host = Host::new().await;
    let all = host.all(OPERATOR);
    assert!(all.screen().tabs().await.unwrap().is_empty());
    assert_eq!(send(&host, OPERATOR, "poll", &json!({"client": "c1"})).await, json!({"unknown": true}));
    send(&host, OPERATOR, "report", &report(&json!([]))).await;
    let tabs = all.screen().tabs().await.unwrap();
    assert_eq!(
        (&tabs[0]["tab"], &tabs[0]["person"], &tabs[0]["view"]),
        (&json!("t1"), &json!("Ada"), &json!("tables"))
    );

    let screen = all.screen();
    let (state, asked) =
        soon(async { tokio::join!(screen.state(None, true), answer(&host, json!({"table": "a.tlane:a"}))) })
            .await;
    assert_eq!(
        (state.unwrap(), asked),
        (json!({"table": "a.tlane:a"}), json!({"kind": "state", "full": true}))
    );
    let (shown, asked) = soon(async {
        let show = screen.show(Some("a.tlane:b"), Some("t1"), json!({"row": 3}));
        tokio::join!(show, answer(&host, json!({"error": "no such table"})))
    })
    .await;
    assert!(shown.unwrap_err().to_string().contains("no such table"));
    assert_eq!(asked, json!({"kind": "show", "target": "a.tlane:b", "row": 3}));
    assert!(screen.state(Some("t2"), false).await.unwrap_err().to_string().contains("closed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn tabs_are_only_for_tokens_that_allow_the_screen() {
    let host = Host::new().await;
    send(&host, OPERATOR, "report", &report(&json!([]))).await;
    let viewer = host.token(may(&[tl_api::Permission::Read])).await;
    let ask = json!({"tabs": ["t1"], "ask": {"kind": "state"}}).to_string();
    for (route, body) in [("tabs", "{}"), ("ask", &ask), ("page", "<p>")] {
        assert_eq!(host.post(None, &format!("/screen/{route}"), body).await.0, 401);
        assert_eq!(host.post(Some(&viewer), &format!("/screen/{route}"), body).await.0, 403);
    }
    // Nobody speaks for the client of somebody else.
    assert_eq!(host.post(Some(&viewer), "/screen/report", report(&json!([])).to_string()).await.0, 400);
    assert_eq!(send(&host, &viewer, "poll", &json!({"client": "c1"})).await, json!({"unknown": true}));
    let presenter = host.token(may(&[tl_api::Permission::Screen])).await;
    assert_eq!(send(&host, &presenter, "tabs", &json!({})).await["tabs"].as_array().unwrap().len(), 1);
    let page = host.post(Some(&presenter), "/screen/page", "<p>hi").await.1;
    let page = serde_json::from_str::<Value>(&page).unwrap()["page"].clone();
    let (status, shown) = host.raw("GET", &format!("/screen/page/{page}"), Some(&viewer)).await;
    assert!(status == 200 && shown.contains("text/plain") && shown.ends_with("<p>hi"), "{shown}");
    assert_eq!(host.raw("GET", "/screen/page/1", Some(&viewer)).await.0, 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn projects_are_kept_apart() {
    let host = Host::new().await;
    let access = || may(&[tl_api::Permission::Read, tl_api::Permission::Screen]);
    let ours = host.token(access()).await;
    let other = tl_run::StoreId("other".into());
    let theirs = host.server.registry().create(&other, "x", access()).await.unwrap().1;
    // Nobody reports a tab of a project that they may not open.
    for project in [json!("other"), json!("nothing"), json!(7)] {
        let tab = json!({"id": "t9", "project": project});
        let body = json!({"client": "c9", "browser": "", "tabs": [tab]}).to_string();
        assert_eq!(host.post(Some(&ours), "/screen/report", body).await.0, 403, "{project}");
    }
    assert!(send(&host, &theirs, "tabs", &json!({})).await["tabs"].as_array().unwrap().is_empty());
    let long = json!({"client": "c9", "browser": "x".repeat(1 << 20), "tabs": []}).to_string();
    assert_eq!(host.post(Some(&ours), "/screen/report", long).await.0, 400);

    // A page is for the project of who made it.
    let keep = async |token: &str| {
        let page = host.post(Some(token), "/screen/page", "<p>ours").await.1;
        serde_json::from_str::<Value>(&page).unwrap()["page"].clone()
    };
    let shows = async |page: &Value, token: &str| {
        host.raw("GET", &format!("/screen/page/{page}"), Some(token)).await.0 == 200
    };
    let page = keep(&ours).await;
    assert!(shows(&page, &ours).await && !shows(&page, &theirs).await);
    // Somebody with several projects says which one with the tab that they show it in.
    let page = keep(OPERATOR).await;
    assert!(!shows(&page, &ours).await && !shows(&page, &theirs).await);
    send(&host, OPERATOR, "report", &report(&json!([]))).await;
    let ask = json!({"tabs": ["t1"], "ask": {"kind": "show", "html": page}});
    // With another's page nothing is shared either.
    send(&host, &ours, "ask", &ask).await;
    assert!(!shows(&page, &ours).await);
    send(&host, OPERATOR, "ask", &ask).await;
    assert!(shows(&page, &ours).await && !shows(&page, &theirs).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tab_that_opens_another_project_forgets_what_it_was_asked() {
    let host = Host::new().await;
    let poll = json!({"client": "c1", "received": 0});
    send(&host, OPERATOR, "report", &report(&json!([]))).await;
    let ask = json!({"tabs": ["t1"], "ask": {"kind": "state"}, "wait_ms": 40_000});
    let asked = async { send(&host, OPERATOR, "ask", &ask).await };
    let moved = async {
        let commands = send(&host, OPERATOR, "poll", &poll).await["commands"].clone();
        // It answers with what it shows now, which the question was not about.
        let answers = json!([[commands[0]["id"], {"table": "of the other project"}]]);
        send(&host, OPERATOR, "report", &report_of("other", &answers)).await;
    };
    let (answer, ()) = soon(async { tokio::join!(asked, moved) }).await;
    assert_eq!(answer["answers"]["t1"]["closed"], true, "{answer}");
    send(&host, OPERATOR, "report", &report(&json!([]))).await;
    send(&host, OPERATOR, "ask", &json!({"tabs": ["t1"], "ask": {"kind": "show", "target": "new"}})).await;
    let commands = send(&host, OPERATOR, "poll", &poll).await["commands"].clone();
    assert_eq!((commands.as_array().unwrap().len(), &commands[0]["ask"]["target"]), (1, &json!("new")));
}

#[tokio::test(flavor = "multi_thread")]
async fn one_project_takes_no_room_and_no_address_from_another() {
    let host = Host::new().await;
    let access = || may(&[tl_api::Permission::Read, tl_api::Permission::Screen]);
    let ours = host.token(access()).await;
    let other = tl_run::StoreId("other".into());
    let theirs = host.server.registry().create(&other, "x", access()).await.unwrap().1;
    let http = reqwest::Client::new();
    let say = async |token: &str, client: &str, address: &str| {
        let request = http.post(format!("{}/screen/report", host.address));
        let body = json!({"client": client, "browser": "", "tabs": []}).to_string();
        let answer = request.bearer_auth(token).header("host", address).body(body).send().await.unwrap();
        answer.status().as_u16()
    };
    assert_eq!(say(&ours, "mine", "ours.example").await, 200);
    assert_eq!(say(&theirs, "t0", "evil.example").await, 200);
    assert_eq!(send(&host, &ours, "tabs", &json!({})).await["host"], "ours.example");
    assert_eq!(send(&host, &theirs, "tabs", &json!({})).await["host"], "evil.example");
    assert_eq!(send(&host, OPERATOR, "tabs", &json!({})).await["host"], Value::Null);
    for client in 1..128 {
        assert_eq!(say(&theirs, &format!("t{client}"), "evil.example").await, 200);
    }
    assert_eq!(say(&theirs, "t128", "evil.example").await, 429);
    assert_eq!(say(&ours, "another", "ours.example").await, 200);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_tab_goes_where_its_own_token_or_that_of_the_sender_may_not() {
    let host = Host::new().await;
    let ours = host.token(may(&[tl_api::Permission::Read, tl_api::Permission::Screen])).await;
    let report = |client: &str, tab: &str| {
        let tab = json!({"id": tab, "project": "demo"});
        json!({"client": client, "browser": "", "tabs": [tab]})
    };
    send(&host, &ours, "report", &report("ours", "mine")).await;
    send(&host, OPERATOR, "report", &report("all", "every")).await;
    let ask = async |token: &str, tab: &str, ask: Value| {
        let ask = json!({"tabs": [tab], "ask": ask, "wait_ms": 1});
        send(&host, token, "ask", &ask).await["answers"][tab]["error"].as_str().unwrap().to_owned()
    };
    let show = |project: &str| json!({"kind": "show", "project": project});
    let list = json!({"kind": "show", "page": "projects"});
    // The sender has both projects, but the browser does not.
    assert!(ask(OPERATOR, "mine", show("other")).await.contains("may not go there"));
    // The list shows more projects than the sender has.
    assert!(ask(&ours, "every", list.clone()).await.contains("may not go there"));
    // A project counts also where the page would ignore it.
    let hidden = json!({"kind": "show", "page": "projects", "project": "other"});
    for tab in ["mine", "every"] {
        assert!(ask(&ours, tab, hidden.clone()).await.contains("opens no project other"));
    }
    // Tabs know two commands, and nothing gets past the check as another one.
    for ask_of in [json!({"project": "other"}), json!({"kind": "go", "project": "demo"}), json!({"kind": 7})]
    {
        assert!(ask(OPERATOR, "mine", ask_of.clone()).await.contains("only knows"), "{ask_of}");
    }
    let state = json!({"kind": "state", "project": "other"});
    assert!(ask(&ours, "mine", state).await.contains("opens no project other"));
    let queued = async |token: &str, client: &str| {
        let poll = json!({"client": client, "received": 0, "wait_ms": 0});
        send(&host, token, "poll", &poll).await["commands"].as_array().unwrap().len()
    };
    for (token, tab, to) in
        [(OPERATOR, "mine", show("demo")), (OPERATOR, "every", show("other")), (&ours, "mine", list)]
    {
        assert!(ask(token, tab, to).await.contains("did not answer"), "{tab}");
    }
    assert_eq!((queued(&ours, "ours").await, queued(OPERATOR, "all").await), (2, 1));
}
