//! Prepared statements and portals over TCP.
use tl_api::Scalar;
use tl_core::Set;
use tl_gateway::{GatewaySession, PgWireConfig, Quotas, serve_pgwire};

use crate::support::scripted::Scripted;
use crate::support::store::Store;
use crate::support::wire::{Client, Frame, columns, row, sqlstate, tags};
use crate::support::{anywhere, session};
use std::sync::Arc;

const ORDERS: &str = "SELECT * FROM \"file.tlane:orders\" WHERE id = $1 AND note = $2";

/// SQLSTATE of the only failure of a pipeline.
fn failure(frames: &[Frame]) -> String {
    sqlstate(frames.iter().find(|(tag, _)| *tag == b'E').expect("a failure"))
}

#[tokio::test]
async fn a_statement_is_prepared_once_and_runs_with_other_values() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    client.parse("orders", ORDERS, &[20]).await;
    client.target(b'D', 'S', "orders").await;
    let described = client.sync().await;
    assert_eq!(tags(&described), "1tTZ");
    assert_eq!(described[1].1, [&[0, 2][..], &20u32.to_be_bytes(), &25u32.to_be_bytes()].concat());
    assert_eq!(columns(&described[2])[1], ("id".into(), 20));
    assert!(backend.last().ends_with("LIMIT 0"), "{}", backend.last());

    // Hostile text stays a value.
    let hostile = "'; DROP TABLE x; --";
    client.bind("", "orders", false, &[Some(b"7"), Some(hostile.as_bytes())]).await;
    client.target(b'D', 'P', "").await;
    client.execute("", 0).await;
    let reply = client.sync().await;
    assert_eq!(tags(&reply), "2TDDCZ");
    assert_eq!(row(&reply[2])[1].as_deref(), Some("42"));
    assert_eq!((backend.last().as_str(), backend.executed()), (ORDERS, 2));
    assert_eq!(backend.values(), [Scalar::Int(7), Scalar::Text(hostile.into())]);

    // Values and results in binary, and a value that is null.
    client.bind("p", "orders", true, &[Some(&8i64.to_be_bytes()), None]).await;
    client.execute("p", 0).await;
    let reply = client.sync().await;
    assert_eq!(tags(&reply), "2DDCZ");
    let cells = [&b"\0\x07\0\0\0\x01\x01\0\0\0\x08"[..], &42i64.to_be_bytes(), &[0, 0, 0, 8]].concat();
    assert!(reply[1].1.starts_with(&cells), "{:?}", reply[1].1);
    assert_eq!(backend.values(), [Scalar::Int(8), Scalar::Null]);

    client.target(b'C', 'S', "orders").await;
    client.target(b'C', 'S', "never").await;
    assert_eq!(tags(&client.sync().await), "33Z");
    client.bind("", "orders", false, &[]).await;
    assert_eq!(failure(&client.sync().await), "26000");
    server.shutdown().await;
}

#[tokio::test]
async fn statements_without_rows_and_questions_about_the_server() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    client.parse("", " -- nothing", &[]).await;
    client.target(b'D', 'S', "").await;
    client.bind("", "", false, &[]).await;
    client.target(b'D', 'P', "").await;
    client.execute("", 0).await;
    assert_eq!(tags(&client.sync().await), "1tn2nIZ");
    client.parse("", "SHOW server_version", &[]).await;
    client.target(b'D', 'S', "").await;
    client.bind("", "", true, &[]).await;
    client.execute("", 0).await;
    let reply = client.sync().await;
    assert_eq!((tags(&reply).as_str(), row(&reply[4])), ("1tT2DCZ", vec![Some("16.0 (Tensorlane)".into())]));
    assert_eq!(backend.executed(), 0);
    server.shutdown().await;
}

#[tokio::test]
async fn a_portal_gives_as_many_rows_as_its_client_asks_for() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    client.parse("", "SELECT * FROM big_table", &[]).await;
    client.bind("p", "", false, &[]).await;
    client.execute("p", 2).await;
    // Without a Sync, only a Flush makes the server answer.
    client.send(b'H', &[]).await;
    let mut first = Vec::new();
    for _ in 0..5 {
        first.push(client.frame().await);
    }
    assert_eq!(tags(&first), "12DDs");
    client.execute("p", 2).await;
    client.execute("p", 2).await;
    client.execute("p", 2).await;
    let reply = client.sync().await;
    assert_eq!(tags(&reply), "DDsDCCZ");
    assert_eq!(row(&reply[3]), [Some("5".into())]);
    assert_eq!((&reply[4].1[..], &reply[5].1[..]), (&b"SELECT 1\0"[..], &b"SELECT 0\0"[..]));
    assert_eq!(backend.executed(), 1);
    // A portal ends with its transaction, and a statement does not.
    client.execute("p", 0).await;
    assert_eq!(failure(&client.sync().await), "34000");
    client.bind("", "", false, &[]).await;
    assert_eq!(tags(&client.sync().await), "2Z");
    // A simple query replaces it.
    client.query("SELECT 1").await;
    client.bind("", "", false, &[]).await;
    assert_eq!(failure(&client.sync().await), "26000");
    server.shutdown().await;
}

#[tokio::test]
async fn an_error_skips_everything_up_to_the_sync() {
    let share =
        GatewaySession { allowed_tables: Some(Set::from(["file.tlane:orders".to_owned()])), ..session() };
    let backend = Scripted::with([("owner", session()), ("share", share)]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "share").await;
    for (sql, types, state) in [
        ("DROP TABLE x", &[][..], "25006"),
        ("SELECT 1 FROM", &[], "42601"),
        ("SELECT * FROM \"file.tlane:keys\" WHERE x = $1", &[], "42501"),
        ("SELECT $2", &[], "42P02"),
    ] {
        client.parse("", sql, types).await;
        client.bind("", "", false, &[]).await;
        client.execute("", 0).await;
        let reply = client.sync().await;
        assert_eq!((tags(&reply).as_str(), failure(&reply).as_str()), ("EZ", state), "{sql}");
    }
    assert_eq!(backend.executed(), 0);

    // A simple query belongs to what failed too.
    client.parse("", "DROP TABLE x", &[]).await;
    client.send(b'Q', b"SELECT 1\0").await;
    assert_eq!(tags(&client.sync().await), "EZ");
    assert_eq!(backend.executed(), 0);
    assert_eq!(tags(&client.query("SELECT 1").await), "TDDCZ");

    client.parse("s", ORDERS, &[20, 1700]).await;
    client.sync().await;
    client.parse("s", ORDERS, &[]).await;
    assert_eq!(failure(&client.sync().await), "42P05");
    for (values, state) in [
        (&[][..], "08P01"),
        (&[Some(&b"1"[..])], "08P01"),
        (&[Some(b"x"), None], "22P02"),
        (&[None, Some(b"1.5")], "0A000"),
    ] {
        client.bind("", "s", false, values).await;
        assert_eq!(failure(&client.sync().await), state, "{values:?}");
    }
    client.parse("new", "SELECT * FROM \"file.tlane:orders\" AS new_table", &[]).await;
    client.target(b'D', 'S', "new").await;
    client.bind("", "new", false, &[]).await;
    client.execute("", 0).await;
    assert_eq!(failure(&client.sync().await), "0A000", "other columns than the client was told");

    // A token that is revoked ends the connection.
    backend.revoke("share");
    client.parse("", "SELECT 1", &[]).await;
    assert_eq!(sqlstate(&client.frame().await), "28P01");
    assert!(client.closed().await);
    server.shutdown().await;
}

#[tokio::test]
async fn a_connection_holds_only_so_much() {
    let quotas = Quotas { max_qps: 0, max_query_bytes: 1000, ..Default::default() };
    let backend = Scripted::with([("owner", GatewaySession { quotas, ..session() })]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    for i in 0..257 {
        client.parse(&format!("s{i}"), "SELECT * FROM big_table", &[]).await;
    }
    let reply = client.sync().await;
    assert_eq!((reply.len(), failure(&reply).as_str()), (258, "53400"));
    client.target(b'C', 'S', "s0").await;
    client.parse("s0", "SELECT 1", &[]).await;
    assert_eq!(tags(&client.sync().await), "31Z");
    for i in 0..65 {
        client.bind(&format!("p{i}"), "s1", false, &[]).await;
    }
    let reply = client.sync().await;
    assert_eq!((reply.len(), failure(&reply).as_str()), (66, "53400"));

    // Results that are not read yet count together.
    for i in 0..30 {
        client.bind(&format!("p{i}"), "s1", false, &[]).await;
        client.execute(&format!("p{i}"), 1).await;
    }
    let reply = client.sync().await;
    assert!(tags(&reply).starts_with("2Ds"), "{}", tags(&reply));
    assert_eq!(failure(&reply), "54000");

    let long = format!("SELECT '{}'", "x".repeat(900_000));
    for i in 0..5 {
        client.target(b'C', 'S', &format!("s{i}")).await;
        client.parse(&format!("s{i}"), &long, &[]).await;
    }
    assert_eq!(failure(&client.sync().await), "53200");
    server.shutdown().await;
}

#[tokio::test]
async fn everything_that_a_client_names_counts() {
    let quotas = Quotas { max_qps: 0, ..Default::default() };
    let backend = Scripted::with([("owner", GatewaySession { quotas, ..session() })]);
    let server = backend.serve().await;
    let addr = server.local_addr();
    let long = "n".repeat(900_000);

    let mut names = Client::sign_in(addr, "demo", "owner").await;
    for i in 0..5 {
        names.parse(&format!("{long}{i}"), "SELECT 1", &[]).await;
    }
    let reply = names.sync().await;
    assert_eq!((tags(&reply).as_str(), failure(&reply).as_str()), ("1111EZ", "53200"));

    let mut portals = Client::sign_in(addr, "demo", "owner").await;
    portals.parse("", "SELECT 1", &[]).await;
    for i in 0..5 {
        portals.bind(&format!("{long}{i}"), "", false, &[]).await;
    }
    let reply = portals.sync().await;
    assert_eq!((tags(&reply).as_str(), failure(&reply).as_str()), ("12222EZ", "53200"));

    // Each statement replaces the one before, whose portal still needs it.
    let mut replaced = Client::sign_in(addr, "demo", "owner").await;
    for i in 0..5 {
        replaced.parse("", &format!("SELECT '{long}'"), &[]).await;
        replaced.bind(&format!("p{i}"), "", false, &[]).await;
    }
    let reply = replaced.sync().await;
    assert_eq!((tags(&reply).as_str(), failure(&reply).as_str()), ("12121212EZ", "53200"));

    // 65535 formats of results in each of 64 portals come to 4 MiB, with a statement that fills the rest.
    let mut formats = Client::sign_in(addr, "demo", "owner").await;
    formats.parse("s", &format!("SELECT '{}'", "x".repeat(100_000)), &[]).await;
    for i in 0..64 {
        let body = [format!("p{i}\0s\0").as_bytes(), &[0; 4], &[0xff; 2], &[0; 2 * 65_535]].concat();
        formats.send(b'B', &body).await;
    }
    assert_eq!(failure(&formats.sync().await), "53200");
    server.shutdown().await;
}

#[tokio::test]
async fn rows_that_wait_in_a_portal_need_the_permission_of_now() {
    let only = |table: &str, pinned: Option<&str>| GatewaySession {
        allowed_tables: Some(Set::from([table.to_owned()])),
        pinned_commit: pinned.map(|digits| digits.repeat(32)),
        ..session()
    };
    let before = only("big_table.tlane:t", None);
    let backend = Scripted::with([("share", before.clone())]);
    let server = backend.serve().await;
    for (now, state) in [(only("other", None), "42501"), (only("big_table.tlane:t", Some("ab")), "55000")] {
        for suspended in [false, true] {
            backend.grant("share", before.clone());
            let mut client = Client::sign_in(server.local_addr(), "demo", "share").await;
            client.parse("", "SELECT * FROM \"big_table.tlane:t\"", &[]).await;
            client.bind("p", "", false, &[]).await;
            if suspended {
                client.execute("p", 2).await;
            } else {
                client.target(b'D', 'P', "p").await;
            }
            client.send(b'H', &[]).await;
            let mut first = Vec::new();
            while !matches!(first.last(), Some((b's' | b'T', _))) {
                first.push(client.frame().await);
            }
            assert_eq!(tags(&first), if suspended { "12DDs" } else { "12T" });

            // Other quotas do not change what the token may read.
            let quotas = Quotas { max_qps: 1000, ..Default::default() };
            backend.grant("share", GatewaySession { quotas, ..before.clone() });
            client.execute("p", 1).await;
            client.send(b'H', &[]).await;
            assert_eq!((client.frame().await.0, client.frame().await.0), (b'D', b's'));

            let executed = backend.executed();
            backend.grant("share", now.clone());
            client.execute("p", 0).await;
            let reply = client.sync().await;
            assert_eq!((tags(&reply).as_str(), failure(&reply).as_str()), ("EZ", state), "{suspended}");
            assert_eq!(backend.executed(), executed);
        }
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_engine_runs_prepared_statements() {
    let store = Store::new().await;
    store.token("live", |_| {});
    let backend = Arc::new(store.backend());
    let server = serve_pgwire(anywhere(), None, backend, PgWireConfig::default()).await.unwrap();
    let mut client = Client::sign_in(server.local_addr(), "demo", "live").await;
    let sql =
        "SELECT x, $2::text AS note FROM \"a.tlane:numbers\" WHERE x >= $1::int ORDER BY x DESC; -- end";
    client.parse("", sql, &[]).await;
    client.target(b'D', 'S', "").await;
    client.bind("", "", true, &[Some(&2i32.to_be_bytes()), Some(b"it's")]).await;
    client.target(b'D', 'P', "").await;
    client.execute("", 0).await;
    let reply = client.sync().await;
    assert_eq!(tags(&reply), "1tT2TDDCZ", "{:?}", reply.last());
    let expected = vec![("x".to_owned(), 20), ("note".to_owned(), 25)];
    assert_eq!((columns(&reply[2]), columns(&reply[4])), (expected.clone(), expected));
    let cells = |x: i64| [&[0, 2, 0, 0, 0, 8][..], &x.to_be_bytes(), &[0, 0, 0, 4], b"it's"].concat();
    assert_eq!((&reply[5].1, &reply[6].1), (&cells(3), &cells(2)));

    // A limit of its own, and a statement that is no query.
    for sql in
        ["SELECT x, x AS y FROM \"a.tlane:numbers\" LIMIT 1", "EXPLAIN SELECT x FROM \"a.tlane:numbers\""]
    {
        client.parse("", sql, &[]).await;
        client.target(b'D', 'S', "").await;
        let reply = client.sync().await;
        assert_eq!(tags(&reply), "1tTZ", "{sql}: {}", String::from_utf8_lossy(&reply[1].1));
        assert_eq!(columns(&reply[2]).len(), 2, "{sql}");
    }
    server.shutdown().await;
}

#[tokio::test]
async fn what_is_known_about_columns_counts_before_it_is_kept() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    // Leaves 34 kB, and the types of 10000 columns take 40 kB.
    let fill = format!("SELECT '{}'", "x".repeat(1_040_000));
    let sql = "SELECT * FROM many_columns";
    for portal in [false, true] {
        let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
        for i in 0..4 {
            client.parse(&format!("fill{i}"), &fill, &[]).await;
        }
        client.parse("s", sql, &[]).await;
        assert_eq!(tags(&client.sync().await), "11111Z");
        let ask = async |client: &mut Client| {
            if portal {
                client.bind("", "s", true, &[]).await;
                client.execute("", 0).await;
            } else {
                client.target(b'D', 'S', "s").await;
            }
            client.sync().await
        };
        // Being refused keeps nothing, so asking again changes nothing.
        for _ in 0..2 {
            let refused = ask(&mut client).await;
            assert_eq!(failure(&refused), "53200", "{portal}");
            assert_eq!(tags(&refused), if portal { "2EZ" } else { "EZ" });
        }
        for i in 0..3 {
            client.target(b'C', 'S', &format!("fill{i}")).await;
        }
        client.sync().await;
        // Describing it again replaces what was kept.
        for _ in 0..2 {
            assert_eq!(tags(&ask(&mut client).await), if portal { "2DCZ" } else { "tTZ" });
        }
    }
    server.shutdown().await;
}

#[tokio::test]
async fn a_description_that_fails_is_only_an_error() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    // The name of its column cannot be sent. Replies to earlier steps stay.
    client.parse("", "SELECT * FROM odd_name WHERE x = $1", &[20]).await;
    client.target(b'D', 'S', "").await;
    let reply = client.sync().await;
    assert_eq!((tags(&reply).as_str(), failure(&reply).as_str()), ("1EZ", "42601"));
    server.shutdown().await;
}
