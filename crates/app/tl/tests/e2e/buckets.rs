//! Stores in the buckets of two accounts, which the settings of a person name.
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use serde_json::{Value, json};

use crate::desk::{Desk, SQL, Said, finish};
use crate::s3::S3;

const BIG: &str = "SELECT id, m FROM \"q.tlane:big\"";
const RAW: &str = "SELECT id, n FROM \"q.tlane:raw\" ORDER BY id";

/// Two accounts whose buckets have the same name.
struct Accounts {
    desk: Desk,
    a: S3,
    b: S3,
}

impl Accounts {
    fn new() -> Self {
        let (desk, a, b) = (Desk::new(), S3::start("key-a"), S3::start("key-b"));
        let config = desk.home().join(".config/tensorlane");
        std::fs::create_dir_all(&config).unwrap();
        let mut settings = String::new();
        for (name, s3) in [("a", &a), ("b", &b)] {
            let keys = config.join(format!("{name}.keys"));
            std::fs::write(
                &keys,
                format!("access_key_id = 'key-{name}'\nsecret_access_key = 'hidden-{name}'"),
            )
            .unwrap();
            std::fs::set_permissions(&keys, std::fs::Permissions::from_mode(0o600)).unwrap();
            settings += &format!(
                "[bucket.{name}]\nprovider = 'r2'\nbucket = 'data'\nendpoint = '{}'\ncredentials = '{name}.keys'\n",
                s3.endpoint
            );
        }
        // Another name for the same store.
        let (_, second) = settings.split_once("[bucket.b]").unwrap();
        let first = settings.trim_end_matches(second).trim_end_matches("[bucket.b]");
        settings = format!("{settings}{}", first.replace("[bucket.a]", "[bucket.a_alias]"));
        std::fs::write(config.join("config.toml"), settings).unwrap();
        desk.write("q.tlane", SQL);
        desk.run("q.tlane:big --branch exp/a");
        Self { desk, a, b }
    }

    /// Run `tl` where the environment is set up for a third account, and not even well.
    fn tl(&self, root: &Path, line: &str, more: &[&str]) -> Said {
        let mut command = self.desk.command(line);
        command.args(more).current_dir(root);
        command.env("TL_R2_ENDPOINT", "http://127.0.0.1:1").env("TL_R2_ACCOUNT_ID", "no account");
        command.env("TL_R2_ACCESS_KEY_ID", "wrong").env("TL_R2_SECRET_ACCESS_KEY", "wrong");
        command.env("TL_R2_SESSION_TOKEN", "wrong");
        finish(command, "")
    }

    fn here(&self, line: &str, more: &[&str]) -> Said {
        self.tl(self.desk.root(), line, more)
    }

    fn rows(&self, store: &str, query: &str) -> Value {
        self.here(&format!("--json --store {store} --branch exp/a sql"), &[query]).json()
    }
}

#[test]
fn a_branch_moves_between_the_buckets_of_two_accounts() {
    let accounts = Accounts::new();
    let Accounts { desk, a, b } = &accounts;
    let empty = accounts.here("push exp/a --to bucket:a", &[]).failed();
    assert!(empty.contains("no store at"), "a mistaken name makes no store: {empty}");
    for name in ["a", "b"] {
        // The first use of a store makes it.
        assert_eq!(accounts.here(&format!("--json --store bucket:{name} branch"), &[]).json(), json!([]));
    }
    accounts.here("push exp/a --to bucket:a", &[]).ok();
    assert!(!b.keys().iter().any(|key| key.starts_with("packs/")));
    // Neither the local store nor its directory has a part in this.
    accounts.tl(desk.folder(), "push bucket:a/exp/a --to bucket:b", &[]).ok();
    assert_eq!(accounts.rows("bucket:b", BIG), json!([{ "id": 2, "m": 50 }]));
    for s3 in [a, b] {
        let keys = s3.keys();
        assert!(keys.contains(&"store.toml".to_owned()), "at the prefix of the profile itself: {keys:?}");
        assert_eq!(s3.strangers(), 0, "only its own keys reach an account");
    }

    let other = desk.beside("other");
    accounts.tl(&other.root, "pull bucket:b exp/a", &[]).ok();
    assert_eq!(other.tl("--json branch").json()[0]["name"], "exp/a");
    accounts.tl(&other.root, "fetch bucket://a exp/a", &[]).ok();
    let fetched = "SELECT m FROM \"remote:bucket-a/exp/a\".\"q.tlane:big\"";
    assert_eq!(accounts.tl(&other.root, "--json sql", &[fetched]).json(), json!([{ "m": 50 }]));

    // Within one store a branch only moves on to the head of another.
    let ran = accounts.here("--json --store bucket:a --branch next run q.tlane:big --from exp/a", &[]).json();
    let moved = accounts.here("--json push bucket:a/next --to bucket:a --branch exp/a", &[]).json();
    assert_eq!(moved, json!({ "branch": "exp/a", "commit": ran["commit"], "objects_copied": 0 }));
    let refused = accounts.here("push bucket:a/exp/a --to bucket:a --branch s --slice", &[BIG]).failed();
    assert!(refused.contains("--slice"), "{refused}");
}

#[test]
fn only_selected_rows_reach_another_bucket() {
    let accounts = Accounts::new();
    accounts.here("--store bucket:a branch", &[]).ok();
    accounts.here("--store bucket:b branch", &[]).ok();
    let slice = "SELECT * FROM \"q.tlane:raw\" WHERE n > 3";
    accounts.here("push exp/a --to bucket:a --slice", &[slice]).ok();
    assert_eq!(accounts.rows("bucket:a", RAW), json!([{ "id": 2, "n": 5 }]));
    let missing = accounts.here("--store bucket:a --branch exp/a sql", &[BIG]).failed();
    assert!(!missing.contains("hidden-"), "{missing}");

    accounts.here("push exp/a --to bucket:b", &[]).ok();
    let slice = "SELECT * FROM \"q.tlane:raw\" WHERE id = 2";
    accounts.here("push bucket:a/exp/a --to bucket:b --slice", &[slice]).ok();
    assert_eq!(accounts.rows("bucket:b", RAW), json!([{ "id": 2, "n": 5 }]), "it replaces the table");
    assert_eq!(accounts.rows("bucket:b", BIG), json!([{ "id": 2, "m": 50 }]), "the other tables stay");
}

#[test]
fn a_slice_never_replaces_its_own_table_under_another_name() {
    let accounts = Accounts::new();
    accounts.here("--store bucket:a branch", &[]).ok();
    accounts.here("push exp/a --to bucket:a", &[]).ok();
    let before = accounts.a.keys();
    let slice = "SELECT * FROM \"q.tlane:raw\" WHERE n > 3";
    let refused = accounts.here("push bucket:a/exp/a --to bucket:a_alias --slice", &[slice]).failed();
    assert!(refused.contains("cannot use --slice when pushing within the same store"), "{refused}");
    assert_eq!(accounts.a.keys(), before);
    assert_eq!(accounts.rows("bucket:a", RAW), json!([{ "id": 1, "n": 2 }, { "id": 2, "n": 5 }]));
}

#[test]
fn a_bucket_that_was_emptied_and_used_again_has_its_new_store() {
    let accounts = Accounts::new();
    let (a, b) = (&accounts.a, &accounts.b);
    for name in ["a", "b"] {
        accounts.here(&format!("--store bucket:{name} branch"), &[]).ok();
    }
    let first = a.header();
    a.wipe();
    accounts.here("--store bucket:a branch", &[]).ok();
    assert_ne!(a.header(), first, "an emptied bucket gets a new store");

    // Somebody else empties it and brings another store.
    a.wipe();
    a.put("store.toml", &b.header());
    accounts.here("push exp/a --to bucket:a", &[]).ok();
    let slice = "SELECT * FROM \"q.tlane:raw\" WHERE n > 3";
    let refused = accounts.here("push bucket:a/exp/a --to bucket:a_alias --slice", &[slice]).failed();
    assert!(refused.contains("cannot use --slice when pushing within the same store"), "{refused}");
    assert_eq!(a.header(), b.header(), "the store that is there stays");
    assert_eq!(accounts.rows("bucket:a", RAW), json!([{ "id": 1, "n": 2 }, { "id": 2, "n": 5 }]));
}

#[test]
fn a_profile_that_leads_elsewhere_is_no_longer_what_was_fetched() {
    let accounts = Accounts::new();
    for name in ["a", "b"] {
        accounts.here(&format!("--store bucket:{name} branch"), &[]).ok();
        accounts.here(&format!("push exp/a --to bucket:{name}"), &[]).ok();
    }
    let other = accounts.desk.beside("other");
    accounts.tl(&other.root, "fetch bucket:a exp/a", &[]).ok();
    let config = accounts.desk.home().join(".config/tensorlane/config.toml");
    let (a, b) = (&accounts.a.endpoint, &accounts.b.endpoint);
    let text =
        std::fs::read_to_string(&config).unwrap().replace(a.as_str(), b).replace("'a.keys'", "'b.keys'");
    std::fs::write(&config, text).unwrap();
    let query = "SELECT m FROM \"remote:bucket-a/exp/a\".\"q.tlane:big\"";
    let refused = accounts.tl(&other.root, "sql", &[query]).failed();
    assert!(refused.contains("another store"), "{refused}");
    let refused = accounts.tl(&other.root, "fetch bucket:a exp/a", &[]).failed();
    assert!(refused.contains("another store"), "{refused}");
}

#[test]
fn a_bucket_profile_is_a_store_for_every_command() {
    let accounts = Accounts::new();
    let run = accounts.here("--json --store bucket:b run q.tlane:big", &[]).json();
    assert_eq!(run["leases"], 2, "{run}");
    let health = accounts.here("--json --store bucket:b doctor --write-test", &[]).json();
    assert_eq!((&health["write_tested"], &health["store"]), (&json!(true), &json!("bucket:b")), "{health}");
    // The background server opens the same store.
    let api = accounts.here("--json --store bucket:b api", &[]).json();
    assert_eq!(api["project"], "work", "{api}");

    let before = accounts.b.keys();
    let refused = accounts.here("--store bucket:b store rm --yes work --force", &[]).failed();
    assert!(refused.contains("bucket:b"), "{refused}");
    assert_eq!(accounts.b.keys(), before);
    assert!(accounts.desk.root().join(".tensorlane/store.toml").exists());

    let unknown = accounts.here("--store bucket:c log", &[]).failed();
    assert!(unknown.contains("[bucket.c]") && !unknown.contains("hidden-"), "{unknown}");
    let refused = accounts.here("auth --name bucket login https://tl.example.com", &[]).failed();
    assert!(refused.contains("reserved"), "{refused}");
}
