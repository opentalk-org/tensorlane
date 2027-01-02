use super::*;

const DOCUMENTED: &str = r#"
    root = "./tl-state"
    listen = "127.0.0.1:7750"
    [project.audio]
    org = "default"
    refs = "object"
    [worker.preview]
    labels = ["cpu"]
"#;

#[test]
fn the_documented_example_is_valid() {
    let config = Config::parse(DOCUMENTED).unwrap();
    assert_eq!(config.worker["preview"].labels, ["cpu"]);
    assert!(matches!(config.project["audio"].refs, Some(Backend::Object)));
    config.check_address("127.0.0.1:0".parse().unwrap()).unwrap();
    assert!(config.check_address("0.0.0.0:7750".parse().unwrap()).is_err());
    assert!(config.tls().unwrap().is_none());
}

#[test]
fn what_would_be_ignored_is_an_error() {
    for extra in [
        "[backup]\n",
        "[project.\"a/b\"]\n",
        "[project.control]\n",
        "[project.x]\norg = \"y\"\n",
        "[other]\n",
        "[control]\nplace = \"here\"\n",
    ] {
        assert!(Config::parse(&format!("{DOCUMENTED}\n{extra}")).is_err(), "{extra}");
    }
}

#[test]
fn the_address_of_a_relay_is_a_host_and_a_port() {
    let with = |line: &str| Config::parse(&format!("{line}\n{DOCUMENTED}"));
    for address in ["relay.example.com:7751", "203.0.113.7:1", "[2001:db8::1]:65535"] {
        let config = with(&format!("relay_addr = {address:?}")).unwrap();
        assert_eq!(config.relay_addr.as_deref(), Some(address));
    }
    for address in [
        "",
        "host",
        ":1",
        "host:",
        "host:0",
        "host:65536",
        "host:+1",
        "a@host:1",
        "ho st:1",
        "host:1\n",
        "h\0:1",
        "2001:db8::1:7751",
        "[host]:1",
        "https://host:1",
        "host:1/x",
        "0.0.0.0:7751",
        "[::]:7751",
    ] {
        let text = toml::Value::String(address.into());
        assert!(with(&format!("relay_addr = {text}")).is_err(), "{address:?}");
    }
    assert_eq!(with("relay_listen = \"0.0.0.0:7751\"").unwrap().relay_listen.unwrap().port(), 7751);
    assert!(with("relay_listen = \"host:7751\"").is_err());
}

#[test]
fn projects_cannot_share_the_address_of_a_relay() {
    let with = |line: &str| Config::parse(&format!("{line}\n{DOCUMENTED}\n[project.x]\n"));
    assert!(with("relay_listen = \"0.0.0.0:0\"").is_ok());
    for line in ["relay_listen = \"0.0.0.0:7751\"", "relay_addr = \"host:7751\""] {
        assert!(with(line).err().unwrap().to_string().contains("relay of its own"), "{line}");
    }
}

#[test]
fn the_server_runs_no_code_of_projects_unless_told() {
    let config = Config::parse(DOCUMENTED).unwrap();
    assert!(!config.compute);
    assert_eq!(config.certificate_lifetime(), Duration::from_secs(7 * 24 * 3600));
    let config = Config::parse(&format!("compute = true\ncertificate_hours = 24\n{DOCUMENTED}")).unwrap();
    assert!(config.compute);
    assert_eq!(config.certificate_lifetime(), Duration::from_secs(24 * 3600));
    assert!(Config::parse(&format!("certificate_hours = 0\n{DOCUMENTED}")).is_err());
}

#[test]
fn tokens_of_projects_in_different_places_need_a_place_of_their_own() {
    let of = |projects: &[Option<&str>], control: &str| {
        let mut text = "root = \".\"\nlisten = \"127.0.0.1:0\"\n".to_owned();
        for (index, bucket) in projects.iter().enumerate() {
            let bucket = bucket.map(|bucket| format!("bucket = {bucket:?}\n")).unwrap_or_default();
            text += &format!("[project.p{index}]\n{bucket}");
        }
        Config::parse(&(text + control)).unwrap().control_bucket().map(|bucket| bucket.map(str::to_owned))
    };
    assert_eq!(of(&[None, None], "").unwrap(), None);
    assert_eq!(of(&[Some("a"), Some("a")], "").unwrap().as_deref(), Some("a"));
    for mixed in [[Some("a"), Some("b")], [Some("a"), None], [None, Some("a")]] {
        assert!(of(&mixed, "").unwrap_err().to_string().contains("[control]"));
        assert_eq!(of(&mixed, "[control]\nbucket = \"c\"\n").unwrap().as_deref(), Some("c"));
        assert_eq!(of(&mixed, "[control]\n").unwrap(), None);
    }
}

#[test]
fn inputs_are_buckets_of_the_configuration() {
    let config = Config::parse(&format!("{DOCUMENTED}\n[project.x]\ninputs = [\"raw\"]\n")).unwrap();
    let missing = config.inputs(&config.project["x"]).unwrap_err().to_string();
    assert!(missing.contains("[bucket.raw]"), "{missing}");
}

#[test]
fn projects_of_the_storage_need_no_entry() {
    let base = "root = \".\"\nlisten = \"127.0.0.1:0\"\n";
    let bucket = |more: &str| {
        let keys = "provider = \"r2\"\nname = \"data\"\nendpoint = \"https://r2\"\ncredentials = \"keys\"\n";
        format!("[bucket.a]\n{keys}{more}")
    };
    let of = |text: String| Config::parse(&text);
    let empty = of(base.into()).unwrap();
    assert!(empty.discovers() && empty.control_bucket().unwrap().is_none());
    assert!(of(format!("{base}relay_addr = \"host:1\"\n")).is_err(), "there may be several projects");
    assert!(!of(format!("{DOCUMENTED}{}", bucket(""))).unwrap().discovers(), "it only has inputs");
    assert!(of(format!("{DOCUMENTED}{}", bucket("projects = true"))).unwrap().discovers());

    let chosen = of(format!("{base}default_bucket = \"a\"\n{}", bucket(""))).unwrap();
    assert_eq!(chosen.project_buckets().collect::<Vec<_>>(), ["a"]);
    assert_eq!(chosen.control_bucket().unwrap().unwrap(), "a");
    // Records of new projects are of no use on one disk when there are several places.
    let second = bucket("projects = true").replace("[bucket.a]", "[bucket.b]");
    let both = format!("{base}default_bucket = \"a\"\n{}{second}", bucket("prefix = \"p\"\n"));
    for mixed in [format!("{base}{}", bucket("projects = true")), both] {
        let refused = of(mixed.clone()).unwrap().control_bucket().unwrap_err().to_string();
        assert!(refused.contains("[control]"), "{refused}");
        assert_eq!(of(mixed + "\n[control]\nbucket = \"a\"\n").unwrap().control_bucket().unwrap(), Some("a"));
    }
    let missing = of(format!("{base}default_bucket = \"b\"\n{}", bucket(""))).err().unwrap();
    assert!(missing.to_string().contains("[bucket.b]"), "{missing}");

    let root = Config::at(Path::new("/srv/tl")).unwrap();
    assert!(root.root == Path::new("/srv/tl") && root.compute && root.discovers());
    assert_eq!(root.listen, "127.0.0.1:8443".parse().unwrap());
    for bad in ["", ".hidden", "control", "projects", "a/b", "a b", &"a".repeat(129)] {
        assert!(check_name(bad).is_err(), "{bad:?}");
    }
    check_name("a-b_c.1").unwrap();
}

#[test]
fn a_bucket_for_projects_is_no_input() {
    let bucket = |name: &str, prefix: &str, more: &str| {
        format!(
            "[bucket.{name}]\nprovider = \"s3\"\nname = \"data\"\nendpoint = \"https://s3\"\n\
             region = \"eu\"\nprefix = \"{prefix}\"\ncredentials = \"keys\"\n{more}\n"
        )
    };
    let of = |head: &str, rest: String| {
        Config::parse(&format!("root = \".\"\nlisten = \"127.0.0.1:0\"\n{head}\n{rest}")).map(drop)
    };
    let refused = |head: &str, rest: String| of(head, rest).unwrap_err().to_string();
    let marked = bucket("all", "team", "projects = true");
    for prefix in ["", "team", "team/raw"] {
        let said = refused("", marked.clone() + &bucket("raw", prefix, ""));
        assert!(said.contains("[bucket.raw] is for inputs"), "{said}");
    }
    of("", marked.clone() + &bucket("raw", "teams", "")).unwrap();
    // The store of a configured project and the tokens may be there, but nothing that pipelines read.
    of("", marked.clone() + &bucket("one", "team", "") + "[project.x]\nbucket = \"one\"\n[control]\n")
        .unwrap();
    of("", marked.clone() + &bucket("keys", "team", "") + "[control]\nbucket = \"keys\"\n").unwrap();
    refused("", marked + "[project.x]\ninputs = [\"all\"]\n[control]\n");
    let said = refused("default_bucket = \"all\"", bucket("all", "team", "projects = false"));
    assert!(said.contains("says projects = false"), "{said}");
}
