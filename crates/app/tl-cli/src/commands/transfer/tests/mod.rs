use super::*;

#[test]
fn an_address_names_its_store() {
    let found = peer("https://tl.example.com/audio/").unwrap();
    assert_eq!(
        (found.name.as_str(), found.url.as_str()),
        ("tl.example.com-audio", "https://tl.example.com/audio")
    );
    let name = |address: &str| peer(address).unwrap().name;
    assert_eq!(name("s3://bucket/a/b"), "s3-bucket-a-b");
    assert_eq!(name("https://tl.example.com:8443/audio"), "tl.example.com-8443-audio");
    assert_eq!(name("http://127.0.0.1:7750/audio"), "http-127.0.0.1-7750-audio");
    assert_eq!(peer("HTTPS://TL.example.com:443/audio/").unwrap(), found);
    assert_eq!(peer("file:///srv/stores/a").unwrap().url, "file:///srv/stores/a");
    for wrong in [
        "https://user:pass@host/x",
        "https://me@host/x",
        "https://host",
        "https://host/",
        "https://host/a/b",
        "https://host/a//",
        "https://host/a/../b",
        "https://host/a?token=x",
        "s3://bucket/a#b",
        "audio",
        "://",
        "a:b:c",
        "bucket:",
        "bucket:a/b",
        "bucket:..",
        "bucket://",
        "bucket://a/",
        "bucket://a/b",
        "bucket://me@a",
        "bucket://a:1",
        "bucket://a?x=1",
        "bucket://a#x",
        "bucket://bucket://a",
        "bucket://bucket:a",
        "bucket://https://example.com/p",
        "BUCKET://a/b",
        "",
    ] {
        assert!(peer(wrong).is_err(), "{wrong}");
    }
}

#[test]
fn a_bucket_profile_keeps_its_exact_name() {
    for text in ["bucket:MyR2", "bucket://MyR2", "BUCKET://MyR2"] {
        let found = peer(text).unwrap();
        assert_eq!((found.name.as_str(), found.url.as_str()), ("bucket-MyR2", "bucket://MyR2"));
    }
    assert_ne!(peer("bucket:a-b").unwrap().name, peer("bucket:a_b").unwrap().name);
}

#[test]
fn a_push_within_one_store_moves_a_branch_and_takes_no_slice() {
    let from = Location::Bucket("a".into());
    let route = |to: &str, named, slice| Route::new(&from, "main", named, to, slice, &[]);
    let refused = |to: &str, named, slice| route(to, named, slice).err().unwrap().to_string();
    for to in ["bucket:a", "bucket://a", "Bucket://a"] {
        assert!(route(to, Some("stage"), None).unwrap().within);
        for named in [None, Some("stage")] {
            assert!(refused(to, named, Some("SELECT 1")).contains("--slice"));
        }
        assert!(refused(to, None, None).contains("has main already"));
    }
    let other = route("bucket:b", None, Some("SELECT 1")).unwrap();
    assert_eq!((other.within, other.slice), (false, Some("SELECT 1")));
}

#[test]
fn different_stores_have_different_names() {
    let long = format!("file:///{}/", "x".repeat(300));
    let addresses = [
        "https://tl.example.com/audio",
        "https://tl.example.com:8443/audio",
        "http://localhost:1/audio",
        "http://localhost:2/audio",
        "http://localhost/audio",
        "https://localhost/audio",
        "s3://bucket/a/b",
        "s3://bucket/c/b",
        "s3://bucket/a-b",
        "s3://bucket/a//b",
        "s3://bucket-a/b",
        "s3://bucket/a%2Fb",
        "s3://bucket/a..b",
        "file:///bucket/a/b",
        &format!("{long}a"),
        &format!("{long}b"),
    ];
    let mut names: Vec<_> = addresses.iter().map(|address| peer(address).unwrap().name).collect();
    // Two pairs of a login and a project that look alike.
    names.extend([(["a-b", "c"], "a-b:c"), (["a", "b-c"], "a:b-c")].map(|(parts, at)| name_of(&parts, at)));
    for name in &names {
        assert!(name.len() < 120 && !name.contains([':', '/']) && !name.contains(".."), "{name}");
    }
    let different: std::collections::BTreeSet<_> = names.iter().collect();
    assert_eq!(different.len(), names.len(), "{names:?}");
}

#[test]
fn the_source_of_a_push_may_name_its_store() {
    assert_eq!(qualified("default:demo/exp/hosted").unwrap(), ("default:demo", "exp/hosted"));
    assert_eq!(qualified("bucket:personal/exp/a").unwrap(), ("bucket:personal", "exp/a"));
    for wrong in ["bucket:personal", "bucket:personal/", "bucket:/main", "bucket:../main", "bucket:a/../x"] {
        assert!(qualified(wrong).is_err(), "{wrong}");
    }
    for wrong in
        ["remote:default-demo/main", "default:demo", "default:demo/", "default:/main", "a:b:c/x", "a:b/../x"]
    {
        assert!(qualified(wrong).is_err(), "{wrong}");
    }
}

#[test]
fn a_push_within_one_store_takes_no_tables() {
    let (from, tables) = (Location::Bucket("a".into()), ["q.tlane:a".to_owned()]);
    for named in [None, Some("stage")] {
        let refused = Route::new(&from, "main", named, "bucket://a", None, &tables).err().unwrap();
        assert!(refused.to_string().contains("when pushing within the same store"), "{refused}");
    }
    let other = Route::new(&from, "main", None, "bucket:b", None, &tables).unwrap();
    assert_eq!((other.within, other.tables), (false, &tables[..]));
    assert!(Route::new(&from, "main", Some("stage"), "bucket:b", None, &tables).is_err());
}

#[test]
fn a_table_or_a_file_is_no_branch() {
    for target in ["q.tlane", "q.tlane:a", "flows/q.tlane", "flows/q.tlane:a", "./q.tlane:ramp.current"] {
        assert!(is_target(target), "{target}");
    }
    for branch in ["main", "exp/v1", "exp/tlane", "c:audio/q.tlane", "bucket:a/q.tlane", "remote:a/q.tlane"] {
        assert!(!is_target(branch), "{branch}");
    }
}
