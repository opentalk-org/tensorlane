use super::*;

#[test]
fn tokens_only_go_over_tls_or_to_this_machine() {
    for good in
        ["https://tl.example.com", "https://tl.example.com:8443/", "http://127.0.0.1:7750", "http://[::1]:1"]
    {
        assert_eq!(checked(good).unwrap(), good.trim_end_matches('/'));
    }
    for bad in [
        "http://tl.example.com",
        "https://a@host",
        "https://host/project",
        "https://host?x=1",
        "host",
        "ftp://h",
    ] {
        assert!(checked(bad).is_err(), "{bad}");
    }
    let of = |url: &str| Endpoint { url: url.into(), token: Some("secret".into()), ..Endpoint::default() };
    assert!(of("https://a").bind("https://a/").is_ok());
    assert!(of("https://a").bind("https://b").is_err());
    assert!(!format!("{:?}", of("https://a")).contains("secret"));
}

#[test]
fn a_credential_without_a_token_is_refused() {
    let token = |text: &str| Endpoint::parse(text).map(|found| found.token.unwrap_or_default());
    assert_eq!(token("tl_abc").unwrap(), "tl_abc");
    assert_eq!(token(r#"{"token":"tl_abc","url":"https://a"}"#).unwrap(), "tl_abc");
    for bad in ["", "{", "{}", r#"{"token":null}"#, r#"{"token":""}"#, r#"{"url":"https://a","token":" "}"#] {
        assert!(matches!(token(bad), Err(Error::PermissionDenied(_))), "{bad}");
    }
}

#[test]
fn no_login_gets_in_the_way_of_a_bucket() {
    for refused in [remote("bucket").map(drop), project_of("bucket").map(drop)] {
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("reserved for [bucket.<name>]"), "{refused}");
    }
}

#[test]
fn an_address_names_exactly_one_project() {
    let found = |address: &str| project_at(address).unwrap();
    assert_eq!(found("https://a:8443/audio"), Some(("https://a:8443".into(), "audio".into())));
    assert_eq!(found("https://a:8443/audio/"), found("https://a:8443/audio"));
    assert_eq!(found("HTTPS://A:443/Audio"), Some(("https://a".into(), "Audio".into())));
    assert_eq!((found("s3://bucket/a/b"), found("cluster:audio")), (None, None));
    for bad in [
        "https://a",
        "https://a/",
        "https://a//",
        "https://a/audio//",
        "https://a/audio/x",
        "https://a//audio",
        "https://a/x/../audio",
        "https://a/audio?x=1",
        "https://a/audio#x",
        "https://me@a/audio",
        "http://example.com/audio",
    ] {
        assert!(project_at(bad).is_err(), "{bad}");
    }
}

#[test]
fn a_login_for_one_project_is_never_used_for_another() {
    let dir = tempfile::tempdir().unwrap();
    let login = |file: &str, project: Option<&str>, token: &str| {
        let (url, project) = ("https://tl.example.com".to_owned(), project.map(str::to_owned));
        let endpoint = Endpoint { url, token: Some(token.into()), ca: None, project };
        files::save(&dir.path().join(file), &endpoint).unwrap();
    };
    let token = |project: &str| {
        let (server, project) = project_at(&format!("https://tl.example.com/{project}")).unwrap().unwrap();
        let found = fitting(saved(dir.path()).unwrap(), &server, &project)?;
        assert_eq!(found.project, Some(project));
        found.token
    };
    login("a", Some("projA"), "for-a");
    assert_eq!((token("projA").as_deref(), token("projB")), (Some("for-a"), None));
    login("any", None, "for-any");
    assert_eq!((token("projA").as_deref(), token("projB").as_deref()), (Some("for-a"), Some("for-any")));

    // What is no login does not get in the way.
    login("b.0123.part", Some("projB"), "half");
    fs::create_dir(dir.path().join("folder")).unwrap();
    fs::write(dir.path().join("note"), "text").unwrap();
    std::os::unix::fs::symlink("gone", dir.path().join("link")).unwrap();
    assert_eq!(token("projB").as_deref(), Some("for-any"));
}

#[test]
fn a_login_serves_only_its_own_project() {
    let of = |project: Option<&str>| {
        let (url, project) = ("https://tl.example.com".to_owned(), project.map(str::to_owned));
        Endpoint { url, project, ..Endpoint::default() }
    };
    assert!(of(Some("a")).serves("HTTPS://TL.example.com/a/").unwrap());
    for other in ["https://tl.example.com/b", "https://tl.example.com:8443/a", "s3://tl.example.com/a"] {
        assert!(!of(Some("a")).serves(other).unwrap(), "{other}");
    }
    assert!(!of(None).serves("https://tl.example.com/a").unwrap());
    assert!(!of(None).serves("s3://bucket/a").unwrap());
}
