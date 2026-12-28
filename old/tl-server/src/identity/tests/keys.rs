use super::*;
use tl_api::Reply;

fn create(keys: &Keys, by: &str, name: &str, preset: &str, access: Access) -> Result<(Token, String)> {
    let request = Tokens::Create { name: name.into(), preset: Some(preset.into()), access: Box::new(access) };
    match keys.tokens(by, request)? {
        Reply::Token { token, secret } => Ok((*token, secret)),
        _ => panic!("expected a token"),
    }
}

fn names(reply: Reply) -> Vec<String> {
    let Reply::Tokens(tokens) = reply else { panic!("expected tokens") };
    tokens.into_iter().map(|token| token.name).collect()
}

const ACCOUNT: &str = "uid:7";

#[tokio::test]
async fn revoking_a_token_ends_its_streams_and_no_others() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let keys = Keys::local(dir.path());
    let (token, secret) = create(&keys, ACCOUNT, "watcher", "viewer", Access::default())?;
    let (_, other) = create(&keys, ACCOUNT, "other", "viewer", Access::default())?;
    let (watching, unused) = (keys.revoked(&token.id), keys.revoked(ACCOUNT));
    tokio::pin!(watching, unused);
    assert!(futures::poll!(&mut watching).is_pending());
    keys.tokens(ACCOUNT, Tokens::Revoke { token: "other".into() })?;
    assert!(futures::poll!(&mut watching).is_pending());
    assert!(keys.present(&other, None).is_err() && keys.present(&secret, None).is_ok());

    keys.tokens(ACCOUNT, Tokens::Revoke { token: token.id.clone() })?;
    assert!(futures::poll!(&mut watching).is_ready());
    assert!(futures::poll!(&mut unused).is_pending());
    // A new process reads the same files.
    assert!(Keys::local(dir.path()).present(&secret, None).is_err());
    Ok(())
}

#[test]
fn only_an_unlimited_admin_manages_tokens_and_no_secret_is_stored() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let keys = Keys::local(dir.path());
    let (admin, secret) = create(&keys, ACCOUNT, "admin", "admin", Access::default())?;
    create(&keys, &admin.id, "made by a token", "viewer", Access::default())?;
    let limited = [
        ("developer", Access::default()),
        ("admin", Access { expires_at_s: Some(now_s() + 60), ..Default::default() }),
        ("admin", Access { branches: Some(["main".to_owned()].into()), ..Default::default() }),
        ("admin", Access { origins: ["https://a.example".to_owned()].into(), ..Default::default() }),
        (
            "admin",
            Access { limits: tl_api::Limits { rows: Some(1), ..Default::default() }, ..Default::default() },
        ),
    ];
    for (preset, access) in limited {
        let (token, _) = create(&keys, ACCOUNT, "limited", preset, access)?;
        let revoke = Tokens::Revoke { token: "admin".into() };
        for refused in [Tokens::List, revoke] {
            assert!(matches!(keys.tokens(&token.id, refused), Err(Error::PermissionDenied(_))));
        }
        assert!(create(&keys, &token.id, "more", "viewer", Access::default()).is_err());
        keys.tokens(ACCOUNT, Tokens::Revoke { token: token.id.clone() })?;
    }
    assert_eq!(names(keys.tokens(&admin.id, Tokens::List)?), ["admin", "made by a token"]);

    for file in fs::read_dir(dir.path().join("tokens")).unwrap() {
        let bytes = fs::read(file.unwrap().path()).unwrap();
        assert!(!bytes.windows(secret.len()).any(|part| part == secret.as_bytes()));
        assert!(verify_record(&bytes).is_ok());
    }
    for name in ["", "a\nb", &"0".repeat(64)] {
        assert!(create(&keys, ACCOUNT, name, "viewer", Access::default()).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn expiry_and_web_origins_are_checked_when_a_token_is_used() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let keys = Keys::local(dir.path());
    let page = "https://a.example".to_owned();
    let access =
        Access { expires_at_s: Some(now_s() + 2), origins: [page.clone()].into(), ..Default::default() };
    let (token, secret) = create(&keys, ACCOUNT, "page", "viewer", access)?;
    assert!(keys.present(&secret, None).is_ok() && keys.present(&secret, Some(&page)).is_ok());
    assert!(keys.present(&secret, Some("https://a.example.evil")).is_err());
    assert!(keys.present(&secret, Some("null")).is_err());
    // An open stream ends by itself when the token expires.
    let ended = tokio::time::timeout(Duration::from_secs(5), keys.revoked(&token.id)).await.unwrap();
    assert!(ended.to_string().contains("expired"), "{ended}");
    assert!(keys.present(&secret, None).is_err());
    let past = Access { expires_at_s: Some(1), ..Default::default() };
    assert!(create(&keys, ACCOUNT, "past", "viewer", past).is_err());
    Ok(())
}

#[test]
fn hosted_records_of_older_versions_allow_nothing_and_rotation_keeps_tokens() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let bootstrap = identify("the bootstrap secret of this server");
    let keys = Keys::hosted(dir.path().into(), bootstrap.clone(), "scope".into());
    let (_, secret) = create(&keys, &bootstrap, "ci", "client", Access::default())?;
    let old = identify("an old owner token");
    fs::write(dir.path().join(format!("grant-{old}")), "\"owner\"").unwrap();
    assert!(keys.token(&old).is_err());
    // No account is trusted by name on a server.
    assert!(keys.access(ACCOUNT).is_err());
    assert_eq!(names(keys.tokens(&bootstrap, Tokens::List)?), ["ci"]);

    let rotated = Keys::hosted(dir.path().into(), identify("another bootstrap"), "scope".into());
    assert!(rotated.present(&secret, None).is_ok());
    assert!(rotated.token(&bootstrap).is_err());
    Ok(())
}

#[tokio::test]
async fn a_limited_token_is_told_when_to_ask_again_and_its_uploads_wait() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let keys = Keys::local(dir.path());
    let limits = tl_api::Limits {
        requests_per_s: Some(2),
        upload_bytes_per_min: Some(60_000_000),
        ..Default::default()
    };
    let limited = Access { limits, ..Default::default() };
    let (token, _) = create(&keys, ACCOUNT, "limited", "viewer", limited)?;
    let (free, _) = create(&keys, ACCOUNT, "free", "viewer", Access::default())?;
    let ask = |id: &str| keys.admit(id, crate::Ask::Operation(&tl_api::Operation::Branches)).map(drop);
    ask(&token.id)?;
    ask(&token.id)?;
    let Err(Error::RateLimited(ms)) = ask(&token.id) else { panic!("the third request at once") };
    assert!((1..=501).contains(&ms), "{ms}");
    for _ in 0..10 {
        ask(&free.id)?;
        keys.admit(&token.id, crate::Ask::Resume)?;
    }
    // A revoked token leaves nothing behind.
    keys.tokens(ACCOUNT, Tokens::Revoke { token: "limited".into() })?;
    assert!(matches!(ask(&token.id), Err(Error::PermissionDenied(_))));

    // An upload larger than the limit is sent once, and the next one waits.
    let mut caller = tl_run::Caller::unlimited("uploader", tl_run::StoreId("s".into()));
    caller.scope = Arc::new(token.access.scope());
    keys.upload(&caller, 60_100_000).await;
    let next = keys.upload(&caller, 1);
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());
    Ok(())
}
