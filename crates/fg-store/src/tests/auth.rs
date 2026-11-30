use super::*;
use fg_model::Error;

fn grant(kind: TokenKind, org: Option<&str>) -> Grant {
    let policy = Some(r#"{"ops": ["train"], "env": ["HF_TOKEN"]}"#.to_owned());
    let policy = (kind == TokenKind::Node).then_some(policy).flatten();
    Grant { id: "t1".into(), kind, org: org.map(str::to_owned), hosts: vec!["gpu-*".into()], policy }
}

#[test]
fn grant_matrix() {
    use Access::*;
    use TokenKind::*;
    let public = ["public".to_owned()];
    let (none, b) = (&[][..], &["b".to_owned()][..]);
    let cases: &[(TokenKind, Option<&str>, Access, bool)] = &[
        (Client, Some("a"), Sql { org: "a", shared: none }, true),
        (Client, Some("a"), Sql { org: "b", shared: none }, false),
        (Client, Some("b"), Sql { org: "a", shared: b }, true),
        (Client, Some("c"), Sql { org: "a", shared: &public }, true),
        (Client, Some("a"), Job { org: "a" }, true),
        (Client, Some("a"), Job { org: "b" }, false),
        (Client, Some("a"), Blob { org: "b", shared: none }, false),
        (Client, Some("a"), Actor { org: "a" }, true),
        (Client, Some("a"), Write { org: "a", owner: None }, true),
        (Client, Some("a"), Write { org: "a", owner: Some("t1") }, true),
        (Client, Some("a"), Write { org: "a", owner: Some("t2") }, false),
        (Client, Some("b"), Write { org: "a", owner: None }, false),
        (Client, Some("a"), Admin, false),
        (Client, Some("a"), Run { org: "a", op: "train" }, false),
        (Node, Some("a"), Run { org: "a", op: "train" }, true),
        (Node, Some("a"), Run { org: "a", op: "eval" }, false),
        (Node, Some("a"), Run { org: "b", op: "train" }, false),
        (Node, None, Blob { org: "b", shared: none }, true),
        (Node, None, Sql { org: "b", shared: none }, false),
        (Node, None, Write { org: "b", owner: None }, false),
        (Owner, None, Sql { org: "b", shared: none }, true),
        (Owner, None, Write { org: "b", owner: Some("t9") }, true),
        (Owner, None, Admin, true),
    ];
    for (kind, org, access, allowed) in cases {
        let got = authorize(&grant(*kind, *org), access);
        assert_eq!(got.is_ok(), *allowed, "{kind:?} {org:?} {access:?}: {got:?}");
        assert!(got.is_ok() || matches!(got, Err(Error::Denied(_))));
    }
    assert!(env_allowed(&grant(Node, None), "HF_TOKEN") && !env_allowed(&grant(Node, None), "AWS_SECRET"));
    assert!(env_allowed(&grant(Owner, None), "AWS_SECRET"), "no policy passes every variable");
}

#[test]
fn certificates_are_bound_to_their_token() -> Result<()> {
    let (token, secret) = mint(TokenKind::Node, Some("a"), &["gpu-*".to_owned()], None);
    let g = open(&token, &secret)?;
    assert_eq!((&g.id, g.org.as_deref(), g.hosts.len()), (&token.id, Some("a"), 1));
    assert!(authorize(&g, &Access::Connect { cert: Some(&token.id), host: "gpu-3" }).is_ok());
    assert!(
        authorize(&g, &Access::Connect { cert: Some("other"), host: "gpu-3" }).is_err(),
        "another token's cert"
    );
    assert!(
        authorize(&g, &Access::Connect { cert: Some(&token.id), host: "cpu-1" }).is_err(),
        "host outside the grant"
    );
    assert!(open(&token, &format!("{secret}x")).is_err(), "a wrong secret is refused");
    let revoked = Token { revoked: Some(fg_model::record::Time(1)), ..token };
    assert!(matches!(open(&revoked, &secret), Err(Error::Denied(_))), "a revoked token cannot connect");
    Ok(())
}
