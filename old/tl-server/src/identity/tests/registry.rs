use super::*;

#[test]
fn owner_and_ui_use_the_advertised_origin() -> Result<()> {
    let dir = tempfile::tempdir().map_err(runtime)?;
    let file = dir.path().join("server.toml");
    let state = dir.path().join("state");
    let cert = dir.path().join("cert");
    let key = dir.path().join("key");
    let pair = rcgen::generate_simple_self_signed(vec!["example.org".into()]).map_err(runtime)?;
    save(&cert, pair.cert.der())?;
    save(&key, &pair.signing_key.serialize_der())?;
    let configure = |url| {
        fs::write(
            &file,
            format!(
                "root={state:?}\nlisten='0.0.0.0:7750'\ntls_key={key:?}\ntls_cert={cert:?}\nca={cert:?}\n\
             public_url='{url}'\n[project.demo]\norg='test'\ndurability='local'\n"
            ),
        )
        .map_err(runtime)
    };
    for bad in ["http://example.org", "https://u@example.org", "https://example.org/other"] {
        configure(bad)?;
        assert!(Authority::open(&file).is_err());
    }
    let origin = "https://example.org:7750";
    configure(origin)?;
    let authority = Authority::open(&file)?;
    let auth = credential(&state.join("bootstrap.token"), 1 << 20)?;
    let auth: serde_json::Value = serde_json::from_str(&auth).map_err(runtime)?;
    assert_eq!(auth["url"], origin);
    assert_eq!(auth["ca"], serde_json::json!(fs::read(cert).map_err(runtime)?));
    assert_eq!(authority.config.ui_url(authority.config.listen, "demo"), format!("{origin}/?project=demo"));
    Ok(())
}
