use super::*;

#[test]
fn a_join_uri_round_trips_with_its_pin_last() {
    let join = Join { token: Some("tok-1.abc".into()), addr: "10.0.0.1:7071".into(), pin: "p".repeat(43) };
    assert_eq!(Join::parse(&join.to_uri()).unwrap(), join);
    let open = Join { token: None, ..join };
    assert!(open.to_uri().ends_with(&open.pin), "a wrong pin is the URI's tail");
    assert_eq!(Join::parse(&open.to_uri()).unwrap(), open, "a cluster without tokens joins with none");
    for bad in ["fg-join:", "fg-join:@/x", "join:a@b:1/x", "fg-join:a@b:1"] {
        assert!(Join::parse(bad).is_err(), "{bad}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_join_trusts_only_the_pinned_ca() {
    let dir = tempfile::tempdir().unwrap();
    let ca = Ca::open(dir.path()).unwrap();
    let listener = fg_link::Listener::bind_tcp("127.0.0.1:0", ca.tls.clone()).await.unwrap();
    let pin = ca.pin().unwrap();
    let join = Join { token: None, addr: listener.addr(), pin: pin.clone() };
    let probe = join.clone();
    let fetched = tokio::task::spawn_blocking(move || probe.fetch_ca()).await.unwrap().unwrap();
    let der = |pem: &[u8]| CertificateDer::pem_slice_iter(pem).collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(der(&fetched), der(&ca.tls.ca), "the CA the server presents, matching the pin");
    let other = Ca::open(tempfile::tempdir().unwrap().path()).unwrap().pin().unwrap();
    assert_ne!(other, pin, "each CA has its own key");
    let wrong = Join { pin: other, ..join };
    let refused = tokio::task::spawn_blocking(move || wrong.fetch_ca()).await.unwrap();
    assert!(refused.is_err(), "another CA's pin is refused");
}
