use super::*;

#[test]
fn seal_round_trip_and_tamper_fails() {
    let key = [7u8; 32];
    let sealed = seal(&key, b"hunter2");
    assert_ne!(seal(&key, b"hunter2"), sealed, "each seal draws a fresh nonce");
    assert!(!sealed.windows(7).any(|w| w == b"hunter2"), "no plain text in the sealed bytes");
    assert_eq!(unseal(&key, &sealed).unwrap(), b"hunter2");
    for i in 0..sealed.len() {
        let mut bad = sealed.clone();
        bad[i] ^= 1;
        assert!(unseal(&key, &bad).is_err(), "flipped byte {i}");
    }
    assert!(unseal(&[8u8; 32], &sealed).is_err(), "another key");
    assert!(unseal(&key, &sealed[..5]).is_err(), "too short");
}
