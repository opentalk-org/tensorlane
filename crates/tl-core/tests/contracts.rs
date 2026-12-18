use tl_core::{Error, digest, repo_path};

#[test]
fn digest_frames_its_domain_and_values() {
    assert_ne!(digest("a", ["bc", ""]), digest("a", ["b", "c"]));
    assert_ne!(digest("a", ["bc"]), digest("ab", ["c"]));
}

#[test]
fn rejects_host_and_parent_paths() {
    for p in ["../bad", "a/../b", "./b", "/etc/shadow", "a//b", "C:\\bad", ".git/index"] {
        assert!(repo_path(p).is_err());
    }
    assert!(repo_path("@dep/a.py").is_ok());
}

#[test]
fn adapter_diagnostics_publish_only_safe_context() {
    for detail in [
        "read /home/me/private",
        r"open C:\Users\me\private",
        "invalid value\nprivate",
        "file:///tmp/private",
    ] {
        let error = Error::PermissionDenied(detail.into()).context("jobs/main.tlane:score");
        let text = error.to_string();
        let data = serde_json::to_value(&error).unwrap();
        assert_eq!(data["PermissionDenied"], text);
        assert!(text.contains("jobs/main.tlane:score"));
        assert!(!text.contains("private"));
    }
    assert_eq!(Error::PlanStale.context("input"), Error::PlanStale);
}

#[test]
fn streamed_fields_preserve_the_framed_identity() {
    let mut hash = tl_core::Digest::new("order");
    for i in 0..10_000u64 {
        hash.add(&i.to_le_bytes());
    }
    assert_eq!(hash.finish(), digest("order", (0..10_000u64).map(u64::to_le_bytes)));
}

#[test]
fn debug_output_applies_the_same_redaction_inside_results() {
    let error = Error::Runtime("payload /home/private/clip.wav".into()).context("jobs/main.tlane:score");
    let result: tl_core::Result<()> = Err(error.clone());
    for text in [format!("{error:?}"), format!("{result:#?}")] {
        assert!(text.contains("jobs/main.tlane:score"));
        assert!(!text.contains("private"), "unsafe diagnostic");
    }
}
