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
