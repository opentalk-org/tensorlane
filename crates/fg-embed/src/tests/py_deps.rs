use crate::py_deps::{ScriptDeps, merge_script_envs, parse_pep723, synthesize_pyproject};
use std::collections::BTreeMap;

#[test]
fn parse_pep723_extracts_deps_requires_python_and_tool_uv() {
    let src = r#""""Piper TTS adapter."""
# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = [
#   "onnxruntime-gpu==1.21.1",
#   "soundfile==0.14.0",
# ]
# [tool.uv]
# exclude-dependencies = ["onnxruntime"]
# ///

def synth(text: list[str]) -> list[bytes]:
    return []
"#;
    let parsed = parse_pep723(src).expect("should parse PEP 723 block");
    assert_eq!(parsed.requires_python.as_deref(), Some(">=3.12,<3.13"));
    assert_eq!(parsed.dependencies, vec!["onnxruntime-gpu==1.21.1", "soundfile==0.14.0"]);
    assert!(parsed.tool_uv.contains("exclude-dependencies = [\"onnxruntime\"]"));
}

#[test]
fn parse_pep723_returns_none_when_missing_no_fallback() {
    let src = "def score(x: list[str]) -> list[int]:\n    return [len(s) for s in x]\n";
    assert!(parse_pep723(src).is_none());
}

#[test]
fn synthesize_pyproject_produces_valid_uv_project_toml() {
    let deps = ScriptDeps {
        requires_python: Some(">=3.12,<3.13".into()),
        dependencies: vec!["numpy==2.5.4".into(), "soundfile==0.14.0".into()],
        tool_uv: "exclude-dependencies = [\"onnxruntime\"]\n".into(),
    };
    let toml = synthesize_pyproject(&deps);
    assert!(toml.contains("requires-python = \">=3.12,<3.13\""));
    assert!(toml.contains("\"numpy==2.5.4\""));
    assert!(toml.contains("\"soundfile==0.14.0\""));
    assert!(toml.contains("[tool.uv]"));
    assert!(toml.contains("package = false"));
    assert!(toml.contains("exclude-dependencies = [\"onnxruntime\"]"));
}

#[test]
fn auto_merge_combines_compatible_and_splits_conflicting_ops() {
    let mut ops = BTreeMap::new();
    ops.insert(
        "op_a".into(),
        ScriptDeps {
            requires_python: Some(">=3.12,<3.13".into()),
            dependencies: vec!["torch==2.8.0".into(), "numpy==2.5.4".into()],
            tool_uv: String::new(),
        },
    );
    ops.insert(
        "op_b".into(),
        ScriptDeps {
            requires_python: Some(">=3.12,<3.13".into()),
            dependencies: vec!["torch==2.8.0".into(), "scipy".into()],
            tool_uv: String::new(),
        },
    );
    ops.insert(
        "op_conflict".into(),
        ScriptDeps {
            requires_python: Some(">=3.12,<3.13".into()),
            dependencies: vec!["torch==2.4.0".into(), "numpy==1.26.4".into()],
            tool_uv: String::new(),
        },
    );
    ops.insert(
        "op_py311".into(),
        ScriptDeps {
            requires_python: Some(">=3.11,<3.12".into()),
            dependencies: vec!["torch==2.8.0".into()],
            tool_uv: String::new(),
        },
    );

    // Fake resolver: rejects if both torch==2.8.0 and torch==2.4.0 appear together.
    let fake_lock = |pyproject: &str| -> fg_model::Result<String> {
        if pyproject.contains("torch==2.8.0") && pyproject.contains("torch==2.4.0") {
            return Err(fg_model::Error::Failed("conflict: torch".into()));
        }
        Ok(format!("# lock for {}\n", fg_store::store::blob_hash(pyproject.as_bytes())))
    };

    let envs = merge_script_envs(&ops, fake_lock).unwrap();
    // op_a + op_b merged (1 env), op_conflict split (1 env), op_py311 separate (1 env) => 3 envs total.
    assert_eq!(envs.len(), 3, "expected 3 merged envs, got {envs:?}");
    let env_for = |name: &str| envs.iter().position(|e| e.ops.contains(&name.to_string())).unwrap();
    assert_eq!(env_for("op_a"), env_for("op_b"), "compatible ops should share 1 env");
    assert_ne!(env_for("op_a"), env_for("op_conflict"), "conflicting ops must split");
    assert_ne!(env_for("op_a"), env_for("op_py311"), "different requires-python must split");
}
