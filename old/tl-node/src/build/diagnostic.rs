//! Rust diagnostics can include arbitrary project text. Keep only the
//! compiler's code and primary coordinates, never paths or source excerpts.
use serde_json::Value;
use tl_core::{Result, runtime};
use tokio::io::AsyncReadExt;

pub(super) async fn drain(mut stderr: tokio::process::ChildStderr) -> Result<Option<String>> {
    let mut prefix = Vec::new();
    (&mut stderr).take(64 << 10).read_to_end(&mut prefix).await.map_err(runtime)?;
    tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await.map_err(runtime)?;
    Ok(prefix.split(|b| *b == b'\n').find_map(|line| location(&serde_json::from_slice(line).ok()?)))
}

fn location(detail: &Value) -> Option<String> {
    if detail["level"] != "error" {
        return None;
    }
    let code = detail["code"]["code"]
        .as_str()
        .filter(|v| v.len() == 5 && v.starts_with('E') && v[1..].bytes().all(|c| c.is_ascii_digit()))
        .unwrap_or("compiler error");
    let primary = detail["spans"].as_array()?.iter().find(|span| span["is_primary"] == true)?;
    let line = primary["line_start"].as_u64()?;
    let col = primary["column_start"].as_u64()?;
    Some(format!("{code} at {line}:{col}"))
}

#[test]
fn redacts_untrusted_compiler_diagnostics() {
    let mut d = serde_json::json!({"level":"error","message":"private","code":{"code":"E0425"},"spans":[{
        "file_name":"/secret","is_primary":true,"text":["private"],"line_start":7,"column_start":21
    }]});
    assert_eq!(location(&d).as_deref(), Some("E0425 at 7:21"));
    d["code"]["code"] = "E0/secret".into();
    assert_eq!(location(&d).as_deref(), Some("compiler error at 7:21"));
    d["level"] = "warning".into();
    assert_eq!(location(&d), None);
}

/// Cargo's library output and, when the build failed, the first compiler
/// error, which Cargo reports on stdout rather than stderr.
pub(super) async fn artifact(
    stdout: Option<tokio::process::ChildStdout>,
    entry: &std::path::Path,
    out: &std::path::Path,
) -> Result<(Option<std::path::PathBuf>, Option<String>)> {
    let Some(mut stdout) = stdout else { return Ok((None, None)) };
    let mut error = None;
    let mut messages = Vec::new();
    (&mut stdout).take(4 << 20).read_to_end(&mut messages).await.map_err(runtime)?;
    tokio::io::copy(&mut stdout, &mut tokio::io::sink()).await.map_err(runtime)?;
    for line in messages.split(|b| *b == b'\n') {
        let Ok(message) = serde_json::from_slice::<Value>(line) else { continue };
        if message["reason"] == "compiler-message" && error.is_none() {
            error = location(&message["message"]);
        }
        if message["reason"] == "compiler-artifact"
            && message["target"]["src_path"].as_str() == entry.to_str()
            && let Some(path) = message["filenames"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .find(|p| p.ends_with(".rlib"))
        {
            let path = std::path::Path::new(path).canonicalize().map_err(runtime)?;
            if path.starts_with(out) {
                return Ok((Some(path), error));
            }
        }
    }
    Ok((None, error))
}
