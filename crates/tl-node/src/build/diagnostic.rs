//! Rust diagnostics can include arbitrary project text. Keep only the
//! compiler's code and primary coordinates, never paths or source excerpts.
use serde_json::Value;
use tl_core::{Result, runtime};
use tokio::io::AsyncReadExt;

pub(super) async fn drain(mut stderr: tokio::process::ChildStderr) -> Result<Option<String>> {
    let mut prefix = Vec::new();
    (&mut stderr).take(64 << 10).read_to_end(&mut prefix).await.map_err(runtime)?;
    tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await.map_err(runtime)?;
    Ok(prefix.split(|b| *b == b'\n').find_map(location))
}

fn location(line: &[u8]) -> Option<String> {
    let detail: Value = serde_json::from_slice(line).ok()?;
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
    assert_eq!(location(d.to_string().as_bytes()).as_deref(), Some("E0425 at 7:21"));
    d["code"]["code"] = "E0/secret".into();
    assert_eq!(location(d.to_string().as_bytes()).as_deref(), Some("compiler error at 7:21"));
    d["level"] = "warning".into();
    assert_eq!(location(d.to_string().as_bytes()), None);
}
