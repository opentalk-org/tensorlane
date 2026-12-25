//! Drain both pipes concurrently. A dropped process aborts its readers.
//! The task-local sink never crosses the assignment boundary.
use std::{cell::RefCell, process::Stdio, time::SystemTime};
use tl_core::{Result, runtime};
use tl_work::LogLine;
use tokio::{io::AsyncReadExt, process::Command, task::JoinSet};

tokio::task_local! { static RECORDS: RefCell<Vec<LogLine>>; }

pub(crate) async fn capture<T>(
    op: &tl_graph::OpNode,
    task: impl Future<Output = Result<T>>,
) -> (Result<T>, Vec<LogLine>) {
    if !enabled(std::env::var("TL_WORKER_LOGS").ok().as_deref(), !op.secret_names().is_empty()) {
        return (task.await, Vec::new());
    }
    RECORDS.scope(RefCell::default(), async { (task.await, RECORDS.with(RefCell::take)) }).await
}

/// Worker logs are on unless the node starts with `TL_WORKER_LOGS=0`.
/// Assignments that declare secrets are captured with their values redacted
/// (`super::secret::redact`), unless the setting is `nosecrets`.
fn enabled(setting: Option<&str>, secret_bearing: bool) -> bool {
    match setting {
        Some("0") => false,
        Some("nosecrets") => !secret_bearing,
        _ => true,
    }
}

#[derive(Default)]
pub(super) struct Pipes(JoinSet<Result<(bool, Vec<u8>)>>);

impl Pipes {
    pub fn pending(&self) -> bool {
        !self.0.is_empty()
    }

    pub fn spawn(mut command: Command) -> Result<(tokio::process::Child, Self)> {
        let enabled = RECORDS.try_with(|_| ()).is_ok();
        if enabled {
            command.stdout(Stdio::piped()).stderr(Stdio::piped());
        }
        let mut child = command.spawn().map_err(runtime)?;
        let mut pipes = Pipes::default();
        if enabled {
            pipes.0.spawn(drain(child.stdout.take().ok_or_else(|| runtime("missing stdout"))?, false));
            pipes.0.spawn(drain(child.stderr.take().ok_or_else(|| runtime("missing stderr"))?, true));
        }
        Ok((child, pipes))
    }

    pub async fn finish(&mut self, process: u32) -> Result<()> {
        while let Some(result) = self.0.join_next().await {
            let (stderr, bytes) = result.map_err(runtime)??;
            let time = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_err(runtime)?.as_secs();
            RECORDS.with(|records| {
                let mut out = records.borrow_mut();
                // Redact the whole output first, so a multi-line value cannot
                // escape by being split into lines.
                let text = super::secret::redact(&String::from_utf8_lossy(&bytes));
                for text in text.lines() {
                    if out.len() == LogLine::LINES {
                        out[LogLine::LINES - 1].truncated = true;
                        break;
                    }
                    let line = text[..text.floor_char_boundary(LogLine::BYTES)].to_owned();
                    let truncated = line.len() < text.len();
                    out.push(LogLine { worker: String::new(), process, stderr, line, time, truncated });
                }
            });
        }
        Ok(())
    }
}

async fn drain(mut reader: impl tokio::io::AsyncRead + Unpin, stderr: bool) -> Result<(bool, Vec<u8>)> {
    let mut bytes = Vec::new();
    let limit = LogLine::LINES * (LogLine::BYTES + 2) + 1;
    (&mut reader).take(limit as u64).read_to_end(&mut bytes).await.map_err(runtime)?;
    tokio::io::copy(&mut reader, &mut tokio::io::sink()).await.map_err(runtime)?;
    Ok((stderr, bytes))
}

#[cfg(test)]
mod tests {
    use super::enabled;

    #[test]
    fn logs_are_on_unless_turned_off() {
        for secret_bearing in [false, true] {
            assert!(enabled(None, secret_bearing));
            assert!(enabled(Some("1"), secret_bearing));
            assert!(!enabled(Some("0"), secret_bearing));
        }
        assert!(enabled(Some("nosecrets"), false));
        assert!(!enabled(Some("nosecrets"), true));
    }

    #[tokio::test]
    async fn granted_secret_values_are_redacted() {
        let grant = |value: &str| tl_job::SecretGrant { value: value.into(), checkpoint: None };
        let values = [("A".to_owned(), grant("hunter2")), ("B".to_owned(), grant("two\nlines\"q"))];
        let values = std::sync::Arc::new(values.into_iter().collect());
        let text = "token hunter2 then two\nlines\"q and \"two\\nlines\\\"q\"";
        let out =
            super::super::secret::with_secrets(values, async { super::super::secret::redact(text) }).await;
        assert_eq!(out, "token [secret] then [secret] and \"[secret]\"");
        // Without grants in scope nothing is replaced.
        assert_eq!(super::super::secret::redact("hunter2"), "hunter2");
    }
}
