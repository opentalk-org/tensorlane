//! Language Server Protocol framing on standard input and output.
use serde_json::{Value, json};
use std::io::{self, BufRead, Write};
use tl_core::{Result, invalid, runtime};

pub(super) fn request(input: &mut impl BufRead) -> Result<Option<Value>> {
    let mut length = None;
    loop {
        let mut line = String::new();
        if input.read_line(&mut line).map_err(runtime)? == 0 {
            return Ok(None);
        }
        if line.trim().is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case("Content-Length")
        {
            length = v.trim().parse::<usize>().ok();
        }
    }
    let size =
        length.filter(|n| *n <= 64 * 1024 * 1024).ok_or_else(|| invalid("invalid LSP frame length"))?;
    let mut body = vec![0; size];
    input.read_exact(&mut body).map_err(runtime)?;
    serde_json::from_slice(&body).map(Some).map_err(runtime)
}

pub(super) fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

pub(super) fn result(id: &Value, value: Value) -> Value {
    let mut reply = json!({"jsonrpc":"2.0","id":id});
    reply["result"] = value;
    reply
}

pub(super) fn send(reply: &str) -> Result<()> {
    let mut output = io::stdout().lock();
    write!(output, "Content-Length: {}\r\n\r\n{reply}", reply.len()).map_err(runtime)?;
    output.flush().map_err(runtime)
}
