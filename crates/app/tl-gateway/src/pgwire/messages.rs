//! Messages of a client that is authenticated or about to be.
use bytes::Buf;
use tl_core::{Result, invalid, runtime};
use tokio::io::{AsyncRead, AsyncReadExt};

use super::codec::{body, string, text};

const MAX_MESSAGE_BYTES: usize = 1 << 20;

pub(super) enum ClientMessage {
    Password(String),
    Query(String),
    Parse(Parse),
    Bind(Bind),
    Describe(Target),
    Execute { portal: String, max_rows: usize },
    Close(Target),
    Flush,
    Sync,
    Terminate,
    Other(u8),
}

/// Prepare a statement. The name is empty for the one without a name.
pub(super) struct Parse {
    pub name: String,
    pub sql: String,
    /// Types of the first parameters, zero for any that the server should choose.
    pub types: Vec<u32>,
}

/// Give a statement its values.
pub(super) struct Bind {
    pub portal: String,
    pub statement: String,
    /// Whether values are binary. One entry counts for all of them, and none means text.
    pub binary_parameters: Vec<bool>,
    pub parameters: Vec<Option<Vec<u8>>>,
    pub binary_results: Vec<bool>,
}

pub(super) enum Target {
    Statement(String),
    Portal(String),
}

/// The rest of a message.
struct Fields<'a>(&'a [u8]);

fn short() -> tl_core::Error {
    invalid("PostgreSQL message ends too early")
}

impl<'a> Fields<'a> {
    fn string(&mut self) -> Result<String> {
        let end = self.0.iter().position(|byte| *byte == 0).ok_or_else(short)?;
        let (found, rest) = self.0.split_at(end);
        self.0 = &rest[1..];
        Ok(text(found)?.to_owned())
    }

    fn u32(&mut self) -> Result<u32> {
        self.0.try_get_u32().map_err(|_| short())
    }

    /// A count and as many entries, each of which takes some bytes.
    fn list<T>(&mut self, mut entry: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let count = self.0.try_get_u16().map_err(|_| short())?;
        (0..count).map(|_| entry(self)).collect()
    }

    fn binary(&mut self) -> Result<bool> {
        match self.0.try_get_u16().map_err(|_| short())? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(invalid(format!("unknown PostgreSQL format {other}"))),
        }
    }

    fn value(&mut self) -> Result<Option<Vec<u8>>> {
        let length = self.u32()?;
        if length == u32::MAX {
            return Ok(None);
        }
        let (value, rest) = self.0.split_at_checked(length as usize).ok_or_else(short)?;
        self.0 = rest;
        Ok(Some(value.to_vec()))
    }

    fn target(&mut self) -> Result<Target> {
        let kind = self.0.try_get_u8().map_err(|_| short())?;
        let name = self.string()?;
        match kind {
            b'S' => Ok(Target::Statement(name)),
            b'P' => Ok(Target::Portal(name)),
            _ => Err(invalid("expected a PostgreSQL statement or portal")),
        }
    }
}

pub(super) async fn read_message(io: &mut (impl AsyncRead + Unpin)) -> Result<ClientMessage> {
    let tag = io.read_u8().await.map_err(runtime)?;
    let body = body(io, 4, MAX_MESSAGE_BYTES).await?;
    let mut fields = Fields(&body);
    let message = match tag {
        b'p' => return Ok(ClientMessage::Password(string(&body)?)),
        b'Q' => return Ok(ClientMessage::Query(string(&body)?)),
        b'P' => ClientMessage::Parse(Parse {
            name: fields.string()?,
            sql: fields.string()?,
            types: fields.list(Fields::u32)?,
        }),
        b'B' => ClientMessage::Bind(Bind {
            portal: fields.string()?,
            statement: fields.string()?,
            binary_parameters: fields.list(Fields::binary)?,
            parameters: fields.list(Fields::value)?,
            binary_results: fields.list(Fields::binary)?,
        }),
        b'D' => ClientMessage::Describe(fields.target()?),
        b'C' => ClientMessage::Close(fields.target()?),
        b'E' => ClientMessage::Execute {
            portal: fields.string()?,
            // Zero and less mean all.
            max_rows: usize::try_from(fields.u32()?.cast_signed()).unwrap_or(0),
        },
        b'H' => ClientMessage::Flush,
        b'S' => ClientMessage::Sync,
        b'X' => ClientMessage::Terminate,
        other => return Ok(ClientMessage::Other(other)),
    };
    if !fields.0.is_empty() {
        return Err(invalid("invalid PostgreSQL message length"));
    }
    Ok(message)
}
