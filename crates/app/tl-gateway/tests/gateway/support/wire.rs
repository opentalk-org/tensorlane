//! A client that speaks the PostgreSQL protocol byte by byte.
use std::net::SocketAddr;

use bytes::{BufMut, BytesMut};
use tl_core::Map;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use super::soon;

pub const SSL_REQUEST: u32 = 80_877_103;
pub const GSS_ENCRYPTION_REQUEST: u32 = 80_877_104;

pub const CANCEL_REQUEST: u32 = 80_877_102;

/// Tag and body of a message.
pub type Frame = (u8, Vec<u8>);

pub struct Client<S = TcpStream> {
    pub io: S,
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> Self {
        Self { io: TcpStream::connect(addr).await.unwrap() }
    }

    /// Connect and send a password, whatever comes of it.
    pub async fn knock(addr: SocketAddr, database: &str, password: &str) -> Self {
        let mut client = Self::connect(addr).await;
        client.log_in(database, password).await;
        client
    }

    pub async fn sign_in(addr: SocketAddr, database: &str, password: &str) -> Self {
        let mut client = Self::knock(addr, database, password).await;
        assert_eq!(client.reply().await[0], (b'R', 0u32.to_be_bytes().to_vec()));
        client
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    /// Ask for encryption. Returns the one byte of the answer.
    pub async fn request(&mut self, code: u32) -> u8 {
        self.io.write_all(&[8u32.to_be_bytes(), code.to_be_bytes()].concat()).await.unwrap();
        self.io.read_u8().await.unwrap()
    }

    pub async fn startup(&mut self, database: &str) {
        let mut body = BytesMut::new();
        body.put_u32(196_608);
        for text in ["user", "tester", "database", database, ""] {
            body.put_slice(text.as_bytes());
            body.put_u8(0);
        }
        self.io.write_u32(body.len() as u32 + 4).await.unwrap();
        self.io.write_all(&body).await.unwrap();
    }

    pub async fn log_in(&mut self, database: &str, password: &str) {
        self.startup(database).await;
        assert_eq!(self.frame().await, (b'R', 3u32.to_be_bytes().to_vec()));
        self.send(b'p', format!("{password}\0").as_bytes()).await;
    }

    pub async fn send(&mut self, tag: u8, body: &[u8]) {
        let mut frame = BytesMut::new();
        frame.put_u8(tag);
        frame.put_u32(body.len() as u32 + 4);
        frame.put_slice(body);
        self.io.write_all(&frame).await.unwrap();
    }

    pub async fn frame(&mut self) -> Frame {
        soon("message", async {
            let tag = self.io.read_u8().await.unwrap();
            let mut body = vec![0; self.io.read_u32().await.unwrap() as usize - 4];
            self.io.read_exact(&mut body).await.unwrap();
            (tag, body)
        })
        .await
    }

    /// Everything up to the next ReadyForQuery.
    pub async fn reply(&mut self) -> Vec<Frame> {
        let mut frames = Vec::new();
        while frames.last().is_none_or(|(tag, _)| *tag != b'Z') {
            frames.push(self.frame().await);
        }
        frames
    }

    pub async fn query(&mut self, sql: &str) -> Vec<Frame> {
        self.send(b'Q', format!("{sql}\0").as_bytes()).await;
        self.reply().await
    }

    /// Prepare a statement. A type of zero is left to the server.
    pub async fn parse(&mut self, name: &str, sql: &str, types: &[u32]) {
        let mut body = BytesMut::from(format!("{name}\0{sql}\0").as_bytes());
        body.put_u16(types.len() as u16);
        types.iter().for_each(|oid| body.put_u32(*oid));
        self.send(b'P', &body).await;
    }

    /// Bind values that are all text or all binary, and ask for results in the same format.
    pub async fn bind(&mut self, portal: &str, statement: &str, binary: bool, values: &[Option<&[u8]>]) {
        let mut body = BytesMut::from(format!("{portal}\0{statement}\0").as_bytes());
        body.put_slice(&[0, 1, 0, binary.into()]);
        body.put_u16(values.len() as u16);
        for value in values {
            body.put_i32(value.map_or(-1, |value| value.len() as i32));
            body.put_slice(value.unwrap_or_default());
        }
        body.put_slice(&[0, 1, 0, binary.into()]);
        self.send(b'B', &body).await;
    }

    /// Describe with `D` or close with `C` a statement `S` or a portal `P`.
    pub async fn target(&mut self, tag: u8, kind: char, name: &str) {
        self.send(tag, format!("{kind}{name}\0").as_bytes()).await;
    }

    pub async fn execute(&mut self, portal: &str, max_rows: u32) {
        self.send(b'E', &[portal.as_bytes(), &[0], &max_rows.to_be_bytes()].concat()).await;
    }

    /// End a pipeline. Returns the replies to all of it.
    pub async fn sync(&mut self) -> Vec<Frame> {
        self.send(b'S', &[]).await;
        self.reply().await
    }

    /// SQLSTATE of a query that has to fail.
    pub async fn refused(&mut self, sql: &str) -> String {
        let frames = self.query(sql).await;
        sqlstate(&frames[0])
    }

    pub async fn closed(&mut self) -> bool {
        soon("end", self.io.read(&mut [0])).await.unwrap() == 0
    }
}

fn string(body: &mut &[u8]) -> String {
    let end = body.iter().position(|byte| *byte == 0).unwrap();
    let text = std::str::from_utf8(&body[..end]).unwrap().to_owned();
    *body = &body[end + 1..];
    text
}

/// Fields of an ErrorResponse.
pub fn error((tag, body): &Frame) -> Map<char, String> {
    assert_eq!(*tag, b'E', "expected an error, not {}", String::from_utf8_lossy(body));
    let mut body = &body[..];
    let mut fields = Map::new();
    while body[0] != 0 {
        let code = body[0] as char;
        body = &body[1..];
        fields.insert(code, string(&mut body));
    }
    fields
}

pub fn sqlstate(frame: &Frame) -> String {
    error(frame).remove(&'C').unwrap()
}

/// Tags of messages.
pub fn tags(frames: &[Frame]) -> String {
    frames.iter().map(|(tag, _)| *tag as char).collect()
}

/// Names and type OIDs of a RowDescription.
pub fn columns((tag, body): &Frame) -> Vec<(String, u32)> {
    assert_eq!(*tag, b'T', "{}", String::from_utf8_lossy(body));
    let (count, mut body) = body.split_first_chunk().unwrap();
    let column = |_| {
        let name = string(&mut body);
        let oid = u32::from_be_bytes(body[6..10].try_into().unwrap());
        body = &body[18..];
        (name, oid)
    };
    (0..i16::from_be_bytes(*count)).map(column).collect()
}

/// Cells of a DataRow.
pub fn row((tag, body): &Frame) -> Vec<Option<String>> {
    assert_eq!(*tag, b'D', "{}", String::from_utf8_lossy(body));
    let (count, mut body) = body.split_first_chunk().unwrap();
    let cell = |_| {
        let (length, rest) = body.split_first_chunk().unwrap();
        let length = usize::try_from(i32::from_be_bytes(*length)).ok();
        let (cell, rest) = rest.split_at(length.unwrap_or(0));
        body = rest;
        length.map(|_| std::str::from_utf8(cell).unwrap().to_owned())
    };
    (0..i16::from_be_bytes(*count)).map(cell).collect()
}
