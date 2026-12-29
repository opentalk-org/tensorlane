//! Frames between a local actor and its client: a tag, a length, and JSON.
use std::collections::HashSet;
use std::fmt;

use serde::Deserialize;
use serde::de::{self, DeserializeOwned, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::Value;
use serde_json::value::RawValue;
use tl_core::{Map, Result, invalid, runtime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Most bytes of a request or an answer.
const LIMIT: usize = 64 << 20;

pub async fn send(socket: &mut (impl AsyncWriteExt + Unpin), tag: u8, body: &[u8]) -> Result<()> {
    let size = u32::try_from(body.len()).ok().filter(|size| *size as usize <= LIMIT);
    let size = size.ok_or_else(|| invalid("the answer of the actor is too large"))?;
    let mut frame = Vec::with_capacity(5 + body.len());
    frame.push(tag);
    frame.extend(size.to_be_bytes());
    frame.extend(body);
    socket.write_all(&frame).await.map_err(runtime)
}

/// The next frame, or `None` if the client left.
pub async fn receive(socket: &mut (impl AsyncReadExt + Unpin)) -> Result<Option<(u8, Vec<u8>)>> {
    let mut head = [0; 5];
    if socket.read(&mut head[..1]).await.map_err(runtime)? == 0 {
        return Ok(None);
    }
    socket.read_exact(&mut head[1..]).await.map_err(runtime)?;
    let size = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if !(1..=LIMIT).contains(&size) {
        return Err(invalid("a call of an actor has up to 64 MiB"));
    }
    let mut body = vec![0; size];
    socket.read_exact(&mut body).await.map_err(runtime)?;
    Ok(Some((head[0], body)))
}

#[derive(Deserialize)]
pub struct Call(pub u64, pub String, pub Vec<Box<RawValue>>, pub Map<String, Box<RawValue>>);

/// The same with the name of a parameter whose values follow.
#[derive(Deserialize)]
pub struct Streamed(pub u64, pub String, pub Vec<Box<RawValue>>, pub Map<String, Box<RawValue>>, pub String);

/// JSON that means the same to everybody: no name twice, and no number that a float cannot hold.
struct Exact;

impl<'de> Deserialize<'de> for Exact {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for Exact {
    type Value = Self;

    fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("JSON")
    }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Self, E> {
        Ok(self)
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self, E> {
        Ok(self)
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self, E> {
        Ok(self)
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self, E> {
        Ok(self)
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> std::result::Result<Self, E> {
        if value.is_finite() { Ok(self) } else { Err(E::custom("a number is too large")) }
    }
    fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self, E> {
        Ok(self)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> std::result::Result<Self, A::Error> {
        while items.next_element::<Self>()?.is_some() {}
        Ok(self)
    }
    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> std::result::Result<Self, A::Error> {
        let mut names = HashSet::new();
        while let Some(name) = entries.next_key::<String>()? {
            entries.next_value::<Self>()?;
            if !names.insert(name) {
                return Err(de::Error::custom("an object has the same name twice"));
            }
        }
        Ok(self)
    }
}

/// A call, or anything else that a client sends.
pub fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    let wrong = |error| invalid(format!("a call that an actor cannot take: {error}"));
    serde_json::from_slice::<Exact>(body).map_err(wrong)?;
    serde_json::from_slice(body).map_err(wrong)
}

/// One value of an argument that comes in parts.
pub fn value(body: &[u8]) -> Result<Vec<u8>> {
    let (value,): (Box<RawValue>,) = parse(body)?;
    Ok(value.get().as_bytes().to_vec())
}

pub fn json<const N: usize>(values: [&Value; N]) -> Result<Vec<u8>> {
    serde_json::to_vec(&values[..]).map_err(runtime)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arguments_that_would_lose_something_are_refused() {
        assert!(parse::<Call>(br#"[0,"f",[{"a":[1.5,null,"x"]}],{"b":-1}]"#).is_ok());
        for bad in ["NaN", "-Infinity", "[1e309]", r#"{"a":1,"a":2}"#, r#"{"a":1,"\u0061":2}"#] {
            assert!(parse::<Call>(format!(r#"[0,"f",[{bad}],{{}}]"#).as_bytes()).is_err(), "{bad}");
        }
        assert!(parse::<Call>(br#"[0,"f",[],{"a":1,"a":2}]"#).is_err());
    }

    #[test]
    fn a_value_comes_alone() {
        assert_eq!(value(br#"[{"a": 1}]"#).unwrap(), br#"{"a": 1}"#);
        for bad in ["1", "[]", "[1,2]", "[NaN]"] {
            assert!(value(bad.as_bytes()).is_err(), "{bad}");
        }
    }
}
