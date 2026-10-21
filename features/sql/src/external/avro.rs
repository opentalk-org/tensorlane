//! A reader for Avro object container files, enough for Iceberg manifest lists and
//! manifests: every schema type, the `null`, `deflate`, `snappy` and `zstandard` codecs.
//! Records decode to JSON objects keyed by field name.

use std::io::Read;

use fg_core::{Error, Result};
use serde_json::{Map, Value};

fn bad(msg: impl std::fmt::Display) -> Error {
    Error::Sql(format!("avro: {msg}"))
}

struct Cursor<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.at.checked_add(n).filter(|e| *e <= self.buf.len());
        let end = end.ok_or_else(|| bad("unexpected end of data"))?;
        let s = &self.buf[self.at..end];
        self.at = end;
        Ok(s)
    }

    fn long(&mut self) -> Result<i64> {
        let mut v: u64 = 0;
        let mut shift = 0;
        loop {
            let b = self.take(1)?[0];
            v |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                return Err(bad("varint too long"));
            }
        }
        Ok(((v >> 1) as i64) ^ -((v & 1) as i64))
    }

    fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.long()?;
        self.take(usize::try_from(n).map_err(|_| bad("negative length"))?)
    }

    fn string(&mut self) -> Result<String> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(bad)
    }

    fn done(&self) -> bool {
        self.at >= self.buf.len()
    }
}

/// Named types seen so far, for schemas that refer to a record by name.
#[derive(Default)]
struct Names(Vec<(String, Value)>);

impl Names {
    fn register(&mut self, schema: &Value) {
        if let Some(name) = schema.get("name").and_then(Value::as_str)
            && matches!(
                schema.get("type").and_then(Value::as_str),
                Some("record" | "enum" | "fixed")
            )
        {
            self.0.push((name.to_string(), schema.clone()));
            if let Some(ns) = schema.get("namespace").and_then(Value::as_str) {
                self.0.push((format!("{ns}.{name}"), schema.clone()));
            }
        }
    }

    fn get(&self, name: &str) -> Option<Value> {
        let short = name.rsplit('.').next().unwrap_or(name);
        self.0
            .iter()
            .rev()
            .find(|(n, _)| n == name || n == short)
            .map(|(_, s)| s.clone())
    }
}

fn decode(c: &mut Cursor<'_>, schema: &Value, names: &mut Names) -> Result<Value> {
    match schema {
        Value::String(t) => decode_named(c, t, schema, names),
        Value::Array(branches) => {
            let i = usize::try_from(c.long()?).map_err(|_| bad("bad union index"))?;
            let branch = branches
                .get(i)
                .ok_or_else(|| bad("union index out of range"))?;
            decode(c, branch, names)
        }
        Value::Object(o) => {
            let t = o.get("type").ok_or_else(|| bad("schema without a type"))?;
            match t.as_str() {
                Some("record") => {
                    names.register(schema);
                    let mut out = Map::new();
                    let fields = o
                        .get("fields")
                        .and_then(Value::as_array)
                        .ok_or_else(|| bad("record without fields"))?;
                    for f in fields {
                        let name = f
                            .get("name")
                            .and_then(Value::as_str)
                            .ok_or_else(|| bad("field without a name"))?;
                        let ft = f.get("type").ok_or_else(|| bad("field without a type"))?;
                        out.insert(name.to_string(), decode(c, ft, names)?);
                    }
                    Ok(Value::Object(out))
                }
                Some("array") => {
                    let items = o.get("items").ok_or_else(|| bad("array without items"))?;
                    let mut out = Vec::new();
                    loop {
                        let mut n = c.long()?;
                        if n == 0 {
                            break;
                        }
                        if n < 0 {
                            n = -n;
                            c.long()?;
                        }
                        for _ in 0..n {
                            out.push(decode(c, items, names)?);
                        }
                    }
                    Ok(Value::Array(out))
                }
                Some("map") => {
                    let values = o.get("values").ok_or_else(|| bad("map without values"))?;
                    let mut out = Map::new();
                    loop {
                        let mut n = c.long()?;
                        if n == 0 {
                            break;
                        }
                        if n < 0 {
                            n = -n;
                            c.long()?;
                        }
                        for _ in 0..n {
                            let k = c.string()?;
                            out.insert(k, decode(c, values, names)?);
                        }
                    }
                    Ok(Value::Object(out))
                }
                Some("enum") => {
                    names.register(schema);
                    let i = usize::try_from(c.long()?).map_err(|_| bad("bad enum index"))?;
                    let symbols = o.get("symbols").and_then(Value::as_array);
                    symbols
                        .and_then(|s| s.get(i))
                        .cloned()
                        .ok_or_else(|| bad("enum index out of range"))
                }
                Some("fixed") => {
                    names.register(schema);
                    let size = o.get("size").and_then(Value::as_u64).unwrap_or(0) as usize;
                    Ok(Value::String(hex(c.take(size)?)))
                }
                Some(other) => decode_named(c, other, schema, names),
                None => decode(c, t, names),
            }
        }
        _ => Err(bad(format!("unsupported schema {schema}"))),
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn decode_named(c: &mut Cursor<'_>, t: &str, _schema: &Value, names: &mut Names) -> Result<Value> {
    Ok(match t {
        "null" => Value::Null,
        "boolean" => Value::Bool(c.take(1)?[0] != 0),
        "int" | "long" => Value::from(c.long()?),
        "float" => {
            let b: [u8; 4] = c.take(4)?.try_into().unwrap();
            Value::from(f64::from(f32::from_le_bytes(b)))
        }
        "double" => {
            let b: [u8; 8] = c.take(8)?.try_into().unwrap();
            Value::from(f64::from_le_bytes(b))
        }
        "bytes" => Value::String(hex(c.bytes()?)),
        "string" => Value::String(c.string()?),
        other => {
            let named = names
                .get(other)
                .ok_or_else(|| bad(format!("unknown type {other}")))?;
            return decode(c, &named, names);
        }
    })
}

fn decompress(codec: &str, data: &[u8]) -> Result<Vec<u8>> {
    match codec {
        "null" => Ok(data.to_vec()),
        "deflate" => {
            let mut out = Vec::new();
            flate2::read::DeflateDecoder::new(data)
                .read_to_end(&mut out)
                .map_err(bad)?;
            Ok(out)
        }
        "snappy" => {
            // The last 4 bytes are a CRC32 of the uncompressed data.
            let body = data
                .get(..data.len().saturating_sub(4))
                .ok_or_else(|| bad("short snappy block"))?;
            snap::raw::Decoder::new().decompress_vec(body).map_err(bad)
        }
        "zstandard" => zstd::stream::decode_all(data).map_err(bad),
        other => Err(bad(format!("unsupported codec {other}"))),
    }
}

/// Every record of an object container file.
pub fn read_container(data: &[u8]) -> Result<Vec<Value>> {
    let mut c = Cursor { buf: data, at: 0 };
    if c.take(4)? != b"Obj\x01" {
        return Err(bad("not an Avro object container file"));
    }
    let mut meta = Map::new();
    loop {
        let mut n = c.long()?;
        if n == 0 {
            break;
        }
        if n < 0 {
            n = -n;
            c.long()?;
        }
        for _ in 0..n {
            let k = c.string()?;
            let v = c.bytes()?;
            meta.insert(k, Value::String(String::from_utf8_lossy(v).into_owned()));
        }
    }
    let schema: Value = serde_json::from_str(
        meta.get("avro.schema")
            .and_then(Value::as_str)
            .ok_or_else(|| bad("no avro.schema"))?,
    )
    .map_err(bad)?;
    let codec = meta
        .get("avro.codec")
        .and_then(Value::as_str)
        .unwrap_or("null")
        .to_string();
    let sync = c.take(16)?.to_vec();
    let mut out = Vec::new();
    let mut names = Names::default();
    while !c.done() {
        let count = c.long()?;
        let size = usize::try_from(c.long()?).map_err(|_| bad("negative block size"))?;
        let block = decompress(&codec, c.take(size)?)?;
        let mut bc = Cursor { buf: &block, at: 0 };
        for _ in 0..count {
            out.push(decode(&mut bc, &schema, &mut names)?);
        }
        if c.take(16)? != sync.as_slice() {
            return Err(bad("sync marker mismatch"));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zigzag(v: i64, out: &mut Vec<u8>) {
        let mut u = ((v << 1) ^ (v >> 63)) as u64;
        loop {
            let b = (u & 0x7f) as u8;
            u >>= 7;
            if u == 0 {
                out.push(b);
                break;
            }
            out.push(b | 0x80);
        }
    }

    fn string(s: &str, out: &mut Vec<u8>) {
        zigzag(s.len() as i64, out);
        out.extend_from_slice(s.as_bytes());
    }

    #[test]
    fn reads_records_with_unions_and_arrays() {
        let schema = r#"{"type":"record","name":"r","fields":[
            {"name":"path","type":"string"},
            {"name":"n","type":["null","long"]},
            {"name":"xs","type":{"type":"array","items":"int"}}]}"#;
        let mut f = b"Obj\x01".to_vec();
        zigzag(1, &mut f);
        string("avro.schema", &mut f);
        string(schema, &mut f);
        zigzag(0, &mut f);
        let sync = [7u8; 16];
        f.extend_from_slice(&sync);
        let mut block = Vec::new();
        string("a.parquet", &mut block);
        zigzag(1, &mut block);
        zigzag(42, &mut block);
        zigzag(2, &mut block);
        zigzag(1, &mut block);
        zigzag(-3, &mut block);
        zigzag(0, &mut block);
        zigzag(1, &mut f);
        zigzag(block.len() as i64, &mut f);
        f.extend_from_slice(&block);
        f.extend_from_slice(&sync);
        let rows = read_container(&f).unwrap();
        assert_eq!(
            rows,
            vec![serde_json::json!({"path": "a.parquet", "n": 42, "xs": [1, -3]})]
        );
    }
}
