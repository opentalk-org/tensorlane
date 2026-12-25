//! Values as JSON carries them. NaN, infinities and integers beyond 2^53 are
//! text on the wire, and the column's type restores them. Bytes are hex in
//! answers and base64 in edits.
use crate::error::{Error, Kind, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, IntoDeserializer, Visitor, value::MapDeserializer, value::SeqDeserializer},
    ser::{self, SerializeMap},
};
use serde_json::Value;

/// A column's type as `sql` answers it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum Type {
    /// Such as `Int64`, `Utf8`, `Bytes` or `File`.
    Plain(String),
    Nested(Nested),
    Other(Value),
}
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub enum Nested {
    List(Box<Type>),
    Struct(Vec<Column>),
}
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub of: Type,
}

/// A file a project stores apart from the row. Its text is its address.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct FileRef(Vec<u8>);

impl FileRef {
    pub(crate) fn new(descriptor: Vec<u8>) -> Self {
        FileRef(descriptor)
    }
    pub(crate) fn descriptor(&self) -> &[u8] {
        &self.0
    }
}
impl std::fmt::Display for FileRef {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|byte| write!(out, "{byte:02x}"))
    }
}
impl std::str::FromStr for FileRef {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        unhex(text)
            .map(FileRef)
            .ok_or_else(|| Error::new(Kind::Definition, "expected the address of a stored file"))
    }
}

/// A value of a `blob` column. A small file may be in the row itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum File {
    Inline(Vec<u8>),
    Stored(FileRef),
}
impl From<FileRef> for File {
    fn from(file: FileRef) -> Self {
        File::Stored(file)
    }
}
impl Serialize for File {
    fn serialize<S: Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            File::Inline(bytes) => to.serialize_str(&STANDARD.encode(bytes)),
            File::Stored(file) => {
                let mut map = to.serialize_map(Some(1))?;
                map.serialize_entry("file", &file.to_string())?;
                map.end()
            }
        }
    }
}
impl<'de> Deserialize<'de> for File {
    fn deserialize<D: Deserializer<'de>>(from: D) -> std::result::Result<Self, D::Error> {
        struct Read;
        impl<'de> Visitor<'de> for Read {
            type Value = File;
            fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                out.write_str("bytes or a stored file")
            }
            fn visit_byte_buf<E: de::Error>(self, bytes: Vec<u8>) -> std::result::Result<File, E> {
                Ok(File::Inline(bytes))
            }
            fn visit_str<E: de::Error>(self, text: &str) -> std::result::Result<File, E> {
                text.parse().map(File::Stored).map_err(E::custom)
            }
            /// One column may hold small files in the row and large ones apart.
            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> std::result::Result<File, A::Error> {
                let mut found = None;
                while let Some((_, value)) = map.next_entry::<String, Option<File>>()? {
                    found = found.or(value);
                }
                found.ok_or_else(|| de::Error::custom("neither bytes nor a stored file"))
            }
        }
        from.deserialize_byte_buf(Read)
    }
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let pair = |at: usize| u8::from_str_radix(text.get(at..at + 2)?, 16).ok();
    text.len().is_multiple_of(2).then(|| (0..text.len()).step_by(2).map(pair).collect())?
}

/// One value with its type, which says how to read it.
pub(crate) struct Cell<'a>(pub &'a Type, pub Value);

impl<'a> Cell<'a> {
    /// The bytes of a `Bytes` column. A stored file stays the text of its address.
    fn bytes(&self) -> Option<Vec<u8>> {
        match (self.0, &self.1) {
            (Type::Plain(name), Value::String(text)) if name == "Bytes" => unhex(text),
            _ => None,
        }
    }
}
impl<'de> IntoDeserializer<'de, serde_json::Error> for Cell<'_> {
    type Deserializer = Self;
    fn into_deserializer(self) -> Self {
        self
    }
}
impl<'de> Deserializer<'de> for Cell<'_> {
    type Error = serde_json::Error;

    fn deserialize_any<V: Visitor<'de>>(self, to: V) -> serde_json::Result<V::Value> {
        match (self.0, self.1) {
            (Type::Plain(name), Value::String(text)) => match name.as_str() {
                "Int64" => to.visit_i64(text.parse().map_err(de::Error::custom)?),
                "UInt64" => to.visit_u64(text.parse().map_err(de::Error::custom)?),
                "Float16" | "Float32" | "Float64" => to.visit_f64(text.parse().map_err(de::Error::custom)?),
                _ => to.visit_string(text),
            },
            (Type::Nested(Nested::List(of)), Value::Array(values)) => {
                to.visit_seq(SeqDeserializer::new(values.into_iter().map(|value| Cell(of, value))))
            }
            (Type::Nested(Nested::Struct(columns)), Value::Object(mut row)) => {
                let cells =
                    columns.iter().filter_map(|c| Some((c.name.as_str(), Cell(&c.of, row.remove(&c.name)?))));
                to.visit_map(MapDeserializer::new(cells))
            }
            (_, value) => value.deserialize_any(to),
        }
    }
    fn deserialize_option<V: Visitor<'de>>(self, to: V) -> serde_json::Result<V::Value> {
        if self.1.is_null() { to.visit_none() } else { to.visit_some(self) }
    }
    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        to: V,
    ) -> serde_json::Result<V::Value> {
        to.visit_newtype_struct(self)
    }
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        to: V,
    ) -> serde_json::Result<V::Value> {
        self.1.deserialize_enum(name, variants, to)
    }
    fn deserialize_byte_buf<V: Visitor<'de>>(self, to: V) -> serde_json::Result<V::Value> {
        match self.bytes() {
            Some(bytes) => to.visit_byte_buf(bytes),
            None => self.deserialize_any(to),
        }
    }
    fn deserialize_bytes<V: Visitor<'de>>(self, to: V) -> serde_json::Result<V::Value> {
        self.deserialize_byte_buf(to)
    }
    /// `Vec<u8>` reads bytes as a list of numbers.
    fn deserialize_seq<V: Visitor<'de>>(self, to: V) -> serde_json::Result<V::Value> {
        match self.bytes() {
            Some(bytes) => to.visit_seq(SeqDeserializer::new(bytes.into_iter())),
            None => self.deserialize_any(to),
        }
    }
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string unit unit_struct
        tuple tuple_struct map struct identifier ignored_any
    }
}

/// A value whose NaN and infinities are kept as text for a row, or refused
/// for an actor, whose method would get something else.
pub(crate) struct Exact<'a, T: ?Sized> {
    pub value: &'a T,
    pub refuse: bool,
}
impl<T: Serialize + ?Sized> Serialize for Exact<'_, T> {
    fn serialize<S: Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
        self.value.serialize(Exactly { to, refuse: self.refuse })
    }
}
struct Exactly<S> {
    to: S,
    refuse: bool,
}

macro_rules! pass {
    ($($name:ident($($arg:ident: $kind:ty),*);)*) => {
        $(fn $name(self, $($arg: $kind),*) -> std::result::Result<S::Ok, S::Error> { self.to.$name($($arg),*) })*
    };
}
macro_rules! open {
    ($($name:ident($($arg:ident: $kind:ty),*) -> $part:ident;)*) => {
        $(fn $name(self, $($arg: $kind),*) -> std::result::Result<Self::$part, S::Error> {
            Ok(Exactly { refuse: self.refuse, to: self.to.$name($($arg),*)? })
        })*
    };
}
macro_rules! part {
    ($($part:ident: $($name:ident($($key:ident: $kind:ty)?)),*;)*) => {
        $(impl<S: ser::$part> ser::$part for Exactly<S> {
            type Ok = S::Ok;
            type Error = S::Error;
            $(fn $name<T: Serialize + ?Sized>(&mut self, $($key: $kind,)? value: &T) -> std::result::Result<(), S::Error> {
                self.to.$name($($key,)? &Exact { value, refuse: self.refuse })
            })*
            fn end(self) -> std::result::Result<S::Ok, S::Error> { self.to.end() }
        })*
    };
}
part! {
    SerializeSeq: serialize_element();
    SerializeTuple: serialize_element();
    SerializeTupleStruct: serialize_field();
    SerializeTupleVariant: serialize_field();
    SerializeMap: serialize_key(), serialize_value();
    SerializeStruct: serialize_field(key: &'static str);
    SerializeStructVariant: serialize_field(key: &'static str);
}
impl<S: Serializer> Serializer for Exactly<S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Exactly<S::SerializeSeq>;
    type SerializeTuple = Exactly<S::SerializeTuple>;
    type SerializeTupleStruct = Exactly<S::SerializeTupleStruct>;
    type SerializeTupleVariant = Exactly<S::SerializeTupleVariant>;
    type SerializeMap = Exactly<S::SerializeMap>;
    type SerializeStruct = Exactly<S::SerializeStruct>;
    type SerializeStructVariant = Exactly<S::SerializeStructVariant>;

    fn serialize_f64(self, value: f64) -> std::result::Result<S::Ok, S::Error> {
        if value.is_finite() {
            return self.to.serialize_f64(value);
        }
        if self.refuse {
            return Err(ser::Error::custom("an actor takes no NaN or infinity"));
        }
        let text = if value.is_nan() {
            "NaN"
        } else if value > 0.0 {
            "Infinity"
        } else {
            "-Infinity"
        };
        self.to.serialize_str(text)
    }
    fn serialize_f32(self, value: f32) -> std::result::Result<S::Ok, S::Error> {
        if value.is_finite() { self.to.serialize_f32(value) } else { self.serialize_f64(value.into()) }
    }
    pass! {
        serialize_bool(v: bool); serialize_i8(v: i8); serialize_i16(v: i16); serialize_i32(v: i32); serialize_i64(v: i64);
        serialize_u8(v: u8); serialize_u16(v: u16); serialize_u32(v: u32); serialize_u64(v: u64);
        serialize_char(v: char); serialize_str(v: &str); serialize_none(); serialize_unit();
        serialize_unit_struct(name: &'static str);
        serialize_unit_variant(name: &'static str, index: u32, variant: &'static str);
    }
    open! {
        serialize_seq(len: Option<usize>) -> SerializeSeq;
        serialize_tuple(len: usize) -> SerializeTuple;
        serialize_tuple_struct(name: &'static str, len: usize) -> SerializeTupleStruct;
        serialize_tuple_variant(name: &'static str, index: u32, variant: &'static str, len: usize) -> SerializeTupleVariant;
        serialize_map(len: Option<usize>) -> SerializeMap;
        serialize_struct(name: &'static str, len: usize) -> SerializeStruct;
        serialize_struct_variant(name: &'static str, index: u32, variant: &'static str, len: usize) -> SerializeStructVariant;
    }
    fn serialize_bytes(self, bytes: &[u8]) -> std::result::Result<S::Ok, S::Error> {
        if self.refuse {
            return Err(ser::Error::custom("an actor takes no bytes"));
        }
        self.to.serialize_str(&STANDARD.encode(bytes))
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> std::result::Result<S::Ok, S::Error> {
        self.to.serialize_some(&Exact { value, refuse: self.refuse })
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.to.serialize_newtype_struct(name, &Exact { value, refuse: self.refuse })
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        value: &T,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.to.serialize_newtype_variant(name, index, variant, &Exact { value, refuse: self.refuse })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_keep_what_json_cannot_hold() {
        #[derive(Debug, PartialEq, Deserialize)]
        struct Row {
            big: i64,
            rate: f64,
            raw: Vec<u8>,
            small: File,
            large: Option<File>,
            mixed: File,
            list: Vec<u64>,
            none: Option<String>,
        }
        let columns = r#"[{"name":"big","type":"Int64"},{"name":"rate","type":"Float64"},{"name":"raw","type":"Bytes"},
            {"name":"small","type":"Bytes"},{"name":"large","type":"File"},{"name":"list","type":{"List":"UInt64"}},
            {"name":"mixed","type":{"Struct":[{"name":"inline","type":"Bytes"},{"name":"descriptor","type":"File"}]}},
            {"name":"none","type":"Utf8"}]"#;
        let kind = Type::Nested(Nested::Struct(serde_json::from_str(columns).unwrap()));
        let row = r#"{"big":"9007199254740993","rate":"-Infinity","raw":"01ff","small":"02","large":"0a0b",
            "mixed":{"inline":null,"descriptor":"0c"},"list":["18446744073709551615",1],"none":null}"#;
        let row = Row::deserialize(Cell(&kind, serde_json::from_str(row).unwrap())).unwrap();
        let stored = |byte: &[u8]| File::Stored(FileRef(byte.to_vec()));
        assert_eq!((row.big, row.rate, row.raw), (9007199254740993, f64::NEG_INFINITY, vec![1, 255]));
        assert_eq!(
            (row.small, row.large, row.mixed),
            (File::Inline(vec![2]), Some(stored(&[10, 11])), stored(&[12]))
        );
        assert_eq!((row.list, row.none), (vec![u64::MAX, 1], None));
    }

    #[test]
    fn rows_keep_nan_and_actors_refuse_it() {
        let value = (Some(f64::NAN), vec![f32::INFINITY, 1.5], File::Inline(vec![1, 2]));
        assert_eq!(
            serde_json::to_string(&Exact { value: &value, refuse: false }).unwrap(),
            r#"["NaN",["Infinity",1.5],"AQI="]"#
        );
        assert!(serde_json::to_string(&Exact { value: &value, refuse: true }).is_err());
    }
}
