//! Serde serializer behind `encode_cbor` and `encode_cbor_compact`.
use serde::ser::{
    Serialize, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant, SerializeTuple,
    SerializeTupleStruct, SerializeTupleVariant, Serializer,
};

use super::{
    ARRAY, BIGNUM, BYTES, FALSE, FLOAT, Failure, MAP, NEGATIVE, NULL, TAG, TEXT, TRUE, UINT, UNDEFINED, head,
};

type Result<T> = std::result::Result<T, Failure>;

pub(super) fn encode(value: &impl Serialize, compact: bool) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    value.serialize(Encoder { out: &mut out, compact, byte: &mut None })?;
    Ok(out)
}

struct Encoder<'a> {
    out: &'a mut Vec<u8>,
    compact: bool,
    /// Set when the value is a single `u8`, so that a sequence of them becomes a byte string.
    byte: &'a mut Option<u8>,
}

impl Encoder<'_> {
    /// Encode what an option or a newtype holds. Its reader does not look for a bare `u8`.
    fn inner<T: Serialize + ?Sized>(self, value: &T) -> Result<()> {
        value.serialize(Encoder { byte: &mut None, out: self.out, compact: self.compact })
    }

    fn variant(&mut self, index: u32, name: &str) {
        if self.compact {
            head(self.out, UINT, index.into());
        } else {
            text(self.out, name);
        }
    }
}

fn text(out: &mut Vec<u8>, value: &str) {
    head(out, TEXT, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

macro_rules! unsigned {
    ($($method:ident: $ty:ty),*) => {$(
        fn $method(self, value: $ty) -> Result<()> {
            head(self.out, UINT, value.into());
            Ok(())
        }
    )*};
}
macro_rules! signed {
    ($($method:ident: $ty:ty),*) => {$(
        fn $method(self, value: $ty) -> Result<()> {
            let value = i64::from(value);
            let (major, value) = if value < 0 { (NEGATIVE, !value) } else { (UINT, value) };
            head(self.out, major, value as u64);
            Ok(())
        }
    )*};
}

impl<'a> Serializer for Encoder<'a> {
    type Ok = ();
    type Error = Failure;
    type SerializeSeq = Items<'a>;
    type SerializeTuple = Items<'a>;
    type SerializeTupleStruct = Items<'a>;
    type SerializeTupleVariant = Items<'a>;
    type SerializeMap = Entries<'a>;
    type SerializeStruct = Entries<'a>;
    type SerializeStructVariant = Entries<'a>;

    unsigned!(serialize_u16: u16, serialize_u32: u32, serialize_u64: u64);
    signed!(serialize_i8: i8, serialize_i16: i16, serialize_i32: i32, serialize_i64: i64);

    fn serialize_u8(self, value: u8) -> Result<()> {
        *self.byte = Some(value);
        self.serialize_u64(value.into())
    }
    fn serialize_u128(self, value: u128) -> Result<()> {
        if let Ok(value) = u64::try_from(value) {
            return self.serialize_u64(value);
        }
        head(self.out, TAG, BIGNUM);
        self.serialize_bytes(&value.to_be_bytes()[value.leading_zeros() as usize / 8..])
    }
    fn serialize_bool(self, value: bool) -> Result<()> {
        self.out.push(if value { TRUE } else { FALSE });
        Ok(())
    }
    fn serialize_f32(self, value: f32) -> Result<()> {
        self.serialize_f64(value.into())
    }
    fn serialize_f64(self, value: f64) -> Result<()> {
        self.out.push(FLOAT);
        self.out.extend_from_slice(&value.to_be_bytes());
        Ok(())
    }
    fn serialize_char(self, value: char) -> Result<()> {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }
    fn serialize_str(self, value: &str) -> Result<()> {
        text(self.out, value);
        Ok(())
    }
    fn serialize_bytes(self, value: &[u8]) -> Result<()> {
        head(self.out, BYTES, value.len() as u64);
        self.out.extend_from_slice(value);
        Ok(())
    }
    fn serialize_none(self) -> Result<()> {
        self.out.push(NULL);
        Ok(())
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<()> {
        self.inner(value)
    }
    fn serialize_unit(self) -> Result<()> {
        self.serialize_none()
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<()> {
        self.serialize_none()
    }
    fn serialize_unit_variant(mut self, _: &'static str, index: u32, name: &'static str) -> Result<()> {
        self.variant(index, name);
        Ok(())
    }
    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _: &'static str, value: &T) -> Result<()> {
        self.inner(value)
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        mut self,
        _: &'static str,
        index: u32,
        name: &'static str,
        value: &T,
    ) -> Result<()> {
        head(self.out, MAP, 1);
        self.variant(index, name);
        self.inner(value)
    }
    fn serialize_seq(self, _: Option<usize>) -> Result<Items<'a>> {
        Ok(Items { out: self.out, compact: self.compact, data: Vec::new(), plain: true, len: 0 })
    }
    fn serialize_tuple(self, len: usize) -> Result<Items<'a>> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_struct(self, _: &'static str, len: usize) -> Result<Items<'a>> {
        self.serialize_seq(Some(len))
    }
    fn serialize_tuple_variant(
        mut self,
        _: &'static str,
        index: u32,
        name: &'static str,
        len: usize,
    ) -> Result<Items<'a>> {
        head(self.out, MAP, 1);
        self.variant(index, name);
        self.serialize_seq(Some(len))
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Entries<'a>> {
        Ok(Entries {
            out: self.out,
            compact: self.compact,
            positional: false,
            entries: Vec::new(),
            key: Vec::new(),
        })
    }
    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Entries<'a>> {
        let positional = self.compact;
        Ok(Entries { positional, ..self.serialize_map(None)? })
    }
    fn serialize_struct_variant(
        mut self,
        type_name: &'static str,
        index: u32,
        name: &'static str,
        len: usize,
    ) -> Result<Entries<'a>> {
        head(self.out, MAP, 1);
        self.variant(index, name);
        self.serialize_struct(type_name, len)
    }
}

struct Items<'a> {
    out: &'a mut Vec<u8>,
    compact: bool,
    /// The encoded items, or their plain values while all of them are `u8`.
    data: Vec<u8>,
    plain: bool,
    len: u64,
}

impl SerializeSeq for Items<'_> {
    type Ok = ();
    type Error = Failure;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        let (start, mut byte) = (self.data.len(), None);
        value.serialize(Encoder { out: &mut self.data, compact: self.compact, byte: &mut byte })?;
        match byte {
            _ if !self.plain => {}
            Some(byte) => {
                self.data.truncate(start);
                self.data.push(byte);
            }
            None => {
                let item = self.data.split_off(start);
                for byte in std::mem::take(&mut self.data) {
                    head(&mut self.data, UINT, byte.into());
                }
                self.data.extend_from_slice(&item);
                self.plain = false;
            }
        }
        self.len += 1;
        Ok(())
    }
    fn end(self) -> Result<()> {
        head(self.out, if self.plain && self.len > 0 { BYTES } else { ARRAY }, self.len);
        self.out.extend_from_slice(&self.data);
        Ok(())
    }
}
impl SerializeTuple for Items<'_> {
    type Ok = ();
    type Error = Failure;
    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<()> {
        SerializeSeq::end(self)
    }
}
impl SerializeTupleStruct for Items<'_> {
    type Ok = ();
    type Error = Failure;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<()> {
        SerializeSeq::end(self)
    }
}
impl SerializeTupleVariant for Items<'_> {
    type Ok = ();
    type Error = Failure;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        SerializeSeq::serialize_element(self, value)
    }
    fn end(self) -> Result<()> {
        SerializeSeq::end(self)
    }
}

/// Encoded keys and values, sorted before they are written. Positional structs keep only the values.
struct Entries<'a> {
    out: &'a mut Vec<u8>,
    compact: bool,
    positional: bool,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    key: Vec<u8>,
}

impl SerializeMap for Entries<'_> {
    type Ok = ();
    type Error = Failure;
    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<()> {
        self.key = encode(&key, self.compact)?;
        Ok(())
    }
    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        let value = encode(&value, self.compact)?;
        self.entries.push((std::mem::take(&mut self.key), value));
        Ok(())
    }
    fn end(mut self) -> Result<()> {
        if self.positional {
            head(self.out, ARRAY, self.entries.len() as u64);
        } else {
            self.entries.sort_unstable();
            head(self.out, MAP, self.entries.len() as u64);
        }
        for (key, value) in self.entries {
            self.out.extend_from_slice(&key);
            self.out.extend_from_slice(&value);
        }
        Ok(())
    }
}
impl SerializeStruct for Entries<'_> {
    type Ok = ();
    type Error = Failure;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<()> {
        if !self.positional {
            text(&mut self.key, key);
        }
        self.serialize_value(value)
    }
    fn skip_field(&mut self, _: &'static str) -> Result<()> {
        if self.positional {
            self.entries.push((Vec::new(), vec![UNDEFINED]));
        }
        Ok(())
    }
    fn end(self) -> Result<()> {
        SerializeMap::end(self)
    }
}
impl SerializeStructVariant for Entries<'_> {
    type Ok = ();
    type Error = Failure;
    fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result<()> {
        SerializeStruct::serialize_field(self, key, value)
    }
    fn skip_field(&mut self, key: &'static str) -> Result<()> {
        SerializeStruct::skip_field(self, key)
    }
    fn end(self) -> Result<()> {
        SerializeMap::end(self)
    }
}
