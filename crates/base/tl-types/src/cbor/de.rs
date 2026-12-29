//! Serde deserializer behind `decode_cbor` and `decode_cbor_compact`. The shape on the wire says which form it is.
use serde::de::{
    DeserializeOwned, DeserializeSeed, Deserializer, EnumAccess, Error, MapAccess, SeqAccess, Unexpected,
    VariantAccess, Visitor,
};
use serde::forward_to_deserialize_any;

use super::{
    ARRAY, BIGNUM, BYTES, FALSE, FLOAT, Failure, MAP, NEGATIVE, NULL, TAG, TEXT, TRUE, UINT, UNDEFINED,
};

type Result<T> = std::result::Result<T, Failure>;

/// Deeper values are malformed and would exhaust the stack.
const MAX_DEPTH: u32 = 128;

pub(super) fn decode<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    let mut decoder = Decoder { data, depth: 0 };
    let value = T::deserialize(&mut decoder)?;
    if decoder.data.is_empty() { Ok(value) } else { Err(Failure("trailing bytes".into())) }
}

struct Decoder<'de> {
    data: &'de [u8],
    depth: u32,
}

enum Item<'de> {
    Uint(u64),
    Negative(i64),
    Big(u128),
    Bytes(&'de [u8]),
    Text(&'de str),
    Array(usize),
    Map(usize),
    Bool(bool),
    Null,
    Float(f64),
}

impl<'de> Decoder<'de> {
    fn take(&mut self, len: u64) -> Result<&'de [u8]> {
        let split = usize::try_from(len).ok().and_then(|len| self.data.split_at_checked(len));
        let (taken, rest) = split.ok_or_else(|| Failure("truncated".into()))?;
        self.data = rest;
        Ok(taken)
    }

    fn number(&mut self, len: u64) -> Result<u64> {
        Ok(self.take(len)?.iter().fold(0, |value, &byte| value << 8 | u64::from(byte)))
    }

    fn item(&mut self) -> Result<Item<'de>> {
        let first = self.take(1)?[0];
        match first {
            FALSE | TRUE => return Ok(Item::Bool(first == TRUE)),
            NULL => return Ok(Item::Null),
            FLOAT => return Ok(Item::Float(f64::from_bits(self.number(8)?))),
            _ => {}
        }
        let value = match first & 31 {
            info @ 0..=23 => info.into(),
            info @ 24..=27 => self.number(1 << (info - 24))?,
            _ => return Err(Failure(format!("unsupported head {first:#04x}"))),
        };
        // Every item takes at least a byte, so a longer count is truncated input.
        let count = |scale: u64| match usize::try_from(value) {
            Ok(count) if value.saturating_mul(scale) <= self.data.len() as u64 => Ok(count),
            _ => Err(Failure("truncated".into())),
        };
        Ok(match first >> 5 {
            UINT => Item::Uint(value),
            NEGATIVE => match i64::try_from(value) {
                Ok(value) => Item::Negative(!value),
                Err(_) => return Err(Failure("integer below i64".into())),
            },
            BYTES => Item::Bytes(self.take(value)?),
            TEXT => Item::Text(std::str::from_utf8(self.take(value)?).map_err(Failure::custom)?),
            ARRAY => Item::Array(count(1)?),
            MAP => Item::Map(count(2)?),
            // Tags can be nested like containers.
            TAG if value == BIGNUM => match self.nested(Self::item)? {
                Item::Bytes(big) if big.len() <= 16 => {
                    Item::Big(big.iter().fold(0, |value, &byte| value << 8 | u128::from(byte)))
                }
                _ => return Err(Failure("unsupported bignum".into())),
            },
            _ => return Err(Failure(format!("unsupported head {first:#04x}"))),
        })
    }

    fn nested<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.depth == MAX_DEPTH {
            return Err(Failure("nested too deeply".into()));
        }
        self.depth += 1;
        let value = read(self);
        self.depth -= 1;
        value
    }

    fn visit<V: Visitor<'de>>(&mut self, item: Item<'de>, visitor: V) -> Result<V::Value> {
        match item {
            Item::Uint(value) => visitor.visit_u64(value),
            Item::Negative(value) => visitor.visit_i64(value),
            Item::Big(value) => visitor.visit_u128(value),
            Item::Bytes(value) => visitor.visit_borrowed_bytes(value),
            Item::Text(value) => visitor.visit_borrowed_str(value),
            Item::Bool(value) => visitor.visit_bool(value),
            Item::Null => visitor.visit_unit(),
            Item::Float(value) => visitor.visit_f64(value),
            Item::Array(left) => self.nested(|decoder| {
                let mut items = Items { decoder, left };
                let value = visitor.visit_seq(&mut items)?;
                if items.left == 0 { Ok(value) } else { Err(Failure("array is too long".into())) }
            }),
            Item::Map(left) => self.nested(|decoder| {
                let mut items = Items { decoder, left };
                let value = visitor.visit_map(&mut items)?;
                if items.left == 0 { Ok(value) } else { Err(Failure("map is too long".into())) }
            }),
        }
    }
}

impl<'de> Deserializer<'de> for &mut Decoder<'de> {
    type Error = Failure;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        let item = self.item()?;
        self.visit(item, visitor)
    }
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        if self.data.first() == Some(&NULL) {
            self.data = &self.data[1..];
            return visitor.visit_none();
        }
        visitor.visit_some(self)
    }
    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        match self.item()? {
            Item::Uint(value) => visitor.visit_u128(value.into()),
            item => self.visit(item, visitor),
        }
    }
    /// `u8` sequences are stored as byte strings.
    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        match self.item()? {
            Item::Bytes(data) => {
                let bytes = data.iter().copied();
                let mut items = serde::de::value::SeqDeserializer::<_, Failure>::new(bytes);
                let value = visitor.visit_seq(&mut items)?;
                items.end()?;
                Ok(value)
            }
            item => self.visit(item, visitor),
        }
    }
    fn deserialize_tuple<V: Visitor<'de>>(self, _: usize, visitor: V) -> Result<V::Value> {
        self.deserialize_seq(visitor)
    }
    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        _: usize,
        visitor: V,
    ) -> Result<V::Value> {
        self.deserialize_seq(visitor)
    }
    fn deserialize_newtype_struct<V: Visitor<'de>>(self, _: &'static str, visitor: V) -> Result<V::Value> {
        visitor.visit_newtype_struct(self)
    }
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value> {
        let major = self.data.first().map(|first| first >> 5);
        if major == Some(MAP) {
            match self.item()? {
                Item::Map(1) => {
                    return self.nested(|decoder| visitor.visit_enum(Variant { decoder, unit: false }));
                }
                _ => return Err(Failure("a variant is a map with one entry".into())),
            }
        }
        visitor.visit_enum(Variant { decoder: self, unit: true })
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 f32 f64 char str string bytes byte_buf unit unit_struct
        map struct identifier ignored_any
    }
}

struct Items<'a, 'de> {
    decoder: &'a mut Decoder<'de>,
    left: usize,
}

impl<'de> SeqAccess<'de> for Items<'_, 'de> {
    type Error = Failure;
    fn next_element_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Value>> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        if self.decoder.data.first() == Some(&UNDEFINED) {
            // A field that its struct skipped. Serde takes the missing element for its default.
            self.decoder.data = &self.decoder.data[1..];
            return Ok(None);
        }
        seed.deserialize(&mut *self.decoder).map(Some)
    }
    fn size_hint(&self) -> Option<usize> {
        Some(self.left)
    }
}
impl<'de> MapAccess<'de> for Items<'_, 'de> {
    type Error = Failure;
    fn next_key_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Value>> {
        self.next_element_seed(seed)
    }
    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value> {
        seed.deserialize(&mut *self.decoder)
    }
}

struct Variant<'a, 'de> {
    decoder: &'a mut Decoder<'de>,
    unit: bool,
}

impl<'de> EnumAccess<'de> for Variant<'_, 'de> {
    type Error = Failure;
    type Variant = Self;
    fn variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<(T::Value, Self)> {
        Ok((seed.deserialize(&mut *self.decoder)?, self))
    }
}
impl<'de> VariantAccess<'de> for Variant<'_, 'de> {
    type Error = Failure;
    fn unit_variant(self) -> Result<()> {
        if self.unit {
            Ok(())
        } else {
            Err(Failure::invalid_type(Unexpected::NewtypeVariant, &"unit variant"))
        }
    }
    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value> {
        if self.unit {
            return Err(Failure::invalid_type(Unexpected::UnitVariant, &"newtype variant"));
        }
        seed.deserialize(self.decoder)
    }
    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value> {
        if self.unit {
            return Err(Failure::invalid_type(Unexpected::UnitVariant, &"tuple variant"));
        }
        self.decoder.deserialize_tuple(len, visitor)
    }
    fn struct_variant<V: Visitor<'de>>(self, _: &'static [&'static str], visitor: V) -> Result<V::Value> {
        if self.unit {
            return Err(Failure::invalid_type(Unexpected::UnitVariant, &"struct variant"));
        }
        self.decoder.deserialize_any(visitor)
    }
}
