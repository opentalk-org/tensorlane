//! Nested JSON lists for one tensor cell.
use super::Cell;
use arrow_array::builder::ArrayBuilder;
use arrow_schema::Field;
use serde::de::{DeserializeSeed, Deserializer, Error, SeqAccess, Visitor};
use std::fmt;

/// Consume the declared axes, writing flat elements straight into Arrow.
pub(super) struct Tensor<'a>(pub &'a Field, pub &'a mut dyn ArrayBuilder, pub &'a [usize], pub bool);

impl<'de> DeserializeSeed<'de> for Tensor<'_> {
    type Value = ();
    fn deserialize<A: Deserializer<'de>>(self, input: A) -> Result<(), A::Error> {
        if self.2.is_empty() {
            Cell(self.0, self.1, None, self.3).deserialize(input)
        } else {
            input.deserialize_seq(self)
        }
    }
}

impl<'de> Visitor<'de> for Tensor<'_> {
    type Value = ();
    fn expecting(&self, out: &mut fmt::Formatter) -> fmt::Result {
        out.write_str("a tensor dimension")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut input: A) -> Result<(), A::Error> {
        let Some((&width, tail)) = self.2.split_first() else {
            return Err(A::Error::custom("unexpected tensor axis"));
        };
        let mut count = 0;
        while input.next_element_seed(Tensor(self.0, self.1, tail, self.3))?.is_some() {
            count += 1;
            if count > width {
                return Err(A::Error::custom("oversized tensor dimension"));
            }
        }
        if count != width {
            return Err(A::Error::custom("short tensor dimension"));
        }
        Ok(())
    }
}
