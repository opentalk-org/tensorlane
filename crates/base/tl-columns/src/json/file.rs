//! A stored file in an edit row: `{"file": "<descriptor as hex>"}` in place
//! of a blob's bytes. Whoever decodes the row checks that it may be used.
use super::*;
use std::cell::RefCell;

/// The cell is empty until the file's descriptor replaces it.
#[derive(Debug, PartialEq, Eq)]
pub struct StoredFile {
    pub field: String,
    pub row: usize,
    pub descriptor: [u8; 52],
}

impl StoredFile {
    pub fn hash(&self) -> tl_core::Hash {
        blake3::Hash::from_bytes(self.descriptor[..32].try_into().expect("32 of 52 bytes"))
            .to_hex()
            .to_string()
    }

    pub fn len(&self) -> u64 {
        u64::from_le_bytes(self.descriptor[44..].try_into().expect("8 of 52 bytes"))
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

pub(super) type Found = RefCell<Vec<(usize, [u8; 52])>>;

pub(super) fn is_blob(field: &Field) -> bool {
    field.data_type() == &D::Binary
        && field
            .metadata()
            .get("tensorlane.type")
            .is_some_and(|ty| ty.trim_matches('"') == "Blob" || ty.contains(r#""Nullable":"Blob""#))
}

/// The value of a blob cell that is an object.
pub(super) fn read<'de, A: MapAccess<'de>>(mut map: A, row: usize, found: &Found) -> Result<(), A::Error> {
    let bad = || A::Error::custom("expected a stored file");
    let (key, text) = map.next_entry::<String, String>()?.ok_or_else(bad)?;
    if key != "file" || text.len() != 104 || !text.is_ascii() || map.next_key::<String>()?.is_some() {
        return Err(bad());
    }
    let mut descriptor = [0; 52];
    for (byte, digits) in descriptor.iter_mut().zip(text.as_bytes().chunks(2)) {
        let digits = std::str::from_utf8(digits).map_err(|_| bad())?;
        *byte = u8::from_str_radix(digits, 16).map_err(|_| bad())?;
    }
    found.borrow_mut().push((row, descriptor));
    Ok(())
}
