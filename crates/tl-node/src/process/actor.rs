//! A page contributes its initial state and one snapshot after each
//! transition. Only the first initial state is retained. The next page
//! must start exactly where the previous page ended.
use tl_core::{Result, invalid};

#[derive(Default)]
pub(super) struct Journal {
    bytes: Vec<u8>,
    last: usize,
}

impl Journal {
    pub fn append(&mut self, page: Vec<u8>, scopes: u64) -> Result<()> {
        if self.bytes.len().saturating_add(page.len()) > 64 << 20 {
            return Err(invalid("actor journal exceeds 64 MiB"));
        }
        let mut states = page.split(|b| *b == b'\n');
        let Some(initial) = states.next() else {
            return Err(invalid("missing actor state"));
        };
        let mut count = 0u64;
        if self.bytes.is_empty() {
            check(initial)?;
            self.bytes.extend(initial);
        } else if &self.bytes[self.last..] != initial {
            return Err(invalid("actor state discontinuity"));
        }
        for state in states {
            check(state)?;
            self.bytes.push(b'\n');
            self.last = self.bytes.len();
            self.bytes.extend(state);
            count += 1;
        }
        if scopes != count {
            return Err(invalid("actor transition count mismatch"));
        }
        Ok(())
    }
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

fn check(state: &[u8]) -> Result<()> {
    if !serde_json::from_slice::<serde_json::Value>(state).is_ok_and(|v| v.is_object()) {
        return Err(invalid("expected an actor state object"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn state_is_independent_of_page_splits() -> Result<()> {
        let mut log = Journal::default();
        log.append(b"{}\n{\"n\":1}".to_vec(), 1)?;
        assert!(log.append(b"{}\n{\"n\":2}".to_vec(), 1).is_err(), "restarted actor");
        log.append(b"{\"n\":1}\n{\"n\":3}\n{\"n\":7}".to_vec(), 2)?;
        assert_eq!(log.into_bytes(), b"{}\n{\"n\":1}\n{\"n\":3}\n{\"n\":7}");
        for invalid in [b"{}".as_slice(), b"{}\n[]", b"{}\n{}\n{}", b"{}\n"] {
            assert!(Journal::default().append(invalid.to_vec(), 1).is_err(), "accepted malformed transition");
        }
        Ok(())
    }
}
