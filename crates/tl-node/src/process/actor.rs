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
        let mut observed = true;
        for state in states {
            self.bytes.push(b'\n');
            count += 1;
            // An empty row lies inside a physical vector. Only its boundary
            // records a state, so the page must end with an observed one.
            observed = !state.is_empty();
            if observed {
                check(state)?;
                self.last = self.bytes.len();
                self.bytes.extend(state);
            }
        }
        if scopes != count || !observed {
            return Err(invalid("actor transition count mismatch"));
        }
        Ok(())
    }
    /// The state after the last recorded transition, or the initial one.
    pub fn last(&self) -> Option<&[u8]> {
        (!self.bytes.is_empty()).then(|| &self.bytes[self.last..])
    }
    pub fn len(&self) -> usize {
        self.bytes.len()
    }
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

// Only Python reads the values. Its integers can exceed every number of Rust
// and its strings can hold lone surrogates.
fn check(state: &[u8]) -> Result<()> {
    if state.first() != Some(&b'{') || serde_json::from_slice::<serde::de::IgnoredAny>(state).is_err() {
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
        log.append(b"{\"n\":7}\n\n\n{\"n\":9}".to_vec(), 3)?;
        assert_eq!(log.into_bytes(), b"{}\n{\"n\":1}\n{\"n\":3}\n{\"n\":7}\n\n\n{\"n\":9}");
        let mut log = Journal::default();
        let large = format!("{{}}\n{{\"n\":1{},\"\\ud800\":\"\\udc80\"}}", "0".repeat(400));
        log.append(large.clone().into_bytes(), 1)?;
        assert_eq!(log.into_bytes(), large.into_bytes());
        for invalid in [b"{}".as_slice(), b"{}\n[]", b"{}\n{}\n{}", b"{}\n", b"{}\n{}\n", b"\n{}"] {
            assert!(Journal::default().append(invalid.to_vec(), 1).is_err(), "accepted malformed transition");
        }
        Ok(())
    }
}
