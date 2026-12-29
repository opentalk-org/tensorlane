//! States of an actor over one unit: the initial one, then one line for each transition.
use serde::de::IgnoredAny;
use tl_core::{Result, invalid};

/// Largest journal of one unit.
pub(super) const JOURNAL: usize = 64 << 20;

#[derive(Default)]
pub(super) struct Journal {
    data: Vec<u8>,
    /// Start of the last recorded state.
    last: usize,
    /// The state that the actor was given to start from.
    supplied: Option<Vec<u8>>,
}

impl Journal {
    pub fn new(supplied: Option<Vec<u8>>) -> Self {
        Self { supplied, ..Self::default() }
    }

    /// Append the states of one turn with `scopes` transitions. It must start where the previous one ended,
    /// and the first one with the supplied state.
    pub fn append(&mut self, turn: &[u8], scopes: u64) -> Result<()> {
        if self.data.len().saturating_add(turn.len()) > JOURNAL {
            return Err(invalid("the states of an actor exceed 64 MiB in one unit"));
        }
        let mut states = turn.split(|byte| *byte == b'\n');
        let initial = states.next().unwrap_or_default();
        let known = self.current().is_none_or(|last| last == initial);
        // The rows inside a vector record no state, so only the last line must have one.
        let states: Vec<_> = states.collect();
        let complete = states.len() as u64 == scopes && states.last().is_none_or(|state| !state.is_empty());
        if !known || !complete || !is_state(initial) {
            return Err(invalid("the states of an actor do not follow its calls"));
        }
        if states.iter().any(|state| !state.is_empty() && !is_state(state)) {
            return Err(invalid("expected an actor state object"));
        }
        if self.data.is_empty() {
            self.data.extend(initial);
        }
        for state in states {
            self.data.push(b'\n');
            if !state.is_empty() {
                self.last = self.data.len();
                self.data.extend(state);
            }
        }
        Ok(())
    }

    /// The state after the last recorded transition, or the initial one.
    pub fn last(&self) -> Option<&[u8]> {
        (!self.data.is_empty()).then(|| &self.data[self.last..])
    }

    /// The state that the next turn starts from, if it is known.
    pub fn current(&self) -> Option<&[u8]> {
        self.last().or(self.supplied.as_deref())
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.data
    }
}

/// Only Python reads the values: its integers and strings can hold what no Rust type does.
pub(super) fn is_state(state: &[u8]) -> bool {
    state.first() == Some(&b'{') && serde_json::from_slice::<IgnoredAny>(state).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turns_join_into_one_journal() {
        let mut journal = Journal::default();
        journal.append(b"{}\n{\"n\":1}", 1).unwrap();
        assert!(journal.append(b"{}\n{\"n\":2}", 1).is_err(), "a restarted actor");
        journal.append(b"{\"n\":1}\n{\"n\":3}\n{\"n\":7}", 2).unwrap();
        journal.append(b"{\"n\":7}\n\n\n{\"n\":9}", 3).unwrap();
        assert_eq!(journal.last(), Some(&b"{\"n\":9}"[..]));
        assert_eq!(journal.into_bytes(), b"{}\n{\"n\":1}\n{\"n\":3}\n{\"n\":7}\n\n\n{\"n\":9}");
    }

    #[test]
    fn the_first_turn_starts_with_the_supplied_state() {
        let supplied = || Journal::new(Some(b"{\"n\":1}".to_vec()));
        assert!(supplied().append(b"{}\n{\"n\":2}", 1).is_err());
        assert_eq!(supplied().last(), None, "no transition yet");
        supplied().append(b"{\"n\":1}\n{\"n\":2}", 1).unwrap();
    }

    #[test]
    fn malformed_turns_are_rejected() {
        for turn in [&b"{}"[..], b"{}\n[]", b"{}\n{}\n{}", b"{}\n", b"{}\n{}\n", b"\n{}", b""] {
            assert!(Journal::default().append(turn, 1).is_err());
        }
        let odd = format!("{{}}\n{{\"n\":1{},\"\\ud800\":\"\\udc80\"}}", "0".repeat(400));
        Journal::default().append(odd.as_bytes(), 1).unwrap();
    }
}
