//! Secret values of one process. They travel only over its private socket: never through arguments, the
//! environment, a file or an error.
use std::fmt;

use tl_core::{Map, Result, Set, invalid, runtime};
use tl_graph::Arg;

/// A secret value that no formatter shows.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret {
    value: String,
    checkpoint_key: Option<[u8; 32]>,
}

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self { value: value.into(), checkpoint_key: None }
    }

    /// The key that encrypts the states of actors which read this secret. Without one they cannot be stored.
    /// It has to stay the same for as long as a state is needed.
    pub fn with_checkpoint_key(self, key: [u8; 32]) -> Self {
        Self { checkpoint_key: Some(key), ..self }
    }

    pub(super) fn checkpoint_key(&self) -> Option<&[u8; 32]> {
        self.checkpoint_key.as_ref()
    }
}

/// Finds the values of secrets in output, as they are and in the JSON that a worker gets. A changed value is not
/// found.
pub(super) struct Redactor(Set<Vec<u8>>);

impl Redactor {
    pub fn new<'a>(secrets: impl IntoIterator<Item = &'a Secret>) -> Self {
        let forms = secrets.into_iter().flat_map(|Secret { value, .. }| {
            let json = serde_json::Value::from(value.as_str()).to_string();
            [value.clone().into_bytes(), json.as_bytes()[1..json.len() - 1].to_vec()]
        });
        Self(forms.filter(|form| !form.is_empty()).collect())
    }

    /// Bytes of the longest form.
    pub fn longest(&self) -> usize {
        self.0.iter().map(Vec::len).max().unwrap_or(0)
    }

    /// The end of the longest form that starts at `start`.
    fn end(&self, text: &[u8], start: usize) -> Option<usize> {
        let found = self.0.iter().filter(|form| text[start..].starts_with(form));
        found.map(|form| start + form.len()).max()
    }

    /// Replace every value among the first `limit` bytes, also one that goes on behind them. Values that overlap
    /// are replaced together. Returns at most about `limit` bytes, and whether that is all of the text.
    pub fn redact(&self, text: &[u8], limit: usize) -> (Vec<u8>, bool) {
        self.replace(text, 0, limit)
    }

    /// The end of a text whose beginning is unknown. What may be the rest of a value is left out.
    pub fn redact_end(&self, text: &[u8]) -> Vec<u8> {
        self.replace(text, self.longest().saturating_sub(1), usize::MAX).0
    }

    /// Without what comes before `skip`, except for a value that ends behind it.
    fn replace(&self, text: &[u8], skip: usize, limit: usize) -> (Vec<u8>, bool) {
        let mut first = [false; 256];
        self.0.iter().for_each(|form| first[usize::from(form[0])] = true);
        let (mut out, mut at) = (Vec::with_capacity(text.len().min(limit)), 0);
        while at < text.len().min(limit) && out.len() < limit {
            let found = first[usize::from(text[at])].then(|| self.end(text, at)).flatten();
            let Some(mut end) = found else {
                if at >= skip {
                    out.push(text[at]);
                }
                at += 1;
                continue;
            };
            at += 1;
            while at < end {
                end = self.end(text, at).map_or(end, |other| end.max(other));
                at += 1;
            }
            if end > skip {
                out.extend(b"[secret]");
            }
        }
        (out, at >= text.len())
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("Secret([redacted])")
    }
}

/// Replace every `Arg::Secret` by its value. Returns whether there was one.
pub(super) fn inject<'a>(
    args: impl IntoIterator<Item = &'a mut Arg>,
    values: &Map<String, Secret>,
) -> Result<bool> {
    let mut found = false;
    for arg in args {
        found |= match arg {
            Arg::Secret(name) => {
                let value =
                    values.get(name).ok_or_else(|| invalid(format!("no value for the secret {name}")))?;
                *arg = Arg::Literal(serde_json::to_string(&value.value).map_err(runtime)?);
                true
            }
            Arg::List(items) | Arg::Tuple(items) => inject(items, values)?,
            Arg::Record(_, items) => inject(items.values_mut(), values)?,
            Arg::Literal(_) | Arg::Tensor(..) | Arg::Input { .. } => false,
        };
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_are_replaced_in_text() {
        let redact = |values: &[&str], text: &str| {
            let secrets: Vec<_> = values.iter().map(|value| Secret::new(*value)).collect();
            let (found, whole) = Redactor::new(&secrets).redact(text.as_bytes(), 1000);
            assert!(whole);
            String::from_utf8(found).unwrap()
        };
        assert_eq!(
            redact(&["two\nlines\"q"], "a two\nlines\"q b \"two\\nlines\\\"q\""),
            "a [secret] b \"[secret]\""
        );
        assert_eq!(redact(&[""], "text"), "text");
        // The order of the values does not matter, and no replacement is searched again.
        for values in [["pass", "my password"], ["my password", "pass"]] {
            assert_eq!(redact(&values, "my password, pass"), "[secret], [secret]");
        }
        assert_eq!(redact(&["e", "s"], "yes"), "y[secret][secret]");
        // Of two values that overlap, no end is left.
        assert_eq!(redact(&["abc", "bcdef"], "abcdefg"), "[secret]g");
    }

    #[test]
    fn redacted_text_is_bounded_and_ends_behind_a_value() {
        let redactor = Redactor::new(&[Secret::new("key"), Secret::new("e")]);
        assert_eq!(redactor.redact(b"ab key", 4), (b"ab [secret]".to_vec(), true));
        assert_eq!(redactor.redact(b"ab key and", 4), (b"ab [secret]".to_vec(), false));
        assert!(redactor.redact(&b"e".repeat(1000), 1000).0.len() < 1010);
    }

    #[test]
    fn the_end_of_a_text_starts_with_no_part_of_a_value() {
        let redactor = Redactor::new(&[Secret::new("secret"), Secret::new("tail")]);
        // The text was "a secret b" and so on, cut within the value.
        assert_eq!(redactor.redact_end(b"ecret b tail c"), b" b [secret] c");
        assert_eq!(redactor.redact_end(b"et secret c"), b"[secret] c");
        assert_eq!(redactor.redact_end(b"et"), b"");
        assert_eq!(Redactor::new(&[]).redact_end(b"all"), b"all");
    }

    #[test]
    fn nested_secrets_are_replaced_and_never_shown() {
        let values = Map::from([("key".to_owned(), Secret::new("a\"b"))]);
        let record = Arg::Record("R".into(), Map::from([("x".to_owned(), Arg::Secret("key".into()))]));
        let mut args = [Arg::Literal("1".into()), Arg::List(vec![record])];
        assert!(inject(&mut args, &values).unwrap());
        assert!(format!("{args:?}").contains(r#"a\\\"b"#));
        assert!(!inject(&mut args, &values).unwrap());
        let keyed = Secret::new("a").with_checkpoint_key([7; 32]);
        assert_eq!(format!("{:?}{keyed:?}", values["key"]), "Secret([redacted])Secret([redacted])");
        let error = inject(&mut [Arg::Secret("other".into())], &values).unwrap_err();
        assert!(!format!("{error:?}").contains("a\""));
    }
}
