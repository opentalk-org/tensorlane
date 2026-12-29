//! Secret values of one process. They travel only over its private socket: never through arguments, the
//! environment, a file or an error.
use std::fmt;

use tl_core::{Map, Result, invalid, runtime};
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
