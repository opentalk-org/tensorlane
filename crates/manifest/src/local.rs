//! `tl.local.toml`: this machine's untracked settings.

use crate::values::{DepName, GitRef, LocalPath, Name, is_name};
use crate::{Error, Spanned};
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(default, deny_unknown_fields, from = "RawLocal")]
pub struct Local {
    /// Where results are stored, instead of `./.tensorlane`.
    pub store: Option<StoreLocation>,
    /// The data branch, instead of the manifest's.
    pub branch: Option<GitRef>,
    /// Local checkouts replacing Git dependencies, from `[deps.override]`.
    pub overrides: BTreeMap<Spanned<DepName>, Override>,
}

impl Local {
    /// Parses `tl.local.toml`; empty text gives no overrides.
    pub fn parse(src: &str) -> Result<Self, Error> {
        Ok(toml::from_str(src)?)
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Override {
    /// The dependency's checkout on this machine.
    pub path: LocalPath,
    /// The checkout's own store, when results should come from it.
    pub store: Option<LocalPath>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreLocation {
    Path(LocalPath),
    Remote { alias: Name, project: Name },
}

impl<'de> Deserialize<'de> for StoreLocation {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        let Some((alias, project)) = text.split_once(':') else {
            return LocalPath::try_from(text).map(Self::Path).map_err(serde::de::Error::custom);
        };
        if !is_name(alias) || !is_name(project) {
            return Err(serde::de::Error::custom(format!(
                "`{text}` is not a store; expected a local path or `alias:project`"
            )));
        }
        let name = |s: &str| Name::try_from(s.to_owned()).map_err(serde::de::Error::custom);
        Ok(Self::Remote { alias: name(alias)?, project: name(project)? })
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawLocal {
    store: Option<StoreLocation>,
    branch: Option<GitRef>,
    deps: RawDeps,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawDeps {
    #[serde(rename = "override")]
    overrides: BTreeMap<Spanned<DepName>, Override>,
}

impl From<RawLocal> for Local {
    fn from(raw: RawLocal) -> Self {
        Self { store: raw.store, branch: raw.branch, overrides: raw.deps.overrides }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_reference_example_uncommented() {
        let example = include_str!("../../../examples/tl.local.toml.example");
        let src: String = example
            .lines()
            .filter_map(|l| l.strip_prefix("# "))
            .filter(|l| l.starts_with(['[', 's', 'a']) && !l.starts_with("store if"))
            .map(|l| format!("{l}\n"))
            .collect();
        let local = Local::parse(&src).unwrap();
        let Some(StoreLocation::Remote { alias, project }) = &local.store else { panic!("{local:?}") };
        assert_eq!((alias.as_str(), project.as_str()), ("cluster", "audio_tts"));
        let (name, o) = local.overrides.iter().next().unwrap();
        assert_eq!(name.get_ref().as_str(), "audio_prep");
        assert_eq!(&src[name.span()], "audio_prep");
        assert_eq!(o.path.as_str(), "../audio_prep");
        assert_eq!(o.store.as_ref().map(LocalPath::as_str), Some("../audio_prep/.tensorlane"));
    }

    #[test]
    fn defaults_and_errors() {
        assert_eq!(Local::parse("").unwrap(), Local::default());
        let local = Local::parse("store = \"state\"\nbranch = \"dev\"").unwrap();
        assert_eq!(local.store, Some(StoreLocation::Path(LocalPath::known("state"))));
        assert_eq!(local.branch.as_ref().map(GitRef::as_str), Some("dev"));
        let message = |src: &str| Local::parse(src).unwrap_err().message;
        assert!(message("store = \"a b:c\"").contains("expected a local path or `alias:project`"));
        assert!(message("store = \"\"").contains("is not a non-empty path"));
        assert!(message("[deps.override]\nx = { store = \"s\" }").contains("missing field `path`"));
        assert!(message("[deps.override]\nx = { path = \"\" }").contains("is not a non-empty path"));
        assert!(message("[deps.other]\nx = 1").contains("unknown field `other`"));
        assert!(
            message("[deps.override]\noverride = { path = \"p\" }").contains("not a valid dependency name")
        );
    }
}
