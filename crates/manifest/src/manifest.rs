//! `tl.toml`: the tracked project manifest.

use crate::values::{DepName, FileName, GitRef, GitUrl, Name, RefPattern, Target, is_name};
use crate::{Error, Spanned};
use serde::{Deserialize, Deserializer};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Manifest {
    pub project: Project,
    pub deps: BTreeMap<Spanned<DepName>, Dep>,
    pub run: BTreeMap<Spanned<Name>, Preset>,
    pub python: Option<Python>,
}

impl Manifest {
    /// Parses `tl.toml`; empty text gives the defaults.
    pub fn parse(src: &str) -> Result<Self, Error> {
        let manifest: Self = toml::from_str(src)?;
        if let Some((name, _)) = manifest.run.iter().find(|(_, preset)| preset.targets.is_empty()) {
            return Err(Error {
                message: format!("run preset `{}` needs at least one target", name.get_ref()),
                span: Some(name.span()),
            });
        }
        Ok(manifest)
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Project {
    /// The data branch runs write to by default.
    pub branch: GitRef,
    /// Git refs that must be clean, without local overrides, before a run.
    pub require_clean_git_refs: Vec<RefPattern>,
}

impl Default for Project {
    fn default() -> Self {
        Self {
            branch: GitRef::known("main"),
            require_clean_git_refs: vec![RefPattern::known("main"), RefPattern::known("v*")],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Dep {
    pub git: GitUrl,
    pub rev: GitRef,
    /// How this project reads the dependency's stored data.
    pub store: Option<DepStore>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DepStore {
    Enabled(bool),
    Required,
    Fallback,
    Remote { remote: Name, project: Name },
}

impl<'de> Deserialize<'de> for DepStore {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(
            untagged,
            expecting = "expected true, false, \"required\", \"fallback\" or \"remote:project\""
        )]
        enum Raw {
            Bool(bool),
            Text(String),
        }
        let text = match Raw::deserialize(d)? {
            Raw::Bool(enabled) => return Ok(Self::Enabled(enabled)),
            Raw::Text(text) => text,
        };
        match text.as_str() {
            "required" => return Ok(Self::Required),
            "fallback" => return Ok(Self::Fallback),
            _ => {}
        }
        let remote = text.split_once(':').filter(|(remote, project)| is_name(remote) && is_name(project));
        let Some((remote, project)) = remote else {
            return Err(serde::de::Error::custom(format!(
                "`{text}` is not a store; expected true, false, \"required\", \"fallback\" or \"remote:project\""
            )));
        };
        let name = |s: &str| Name::try_from(s.to_owned()).map_err(serde::de::Error::custom);
        Ok(Self::Remote { remote: name(remote)?, project: name(project)? })
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Preset {
    pub targets: Vec<Spanned<Target>>,
    pub branch: Option<GitRef>,
    /// A cache directive passed to the runtime as written.
    pub cache: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Python {
    /// A PEP 440 version specifier, such as `>=3.12`.
    pub requires: Option<String>,
    #[serde(default = "uv_lock")]
    pub lockfile: FileName,
}

fn uv_lock() -> FileName {
    FileName::known("uv.lock")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(src: &str) -> (String, String) {
        let e = Manifest::parse(src).unwrap_err();
        let span = e.span.clone().map_or(String::new(), |s| src[s].to_owned());
        (e.message, span)
    }

    #[test]
    fn reads_the_reference_manifest() {
        let m = Manifest::parse(include_str!("../../../examples/tl.toml")).unwrap();
        assert_eq!(m.project.branch.as_str(), "main");
        let deps: Vec<_> = m.deps.keys().map(|k| k.get_ref().as_str()).collect();
        assert_eq!(deps, ["audio_prep", "utils"]);
        let prep = m.deps.iter().find(|(k, _)| k.get_ref().as_str() == "audio_prep").unwrap().1;
        assert_eq!(prep.git.as_str(), "https://github.com/opentalk-org/audio_prep");
        assert_eq!(prep.rev.as_str(), "v2.1.0");
        assert_eq!(prep.store, Some(DepStore::Enabled(true)));
        let review = m.run.iter().find(|(k, _)| k.get_ref().as_str() == "review").unwrap().1;
        let targets: Vec<_> = review.targets.iter().map(|t| t.get_ref().as_str()).collect();
        assert_eq!(
            targets,
            ["review.tlane:totals", "review.tlane:selected.tokens", "pipeline.tlane:bge.embeddings"]
        );
        assert_eq!(review.branch.as_ref().map(GitRef::as_str), Some("review"));
        assert_eq!(m.python.unwrap().lockfile.as_str(), "uv.lock");
    }

    #[test]
    fn empty_manifest_has_defaults() {
        let m = Manifest::parse("").unwrap();
        assert_eq!(m.project.branch.as_str(), "main");
        let refs: Vec<_> = m.project.require_clean_git_refs.iter().map(RefPattern::as_str).collect();
        assert_eq!(refs, ["main", "v*"]);
        assert!(m.deps.is_empty() && m.run.is_empty() && m.python.is_none());
        assert_eq!(Manifest::parse("[python]").unwrap().python.unwrap().lockfile.as_str(), "uv.lock");
        assert!(Manifest::parse("[rust]").unwrap_err().message.starts_with("unknown field `rust`"));
    }

    #[test]
    fn stores() {
        let store = |s: &str| {
            let src = format!("[deps.a]\ngit = \"https://github.com/o/r\"\nrev = \"main\"\nstore = {s}");
            Manifest::parse(&src).map(|m| m.deps.into_values().next().and_then(|d| d.store))
        };
        assert_eq!(store("false").unwrap(), Some(DepStore::Enabled(false)));
        assert_eq!(store("\"required\"").unwrap(), Some(DepStore::Required));
        assert_eq!(store("\"fallback\"").unwrap(), Some(DepStore::Fallback));
        let Some(DepStore::Remote { remote, project }) = store("\"cluster:audio\"").unwrap() else {
            panic!()
        };
        assert_eq!((remote.as_str(), project.as_str()), ("cluster", "audio"));
        assert!(store("\"nowhere\"").unwrap_err().message.contains("`nowhere` is not a store"));
        assert_eq!(
            store("3").unwrap_err().message,
            "expected true, false, \"required\", \"fallback\" or \"remote:project\""
        );
    }

    #[test]
    fn errors_point_at_the_offending_text() {
        assert_eq!(
            err("[deps]\n\"bad name\" = { git = \"https://github.com/o/r\", rev = \"main\" }"),
            (
                "`bad name` is not a valid dependency name (letters, digits, `.`, `_` or `-`, not starting \
                 with `-`, and not `override`)"
                    .into(),
                "\"bad name\"".into()
            )
        );
        let (message, span) = err("[deps.u]\ngit = \"https://gitlab.com/o/r\"\nrev = \"main\"");
        assert!(message.starts_with("`https://gitlab.com/o/r` is not a GitHub repository URL"));
        assert_eq!(span, "\"https://gitlab.com/o/r\"");
        assert_eq!(err("[project]\nbranch = \"a..b\"").1, "\"a..b\"");
        // An invalid array item is reported on the whole array; the message names the item.
        assert_eq!(
            err("[run.x]\ntargets = [\"main.py:x\"]"),
            ("`main.py:x` is not a target such as `pipeline.tlane:name`".into(), "[\"main.py:x\"]".into())
        );
        assert_eq!(
            err("[run.x]\ntargets = []"),
            ("run preset `x` needs at least one target".into(), "x".into())
        );
        assert_eq!(err("[python]\nlockfile = \"sub/uv.lock\"").1, "\"sub/uv.lock\"");
        let (message, span) = err("[deps.u]\ngit = \"https://github.com/o/r\"");
        assert!(message.contains("missing field `rev`"), "{message}");
        assert_eq!(span, "[deps.u]");
        let (message, span) = err("[project]\nbranche = \"main\"");
        assert!(message.starts_with("unknown field `branche`"), "{message}");
        assert_eq!(span, "branche");
        let syntax = Manifest::parse("[deps\n").unwrap_err();
        assert_eq!(syntax.message, "unclosed table, expected `]`");
        assert_eq!(syntax.span.map(|s| s.start), Some(5));
    }
}
