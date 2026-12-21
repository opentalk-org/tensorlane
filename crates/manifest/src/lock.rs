//! `tl.lock`: pins recorded by `tl check --update-lock`.

use crate::values::{DepName, GitRef, GitSha, GitUrl, RepoPath, Sha256, Target};
use crate::{Error, Spanned};
use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Lock {
    /// The digest of each Python manifest and lockfile.
    pub packages: BTreeMap<RepoPath, Sha256>,
    /// Each Git dependency's revision, resolved to a commit.
    pub deps: BTreeMap<Spanned<DepName>, Pin>,
    /// The identity of each `external` table, keyed by its declaration.
    pub roots: BTreeMap<Spanned<Target>, Root>,
}

impl Lock {
    /// Parses `tl.lock`; empty text gives no pins.
    pub fn parse(src: &str) -> Result<Self, Error> {
        Ok(toml::from_str(src)?)
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pin {
    pub git: GitUrl,
    pub rev: GitRef,
    pub sha: GitSha,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Root {
    /// The table's row identity; it survives renames that keep the declaration.
    pub id: Sha256,
    /// The digest of the declared fields.
    pub schema: Sha256,
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOCK: &str = r#"[packages]
"pyproject.toml" = "bfb6a8b7ac278e7c9ab2f5ec9558ea38d588edcd9727bed015a44a3d6604354c"
"ops/train.py.lock" = "d02c70c0794df87bf250c1dad410a5f306d71e6c08ef70d120c523a4fa29e5dc"

[deps.audio_prep]
git = "https://github.com/opentalk-org/audio_prep"
rev = "v2.1.0"
sha = "2f7d698c1944e283fa3a674361c66bc6d888254c"

[roots."pipeline.tlane:gold_eval"]
id = "283c81612cb37581a3868999b570885bf88f7a6811e2b1d3e0121449506ffeba"
schema = "dda9860e7c99be1319eedacf2f50bd52964b6262543b9cebb351d0fcc20f4d8a"
"#;

    #[test]
    fn reads_a_lock() {
        let lock = Lock::parse(LOCK).unwrap();
        let packages: Vec<_> = lock.packages.keys().map(RepoPath::as_str).collect();
        assert_eq!(packages, ["ops/train.py.lock", "pyproject.toml"]);
        let (name, pin) = lock.deps.iter().next().unwrap();
        assert_eq!((name.get_ref().as_str(), pin.rev.as_str()), ("audio_prep", "v2.1.0"));
        assert_eq!(pin.sha.as_str(), "2f7d698c1944e283fa3a674361c66bc6d888254c");
        let (root, entry) = lock.roots.iter().next().unwrap();
        assert_eq!((root.get_ref().file(), root.get_ref().binding()), ("pipeline.tlane", "gold_eval"));
        assert_eq!(&LOCK[root.span()], "\"pipeline.tlane:gold_eval\"");
        assert!(entry.id.as_str().starts_with("283c8161"));
    }

    #[test]
    fn defaults_and_errors() {
        assert_eq!(Lock::parse("").unwrap(), Lock::default());
        let err = |src: &str| {
            let e = Lock::parse(src).unwrap_err();
            (e.message.clone(), e.span.map_or(String::new(), |s| src[s].to_owned()))
        };
        let (message, span) = err("[packages]\n\"../x\" = \"00\"");
        assert!(message.contains("is not a relative path inside the repository"), "{message}");
        assert_eq!(span, "\"../x\"");
        assert_eq!(
            err(&LOCK.replace("2f7d698c", "2F7D698C")).1,
            "\"2F7D698C1944e283fa3a674361c66bc6d888254c\""
        );
        assert_eq!(err(&LOCK.replace("pipeline.tlane:gold_eval", "gold_eval")).1, "\"gold_eval\"");
        assert!(err("[roots.\"p.tlane:x\"]\nid = \"00\"").0.contains("is not a SHA-256 digest"));
    }
}
