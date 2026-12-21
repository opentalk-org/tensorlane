//! Validated strings; each type only holds values that pass its rule.

use serde::Deserialize;
use std::fmt;

macro_rules! string_value {
    ($(#[$doc:meta])* $name:ident, $valid:expr, $expected:literal) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
        #[serde(try_from = "String")]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// A constant known to pass the rule, for defaults.
            #[allow(dead_code)]
            pub(crate) fn known(s: &str) -> Self {
                Self(s.to_owned())
            }
        }

        impl TryFrom<String> for $name {
            type Error = String;

            fn try_from(s: String) -> Result<Self, String> {
                if $valid(s.as_str()) { Ok(Self(s)) } else { Err(format!("`{s}` is not {}", $expected)) }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

string_value!(
    /// A preset or store name.
    Name,
    is_name,
    "a valid name (letters, digits, `.`, `_` or `-`, not starting with `-`)"
);

string_value!(
    /// A dependency's alias, used as `@name/…` in imports.
    DepName,
    |s| is_name(s) && s != "override",
    "a valid dependency name (letters, digits, `.`, `_` or `-`, not starting with `-`, and not `override`)"
);

string_value!(
    /// A Git branch, tag or other ref name.
    GitRef,
    is_git_ref,
    "a valid Git ref name"
);

string_value!(
    /// A glob over Git ref names, such as `v*`.
    RefPattern,
    |s: &str| !s.is_empty() && !s.chars().any(|c| c.is_whitespace() || c.is_control()),
    "a valid ref pattern (non-empty, without whitespace)"
);

string_value!(
    /// A GitHub repository URL over HTTPS or SSH.
    GitUrl,
    is_github_url,
    "a GitHub repository URL (`https://github.com/org/repo`, `ssh://git@github.com/org/repo` or `git@github.com:org/repo`)"
);

string_value!(
    /// A Git commit hash, SHA-1 or SHA-256.
    GitSha,
    |s: &str| (s.len() == 40 || s.len() == 64) && is_lower_hex(s),
    "a Git commit hash (40 or 64 lowercase hex digits)"
);

string_value!(
    /// A SHA-256 digest.
    Sha256,
    |s: &str| s.len() == 64 && is_lower_hex(s),
    "a SHA-256 digest (64 lowercase hex digits)"
);

string_value!(
    /// A relative path inside the repository, with `/` separators.
    RepoPath,
    is_repo_path,
    "a relative path inside the repository"
);

string_value!(
    /// A file name in the repository root.
    FileName,
    is_name,
    "a file name in the repository root"
);

string_value!(
    /// A path on this machine, outside the repository's rules.
    LocalPath,
    |s: &str| !s.is_empty(),
    "a non-empty path"
);

string_value!(
    /// A binding in a module, `file.tlane:name` or `file.tlane:name.column`.
    Target,
    is_target,
    "a target such as `pipeline.tlane:name`"
);

impl GitUrl {
    /// The owner and repository names, such as `("opentalk-org", "utils")`.
    pub fn repository(&self) -> (&str, &str) {
        github_repository(&self.0).unwrap_or(("", ""))
    }
}

impl Target {
    /// The module path, such as `pipeline.tlane`.
    pub fn file(&self) -> &str {
        self.0.split_once(':').map_or("", |(file, _)| file)
    }

    /// The dotted binding name, such as `bge.embeddings`.
    pub fn binding(&self) -> &str {
        self.0.split_once(':').map_or("", |(_, name)| name)
    }
}

pub(crate) fn is_name(s: &str) -> bool {
    !s.is_empty()
        && !matches!(s, "." | "..")
        && !s.starts_with('-')
        && s.bytes().all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
}

fn is_lower_hex(s: &str) -> bool {
    s.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

/// Git's ref name rules (`git check-ref-format`), without `@` alone or `@{`.
fn is_git_ref(s: &str) -> bool {
    !s.is_empty()
        && s != "@"
        && !s.starts_with(['-', '/'])
        && !s.ends_with(['.', '/'])
        && !s.contains("..")
        && !s.contains("@{")
        && !s.chars().any(|c| c.is_control() || " ~^:?*[\\".contains(c))
        && s.split('/').all(|part| !part.is_empty() && !part.starts_with('.') && !part.ends_with(".lock"))
}

fn is_repo_path(s: &str) -> bool {
    !s.is_empty()
        && !s.contains('\\')
        && !s.chars().any(char::is_control)
        && s.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

fn is_github_url(s: &str) -> bool {
    github_repository(s).is_some()
}

fn github_repository(s: &str) -> Option<(&str, &str)> {
    ["https://github.com/", "ssh://git@github.com/", "git@github.com:"]
        .into_iter()
        .find_map(|prefix| s.strip_prefix(prefix))
        .map(|path| path.strip_suffix(".git").unwrap_or(path))
        .and_then(|path| path.split_once('/'))
        .filter(|(org, repo)| is_name(org) && is_name(repo))
}

fn is_target(s: &str) -> bool {
    let Some((file, name)) = s.split_once(':') else { return false };
    file.ends_with(".tlane")
        && is_repo_path(file)
        && name.split('.').all(|part| {
            part.bytes().next().is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
                && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok<T: TryFrom<String>>(s: &str) -> bool {
        T::try_from(s.to_owned()).is_ok()
    }

    #[test]
    fn names() {
        assert!(ok::<Name>("audio_prep") && ok::<Name>("a.b-c") && ok::<Name>("v2"));
        assert!(!ok::<Name>("") && !ok::<Name>("..") && !ok::<Name>("-x") && !ok::<Name>("a b"));
        assert!(!ok::<Name>("a/b"));
        assert!(ok::<DepName>("utils") && !ok::<DepName>("override"));
    }

    #[test]
    fn git_refs() {
        for good in ["main", "v1.4.0", "review/v1", "experiments/baseline", "HEAD"] {
            assert!(ok::<GitRef>(good), "{good}");
        }
        for bad in
            ["", "@", "-x", "/a", "a/", "a.", "a..b", "a@{1}", "a b", "a:b", "a*", "a//b", ".a", "a.lock"]
        {
            assert!(!ok::<GitRef>(bad), "{bad}");
        }
    }

    #[test]
    fn urls_and_hashes() {
        for good in [
            "https://github.com/opentalk-org/utils",
            "https://github.com/opentalk-org/utils.git",
            "ssh://git@github.com/org/repo",
            "git@github.com:org/repo.git",
        ] {
            assert!(ok::<GitUrl>(good), "{good}");
        }
        let url = GitUrl::try_from("git@github.com:org/repo.git".to_owned()).unwrap();
        assert_eq!(url.repository(), ("org", "repo"));
        for bad in
            ["https://gitlab.com/org/repo", "https://github.com/org", "https://github.com/org/a/b", "../x"]
        {
            assert!(!ok::<GitUrl>(bad), "{bad}");
        }
        assert!(ok::<GitSha>(&"a".repeat(40)) && ok::<GitSha>(&"0".repeat(64)));
        assert!(!ok::<GitSha>(&"A".repeat(40)) && !ok::<GitSha>(&"a".repeat(39)));
        assert!(ok::<Sha256>(&"f".repeat(64)) && !ok::<Sha256>(&"f".repeat(40)));
    }

    #[test]
    fn paths_and_targets() {
        assert!(ok::<RepoPath>("ops/train.py.lock") && ok::<RepoPath>("uv.lock"));
        for bad in ["", "/abs", "a//b", "../x", "a/./b", "a\\b"] {
            assert!(!ok::<RepoPath>(bad), "{bad}");
        }
        assert!(ok::<FileName>("uv.lock") && !ok::<FileName>("sub/uv.lock"));
        let target = Target::try_from("pipeline.tlane:bge.embeddings".to_owned()).unwrap();
        assert_eq!((target.file(), target.binding()), ("pipeline.tlane", "bge.embeddings"));
        for bad in [
            "pipeline.tlane",
            "pipeline.py:x",
            "pipeline.tlane:",
            "p.tlane:1x",
            "p.tlane:a..b",
            "../p.tlane:x",
        ] {
            assert!(!ok::<Target>(bad), "{bad}");
        }
    }
}
