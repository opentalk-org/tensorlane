//! The Python packages a project pins in its uv lockfile.

use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PythonLock {
    /// Normalized distribution names (lowercase, with `-` and `.` as `_`).
    packages: BTreeSet<String>,
}

impl PythonLock {
    /// Reads the `[[package]]` names of a `uv.lock`.
    pub fn parse(src: &str) -> Result<Self, manifest::Error> {
        #[derive(Deserialize)]
        struct UvLock {
            #[serde(default)]
            package: Vec<UvPackage>,
        }
        #[derive(Deserialize)]
        struct UvPackage {
            name: String,
        }
        let lock: UvLock = toml::from_str(src).map_err(manifest::Error::from)?;
        Ok(Self { packages: lock.package.iter().map(|p| normalize(&p.name)).collect() })
    }

    /// Whether the top-level module of `module` (`my_audio_lib` of `my_audio_lib.ops`) is pinned.
    pub fn pins(&self, module: &str) -> bool {
        let top = module.split('.').next().unwrap_or(module);
        self.packages.contains(&normalize(top))
    }
}

fn normalize(name: &str) -> String {
    name.to_ascii_lowercase().replace(['-', '.'], "_")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pins_match_modules_to_normalized_distribution_names() {
        let lock = PythonLock::parse(include_str!("../../../examples/uv.lock")).unwrap();
        assert!(lock.pins("my_audio_lib.ops") && lock.pins("my_audio_lib"));
        assert!(lock.pins("tensorlane_example"));
        assert!(!lock.pins("numpy") && !lock.pins("my_audio"));
        let lock = PythonLock::parse("[[package]]\nname = \"Ruamel.YAML-Clib\"\nversion = \"1\"").unwrap();
        assert!(lock.pins("ruamel_yaml_clib.x"));
        assert_eq!(PythonLock::parse("").unwrap(), PythonLock::default());
        assert!(
            PythonLock::parse("[[package]]\nversion = \"1\"")
                .unwrap_err()
                .message
                .contains("missing field `name`")
        );
    }
}
