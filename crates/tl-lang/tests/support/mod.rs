use std::{fs, path::PathBuf};
use tl_source::InMemoryVfs;

/// Read every example source, including modules the main pipeline never imports.
pub fn example() -> InMemoryVfs {
    // Cargo sets the package working directory for both regular and isolated proof runs.
    let root = PathBuf::from("../../docs/example");
    let mut repo = InMemoryVfs::default();
    let mut pending = vec![root.clone()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            let name = entry.file_name();
            if name.to_str().unwrap().starts_with('.') || name == "target" || name == "__pycache__" {
                continue;
            }
            if kind.is_dir() {
                pending.push(path);
            } else if kind.is_file()
                && matches!(
                    path.extension().and_then(|s| s.to_str()),
                    Some("tlane" | "py" | "pyi" | "rs" | "toml" | "lock" | "jsonl")
                )
            {
                let relative = path.strip_prefix(&root).unwrap().to_str().unwrap().replace('\\', "/");
                repo.add(&relative, fs::read(path).unwrap());
            }
        }
    }
    repo
}
