//! Repository tools, which need no store.
use std::{env, path::Path};

use serde_json::json;
use tl_core::{Map, Result, invalid, repo_path, runtime};
use tl_lang::{Frontend, Severity};
use tl_repo::WorkingTree;
use tl_source::Vfs;

use crate::{
    args::{Command, Template},
    output::emit,
};

mod locks;
mod lsp;

/// A path as an argument in a shell, where one that starts with `-` would be an option.
fn quoted(path: &Path) -> String {
    let path = path.display().to_string();
    let path = if path.starts_with('-') { format!("./{path}") } else { path };
    match path.chars().all(|c| c.is_alphanumeric() || "/._-+@%:,=".contains(c)) {
        true => path,
        false => format!("'{}'", path.replace('\'', "'\\''")),
    }
}

/// A finding makes the exit code 1.
pub(crate) fn run(command: Command, json: bool, locked: bool) -> Result<u8> {
    if let Command::Init { directory, template } = command {
        let directory = directory.as_deref().unwrap_or(Path::new("."));
        let root = tl_repo::init(directory, template == Template::Default)?;
        let here = env::current_dir().and_then(|dir| dir.canonicalize()).map_err(runtime)?;
        emit(|out| {
            if json {
                return writeln!(out, "{}", json!({"project":root}));
            }
            writeln!(out, "Initialized Tensorlane project in {}\n", root.display())?;
            // Files of a run are named from the root, which init may also have found above this directory.
            if root != here {
                writeln!(out, "  cd {}", quoted(root.strip_prefix(&here).unwrap_or(&root)))?;
            }
            writeln!(out, "  tl run pipeline.tlane\n  tl ui")
        })?;
        return Ok(0);
    }
    // An editor may open any folder. Each document finds its own project.
    if let Command::Lsp = command {
        return lsp::serve();
    }
    // Without symbolic links, as the root of the checkout is.
    let dir = env::current_dir().and_then(|dir| dir.canonicalize()).map_err(runtime)?;
    let mut tree = WorkingTree::discover(&dir)?;
    match command {
        Command::Check { codegen, update_lock, deny_warnings, allow } => {
            if locked && update_lock {
                return Err(invalid("--locked conflicts with --update-lock"));
            }
            if let Some(name) = allow.iter().find(|name| !tl_lang::WARNINGS.contains(&name.as_str())) {
                if name.len() <= 64
                    && name
                        .split('-')
                        .all(|word| !word.is_empty() && word.bytes().all(|b| b.is_ascii_lowercase()))
                {
                    return Err(invalid(format!("unknown warning in --allow: {name}")));
                }
                return Err(invalid("unknown warning in --allow"));
            }
            // A nested tl.toml would hand the files below it to two
            // projects. Dependencies keep their own under `@alias/`.
            if let Some(inner) =
                tree.paths().iter().find(|path| !path.starts_with('@') && path.ends_with("/tl.toml"))
            {
                return Err(invalid(format!("nested project: tl.toml contains the project at {inner}")));
            }
            tl_lang::inherited_workspace(&tree)?;
            if update_lock {
                locks::update(&tree)?;
                tree = WorkingTree::discover(&dir)?;
            }
            locks::mount(&mut tree, locked)?;
            if codegen {
                tree.write(&tl_lang::generate(&tree)?)?;
                tree = WorkingTree::discover(&dir)?;
                locks::mount(&mut tree, locked)?;
            }
            let report = Frontend::new(tl_sql::validate_view).check(&tree)?;
            if update_lock && let Some(compilation) = &report.compilation {
                let mut files = tl_core::Set::new();
                tl_lang::data_files(&compilation.graph, &mut files);
                locks::files(&tree, &files)?;
            }
            let mut findings = report.diagnostics;
            findings.retain(|d| d.severity == Severity::Error || !allow.iter().any(|name| name == d.code));
            let failed = report.compilation.is_none() || deny_warnings && !findings.is_empty();
            if json {
                #[derive(serde::Serialize)]
                struct Report {
                    ok: bool,
                    diagnostics: Vec<tl_lang::Diagnostic>,
                }
                emit(|out| {
                    serde_json::to_writer(&mut *out, &Report { ok: !failed, diagnostics: findings })?;
                    writeln!(out)
                })?;
            } else {
                for d in findings {
                    let label = if d.severity == Severity::Error { "error" } else { "warning" };
                    eprintln!("{}:{}:{}: {label}[{}] {}", d.file, d.line, d.column, d.code, d.message);
                }
                if !failed {
                    emit(|out| writeln!(out, "Check passed"))?;
                }
            }
            Ok(u8::from(failed))
        }
        Command::Fmt { files, check } => format(&tree, &dir, files, check, json),
        _ => Err(invalid("expected a local repository command")),
    }
}

fn format(tree: &WorkingTree, cwd: &Path, files: Vec<String>, check: bool, json: bool) -> Result<u8> {
    let paths = if files.is_empty() {
        tree.paths().into_iter().filter(|s| s.ends_with(".tlane")).collect::<Vec<_>>()
    } else {
        let prefix = cwd.strip_prefix(tree.root()).map_err(runtime)?;
        files
            .iter()
            .map(|arg| {
                let path = prefix.join(repo_path(arg.trim_start_matches("./"))?);
                let name = path.to_str().ok_or_else(|| invalid("invalid file name"))?;
                if !name.ends_with(".tlane") || !tree.contains(name) {
                    return Err(invalid(format!("expected a visible .tlane file, got {name}")));
                }
                Ok(name.to_owned())
            })
            .collect::<Result<Vec<_>>>()?
    };
    let mut changes = Map::new();
    for path in paths {
        let src = tree.text(&path)?;
        let formatted = tl_syntax::format(&src).map_err(|e| e.context(&path))?;
        if formatted != src {
            changes.insert(path, formatted);
        }
    }
    if !check {
        tree.write(&changes)?
    }
    emit(|out| {
        if json {
            writeln!(out, "{}", json!({"changed":changes.keys().collect::<Vec<_>>()}))
        } else {
            for path in changes.keys() {
                writeln!(out, "{path}")?;
            }
            Ok(())
        }
    })?;
    Ok(u8::from(check && !changes.is_empty()))
}
