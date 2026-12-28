//! Row types for a client of the project. They describe rows as an SDK reads
//! them: a time is text and a blob the reference to its file. The types that
//! `codegen` writes describe what an operation gets instead.
use crate::{leaf::Sources, syntax::Item};
use tl_core::{Map, Result, invalid};
use tl_graph::TypeSpec;
use tl_leaf::{python_identifier, rust_identifier};

/// Names that TypeScript gives no interface.
const RESERVED: &str = " any bigint boolean break case catch class const continue debugger default delete do else enum \
    export extends false finally for function if import in instanceof never new null number object return string \
    super switch symbol this throw true try typeof undefined unknown var void while with ";

struct Language {
    head: &'static str,
    /// Around the name of a record, and after its fields.
    open: [&'static str; 2],
    close: &'static str,
    /// Around the name of a field, and after its type.
    field: [&'static str; 3],
    /// Str, Int, Bool, Float, Blob, Bytes.
    scalars: [&'static str; 6],
    list: [&'static str; 2],
    nullable: [&'static str; 2],
}

const PYTHON: Language = Language {
    head: "from __future__ import annotations\nimport dataclasses as _dataclasses\nimport tensorlane as _tensorlane\n",
    open: ["@_dataclasses.dataclass\nclass ", ":\n"],
    close: "",
    field: ["    ", ": ", "\n"],
    scalars: ["str", "int", "bool", "float", "_tensorlane.FileRef | bytes", "bytes"],
    list: ["list[", "]"],
    nullable: ["", " | None"],
};
const TYPESCRIPT: Language = Language {
    head: "import type { FileRef } from 'tensorlane'\n",
    open: ["export interface ", " {\n"],
    close: "}\n",
    field: ["  ", ": ", "\n"],
    // An integer beyond 2^53 is a bigint.
    scalars: ["string", "number | bigint", "boolean", "number", "FileRef | Uint8Array", "Uint8Array"],
    list: ["Array<", ">"],
    nullable: ["", " | null"],
};
const RUST: Language = Language {
    head: "",
    open: ["#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]\npub struct ", " {\n"],
    close: "}\n",
    field: ["    pub ", ": ", ",\n"],
    scalars: ["String", "i64", "bool", "f64", "tl_client::File", "Vec<u8>"],
    list: ["Vec<", ">"],
    nullable: ["Option<", ">"],
};

pub(crate) fn generate(sources: &Sources<'_>, language: &str) -> Result<String> {
    let (words, comment) = match language {
        "python" => (PYTHON, "#"),
        "typescript" => (TYPESCRIPT, "//"),
        "rust" => (RUST, "//"),
        _ => return Err(invalid(format!("types are python, typescript or rust, not {language:?}"))),
    };
    let name = |name: &str| match language {
        "python" => python_identifier(name, "types").map(|()| name.to_owned()),
        "rust" => rust_identifier(name),
        _ if RESERVED.contains(&format!(" {name} ")) => {
            Err(invalid(format!("TypeScript reserves the name {name}")))
        }
        _ => Ok(name.to_owned()),
    };
    let mut cache = Map::new();
    let (modules, _) = crate::index::parse_in(sources, &mut cache)?;
    let (mut records, mut unions) = (Map::new(), Map::new());
    // Those of a dependency are its own to give.
    for item in modules.iter().filter(|(path, _)| !path.starts_with('@')).flat_map(|(_, items)| *items) {
        let same = match item {
            Item::Record(name, fields) => records.insert(name, fields).is_none_or(|prior| prior == fields),
            Item::Union(name, members) => unions.insert(name, members).is_none_or(|prior| prior == members),
            _ => true,
        };
        if !same {
            return Err(invalid("two types with different fields have the same name"));
        }
    }
    let mut text = format!("{comment} Row types of this project.\n{}", words.head);
    for (record, fields) in records {
        text += &format!("\n{}{}{}", words.open[0], name(record)?, words.open[1]);
        for field in fields {
            // Any word can name a property in TypeScript.
            let own = if language == "typescript" { field.name.clone() } else { name(&field.name)? };
            let [before, between, after] = words.field;
            text += &format!("{before}{own}{between}{}{after}", written(&field.ty, &words, &name)?);
        }
        text += words.close;
    }
    for (union, members) in unions {
        let (union, members) =
            (name(union)?, members.iter().map(|one| name(one)).collect::<Result<Vec<_>>>()?);
        text += &match language {
            "python" => format!("\n{union} = {}\n", members.join(" | ")),
            "typescript" => format!("\nexport type {union} = {}\n", members.join(" | ")),
            _ => {
                let members: String = members.iter().map(|one| format!("    {one}({one}),\n")).collect();
                let derive =
                    "#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]\n#[serde(untagged)]";
                format!("\n{derive}\npub enum {union} {{\n{members}}}\n")
            }
        };
    }
    Ok(text)
}

fn written(ty: &TypeSpec, words: &Language, name: &dyn Fn(&str) -> Result<String>) -> Result<String> {
    let around = |[before, after]: [&str; 2], inner: &TypeSpec| -> Result<String> {
        Ok(format!("{before}{}{after}", written(inner, words, name)?))
    };
    let [string, int, bool, float, blob, bytes] = words.scalars;
    Ok(match ty {
        TypeSpec::Str | TypeSpec::Timestamp => string.into(),
        TypeSpec::Int => int.into(),
        TypeSpec::Bool => bool.into(),
        TypeSpec::Float => float.into(),
        TypeSpec::Blob => blob.into(),
        TypeSpec::Bytes => bytes.into(),
        TypeSpec::Tensor(dims) => {
            let element = tl_graph::tensor_element(dims.first().map_or("f64", String::as_str))?;
            around(words.list, &element)?
        }
        TypeSpec::Named(one) | TypeSpec::Record(one, _) => name(one)?,
        TypeSpec::List(element) => around(words.list, element)?,
        TypeSpec::Nullable(inner) => around(words.nullable, inner)?,
    })
}
