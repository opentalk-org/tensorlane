use super::{Expr, Item, Kind, Map, Result, Schema, Set, SourceMap, Token, TypeSpec, Value, runtime, syntax};

pub(super) struct Definition {
    pub file: String,
    pub start: usize,
    pub end: usize,
    pub role: &'static str,
    pub detail: String,
    pub hint: bool,
}
#[derive(Default)]
pub(super) struct Index {
    pub names: Map<String, Definition>,
    pub declarations: Map<usize, &'static str>,
    pub tune: Set<usize>,
}
fn ty(t: &TypeSpec) -> String {
    use TypeSpec::{Blob, Bool, Bytes, Float, Int, List, Named, Nullable, Str, Tensor, Timestamp};
    match t {
        Str => "str".into(),
        Int => "int".into(),
        Float => "float".into(),
        Bool => "bool".into(),
        Blob => "blob".into(),
        Bytes => "bytes".into(),
        Timestamp => "timestamp".into(),
        Tensor(d) if d.is_empty() => "tensor".into(),
        Tensor(d) => format!("tensor[{}]", d.join(", ")),
        Named(n) => n.clone(),
        List(inner) => format!("list[{}]", ty(inner)),
        Nullable(inner) => format!("{}?", ty(inner)),
    }
}
fn schema(fields: &Schema) -> String {
    let parts: Vec<_> = fields.iter().map(|f| format!("{}: {}", f.name, ty(&f.ty))).collect();
    format!(": {{ {} }}", parts.join(", "))
}

impl Index {
    pub fn new(vfs: &crate::leaf::Sources<'_>, path: &str, map: Option<&SourceMap>) -> Result<Self> {
        let mut index = Index::default();
        let mut modules = Map::from([(path.to_owned(), vec![String::new()])]);
        let mut files = Map::new();
        for p in vfs.paths().filter(|p| p.ends_with(".tlane")) {
            let src = vfs.text(p)?;
            // A syntax error in one buffer must not make other buffers uneditable.
            let Ok(sections) = syntax::sections(src) else {
                continue;
            };
            if p == path {
                for (_, item) in &sections {
                    if let Item::Import { path: source, alias, names } = item
                        && names.is_empty()
                    {
                        let Ok(pattern) = glob::Pattern::new(source) else { continue };
                        for target in vfs.paths().filter(|p| pattern.matches(p)) {
                            let prefix = alias.as_ref().map_or_else(String::new, |a| format!("{a}."));
                            modules.entry(target.clone()).or_default().push(prefix);
                        }
                    }
                }
            }
            files.insert(p.clone(), (src, sections));
        }
        for (file, prefixes) in modules {
            let Some((src, sections)) = files.remove(&file) else { continue };
            let tokens: Vec<_> = syntax::lex(src)?.into_iter().filter(|t| t.kind != Kind::Comment).collect();
            for (range, item) in sections {
                let start = tokens.partition_point(|t| t.start < range.start);
                let end = tokens.partition_point(|t| t.end <= range.end);
                let part = &tokens[start..end];
                for prefix in &prefixes {
                    let local = file == path;
                    let mut add = |name: &str, t: &Token<'_>, role, detail: String, hint: bool| {
                        if local {
                            index.declarations.insert(t.start, role);
                        }
                        if !local && matches!(item, Item::Import { .. }) {
                            return;
                        }
                        let def =
                            Definition { file: file.clone(), start: t.start, end: t.end, role, detail, hint };
                        index.names.insert(format!("{prefix}{name}"), def);
                    };
                    match &item {
                        Item::Import { alias, names, .. } => {
                            if let Some(a) = alias {
                                add(a, &part[part.len() - 1], "namespace", String::new(), false);
                            }
                            for (_, n) in names {
                                if let Some(t) = part.iter().find(|t| t.text == n) {
                                    add(n, t, "op", String::new(), false);
                                }
                            }
                        }
                        Item::Record(n, fields) => add(n, &part[1], "type", schema(fields), false),
                        Item::Union(n, variants) => {
                            add(n, &part[1], "type", format!(" = {}", variants.join(" | ")), false)
                        }
                        Item::Fn(n, args, ..) => {
                            add(n, &part[1], "function", format!("({})", args.join(", ")), false)
                        }
                        Item::Op(n, _, actor) => {
                            let role = if actor.is_some() { "actor" } else { "op" };
                            add(n, &part[1 + usize::from(actor == &Some(true))], role, String::new(), false);
                        }
                        Item::Let(binding) => {
                            for n in &binding.names {
                                let table = map.and_then(|m| m.tables.get(&format!("{file}:{n}")));
                                let role = match &binding.value {
                                    _ if binding.temp => "temp",
                                    Expr::Loop { .. } => "loop",
                                    Expr::Binary(..) | Expr::Literal(_) => "variable",
                                    _ if table.is_some() => "table",
                                    Expr::Call(name, _) if name == "secret" => "variable",
                                    _ => "table",
                                };
                                let detail = if let Some(t) = table {
                                    schema(&t.schema)
                                } else if let Some(t) = &binding.ty {
                                    format!(": {}", ty(t))
                                } else if let Expr::Literal(v) = &binding.value {
                                    match serde_json::from_str::<Value>(v).map_err(runtime)? {
                                        Value::Bool(_) => ": bool",
                                        Value::String(_) => ": str",
                                        Value::Number(x) if x.is_f64() => ": float",
                                        Value::Number(_) => ": int",
                                        _ => "",
                                    }
                                    .into()
                                } else {
                                    String::new()
                                };
                                if let Some(t) = part.iter().find(|t| t.text == n) {
                                    let hint = binding.ty.is_none() && !detail.is_empty();
                                    add(n, t, role, detail, hint);
                                }
                                if let Expr::Table { cols, .. } = &binding.value {
                                    for col in cols {
                                        for c in &col.names {
                                            let Some(t) = part.windows(2).find(|w| {
                                                w[0].text == c && matches!(w[1].text, "=" | ":" | "," | ")")
                                            }) else {
                                                continue;
                                            };
                                            let ty = table
                                                .and_then(|t| {
                                                    t.schema.iter().find(|f| f.name == *c).map(|f| &f.ty)
                                                })
                                                .or(col.ty.as_ref());
                                            let detail =
                                                ty.map_or_else(String::new, |x| format!(": {}", self::ty(x)));
                                            add(
                                                &format!("{n}.{c}"),
                                                &t[0],
                                                if col.temp { "temp" } else { "property" },
                                                detail,
                                                ty.is_some() && col.ty.is_none(),
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        Item::Tune(..) if local => {
                            index
                                .tune
                                .extend(part.windows(2).filter(|w| w[1].text == "=").map(|w| w[0].start));
                        }
                        _ => {}
                    }
                }
            }
        }
        Ok(index)
    }
}
