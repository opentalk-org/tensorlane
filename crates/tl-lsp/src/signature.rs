//! Use the very same static signatures as call binding. Never import user code.
use super::{Kind, Token, Value, index::ty, json};
use tl_leaf::{self as leaf, Annotation, Sources};

#[derive(Clone, Default)]
pub(super) struct Function {
    pub doc: Option<String>,
    pub line: Option<usize>,
    pub constructor: Option<Vec<String>>,
    service: bool,
    pub params: Vec<String>,
    result: String,
    pub target: Option<(String, usize, usize)>,
}

fn annotation(a: &Annotation) -> String {
    match a {
        Annotation::Service => "actor".to_string(),
        Annotation::Cell(t) => ty(t),
        Annotation::List(t) => format!("list[{}]", annotation(t)),
        Annotation::Iterator(t) => format!("Iterator[{}]", annotation(t)),
        Annotation::Tuple(ts) => {
            format!("tuple[{}]", ts.iter().map(annotation).collect::<Vec<_>>().join(", "))
        }
        Annotation::Union(names) => names.join(" | "),
    }
}

pub(super) fn inspect(sources: &Sources<'_>, file: &str, name: &str) -> Option<Function> {
    let sig = leaf::inspect_in(sources, file, name).ok()?;
    let params = |args: &[leaf::Param]| {
        args.iter()
            .map(|p| {
                let optional = if p.default { " = …" } else { "" };
                format!("{}: {}{optional}", p.name, annotation(&p.ty))
            })
            .collect()
    };
    let target = leaf::symbol_offset(sources, file, name).map(|pos| (file.to_owned(), pos, pos + name.len()));
    let doc = sig.source.doc;
    Some(Function {
        params: params(&sig.params),
        service: sig.output == Annotation::Service,
        constructor: sig.constructor.as_deref().map(params),
        doc,
        line: target
            .as_ref()
            .and_then(|(_, at, _)| Some(sources.text(file).ok()?[..*at].lines().count().max(1))),
        result: format!(" → {}", annotation(&sig.output)),
        target,
    })
}

impl Function {
    pub fn local(names: &[String]) -> Self {
        Self { params: names.to_owned(), ..Default::default() }
    }

    pub fn bound(&self) -> Self {
        Self { constructor: None, ..self.clone() }
    }
    pub fn args(&self) -> &[String] {
        self.constructor.as_deref().unwrap_or(&self.params)
    }
    pub fn detail(&self) -> String {
        if self.service {
            return format!("({}){}", self.args().join(", "), self.result);
        }
        if let Some(args) = &self.constructor {
            return format!("({}), call({}){}", args.join(", "), self.params.join(", "), self.result);
        }
        format!("({}){}", self.params.join(", "), self.result)
    }

    pub fn help(&self, name: &str, active: usize) -> Value {
        let parameters = self.args().iter().map(|p| json!({"label":p})).collect::<Vec<_>>();
        let label = if self.constructor.is_some() {
            format!("{name}({})", self.args().join(", "))
        } else {
            format!("{name}{}", self.detail())
        };
        json!({"signatures":[{"label":label,"documentation":self.doc.as_deref().unwrap_or(""),"parameters":parameters}],
               "activeSignature":0,"activeParameter":active.min(self.args().len().saturating_sub(1))})
    }
}

pub(super) struct Call<'a> {
    pub name: &'a str,
    pub open: usize,
    pub argument: usize,
    pub current: usize,
}

/// Count commas at this call's own depth. String, comment and SQL tokens are opaque.
pub(super) fn call<'a>(src: &'a str, tokens: &[Token<'a>]) -> Option<Call<'a>> {
    let mut depth = 0;
    let mut argument = 0;
    let mut current = None;
    for (i, t) in tokens.iter().enumerate().rev() {
        match t.text {
            ")" | "]" | "}" => depth += 1,
            "(" if depth == 0 => {
                let function = tokens.get(i.checked_sub(1)?)?;
                if function.kind != Kind::Ident {
                    return None;
                }
                return Some(Call {
                    name: super::name_at(src, function.start)?.0,
                    open: t.start,
                    argument,
                    current: current.unwrap_or(i + 1),
                });
            }
            "(" | "[" | "{" if depth > 0 => depth -= 1,
            "," if depth == 0 => {
                current.get_or_insert(i + 1);
                argument += 1;
            }
            // An unmatched call in a previous declaration ends at this line.
            word if depth == 0
                && super::syntax::item_start(word)
                && i > 0
                && src[tokens[i - 1].end..t.start].contains(['\r', '\n'])
                && (tokens
                    .get(i + 1)
                    .is_some_and(|next| matches!(next.kind, Kind::Ident | Kind::String))
                    || !matches!(tokens[i - 1].text, "." | "," | "(" | "@")) =>
            {
                return None;
            }
            _ => {}
        }
    }
    None
}
