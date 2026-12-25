//! Tensorlane concrete syntax. The parser also records layout boundaries for the
//! formatter. Embedded SQL keeps the original literal and comment spelling.
#![forbid(unsafe_code)]
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Field, PersistMode, Schema, TypeSpec};

mod arguments;
pub use arguments::{Arguments, Clause};
mod expr;
mod fmt;
mod lexer;
mod parser;
mod precedence;
pub use precedence::{regroup as regroup_sql, regrouped as regrouped_condition};
mod sample;
pub use sample::{PREVIEW_ROWS, sample_source};
mod sql;

pub use fmt::format;
pub use lexer::{Kind, Token, lex};
pub(crate) use lexer::{canonical_number, lex_splice};
mod query;
pub use query::{
    parse as parse_sql, references as sql_references, sql_error, sql_tokens, unbound as parse_unbound_sql,
};

// `Op` ends with its declaration's span and `Fn` with its return expression's span.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Item {
    Import { path: String, offset: usize, alias: Option<String>, names: Vec<(String, String)> },
    Record(String, Schema),
    External(String, ExternalSchema),
    Union(String, Vec<String>),
    Let(Binding),
    Op(String, Expr, Option<bool>, Span),
    Fn(String, Vec<String>, Vec<Item>, Expr, Span),
    Tune(Vec<String>, Vec<(String, Expr)>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExternalSchema {
    Named(String),
    Inline(Schema),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub names: Vec<String>,
    pub variants: Vec<String>,
    pub ty: Option<TypeSpec>,
    pub persist: PersistMode,
    pub value: Expr,
    /// From the first bound name to the end of the value.
    pub span: Span,
}

/// A byte range in the file that declares a statement. Positions are
/// presentation data for editors: two trees that differ only in layout are
/// equal, so a span never affects formatting round trips, declaration
/// identity, op hashes or call keys.
#[derive(Clone, Copy, Debug, Eq)]
pub struct Span {
    pub start: usize,
    pub end: usize,
}

impl PartialEq for Span {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PickField {
    pub source: String,
    pub alias: Option<String>,
    pub optional: bool,
}

impl PickField {
    pub fn output(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.source)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Ref(String),
    Literal(String),
    Sql(String),
    Call(String, Box<Arguments>),
    Extend { source: Box<Expr>, cols: Vec<Binding> },
    Project { source: Box<Expr>, fields: Vec<PickField>, omit: bool },
    List(Vec<Expr>),
    Tuple(Vec<Expr>),
    Spread(Box<Expr>),
    Record(Vec<(String, Expr)>),
    Version(Box<Expr>, String),
    Binary(Box<Expr>, String, Box<Expr>),
    Loop { max: Option<u32>, until: Option<Box<Expr>>, body: Vec<Item>, result: Option<Box<Expr>> },
}

impl Expr {
    /// Peel only consecutive projections, in the order they apply to the base.
    pub fn projections(&self) -> (&Expr, Vec<&Expr>) {
        let mut base = self;
        let mut steps = Vec::new();
        while let Self::Project { source, .. } = base {
            steps.push(base);
            base = source;
        }
        steps.reverse();
        (base, steps)
    }

    // A projection chain still operates on each writer until a binding or extension.
    pub fn shared_spread(&self) -> bool {
        matches!(self.projections().0, Self::List(items) if !items.is_empty() && items.iter().all(|item| matches!(item, Self::Spread(_))))
    }

    // A view can change the visible fields without changing the operation
    // whose logical batch size is determined before lowering.
    pub fn producer(&self) -> &Self {
        let mut expr = self;
        while let Self::Project { source, .. } | Self::Extend { source, .. } = expr {
            expr = source;
        }
        expr
    }

    pub fn source(&self) -> &Self {
        if let Self::Extend { source, .. } = self { source } else { self }
    }
}

pub fn parse(src: &str) -> Result<Vec<Item>> {
    Ok(parse_items(&mut Parser::new(src)?)?.into_iter().map(|(_, item)| item).collect())
}

/// Retain intact declarations on either side of an unfinished editor statement.
/// Compilation, code generation and formatting still require a complete parse.
pub fn sections(src: &str, keywords: &mut Set<usize>) -> Result<Vec<(std::ops::Range<usize>, Item)>> {
    inspect(src, keywords, |_, _| {})
}

/// Report a projection's input even when the editor has not completed its field list.
pub fn inspect(
    src: &str,
    keywords: &mut Set<usize>,
    mut visit: impl FnMut(usize, &Expr),
) -> Result<Vec<(std::ops::Range<usize>, Item)>> {
    let mut parser = Parser::new(src)?;
    parser.projection = Some(&mut visit);
    let mut items = Vec::new();
    let mut skipped = 0;
    while !parser.peek().is_empty() {
        let first = parser.pos;
        let start = parser.at();
        if let Ok(item) = parser.item(true)
            && (parser.peek().is_empty() || starts_item(parser.peek(), parser.look(1)))
        {
            items.push((start..parser.tokens[parser.pos - 1].end, item));
            continue;
        }
        // A trailing dot can consume the next declaration keyword as a field.
        // Look again from the failed statement. Never lift function/loop locals
        // out of braces, or scan inside a comment, quoted literal or SQL token.
        skipped += 1;
        if skipped > 16 {
            break;
        }
        let mut braces = 0usize;
        let tokens = &parser.tokens;
        parser.pos = tokens.len();
        parser.depth = 0;
        for (i, t) in tokens.iter().enumerate().skip(first) {
            if i > first
                && braces == 0
                && starts_item(t.text, tokens.get(i + 1).map_or("", |t| t.text))
                && src[tokens[i - 1].end..t.start].contains(['\n', '\r'])
            {
                parser.pos = i;
                break;
            }
            match t.text {
                "{" => braces += 1,
                "}" => braces = braces.saturating_sub(1),
                _ => {}
            }
        }
    }
    *keywords = parser.layout.keywords;
    Ok(items)
}

fn starts_item(word: &str, next: &str) -> bool {
    item_start(word) || (matches!(word, "store" | "disk") && next == "let")
}

pub fn item_start(word: &str) -> bool {
    matches!(
        word,
        "let"
            | "temp"
            | "op"
            | "actor"
            | "deterministic"
            | "external"
            | "import"
            | "from"
            | "type"
            | "fn"
            | "tune"
    )
}

pub fn parse_indexed(src: &str, mut record: impl FnMut(&str, usize)) -> Result<Vec<Item>> {
    let mut parser = Parser::new(src)?;
    let items = parse_items(&mut parser)?;
    for (range, item) in &items {
        let start = parser.tokens.partition_point(|t| t.start < range.start);
        let mut tokens = parser.tokens[start..].iter().take_while(|t| t.end <= range.end);
        if matches!(item, Item::Let(_)) {
            let _ = tokens.find(|t| t.text == "let");
        }
        for name in names(item) {
            if let Some(t) = tokens.find(|t| t.text == name) {
                record(&name, t.start);
            }
        }
    }
    Ok(items.into_iter().map(|(_, item)| item).collect())
}

fn parse_items(parser: &mut Parser<'_>) -> Result<Vec<(std::ops::Range<usize>, Item)>> {
    let src = parser.src;
    let mut items = Vec::new();
    let mut names = Set::new();
    while !parser.peek().is_empty() {
        let start = parser.at();
        let item = parser.item(true)?;
        item.declare(&mut names).map_err(|msg| lexer::error(src, start, &msg))?;
        items.push((start..parser.tokens[parser.pos - 1].end, item));
    }
    Ok(items)
}

impl Item {
    fn declare(&self, scope: &mut Set<String>) -> std::result::Result<(), String> {
        let mut add = |name: &String| {
            if scope.insert(name.clone()) {
                Ok(())
            } else {
                Err(format!("duplicate declaration of '{name}'"))
            }
        };
        match self {
            Self::Import { alias, names, .. } => {
                alias.iter().chain(names.iter().map(|(_, local)| local)).try_for_each(add)
            }
            Self::External(n, _)
            | Self::Record(n, _)
            | Self::Union(n, _)
            | Self::Op(n, ..)
            | Self::Fn(n, ..) => add(n),
            Self::Let(binding) => binding.names.iter().try_for_each(add),
            Self::Tune(..) => Ok(()),
        }
    }
}

#[derive(Default)]
struct Layout {
    lines: Set<usize>,
    blocks: Set<usize>,
    delimited: Map<usize, usize>,
    unary: Set<usize>,
    option_operators: Set<usize>,
    keywords: Set<usize>,
}

type ProjectionVisitor<'a> = &'a mut dyn FnMut(usize, &Expr);

struct Parser<'s> {
    projection: Option<ProjectionVisitor<'s>>,
    src: &'s str,
    tokens: Vec<Token<'s>>,
    pos: usize,
    depth: usize,
    layout: Layout,
}

pub fn names(item: &Item) -> Vec<String> {
    match item {
        Item::Let(b) => b.names.clone(),
        Item::External(n, _)
        | Item::Op(n, ..)
        | Item::Record(n, ..)
        | Item::Union(n, ..)
        | Item::Fn(n, ..) => vec![n.clone()],
        Item::Import { alias: Some(a), .. } => vec![a.clone()],
        Item::Import { names, .. } => names.iter().map(|(_, n)| n.clone()).collect(),
        _ => vec![],
    }
}

pub fn syntax_offset(text: &str, message: &str) -> usize {
    let mut nums = message.split(':').map_while(|s| s.parse::<usize>().ok());
    let line = nums.next().unwrap_or(1);
    let col = nums.next().unwrap_or(1);
    offset(text, line, col)
}

pub fn offset(text: &str, line: usize, col: usize) -> usize {
    let start = text.split_inclusive('\n').take(line.saturating_sub(1)).map(str::len).sum::<usize>();
    start + text[start..].chars().take(col.saturating_sub(1)).map(char::len_utf8).sum::<usize>()
}
