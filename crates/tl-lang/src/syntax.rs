//! Tensorlane concrete syntax. The parser also records layout boundaries for the
//! formatter. Embedded SQL keeps the original literal and comment spelling.
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Field, Schema, TypeSpec};

mod arguments;
pub(crate) use arguments::{Arguments, Clause};
mod expr;
mod fmt;
mod lexer;
mod parser;
mod sql;

pub use fmt::format;
pub use lexer::{Kind, Token, lex};
pub(crate) use lexer::{canonical_number, lex_splice};
pub(crate) use parser::tensor_element;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Item {
    Import { path: String, offset: usize, alias: Option<String>, names: Vec<(String, String)> },
    Record(String, Schema),
    External(String, ExternalSchema),
    Union(String, Vec<String>),
    Let(Binding),
    Op(String, Expr, Option<bool>),
    Fn(String, Vec<String>, Vec<Item>, Expr),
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
    pub temp: bool,
    pub value: Expr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Ref(String),
    Literal(String),
    Sql(String),
    Call(String, Box<Arguments>),
    Extend { source: Box<Expr>, cols: Vec<Binding> },
    Project { source: Box<Expr>, fields: Vec<String>, optional: Set<String>, omit: bool },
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
    pub(crate) fn projections(&self) -> (&Expr, Vec<&Expr>) {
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
    pub(crate) fn shared_spread(&self) -> bool {
        matches!(self.projections().0, Self::List(items) if !items.is_empty() && items.iter().all(|item| matches!(item, Self::Spread(_))))
    }

    // A view can change the visible fields without changing the operation
    // whose logical batch size is determined before lowering.
    pub(crate) fn producer(&self) -> &Self {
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

/// Retain complete items before an unfinished statement in an editor buffer.
/// Compilation, code generation and formatting still require a complete parse.
pub(crate) fn sections(src: &str, keywords: &mut Set<usize>) -> Result<Vec<(std::ops::Range<usize>, Item)>> {
    inspect(src, keywords, |_, _| {})
}

/// Report a projection's input even when the editor has not completed its field list.
pub(crate) fn inspect(
    src: &str,
    keywords: &mut Set<usize>,
    mut visit: impl FnMut(usize, &Expr),
) -> Result<Vec<(std::ops::Range<usize>, Item)>> {
    let mut parser = Parser::new(src)?;
    parser.projection = Some(&mut visit);
    let mut items = Vec::new();
    while !parser.peek().is_empty() {
        let start = parser.at();
        let Ok(item) = parser.item(true) else { break };
        items.push((start..parser.tokens[parser.pos - 1].end, item));
    }
    *keywords = parser.layout.keywords;
    Ok(items)
}

pub(crate) fn parse_indexed(src: &str, mut record: impl FnMut(&str, usize)) -> Result<Vec<Item>> {
    let mut parser = Parser::new(src)?;
    let items = parse_items(&mut parser)?;
    for (range, item) in &items {
        let start = parser.tokens.partition_point(|t| t.start < range.start);
        let mut tokens = parser.tokens[start..].iter().take_while(|t| t.end <= range.end);
        for name in crate::index::names(item) {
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
