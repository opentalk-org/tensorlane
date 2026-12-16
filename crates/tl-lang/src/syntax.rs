//! Tensorlane concrete syntax. The parser also records layout boundaries for the
//! formatter, so comments and inline SQL remain byte-for-byte source text.
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Field, Schema, TypeSpec};

mod expr;
mod fmt;
mod lexer;
mod parser;

pub use fmt::format;
pub(crate) use lexer::canonical_number;
pub use lexer::{Kind, Token, lex};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Item {
    Import { path: String, alias: Option<String>, names: Vec<(String, String)> },
    Record(String, Schema),
    Union(String, Vec<String>),
    Let(Binding),
    Op(String, Expr, Option<bool>),
    Fn(String, Vec<String>, Vec<Item>, Expr),
    Tune(Vec<String>, Vec<(String, Expr)>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub names: Vec<String>,
    pub ty: Option<TypeSpec>,
    pub temp: bool,
    pub value: Expr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Ref(String),
    Literal(String),
    Sql(String),
    Call(String, Vec<(String, Expr)>),
    Table { fields: Schema, from: Option<Box<Expr>>, key: Option<String>, cols: Vec<Binding> },
    List(Vec<Expr>),
    Tuple(Vec<Expr>),
    Spread(Box<Expr>),
    Record(Vec<(String, Expr)>),
    Port(Box<Expr>, String),
    Version(Box<Expr>, String),
    Binary(Box<Expr>, String, Box<Expr>),
    Loop { max: Option<u32>, until: Option<Box<Expr>>, body: Vec<Item>, result: Option<Box<Expr>> },
}

pub fn parse(src: &str) -> Result<Vec<Item>> {
    Ok(sections(src)?.into_iter().map(|(_, item)| item).collect())
}

pub(crate) fn sections(src: &str) -> Result<Vec<(std::ops::Range<usize>, Item)>> {
    parse_items(Parser::new(src)?)
}

pub(crate) fn parse_indexed(src: &str, mut record: impl FnMut(&str, usize)) -> Result<Vec<Item>> {
    let parser = Parser::new(src)?;
    for pair in parser.tokens.windows(2) {
        if matches!(pair[0].text, "let" | "op" | "type" | "fn" | "actor") {
            record(pair[1].text, pair[1].start);
        }
    }
    Ok(parse_items(parser)?.into_iter().map(|(_, item)| item).collect())
}

fn parse_items(mut parser: Parser<'_>) -> Result<Vec<(std::ops::Range<usize>, Item)>> {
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
            Self::Record(n, _) | Self::Union(n, _) | Self::Op(n, ..) | Self::Fn(n, ..) => add(n),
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
}

struct Parser<'s> {
    src: &'s str,
    tokens: Vec<Token<'s>>,
    pos: usize,
    depth: usize,
    layout: Layout,
    type_names: Set<&'s str>,
}
