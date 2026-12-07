//! Typed AST for the `.lane` v1 declarative dataflow language.

use serde::{Deserialize, Serialize};

/// 1-based line/column and byte offsets into the source text.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Span {
    pub line: usize,
    pub col: usize,
    pub start: usize,
    pub end: usize,
}

impl Span {
    pub const fn new(line: usize, col: usize, start: usize, end: usize) -> Self {
        Self { line, col, start, end }
    }

    pub const fn merge(self, other: Self) -> Self {
        Self { line: self.line, col: self.col, start: self.start, end: other.end }
    }
}

/// A parsed `.lane` source file.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct File {
    pub items: Vec<Item>,
}

/// Top-level or block-level declaration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Item {
    Namespace { name: String, span: Span },
    Project { name: String, args: Vec<Arg>, span: Span },
    Vars { path: String, span: Span },
    PyImport { source: String, items: Vec<PyImportItem>, span: Span },
    ModImport { path: String, glob: bool, alias: Option<String>, span: Span },
    OpDecl { name: String, value: Expr, span: Span },
    ActorDecl { name: String, value: Expr, span: Span },
    Let { pat: Pattern, tier: Tier, value: Expr, span: Span },
    Fn { name: String, params: Vec<String>, body: Vec<Item>, ret: Option<Expr>, span: Span },
    Tune { targets: Vec<Expr>, args: Vec<Arg>, span: Span },
    Storage { target: Expr, args: Vec<Arg>, span: Span },
    Worker { name: String, args: Vec<Arg>, span: Span },
    Run { name: String, args: Vec<Arg>, span: Span },
    Type(TypeDecl),
}

/// Body of a `.tlane` `type` declaration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TypeBody {
    Record(Vec<SchemaField>),
    Union(Vec<String>),
}

/// Top-level `type Name { ... }` or `type Alias = A | B` declaration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypeDecl {
    pub name: String,
    pub body: TypeBody,
    pub span: Span,
}

impl Item {
    pub fn span(&self) -> Span {
        match self {
            Self::Namespace { span, .. }
            | Self::Project { span, .. }
            | Self::Vars { span, .. }
            | Self::PyImport { span, .. }
            | Self::ModImport { span, .. }
            | Self::OpDecl { span, .. }
            | Self::ActorDecl { span, .. }
            | Self::Let { span, .. }
            | Self::Fn { span, .. }
            | Self::Tune { span, .. }
            | Self::Storage { span, .. }
            | Self::Worker { span, .. }
            | Self::Run { span, .. } => *span,
            Self::Type(td) => td.span,
        }
    }
}

/// One imported symbol in `from python("...") import name [as alias]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PyImportItem {
    pub name: String,
    pub alias: Option<String>,
    pub span: Span,
}

impl PyImportItem {
    pub fn local_name(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.name)
    }
}

/// Opt-in persistence tier selected by the assignment sigil.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Tier {
    /// `=` — unstored, uncached.
    Ephemeral,
    /// `~=` — per-cell/op cache only.
    Cached,
    /// `$=` — stored in project store + cached.
    Stored,
    /// `$~=` — stored + local worker NVMe disk cache.
    DiskCached,
}

impl Tier {
    pub const fn is_stored(self) -> bool {
        matches!(self, Self::Stored | Self::DiskCached)
    }

    pub const fn is_cached(self) -> bool {
        !matches!(self, Self::Ephemeral)
    }
}

/// Left-hand side binding pattern for `let` and table columns.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Pattern {
    Ident(String, Span),
    Typed { name: String, ty: TypeExpr, span: Span },
    Tuple(Vec<Pattern>, Span),
}

impl Pattern {
    pub fn span(&self) -> Span {
        match self {
            Self::Ident(_, s) | Self::Typed { span: s, .. } | Self::Tuple(_, s) => *s,
        }
    }

    /// Collect all bound identifier names in left-to-right order.
    pub fn bound_names(&self) -> Vec<&str> {
        let mut out = Vec::new();
        self.collect_names(&mut out);
        out
    }

    fn collect_names<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Self::Ident(name, _) | Self::Typed { name, .. } => out.push(name),
            Self::Tuple(pats, _) => {
                for p in pats {
                    p.collect_names(out);
                }
            }
        }
    }
}

/// Type expression used in empty editable root tables and optional contracts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TypeExpr {
    Named(String),
    List(Box<TypeExpr>),
    Dict(Box<TypeExpr>, Box<TypeExpr>),
    Optional(Box<TypeExpr>),
}

/// Positional or keyword argument in a call, `project`, `tune`, `storage`, `worker`, `run`, `stream`, or `sql(...)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Arg {
    pub name: Option<String>,
    pub value: Expr,
    pub span: Span,
}

/// Arithmetic binary operator.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
}

/// Literal value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Lit {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    None,
    DurationMs(u64),
    SizeBytes(u64),
}

/// Piece of a `` sql`...${expr}...` `` template string.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SqlPart {
    Text(String),
    Interp(Expr),
}

/// One `from` writer clause inside a `{ ... }` table block.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FromSource {
    pub key: Option<Expr>,
    pub expr: Expr,
    pub span: Span,
}

/// One typed schema field (`id: str`) inside an editable root table block.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaField {
    pub name: String,
    pub ty: TypeExpr,
    pub span: Span,
}

/// One computed column definition inside a table block.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ColDef {
    pub pat: Pattern,
    pub tier: Tier,
    pub value: Expr,
    pub span: Span,
}

/// Body of a table definition block `{ ... }`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TableBlock {
    #[serde(default)]
    pub base_type: Option<String>,
    pub sources: Vec<FromSource>,
    pub fields: Vec<SchemaField>,
    pub columns: Vec<ColDef>,
    pub inline_rows: Vec<Expr>,
}

/// Expression node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Expr {
    Ident(String, Span),
    Field { base: Box<Expr>, field: String, span: Span },
    Index { base: Box<Expr>, index: Box<Expr>, span: Span },
    VersionAt { base: Box<Expr>, tag: String, span: Span },
    Call { callee: Box<Expr>, args: Vec<Arg>, span: Span },
    Stream { target: Box<Expr>, args: Vec<Arg>, span: Span },
    Actor { callee: Box<Expr>, args: Vec<Arg>, span: Span },
    Loop { body: Vec<Item>, ret: Option<Box<Expr>>, span: Span },
    Sql { params: Vec<Arg>, parts: Vec<SqlPart>, span: Span },
    TableBlock(TableBlock, Span),
    List(Vec<Expr>, Span),
    Spread(Box<Expr>, Span),
    Tuple(Vec<Expr>, Span),
    Record(Vec<(String, Expr)>, Span),
    Lit(Lit, Span),
    BinOp { op: BinOp, lhs: Box<Expr>, rhs: Box<Expr>, span: Span },
}

impl Expr {
    pub fn span(&self) -> Span {
        match self {
            Self::Ident(_, s)
            | Self::Field { span: s, .. }
            | Self::Index { span: s, .. }
            | Self::VersionAt { span: s, .. }
            | Self::Call { span: s, .. }
            | Self::Stream { span: s, .. }
            | Self::Actor { span: s, .. }
            | Self::Loop { span: s, .. }
            | Self::Sql { span: s, .. }
            | Self::TableBlock(_, s)
            | Self::List(_, s)
            | Self::Spread(_, s)
            | Self::Tuple(_, s)
            | Self::Record(_, s)
            | Self::Lit(_, s)
            | Self::BinOp { span: s, .. } => *s,
        }
    }
}

pub(crate) fn rename_item(item: Item, subst: &std::collections::HashMap<String, Expr>) -> Item {
    let ren = |n: String| match subst.get(&n) {
        Some(Expr::Ident(nn, _)) => nn.clone(),
        _ => n,
    };
    match item {
        Item::Let { pat, tier, value, span } => {
            Item::Let { pat: rename_pat(pat, subst), tier, value: subst_expr(value, subst), span }
        }
        Item::OpDecl { name, value, span } => {
            Item::OpDecl { name: ren(name), value: subst_expr(value, subst), span }
        }
        Item::ActorDecl { name, value, span } => {
            Item::ActorDecl { name: ren(name), value: subst_expr(value, subst), span }
        }
        other => other,
    }
}

pub(crate) fn rename_pat(pat: Pattern, subst: &std::collections::HashMap<String, Expr>) -> Pattern {
    let ren = |n: String| match subst.get(&n) {
        Some(Expr::Ident(nn, _)) => nn.clone(),
        _ => n,
    };
    match pat {
        Pattern::Ident(n, s) => Pattern::Ident(ren(n), s),
        Pattern::Typed { name, ty, span } => Pattern::Typed { name: ren(name), ty, span },
        Pattern::Tuple(ps, s) => Pattern::Tuple(ps.into_iter().map(|p| rename_pat(p, subst)).collect(), s),
    }
}

pub(crate) fn subst_expr(expr: Expr, s: &std::collections::HashMap<String, Expr>) -> Expr {
    let f = |e: Expr| subst_expr(e, s);
    let fa = |args: Vec<Arg>| {
        args.into_iter().map(|a| Arg { name: a.name, value: f(a.value), span: a.span }).collect()
    };
    match expr {
        Expr::Ident(ref n, _) if s.contains_key(n) => s[n].clone(),
        Expr::Field { base, field, span } => Expr::Field { base: Box::new(f(*base)), field, span },
        Expr::Index { base, index, span } => {
            Expr::Index { base: Box::new(f(*base)), index: Box::new(f(*index)), span }
        }
        Expr::VersionAt { base, tag, span } => Expr::VersionAt { base: Box::new(f(*base)), tag, span },
        Expr::Call { callee, args, span } => {
            Expr::Call { callee: Box::new(f(*callee)), args: fa(args), span }
        }
        Expr::Stream { target, args, span } => {
            Expr::Stream { target: Box::new(f(*target)), args: fa(args), span }
        }
        Expr::Actor { callee, args, span } => {
            Expr::Actor { callee: Box::new(f(*callee)), args: fa(args), span }
        }
        Expr::Sql { params, parts, span } => Expr::Sql {
            params: fa(params),
            parts: parts
                .into_iter()
                .map(|p| match p {
                    SqlPart::Text(t) => SqlPart::Text(t),
                    SqlPart::Interp(e) => SqlPart::Interp(f(e)),
                })
                .collect(),
            span,
        },
        Expr::TableBlock(tb, span) => Expr::TableBlock(
            TableBlock {
                base_type: tb.base_type,
                sources: tb
                    .sources
                    .into_iter()
                    .map(|src| FromSource { key: src.key.map(f), expr: f(src.expr), span: src.span })
                    .collect(),
                fields: tb.fields,
                columns: tb
                    .columns
                    .into_iter()
                    .map(|c| ColDef { pat: c.pat, tier: c.tier, value: f(c.value), span: c.span })
                    .collect(),
                inline_rows: tb.inline_rows.into_iter().map(f).collect(),
            },
            span,
        ),
        Expr::Spread(inner, sp) => Expr::Spread(Box::new(f(*inner)), sp),
        Expr::List(xs, sp) => Expr::List(xs.into_iter().map(f).collect(), sp),
        Expr::Tuple(xs, sp) => Expr::Tuple(xs.into_iter().map(f).collect(), sp),
        Expr::Record(xs, sp) => Expr::Record(xs.into_iter().map(|(k, v)| (k, f(v))).collect(), sp),
        Expr::BinOp { op, lhs, rhs, span } => {
            Expr::BinOp { op, lhs: Box::new(f(*lhs)), rhs: Box::new(f(*rhs)), span }
        }
        other => other,
    }
}
