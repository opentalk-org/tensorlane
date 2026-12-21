use crate::error::Span;

/// One parsed `.tlane` file.
#[derive(Debug, Clone, PartialEq)]
pub struct Module {
    pub stmts: Vec<Stmt>,
}

/// Any statement parses anywhere; the checker restricts where each kind may appear.
#[derive(Debug, Clone, PartialEq)]
pub enum Stmt {
    Import(Import),
    Type(TypeDecl),
    External(External),
    Fn(FnDecl),
    Tune(Tune),
    Let(Binding),
    Op(OpDecl),
    Return { value: Expr, span: Span },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Ident {
    pub name: String,
    pub span: Span,
}

/// A decoded string literal.
#[derive(Debug, Clone, PartialEq)]
pub struct StringLit {
    pub value: String,
    pub span: Span,
}

/// A dotted name such as `int`, `bge.embeddings`, `models.*.metrics` or `*`; the checker
/// limits wildcards and segment counts per position.
#[derive(Debug, Clone, PartialEq)]
pub struct Path {
    pub segments: Vec<Segment>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Segment {
    Name(Ident),
    Wildcard(Span),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Import {
    Module {
        path: StringLit,      // import "models/bge.tlane"
        alias: Option<Ident>, // as bge
        span: Span,
    },
    Leaf {
        source: LeafSource,     // from "ops/train.py" | from pkg "lib.ops"
        items: Vec<ImportItem>, // import (a, b as c)
        span: Span,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum LeafSource {
    Path(StringLit),
    Package(StringLit),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImportItem {
    pub name: Ident,
    pub alias: Option<Ident>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypeDecl {
    pub name: Ident,
    pub ty: TypeExpr, // { … } | = A | B
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RecordSchema {
    pub fields: Vec<FieldDecl>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FieldDecl {
    pub key: Option<Span>, // key
    pub decl: Typed,
    pub span: Span,
}

/// `NAME [":" type]`: a record field, an external, a `let` name or a typed output.
#[derive(Debug, Clone, PartialEq)]
pub struct Typed {
    pub name: Ident,
    pub ty: Option<TypeExpr>,
    pub span: Span,
}

/// Every annotation parses as one; the checker restricts the forms each position allows.
#[derive(Debug, Clone, PartialEq)]
pub struct TypeExpr {
    pub kind: TypeKind,
    pub nullable: bool, // trailing ?
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TypeKind {
    Named(Path),                 // int | Order | prep.Order
    List(Box<TypeExpr>),         // list[int?]
    Tensor(Option<TensorShape>), // tensor | tensor[f32, 2, 2]
    Record(RecordSchema),        // { key id: str, note: str? }
    /// Loosest form: `A | B?` is `A | (B?)`.
    Union(Vec<TypeExpr>), // A | B
}

#[derive(Debug, Clone, PartialEq)]
pub struct TensorShape {
    pub dtype: Ident,           // f32
    pub dims: Vec<(u64, Span)>, // 2, 2
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct External {
    pub decl: Typed,
    pub span: Span,
}

/// No prefix means `auto`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Persist {
    Temp,
    Store,
    Disk,
}

/// A `let` statement or an `extend` column.
#[derive(Debug, Clone, PartialEq)]
pub struct Binding {
    pub persist: Option<(Persist, Span)>, // temp | store | disk
    pub pattern: Pattern,
    pub value: Expr,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Pattern {
    Name(Typed), // name: RawAudio
    /// All items typed routes a union, as in `(metrics: MetricRecord, ckpts: CheckpointRecord)`.
    Tuple {
        items: Vec<Typed>, // (a, b)
        span: Span,
    },
}

/// The constructor is any expression; the checker requires a call with plain arguments.
#[derive(Debug, Clone, PartialEq)]
pub struct OpDecl {
    pub deterministic: Option<Span>, // deterministic
    pub kind: OpKind,
    pub name: Ident,
    pub constructor: Expr,
    pub span: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpKind {
    Op,
    Actor,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FnDecl {
    pub name: Ident,
    pub params: Vec<Ident>,
    pub body: Vec<Stmt>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Tune {
    pub targets: Vec<Path>,      // tune * | tune embedder, models.*
    pub fields: Vec<KeywordArg>, // { batch = 64, timeout = 5m }
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Literal(Literal),
    Path(Path),
    Call(Call),
    Version {
        base: Box<Expr>,
        version: Version, // @v1 | @"experiments/baseline"
        span: Span,
    },
    List {
        items: Vec<ListItem>,
        span: Span,
    },
    Tuple {
        items: Vec<Expr>,
        span: Span,
    },
    Record {
        members: Vec<Member>,
        span: Span,
    },
    Sql(Sql),
    Loop(Loop),
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
        span: Span,
    },
    Binary {
        op: BinOp,
        left: Box<Expr>,
        right: Box<Expr>,
        span: Span,
    },
    Pick {
        base: Box<Expr>,
        items: Vec<ProjectionItem>,
        span: Span,
    },
    Omit {
        base: Box<Expr>,
        items: Vec<ProjectionItem>,
        span: Span,
    },
    Extend {
        base: Box<Expr>,
        columns: Vec<Binding>,
        span: Span,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Literal {
    pub value: LiteralValue,
    pub span: Span,
}

/// Numbers are unsigned; a leading `-` is a `UnaryOp::Neg`.
#[derive(Debug, Clone, PartialEq)]
pub enum LiteralValue {
    None,
    Bool(bool),
    Int(u64),
    Float(f64),
    Size(u64),     // bytes
    Duration(f64), // seconds
    String(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Version {
    Name(Ident),
    Ref(StringLit),
}

#[derive(Debug, Clone, PartialEq)]
pub enum ListItem {
    Expr(Expr),
    Spread {
        expr: Expr, // ...a
        span: Span,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Member {
    pub name: Ident,
    pub value: Expr,
}

/// An item of `pick` or `omit`; the checker allows `?` only in a pick chained on an all-spread
/// list, and neither `?` nor `as` in `omit`.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionItem {
    pub name: Ident,
    pub optional: Option<Span>, // aug?
    pub alias: Option<Ident>,   // as b
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Sql {
    pub parts: Vec<SqlPart>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlPart {
    Text(String, Span),
    /// `${…}`: a string, an optionally negated number, `true`/`false`/`none` or a path.
    Splice {
        value: Expr,
        span: Span,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Loop {
    pub args: Vec<Arg>,           // loop(max_iters = 200)
    pub until: Option<Box<Expr>>, // until ...
    pub body: Vec<Stmt>,
    pub span: Span,
}

/// Built-ins (`jsonl`, `parquet`, `broadcast`, `latest`, `secret`) are calls named after them.
#[derive(Debug, Clone, PartialEq)]
pub struct Call {
    pub callee: Path,
    pub args: Vec<Arg>,
    pub grouping: Option<Grouping>, // group by ... | group all | cogroup ...
    pub span: Span,
}

/// Kept in source order; the checker validates the order of each kind.
#[derive(Debug, Clone, PartialEq)]
pub enum Arg {
    Positional(Expr),
    Keyword(KeywordArg),
    Option(CallOption), // @batch=4
}

#[derive(Debug, Clone, PartialEq)]
pub struct KeywordArg {
    pub name: Ident,
    pub value: Expr,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Grouping {
    GroupBy {
        columns: Vec<Path>, // group by t.a, t.b
        span: Span,
    },
    GroupAll(Span),
    CogroupAll(Span),
    CogroupBy {
        equalities: Vec<Equality>, // cogroup by a.id == b.uid and a.d == b.d
        span: Span,
    },
}

/// `a.id == b.uid == c.user`.
#[derive(Debug, Clone, PartialEq)]
pub struct Equality {
    pub columns: Vec<Path>,
    pub span: Span,
}

/// `@name = value` or `@name <= value`; the checker validates names, values and combinations.
#[derive(Debug, Clone, PartialEq)]
pub struct CallOption {
    pub name: Ident,
    pub op: OptionOp,
    pub value: Expr,
    pub span: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionOp {
    Eq,
    LtEq,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOp {
    Not,
    Neg,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    Or,
    And,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    Add,
    Sub,
    Mul,
    Div,
}
