use super::{
    Binding, Error, Expr, ExternalSchema, Field, Item, Kind, Layout, Parser, Result, Schema, Set, TypeSpec,
    lex, lexer,
};

pub(super) fn primitive(name: &str) -> Option<TypeSpec> {
    use TypeSpec::{Blob, Bool, Bytes, Float, Int, Str, Tensor, Timestamp};
    Some(match name {
        "int" => Int,
        "str" => Str,
        "float" => Float,
        "bool" => Bool,
        "blob" => Blob,
        "tensor" => Tensor(vec![]),
        "bytes" => Bytes,
        "timestamp" => Timestamp,
        _ => return None,
    })
}

// Keep the full dtype in Tensor. Only its scalar category is needed for
// annotations in languages without a distinct type for each numeric width.
pub(crate) fn tensor_element(dtype: &str) -> Result<TypeSpec> {
    Ok(match dtype {
        "bool" => TypeSpec::Bool,
        "f16" | "f32" | "f64" => TypeSpec::Float,
        "i8" | "i16" | "i32" | "i64" | "u8" | "u16" | "u32" | "u64" => TypeSpec::Int,
        _ => return Err(super::invalid(format!("unsupported tensor element type {dtype}"))),
    })
}

fn reserved(name: &str) -> bool {
    primitive(name).is_some()
        || matches!(
            name,
            "list"
                | "from"
                | "import"
                | "as"
                | "pkg"
                | "type"
                | "let"
                | "external"
                | "extend"
                | "temp"
                | "op"
                | "actor"
                | "deterministic"
                | "fn"
                | "return"
                | "loop"
                | "until"
                | "stream"
                | "broadcast"
                | "latest"
                | "sql"
                | "secret"
                | "key"
                | "tune"
                | "true"
                | "false"
                | "none"
                | "dict"
                | "Any"
        )
}

impl<'s> Parser<'s> {
    pub(super) fn new(src: &'s str) -> Result<Self> {
        let tokens: Vec<_> = lex(src)?.into_iter().filter(|t| t.kind != Kind::Comment).collect();
        Ok(Self { src, tokens, pos: 0, depth: 0, layout: Layout::default(), projection: None })
    }
    pub(super) fn look(&self, n: usize) -> &'s str {
        self.tokens.get(self.pos + n).map_or("", |t| t.text)
    }
    pub(super) fn peek(&self) -> &'s str {
        self.look(0)
    }
    pub(super) fn at(&self) -> usize {
        self.tokens.get(self.pos).map_or(self.src.len(), |t| t.start)
    }
    pub(super) fn err(&self, msg: &str) -> Error {
        lexer::error(self.src, self.at(), msg)
    }
    pub(super) fn eat(&mut self, s: &str) -> bool {
        if self.peek() == s {
            self.pos += 1;
            return true;
        }
        false
    }
    pub(super) fn expect(&mut self, s: &str) -> Result<()> {
        self.eat(s).then_some(()).ok_or_else(|| self.err(&format!("expected '{s}'")))
    }
    pub(super) fn line(&mut self) {
        self.layout.lines.insert(self.at());
    }
    pub(super) fn block(&mut self) -> Result<()> {
        self.layout.blocks.insert(self.at());
        self.expect("{")
    }
    pub(super) fn close(&mut self, start: usize, delim: &str) -> Result<()> {
        self.layout.delimited.insert(start, self.at());
        self.expect(delim)
    }
    pub(super) fn ident(&mut self) -> Result<String> {
        if let Some(t) = self.tokens.get(self.pos).filter(|t| t.kind == Kind::Ident) {
            self.pos += 1;
            Ok(t.text.into())
        } else {
            Err(self.err("expected identifier"))
        }
    }
    pub(super) fn name(&mut self) -> Result<String> {
        if self.peek().starts_with('_') || reserved(self.peek()) {
            return Err(self.err(&format!("reserved identifier '{}'", self.peek())));
        }
        self.ident()
    }
    pub(super) fn string(&mut self) -> Result<String> {
        let value = serde_json::from_str(self.peek()).map_err(|_| self.err("expected quoted path"))?;
        self.pos += 1;
        Ok(value)
    }
    pub(super) fn dotted(&mut self, mut name: String, wildcard: bool) -> Result<String> {
        while self.eat(".") {
            name.push('.');
            if wildcard && self.eat("*") {
                name.push('*');
            } else {
                name.push_str(&self.ident()?);
            }
        }
        Ok(name)
    }

    pub(super) fn item(&mut self, top: bool) -> Result<Item> {
        self.line();
        if self.eat("let") {
            return self.binding(false).map(Item::Let);
        }
        if self.eat("temp") {
            self.expect("let")?;
            return self.binding(true).map(Item::Let);
        }
        if matches!(self.peek(), "op" | "actor" | "deterministic") {
            let actor = if self.eat("op") {
                None
            } else {
                let deterministic = self.eat("deterministic");
                self.expect("actor")?;
                Some(deterministic)
            };
            let name = self.name()?;
            self.expect("=")?;
            return Ok(Item::Op(name, self.expr()?, actor));
        }
        if !top {
            return Err(self.err("expected let, op, actor or return in body"));
        }
        if self.eat("external") {
            let name = self.name()?;
            self.expect(":")?;
            let schema = if self.peek() == "{" {
                self.block()?;
                let fields = self.fields()?;
                self.expect("}")?;
                ExternalSchema::Inline(fields)
            } else {
                let first = self.name()?;
                ExternalSchema::Named(self.dotted(first, false)?)
            };
            return Ok(Item::External(name, schema));
        }
        if self.eat("import") {
            let offset = self.at();
            let path = self.string()?;
            let alias = self.eat("as").then(|| self.name()).transpose()?;
            if !path.ends_with(".tlane") || (path.contains('*') && alias.is_none()) {
                return Err(self.err("expected a .tlane module or aliased glob"));
            }
            return Ok(Item::Import { path, offset, alias, names: vec![] });
        }
        if self.eat("from") {
            let pkg = self.eat("pkg");
            let offset = self.at();
            let mut path = self.string()?;
            if pkg {
                path.insert_str(0, "pkg:");
            } else if !path.ends_with(".py") && !path.ends_with(".rs") {
                return Err(self.err("expected a .py or .rs import"));
            }
            self.expect("import")?;
            let start = self.at();
            let parens = self.eat("(");
            let mut names = vec![];
            loop {
                let original = self.name()?;
                let local = if self.eat("as") { self.name()? } else { original.clone() };
                names.push((original, local));
                if !self.eat(",") || (parens && self.peek() == ")") {
                    break;
                }
            }
            if parens {
                self.close(start, ")")?;
            }
            return Ok(Item::Import { path, offset, alias: None, names });
        }
        if self.eat("type") {
            let name = self.name()?;
            if self.eat("=") {
                let mut members = vec![self.name()?];
                self.expect("|")?;
                loop {
                    members.push(self.name()?);
                    if !self.eat("|") {
                        break;
                    }
                }
                return Ok(Item::Union(name, members));
            }
            self.block()?;
            let fields = self.fields()?;
            self.expect("}")?;
            return Ok(Item::Record(name, fields));
        }
        if self.eat("fn") {
            let name = self.name()?;
            let args = self.names(("(", ")"), |_, _| Ok(()))?;
            let (body, result) = self.body(&args)?;
            return Ok(Item::Fn(name, args, body, result.ok_or_else(|| self.err("missing fn return"))?));
        }
        if self.eat("tune") {
            let mut targets = vec![];
            if self.eat("*") {
                targets.push("*".into());
            } else {
                loop {
                    let name = self.name()?;
                    targets.push(self.dotted(name, true)?);
                    if !self.eat(",") {
                        break;
                    }
                }
            }
            let start = self.at();
            self.expect("{")?;
            let mut hints = vec![];
            loop {
                let key = self.ident()?;
                self.expect("=")?;
                hints.push((key, self.expr()?));
                self.eat(",");
                if self.peek() == "}" {
                    break;
                }
            }
            self.close(start, "}")?;
            return Ok(Item::Tune(targets, hints));
        }
        Err(self.err("expected a top-level declaration"))
    }

    pub(super) fn body(&mut self, params: &[String]) -> Result<(Vec<Item>, Option<Expr>)> {
        self.block()?;
        let mut items = vec![];
        let mut names = params.iter().cloned().collect();
        while !matches!(self.peek(), "}" | "return") {
            let start = self.at();
            let item = self.item(false)?;
            item.declare(&mut names).map_err(|msg| lexer::error(self.src, start, &msg))?;
            items.push(item);
        }
        self.line();
        let result = self.eat("return").then(|| self.expr()).transpose()?;
        self.expect("}")?;
        Ok((items, result))
    }
    pub(super) fn names(
        &mut self,
        (open, close): (&str, &str),
        mut suffix: impl FnMut(&mut Self, &str) -> Result<()>,
    ) -> Result<Vec<String>> {
        let start = self.at();
        self.expect(open)?;
        let mut names = vec![];
        let mut seen = Set::new();
        while self.peek() != close {
            if !seen.insert(self.peek()) {
                return Err(self.err(&format!("duplicate name {}", self.peek())));
            }
            let name = self.name()?;
            suffix(self, &name)?;
            names.push(name);
            if !self.eat(",") {
                break;
            }
        }
        self.close(start, close)?;
        Ok(names)
    }
    pub(super) fn binding(&mut self, temp: bool) -> Result<Binding> {
        let mut variants = vec![];
        let (names, ty) = if self.peek() == "(" {
            let names = self.names(("(", ")"), |p, _| {
                if p.eat(":") {
                    let first = p.name()?;
                    variants.push(p.dotted(first, false)?);
                }
                Ok(())
            })?;
            if !variants.is_empty() && variants.len() != names.len() {
                return Err(self.err("type every union binding or leave every positional binding untyped"));
            }
            if names.len() < 2 {
                return Err(self.err("expected at least two bindings"));
            }
            (names, None)
        } else {
            (vec![self.name()?], self.eat(":").then(|| self.ty(false)).transpose()?)
        };
        self.expect("=")?;
        let value = self.expr()?;
        Ok(Binding { names, variants, ty, temp, value })
    }

    fn ty(&mut self, nested: bool) -> Result<TypeSpec> {
        use TypeSpec::{List, Named, Nullable, Tensor};
        let name = self.peek();
        let mut ty = if self.eat("list") {
            if nested {
                return Err(self.err("nested lists are forbidden"));
            }
            self.expect("[")?;
            let inner = self.ty(true)?;
            self.expect("]")?;
            List(Box::new(inner))
        } else if let Some(primitive) = primitive(name) {
            self.pos += 1;
            if name == "tensor" && self.eat("[") {
                let offset = self.at();
                let dtype = self.ident()?;
                tensor_element(&dtype).map_err(|e| lexer::error(self.src, offset, &e.to_string()))?;
                let mut args = vec![dtype];
                self.expect(",")?;
                loop {
                    let size = self.peek().replace('_', "");
                    if !self.tokens.get(self.pos).is_some_and(|t| t.kind == Kind::Number)
                        || size.parse::<u64>().unwrap_or(0) == 0
                    {
                        return Err(self.err("expected positive tensor dimension"));
                    }
                    args.push(size);
                    self.pos += 1;
                    if !self.eat(",") {
                        break;
                    }
                }
                self.expect("]")?;
                Tensor(args)
            } else {
                primitive
            }
        } else {
            Named(self.name()?)
        };
        if self.eat("?") {
            ty = Nullable(Box::new(ty));
        }
        Ok(ty)
    }
    pub(super) fn fields(&mut self) -> Result<Schema> {
        let mut fields = Schema::new();
        loop {
            self.line();
            let key = self.eat("key");
            let name = self.name()?;
            if fields.iter().any(|f| f.name == name) {
                return Err(self.err(&format!("duplicate field '{name}'")));
            }
            self.expect(":")?;
            let ty = self.ty(false)?;
            fields.push(Field { name, key, ty });
            self.eat(",");
            if self.peek() != "key" && self.look(1) != ":" {
                break;
            }
        }
        Ok(fields)
    }
}
