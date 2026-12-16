use super::{Expr, Kind, Parser, Result, Set, lexer, parser};

fn priority(op: &str) -> u8 {
    match op {
        "||" => 1,
        "&&" => 2,
        "==" | "!=" => 3,
        "<" | "<=" | ">" | ">=" => 4,
        "+" | "-" => 5,
        "*" | "/" => 6,
        _ => 0,
    }
}

impl Parser<'_> {
    pub(super) fn expr(&mut self) -> Result<Expr> {
        self.binary(1, true)
    }

    fn binary(&mut self, min: u8, allow_table: bool) -> Result<Expr> {
        if self.depth >= 64 {
            return Err(self.err("expression nesting too deep"));
        }
        self.depth += 1;
        let mut lhs = self.atom(allow_table)?;
        let mut chain = 0;
        while priority(self.peek()) >= min {
            let op = self.peek();
            self.pos += 1;
            let rhs = self.binary(priority(op) + 1, allow_table)?;
            lhs = Expr::Binary(Box::new(lhs), op.into(), Box::new(rhs));
            chain += 1;
            if chain > 128 {
                return Err(self.err("expression too long"));
            }
        }
        self.depth -= 1;
        Ok(lhs)
    }

    fn atom(&mut self, allow_table: bool) -> Result<Expr> {
        use Expr::{Binary, Call, List, Literal, Loop, Port, Record, Ref, Spread, Sql, Tuple, Version};
        let token = *self.tokens.get(self.pos).ok_or_else(|| self.err("expected expression"))?;
        if matches!(token.text, "-" | "!") {
            self.layout.unary.insert(self.at());
            self.pos += 1;
            if token.text == "-" && self.tokens.get(self.pos).is_some_and(|t| t.kind == Kind::Number) {
                let v = lexer::canonical_number(&format!("-{}", self.peek()))
                    .ok_or_else(|| self.err("numeric literal out of range"))?;
                self.pos += 1;
                return Ok(Literal(v));
            }
            let rhs = self.binary(7, allow_table)?;
            let (base, op) = if token.text == "!" { ("false", "==") } else { ("0", "-") };
            return Ok(Binary(Box::new(Literal(base.into())), op.into(), Box::new(rhs)));
        }
        if self.eat("sql") {
            if let Some(t) = self.tokens.get(self.pos).filter(|t| t.kind == Kind::Sql) {
                self.pos += 1;
                return Ok(Sql(t.text[1..t.text.len() - 1].into()));
            }
            return Err(self.err("expected SQL template"));
        }
        if self.eat("loop") {
            let max = if self.eat("(") {
                self.expect("max_iters")?;
                self.expect("=")?;
                let n = self
                    .peek()
                    .replace('_', "")
                    .parse::<u32>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| self.err("expected positive iteration count"))?;
                self.pos += 1;
                self.eat(",");
                self.expect(")")?;
                Some(n)
            } else {
                None
            };
            let until = self.eat("until").then(|| self.binary(1, false).map(Box::new)).transpose()?;
            let (body, result) = self.body(&[])?;
            return Ok(Loop { max, until, body, result: result.map(Box::new) });
        }
        if self.eat("[") {
            let mut list = vec![];
            while self.peek() != "]" {
                list.push(if self.eat("...") { Spread(Box::new(self.expr()?)) } else { self.expr()? });
                if !self.eat(",") {
                    break;
                }
            }
            self.close(token.start, "]")?;
            return Ok(List(list));
        }
        if self.eat("(") {
            let mut value = self.expr()?;
            if self.eat(",") {
                let mut values = vec![value];
                while self.peek() != ")" {
                    values.push(self.expr()?);
                    if !self.eat(",") {
                        break;
                    }
                }
                self.close(token.start, ")")?;
                value = Tuple(values);
            } else {
                self.expect(")")?;
            }
            return Ok(value);
        }
        if self.peek() == "{" {
            let field_ty = self.look(3);
            if matches!(self.look(1), "from" | "key")
                || (self.look(2) == ":"
                    && (parser::primitive(field_ty).is_some()
                        || field_ty == "list"
                        || self.type_names.contains(field_ty)))
            {
                return self.table(None);
            }
            self.pos += 1;
            let mut fields = vec![];
            while self.peek() != "}" {
                let name = self.name()?;
                if fields.iter().any(|(k, _)| k == &name) {
                    return Err(self.err(&format!("duplicate field '{name}'")));
                }
                self.expect(":")?;
                fields.push((name, self.expr()?));
                if !self.eat(",") {
                    break;
                }
            }
            self.close(token.start, "}")?;
            return Ok(Record(fields));
        }
        if token.kind == Kind::String {
            self.pos += 1;
            let value: String = serde_json::from_str(token.text).map_err(|_| self.err("invalid string"))?;
            return Ok(Literal(serde_json::Value::String(value).to_string()));
        }
        if token.kind == Kind::Number {
            let number = lexer::canonical_number(token.text)
                .ok_or_else(|| self.err("numeric literal out of range"))?;
            self.pos += 1;
            return Ok(Literal(number));
        }
        if self.eat("none") {
            return Ok(Literal("null".into()));
        }
        if self.eat("true") || self.eat("false") {
            return Ok(Literal(token.text.into()));
        }
        let mut name = if matches!(token.text, "secret" | "stream") { self.ident()? } else { self.name()? };
        name = self.dotted(name)?;
        if allow_table && self.peek() == "{" {
            return self.table(Some(Ref(name)));
        }
        let start = self.at();
        let mut value = if self.peek() == "(" && !self.pattern_ahead() {
            self.pos += 1;
            let mut args = vec![];
            let mut named = Set::new();
            while self.peek() != ")" {
                let key = if self.look(1) == "=" {
                    let k = self.ident()?;
                    if !named.insert(k.clone()) {
                        return Err(self.err(&format!("duplicate argument '{k}'")));
                    }
                    self.pos += 1;
                    k
                } else {
                    if !named.is_empty() {
                        return Err(self.err("positional argument after keyword"));
                    }
                    String::new()
                };
                args.push((key, self.expr()?));
                if !self.eat(",") {
                    break;
                }
            }
            self.close(start, ")")?;
            Call(name, args)
        } else {
            if matches!(token.text, "secret" | "stream") {
                return Err(self.err("expected call"));
            }
            Ref(name)
        };
        for _ in 0..64 {
            if self.eat("[") {
                let port = self.name()?;
                self.expect("]")?;
                value = Port(Box::new(value), port);
            } else if self.eat("@") {
                let version = if self.peek().starts_with('"') {
                    let s = serde_json::from_str(self.peek()).map_err(|_| self.err("invalid version"))?;
                    self.pos += 1;
                    s
                } else {
                    self.ident()?
                };
                value = Version(Box::new(value), version);
            } else {
                break;
            }
        }
        Ok(value)
    }

    // A parenthesized destructuring assignment can follow a bare `from table`.
    fn pattern_ahead(&self) -> bool {
        let trailing =
            self.tokens[self.pos + 1..].iter().take_while(|t| t.kind == Kind::Ident || t.text == ",").count()
                + 1;
        self.look(trailing) == ")" && self.look(trailing + 1) == "="
    }
    fn table(&mut self, mut from: Option<Expr>) -> Result<Expr> {
        self.block()?;
        let mut fields = vec![];
        let mut key = None;
        if from.is_none() {
            if self.eat("from") {
                if self.peek() == "[" && self.look(2) == "=" {
                    self.pos += 1;
                    self.expect("key")?;
                    self.expect("=")?;
                    key = Some(if self.peek().starts_with('"') {
                        let s =
                            serde_json::from_str(self.peek()).map_err(|_| self.err("invalid child key"))?;
                        self.pos += 1;
                        s
                    } else {
                        self.ident()?
                    });
                    self.eat(",");
                    self.expect("]")?;
                }
                from = Some(self.expr()?);
            } else {
                fields = self.fields()?;
            }
        }
        let mut cols = vec![];
        let mut names: Set<_> = fields.iter().map(|f| f.name.clone()).collect();
        while self.peek() != "}" {
            self.line();
            let temp = self.eat("temp");
            let col = self.binding(temp)?;
            for name in &col.names {
                if !names.insert(name.clone()) {
                    return Err(self.err(&format!("duplicate column '{name}'")));
                }
            }
            cols.push(col);
        }
        self.expect("}")?;
        Ok(Expr::Table { fields, from: from.map(Box::new), key, cols })
    }
}
