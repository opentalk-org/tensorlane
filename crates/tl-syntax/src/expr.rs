use super::{Expr, Kind, Parser, PersistMode, Result, Set, lexer};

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
        self.binary(1)
    }

    fn binary(&mut self, min: u8) -> Result<Expr> {
        if self.depth >= 64 {
            return Err(self.err("expression nesting too deep"));
        }
        self.depth += 1;
        let mut lhs = self.postfix()?;
        let mut chain = 0;
        while priority(self.peek()) >= min {
            let op = self.peek();
            self.pos += 1;
            let rhs = self.binary(priority(op) + 1)?;
            lhs = Expr::Binary(Box::new(lhs), op.into(), Box::new(rhs));
            chain += 1;
            if chain > 128 {
                return Err(self.err("expression too long"));
            }
        }
        self.depth -= 1;
        Ok(lhs)
    }

    pub(super) fn atom(&mut self) -> Result<Expr> {
        use Expr::{Binary, Call, List, Literal, Loop, Record, Ref, Spread, Sql, Tuple, Version};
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
            let rhs = self.binary(7)?;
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
                let n = self.size()?;
                self.eat(",");
                self.expect(")")?;
                Some(n)
            } else {
                None
            };
            let until = self.eat("until").then(|| self.binary(1).map(Box::new)).transpose()?;
            if max.is_none() && until.is_none() {
                return Err(self.err("loop requires until or a positive max_iters"));
            }
            let (body, result) = self.body(&[])?;
            return Ok(Loop { max, until, body, result: result.map(|(result, _)| Box::new(result)) });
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
        // A secret or side input is a primary expression in its own
        // right. Only references can have a dotted path or version suffix.
        if matches!(token.text, "secret" | "broadcast" | "latest") {
            let name = self.ident()?;
            let args = self.arguments(&name)?;
            return Ok(Call(name, args));
        }
        let first = self.name()?;
        let name = self.dotted(first, true)?;
        let mut value = if self.peek() == "(" && !self.pattern_ahead() {
            let args = self.arguments(&name)?;
            Call(name, args)
        } else {
            Ref(name)
        };
        for _ in 0..64 {
            if self.eat("@") {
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

    // A destructured column may start immediately after a bare reference.
    fn pattern_ahead(&self) -> bool {
        let trailing =
            self.tokens[self.pos + 1..].iter().take_while(|t| t.kind == Kind::Ident || t.text == ",").count()
                + 1;
        self.look(trailing) == ")" && self.look(trailing + 1) == "="
    }

    fn postfix(&mut self) -> Result<Expr> {
        let mut value = self.atom()?;
        let mut count = 0;
        loop {
            let word = self.peek();
            if word == "extend" {
                value = self.extend(value)?;
            } else if matches!(self.look(1), "{" | "")
                && (self.context_word("pick") || self.context_word("omit"))
            {
                let start = self.tokens[self.pos - 1].start;
                if let Some(visit) = &mut self.projection {
                    visit(start, &value);
                }
                let fields = self.project_fields(word, start, value.shared_spread())?;
                value = Expr::Project { source: Box::new(value), fields, omit: word == "omit" };
            } else {
                return Ok(value);
            }
            count += 1;
            if count > 128 {
                return Err(self.err("expression too long"));
            }
        }
    }

    fn project_fields(
        &mut self,
        word: &str,
        start: usize,
        shared_spread: bool,
    ) -> Result<Vec<super::PickField>> {
        let open = self.at();
        self.expect("{")?;
        let mut fields = vec![];
        let mut seen_sources = Set::new();
        let mut seen_outputs = Set::new();
        while self.peek() != "}" {
            let source = self.name()?;
            if !seen_sources.insert(source.clone()) {
                return Err(self.err(&format!("duplicate name {source}")));
            }
            let optional = if self.peek() == "?" {
                if word != "pick" || !shared_spread {
                    return Err(self.err("optional fields require a shared pick on a spread"));
                }
                self.pos += 1;
                true
            } else {
                false
            };
            let alias = if self.eat("as") {
                if word != "pick" {
                    return Err(self.err("omit cannot rename fields"));
                }
                let target = self.name()?;
                if target == source {
                    return Err(self.err(&format!("redundant rename '{source} as {target}'")));
                }
                Some(target)
            } else {
                None
            };
            let out = alias.as_deref().unwrap_or(&source);
            if !seen_outputs.insert(out.to_owned()) {
                return Err(self.err(&format!("duplicate output column {out}")));
            }
            fields.push(super::PickField { source, alias, optional });
            if !self.eat(",") {
                break;
            }
        }
        self.close(open, "}")?;
        if fields.is_empty() {
            return Err(lexer::error(self.src, start, &format!("{word} requires at least one field")));
        }
        Ok(fields)
    }

    fn extend(&mut self, base: Expr) -> Result<Expr> {
        let (source, mut cols) = match base {
            Expr::Extend { source, cols } => (source, cols),
            other => (Box::new(other), vec![]),
        };
        let mut names: Set<_> = cols.iter().flat_map(|col| col.names.iter().cloned()).collect();
        while self.eat("extend") {
            self.block()?;
            if self.peek() == "}" {
                return Err(self.err("extend requires at least one column"));
            }
            while self.peek() != "}" {
                self.line();
                let persist = if self.eat("temp") {
                    PersistMode::Ephemeral
                } else if !matches!(self.look(1), "=" | ":") && self.context_word("store") {
                    PersistMode::Stored
                } else if !matches!(self.look(1), "=" | ":") && self.context_word("disk") {
                    PersistMode::Disk
                } else {
                    PersistMode::Auto
                };
                let col = self.binding(persist)?;
                if !col.variants.is_empty() {
                    return Err(self.err("extend columns must be positional"));
                }
                for name in &col.names {
                    if !names.insert(name.clone()) {
                        return Err(self.err(&format!("duplicate column '{name}'")));
                    }
                }
                cols.push(col);
            }
            self.expect("}")?;
        }
        Ok(Expr::Extend { source, cols })
    }
}
