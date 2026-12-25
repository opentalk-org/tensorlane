//! Invocation clauses belong to the call, never to its last argument.
use super::{Expr, Kind, Parser, Result, Set};
use tl_graph::InputOrder;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Clause {
    #[default]
    Rows,
    GroupAll,
    CogroupAll,
    GroupBy(Vec<String>, Option<u32>),
    CogroupBy(Vec<Vec<String>>),
    Window(u32),
    Ranks(u32),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Arguments {
    pub args: Vec<(String, Expr)>,
    pub scope: Clause,
    pub batch_limit: Option<u32>,
    pub key: Vec<String>,
    pub order: Option<InputOrder>,
}

impl Arguments {
    /// Parse only the complete arguments preceding an editor insertion point.
    pub fn prefix(name: &str, prefix: &str) -> Option<Box<Self>> {
        Parser::new(&format!("{prefix})")).ok()?.arguments(name).ok()
    }

    pub fn plain(&self) -> Result<&[(String, Expr)]> {
        if self.scope != Clause::Rows
            || self.batch_limit.is_some()
            || !self.key.is_empty()
            || self.order.is_some()
        {
            return Err(tl_core::invalid("invocation clauses require a leaf operation"));
        }
        Ok(&self.args)
    }
}

impl Parser<'_> {
    pub(super) fn arguments(&mut self, name: &str) -> Result<Box<Arguments>> {
        let start = self.at();
        self.expect("(")?;
        let mut call = Arguments::default();
        if matches!(name, "secret" | "broadcast" | "latest") {
            let value = if name == "secret" {
                if !self.tokens.get(self.pos).is_some_and(|t| t.kind == Kind::String) {
                    return Err(self.err("expected a quoted secret name"));
                }
                self.atom()?
            } else {
                let first = self.name()?;
                Expr::Ref(self.dotted(first, false)?)
            };
            call.args.push((String::new(), value));
            self.eat(",");
            self.close(start, ")")?;
            return Ok(Box::new(call));
        }
        let mut named = Set::new();
        let mut options = Set::new();
        while self.peek() != ")" {
            if self.eat("@") {
                self.layout.keywords.insert(self.at());
                let option = self.ident()?;
                if !options.insert(option.clone()) {
                    return Err(self.err(&format!("duplicate invocation option '@{option}'")));
                }
                self.option(&option, &mut call)?;
            } else {
                if call.scope != Clause::Rows || !options.is_empty() {
                    return Err(self.err("put ordinary arguments before the scope and @options"));
                }
                let keyword = if self.look(1) == "=" {
                    let key = self.ident()?;
                    if !named.insert(key.clone()) {
                        return Err(self.err(&format!("duplicate argument '{key}'")));
                    }
                    self.expect("=")?;
                    key
                } else if !named.is_empty() {
                    return Err(self.err("positional argument after keyword"));
                } else {
                    String::new()
                };
                call.args.push((keyword, self.expr()?));
                call.scope = self.clause()?;
            }
            if !self.eat(",") {
                break;
            }
        }
        self.close(start, ")")?;
        if call.batch_limit.is_some() && call.scope != Clause::Rows {
            return Err(self.err("@batch<=N requires independent rows"));
        }
        if matches!(name, "parquet" | "jsonl") {
            call.plain()?;
        }
        Ok(Box::new(call))
    }

    fn option(&mut self, option: &str, call: &mut Arguments) -> Result<()> {
        self.layout.option_operators.insert(self.at());
        if option == "batch" && self.eat("<=") {
            call.batch_limit = Some(self.size()?);
            return Ok(());
        }
        self.expect("=")?;
        match option {
            "key" => call.key = self.emitted_key()?,
            "order" => {
                call.order = Some(match self.string()?.as_str() {
                    "input" => InputOrder::Input,
                    "ready" => InputOrder::Ready,
                    _ => return Err(self.err("expected @order=\"input\" or \"ready\"")),
                });
            }
            "batch" => match &mut call.scope {
                Clause::Rows => call.scope = Clause::Window(self.size()?),
                Clause::GroupBy(_, count) => *count = Some(self.size()?),
                _ => return Err(self.err("@batch requires a single domain, optionally with group by")),
            },
            "ranks" if call.scope == Clause::Rows => call.scope = Clause::Ranks(self.size()?),
            "ranks" => return Err(self.err("@ranks cannot combine with a scope or @batch")),
            _ => return Err(self.err(&format!("unknown invocation option '@{option}'"))),
        }
        Ok(())
    }

    fn emitted_key(&mut self) -> Result<Vec<String>> {
        let start = self.at();
        let mut fields = Vec::new();
        if self.eat("[") {
            while self.peek() != "]" {
                fields.push(self.string()?);
                if !self.eat(",") {
                    break;
                }
            }
            self.close(start, "]")?;
        } else {
            fields.push(self.string()?);
        }
        if fields.is_empty()
            || fields.iter().any(String::is_empty)
            || fields.iter().collect::<Set<_>>().len() != fields.len()
        {
            return Err(self.err("expected distinct nonempty emitted key fields"));
        }
        Ok(fields)
    }

    pub(super) fn context_word(&mut self, word: &str) -> bool {
        if self.peek() != word {
            return false;
        }
        self.layout.keywords.insert(self.at());
        self.pos += 1;
        true
    }

    pub(super) fn size(&mut self) -> Result<u32> {
        let n = self
            .tokens
            .get(self.pos)
            .filter(|t| t.kind == Kind::Number)
            .and_then(|t| t.text.replace('_', "").parse::<u32>().ok())
            .filter(|&n| n > 0)
            .ok_or_else(|| self.err("expected a positive integer"))?;
        self.pos += 1;
        Ok(n)
    }

    fn group_column(&mut self) -> Result<String> {
        let mut col = self.name()?;
        self.expect(".")?;
        loop {
            col.push('.');
            col.push_str(&self.ident()?);
            if !self.eat(".") {
                return Ok(col);
            }
        }
    }

    fn clause(&mut self) -> Result<Clause> {
        let cogroup = self.context_word("cogroup");
        if !cogroup && !self.context_word("group") {
            return Ok(Clause::Rows);
        }
        if self.context_word("all") {
            return Ok(if cogroup { Clause::CogroupAll } else { Clause::GroupAll });
        }
        if !self.context_word("by") {
            return Err(self.err("expected all or by after group or cogroup"));
        }
        if !cogroup {
            let mut keys = vec![self.group_column()?];
            while self.peek() == "," && self.look(2) == "." {
                self.pos += 1;
                keys.push(self.group_column()?);
            }
            return Ok(Clause::GroupBy(keys, None));
        }
        let mut components = vec![];
        loop {
            let first = self.group_column()?;
            self.expect("==")?;
            let mut chain = vec![first, self.group_column()?];
            while self.eat("==") {
                chain.push(self.group_column()?);
            }
            components.push(chain);
            if !self.context_word("and") {
                break;
            }
        }
        Ok(Clause::CogroupBy(components))
    }
}
