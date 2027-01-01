//! Names that a `fn` or a `loop` declares for its own body. There they hide
//! the file's bindings and imports, exactly as in the compiler's scopes.
use super::{Expr, Item, Set, Token};
use std::ops::Range;

#[derive(Default)]
pub(super) struct Locals(Vec<(Range<usize>, Set<String>)>);

impl Locals {
    /// The scopes that one statement opens. `part` has its tokens without comments.
    pub fn new(part: &[Token<'_>], item: &Item) -> Self {
        let mut locals = Self::default();
        locals.collect(part, item);
        locals
    }

    pub fn extend(&mut self, other: Self) {
        self.0.extend(other.0);
    }

    pub fn contains(&self, at: usize) -> bool {
        self.0.iter().any(|(range, _)| range.contains(&at))
    }

    /// Whether the first segment of the path `name`, read at `at`, is a local.
    pub fn shadows(&self, at: usize, name: &str) -> bool {
        let root = name.split('.').next().unwrap();
        self.0.iter().any(|(range, names)| range.contains(&at) && names.contains(root))
    }

    fn collect(&mut self, part: &[Token<'_>], item: &Item) {
        match item {
            Item::Fn(_, params, body, result, span) => {
                // The name before the parameters belongs to the file.
                if let (Some(open), Some(last)) = (part.get(2), part.last()) {
                    self.open(open.start..last.end, params, part, body);
                }
                self.looped(part, result, span.start);
            }
            Item::Let(b) => self.looped(part, &b.value, b.span.start),
            _ => {}
        }
    }

    fn open(&mut self, range: Range<usize>, params: &[String], part: &[Token<'_>], body: &[Item]) {
        let declared = body.iter().flat_map(tl_syntax::names);
        self.0.push((range, params.iter().cloned().chain(declared).collect()));
        for item in body {
            self.collect(part, item);
        }
    }

    /// The scope of a loop written at or after `start`: from its keyword, since
    /// `until` reads the body's bindings, to the brace that closes the body.
    fn looped(&mut self, part: &[Token<'_>], value: &Expr, start: usize) {
        let Expr::Loop { body, .. } = value.producer() else { return };
        let mut tokens = part.iter().skip_while(|t| t.start < start || t.text != "loop");
        let Some(first) = tokens.next() else { return };
        let mut depth = 0usize;
        for t in tokens {
            match t.text {
                "(" | "[" | "{" => depth += 1,
                ")" | "]" | "}" => depth = depth.saturating_sub(1),
                _ => continue,
            }
            if depth == 0 && t.text == "}" {
                return self.open(first.start..t.end, &[], part, body);
            }
        }
    }
}
