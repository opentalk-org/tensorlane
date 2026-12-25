//! Token roles for navigation. Unfinished references never identify live data.
use super::{Expr, Index, Item, Kind, Token};
use std::ops::Range;

/// Read the full token path even if spaces or comments surround the dots.
pub(crate) fn qualified(tokens: &[Token<'_>], i: usize) -> Option<String> {
    let mut start = i;
    while start >= 2 && tokens[start - 1].text == "." && tokens[start - 2].kind == Kind::Ident {
        start -= 2;
    }
    (start != i).then(|| tokens[start..=i].iter().map(|t| t.text).collect())
}

impl Index {
    pub fn lookup<'a>(&'a self, src: &'a str, at: usize, live: bool) -> Option<&'a str> {
        let (&start, &(end, allowed)) = self.symbols.range(..=at).next_back()?;
        if end < at || (live && !allowed) || self.keywords.contains(&start) {
            return None;
        }
        if let Some(s) = self.selected.get(&start) {
            return s.paths.first().filter(|_| s.paths.len() == 1).map(String::as_str);
        }
        Some(self.qualified.get(&start).map_or(&src[start..end], String::as_str))
    }

    pub(super) fn symbols_in(&mut self, part: &[Token<'_>], item: &Item) {
        let top = matches!(item, Item::Let(b) if !matches!(b.value.source(), Expr::Loop { .. }));
        let declaration = matches!(item, Item::Let(_) | Item::External(..));
        let decl_index =
            if matches!(part.first().map(|t| t.text), Some("temp" | "store" | "disk")) { 2 } else { 1 };
        // Every name of a tuple pattern is declared, even one unpacking a loop
        // whose body otherwise resolves in its own scope.
        let pattern_end = match part.get(decl_index) {
            Some(t) if declaration && t.text == "(" => part.iter().position(|t| t.text == "=").unwrap_or(0),
            _ => decl_index + 1,
        };
        for (i, t) in part.iter().enumerate() {
            if crate::is_symbol(part, i) {
                let excluded = part.get(i + 1).is_some_and(|n| matches!(n.text, "=" | ":" | "@"));
                let allowed = (top && !excluded) || (declaration && (decl_index..pattern_end).contains(&i));
                self.symbols.insert(t.start, (t.end, allowed));
                if let Some(name) = qualified(part, i) {
                    self.qualified.insert(t.start, name);
                }
            } else if t.kind == Kind::Sql {
                for (range, name) in crate::semantic::splices(t).chain(crate::semantic::sql_fields(t)) {
                    self.symbols.insert(range.start, (range.end, top));
                    self.qualified.insert(range.start, name);
                }
            }
        }
    }
    pub(super) fn unfinished(&mut self, tokens: &[Token<'_>], items: &[(Range<usize>, Item)]) {
        let mut next = 0;
        for (span, _) in items {
            let start = tokens.partition_point(|t| t.start < span.start);
            self.expression(&tokens[next..start]);
            next = tokens.partition_point(|t| t.end <= span.end);
        }
        self.expression(&tokens[next..]);
    }

    fn expression(&mut self, part: &[Token<'_>]) {
        let first = part.first().map(|t| t.text);
        let prefixed_let =
            matches!(first, Some("store" | "disk")) && part.get(1).map(|t| t.text) == Some("let");
        if !prefixed_let && !matches!(first, Some("let" | "temp" | "op" | "actor" | "deterministic")) {
            return;
        }
        let Some(start) = part.iter().position(|t| t.text == "=") else { return };
        for (i, t) in part.iter().enumerate().skip(start + 1) {
            if matches!(t.text, "loop" | "fn") {
                break;
            }
            if crate::is_symbol(part, i) && !part.get(i + 1).is_some_and(|t| matches!(t.text, "=" | ":")) {
                self.symbols.insert(t.start, (t.end, false));
                if let Some(name) = qualified(part, i) {
                    self.qualified.insert(t.start, name);
                }
            }
        }
    }
}
