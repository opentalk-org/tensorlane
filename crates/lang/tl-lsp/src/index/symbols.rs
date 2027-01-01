//! Token roles for navigation. Unfinished references never identify live data.
use super::{Index, Item, Kind, Token};
use crate::{locals::Locals, projection::PickItem};
use std::ops::Range;

/// Read the full token path even if spaces or comments surround the dots.
/// `None` after a wildcard, where a field has no single owner.
pub(crate) fn qualified(tokens: &[Token<'_>], i: usize) -> Option<String> {
    let mut start = i;
    while start >= 2 && tokens[start - 1].text == "." && tokens[start - 2].kind == Kind::Ident {
        start -= 2;
    }
    (start == 0 || tokens[start - 1].text != ".").then(|| tokens[start..=i].iter().map(|t| t.text).collect())
}

/// A record member, a keyword argument or a column that an `extend` declares.
/// It names a field, even one spelled like a binding.
pub(crate) fn label(tokens: &[Token<'_>], i: usize) -> bool {
    // `let rows: Order = …` reads the type.
    if i > 0 && matches!(tokens[i - 1].text, ":" | ".") {
        return false;
    }
    let mut rest = tokens[i + 1..].iter();
    match rest.next().map(|t| t.text) {
        Some("=" | ":") => true,
        // `(low, high) = …`
        Some("," | ")") => {
            let mut rest = tokens[i + 1..].iter().skip_while(|t| t.text == "," || t.kind == Kind::Ident);
            rest.next().is_some_and(|t| t.text == ")") && rest.next().is_some_and(|t| t.text == "=")
        }
        _ => false,
    }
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

    fn refer(&mut self, range: Range<usize>, name: String, live: bool) {
        self.symbols.insert(range.start, (range.end, live));
        if name.contains('.') {
            self.qualified.insert(range.start, name);
        }
    }

    pub(super) fn symbols_in(&mut self, part: &[Token<'_>], item: &Item) {
        let reads = matches!(item, Item::Let(_) | Item::Fn(..));
        let declaration = matches!(item, Item::Let(_) | Item::External(..));
        let decl_index = match part.first().map(|t| t.text) {
            Some("temp" | "store" | "disk" | "deterministic") => 2,
            _ => 1,
        };
        // Every name of a tuple pattern is declared.
        let pattern_end = match part.get(decl_index) {
            Some(t) if declaration && t.text == "(" => part.iter().position(|t| t.text == "=").unwrap_or(0),
            _ => decl_index + 1,
        };
        let locals = Locals::new(part, item);
        for (i, t) in part.iter().enumerate() {
            if crate::is_symbol(part, i) {
                let declared = (decl_index..pattern_end).contains(&i);
                // `select` resolves the fields of a projection.
                let field = self.symbols.contains_key(&t.start);
                let Some(name) = qualified(part, i) else { continue };
                if !field && (locals.shadows(t.start, &name) || !declared && label(part, i)) {
                    continue;
                }
                let current = part.get(i + 1).is_none_or(|next| next.text != "@");
                self.refer(t.start..t.end, name, (reads && current) || (declaration && declared));
            } else if t.kind == Kind::Sql {
                for (range, name) in crate::semantic::splices(t).chain(crate::semantic::sql_fields(t)) {
                    if !locals.shadows(range.start, &name) {
                        self.refer(range, name, reads);
                    }
                }
            }
        }
        self.locals.extend(locals);
    }

    /// Resolve the fields that the projection at `offset` lists.
    pub(super) fn select(&mut self, offset: usize, items: Vec<PickItem<'_>>) {
        let scope = self.scopes.get(&offset);
        let columns = scope.map(|s| s.columns(self)).unwrap_or_default();
        for item in items {
            let t = item.source;
            if scope.is_some_and(|s| s.historical) {
                self.symbols.insert(t.start, (t.end, false));
            }
            let mut selection = columns.select(t, item.optional);
            // The columns of a local are unknown, not those of a table with its name.
            if selection.paths.iter().any(|path| self.locals.shadows(t.start, path)) {
                selection.paths.clear();
            }
            self.selected.insert(t.start, selection);
            if let Some(alias) = item.alias
                && !self.qualified.contains_key(&alias.start)
            {
                let qualified = scope
                    .filter(|s| !s.binding.is_empty())
                    .map(|s| format!("{}.{}", s.binding, alias.text))
                    .unwrap_or_default();
                self.qualified.insert(alias.start, qualified);
                self.symbols.insert(alias.start, (alias.end, false));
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
            if crate::is_symbol(part, i)
                && !label(part, i)
                && let Some(name) = qualified(part, i)
            {
                self.refer(t.start..t.end, name, false);
            }
        }
    }
}
