//! The lines of block-style YAML: comments, indentation, list items, keys and plain scalars.
use std::borrow::Cow;

use crate::{Result, invalid};

pub(super) struct Line<'a> {
    pub number: usize,
    pub text: &'a str,
    /// Inside a block scalar, where nothing is a comment, a key or an item.
    pub literal: bool,
}

pub(super) fn canonical_lines(source: &str) -> Vec<Line<'_>> {
    let mut lines = Vec::new();
    let mut block = None;
    for (number, raw) in (1..).zip(source.lines()) {
        let blank = raw.trim().is_empty();
        if block.is_some_and(|column| blank || indent(raw) > column) {
            lines.push(Line { number, text: raw.trim_end(), literal: true });
            continue;
        }
        let text = uncommented(raw);
        if text.is_empty() {
            continue;
        }
        let (_, column, content) = item(text);
        let value = split_key(content).map_or(content, |(_, value)| value);
        block = value.starts_with(['|', '>']).then_some(column);
        lines.push(Line { number, text, literal: false });
    }
    lines
}

pub(super) fn indent(line: &str) -> usize {
    line.len() - line.trim_start_matches(' ').len()
}

/// A `#` starts a comment after a space and outside quotes, so URL fragments stay.
fn uncommented(line: &str) -> &str {
    let (mut quote, mut previous) = (None, ' ');
    let mut chars = line.char_indices().peekable();
    while let Some((at, c)) = chars.next() {
        match quote {
            Some('"') if c == '\\' => _ = chars.next(),
            Some('\'') if c == '\'' && chars.peek().is_some_and(|(_, next)| *next == '\'') => {
                chars.next();
            }
            Some(open) if c == open => quote = None,
            Some(_) => {}
            None if c == '#' && previous.is_whitespace() => return line[..at].trim_end(),
            None if matches!(c, '"' | '\'') && previous.is_whitespace() => quote = Some(c),
            None => {}
        }
        previous = c;
    }
    line.trim_end()
}

/// Whether the line starts a list item, the column of its content, and the content.
pub(super) fn item(line: &str) -> (bool, usize, &str) {
    let start = indent(line);
    match line[start..].strip_prefix('-') {
        Some(rest) if rest.is_empty() || rest.starts_with(' ') => {
            let content = rest.trim_start();
            (true, line.len() - content.len(), content)
        }
        _ => (false, start, &line[start..]),
    }
}

pub(super) fn split_key(content: &str) -> Option<(&str, &str)> {
    let (key, rest) = if let Some(quote) = content.chars().next().filter(|c| matches!(c, '"' | '\'')) {
        let (key, rest) = content[1..].split_once(quote)?;
        let rest = rest.trim_start().strip_prefix(':')?;
        (key, Some(rest).filter(|rest| rest.is_empty() || rest.starts_with(' '))?)
    } else {
        content.split_once(": ").or_else(|| Some((content.strip_suffix(':')?, "")))?
    };
    Some((key.trim_end(), rest.trim()))
}

/// A one-line YAML scalar. Double-quoted escapes stay rejected; single-quoted `''` unescapes to `'`.
pub(super) fn scalar(value: &str) -> Result<Cow<'_, str>> {
    match value.chars().next() {
        Some('"') => value[1..]
            .strip_suffix('"')
            .filter(|s| !s.contains(['"', '\\']))
            .map(Cow::Borrowed)
            .ok_or_else(|| invalid("unsupported YAML scalar")),
        Some('\'') => {
            let inner = value[1..].strip_suffix('\'').ok_or_else(|| invalid("unsupported YAML scalar"))?;
            if !inner.contains('\'') {
                return Ok(Cow::Borrowed(inner));
            }
            let mut out = String::with_capacity(inner.len());
            let mut chars = inner.chars();
            while let Some(c) = chars.next() {
                if c == '\'' {
                    if chars.next() != Some('\'') {
                        return Err(invalid("unsupported YAML scalar"));
                    }
                    out.push('\'');
                } else {
                    out.push(c);
                }
            }
            Ok(Cow::Owned(out))
        }
        Some('|' | '>' | '%' | '@' | '`') => Err(invalid("unsupported YAML scalar")),
        _ => Ok(Cow::Borrowed(value)),
    }
}
