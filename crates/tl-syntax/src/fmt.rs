use super::{Item, Kind, Layout, Parser, Result, Token, lex};

fn rank(item: &Item) -> u8 {
    match item {
        Item::Import { path, names, .. } => {
            if path.starts_with("pkg:") {
                4
            } else {
                2 * u8::from(!names.is_empty()) + u8::from(path.starts_with('@'))
            }
        }
        Item::Record(..) | Item::Union(..) => 5,
        Item::Tune(targets, _) => 7 + u8::from(targets[0] != "*"),
        _ => 6,
    }
}

/// Keep comments with their declaration and order equal-ranked items stably.
pub fn format(source: &str) -> Result<String> {
    let mut p = Parser::new(source)?;
    let tokens = lex(source)?;
    let mut groups = vec![];
    let mut start = 0;
    while !p.peek().is_empty() {
        let item = p.item(true)?;
        let rank = rank(&item);
        let path = if let Item::Import { path, .. } = item { path } else { String::new() };
        let mut end = tokens.partition_point(|t| t.end <= p.tokens[p.pos - 1].end);
        while let Some(t) = tokens.get(end) {
            if t.kind != Kind::Comment || source[tokens[end - 1].end..t.start].contains('\n') {
                break;
            }
            end += 1;
        }
        groups.push((rank, path, &tokens[start..end]));
        start = end;
    }
    groups.sort_by(|(a, x, _), (b, y, _)| (a, x).cmp(&(b, y)));
    let mut output = String::new();
    let mut prev = None;
    for (rank, _, group) in groups {
        if prev.is_some_and(|last| last != rank) {
            output.push('\n');
        }
        output.push_str(&p.layout.render(source, group)?);
        prev = Some(rank);
    }
    output.push_str(&p.layout.render(source, &tokens[start..])?);
    Ok(output)
}

fn space(left: &Token<'_>, right: &Token<'_>, layout: &Layout) -> bool {
    if right.text == "@" && left.text == "," {
        return true;
    }
    if layout.option_operators.contains(&left.start)
        || layout.option_operators.contains(&right.start)
        || layout.unary.contains(&left.start)
        || matches!(left.text, "(" | "[" | "." | "..." | "@")
        || matches!(right.text, "." | "," | ":" | "?" | ")" | "]" | "@")
        || (left.text == "sql" && right.kind == Kind::Sql)
    {
        return false;
    }
    if right.text == "("
        && left.kind == Kind::Ident
        && !matches!(left.text, "import" | "let" | "return" | "temp" | "until" | "from")
        && !layout.keywords.contains(&left.start)
    {
        return false;
    }
    if right.text == "[" && !layout.delimited.contains_key(&right.start) {
        return false;
    }
    left.text != "{" || right.text != "}"
}

fn flat_width(group: &[Token<'_>], layout: &Layout) -> usize {
    let mut width = 0;
    for (i, t) in group.iter().enumerate() {
        if t.text.contains('\n') || t.kind == Kind::Comment || layout.blocks.contains(&t.start) {
            return usize::MAX / 2;
        }
        if i > 0 {
            width += usize::from(space(&group[i - 1], t, layout));
        }
        width += t.text.chars().count();
    }
    width
}

struct Group {
    block: bool,
    wrap: bool,
}

impl Layout {
    fn render(&self, src: &str, tokens: &[Token<'_>]) -> Result<String> {
        let mut out = String::new();
        let mut groups: Vec<Group> = vec![];
        let mut depth = 0;
        let mut newline = false;
        let mut col = 0;
        for (i, t) in tokens.iter().enumerate() {
            let prev = i.checked_sub(1).map(|p| &tokens[p]);
            let split_comment =
                t.kind == Kind::Comment && prev.is_some_and(|p| src[p.end..t.start].contains('\n'));
            let inline_comment = t.kind == Kind::Comment && !split_comment && prev.is_some();
            let closing = matches!(t.text, ")" | "]" | "}");
            if closing
                && let Some(group) = groups.pop()
                && group.wrap
            {
                depth -= 1;
                newline = true;
            }
            if self.lines.contains(&t.start)
                || split_comment
                || prev.is_some_and(|p| {
                    p.text.starts_with("//")
                        || (p.kind == Kind::Comment && src[p.end..t.start].contains('\n'))
                })
                || (newline && !inline_comment)
            {
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(&"  ".repeat(depth));
                col = depth * 2;
            } else if prev.is_some_and(|p| space(p, t, self)) {
                out.push(' ');
                col += 1;
            }
            if t.kind == Kind::Sql {
                let rendered = super::sql::format(t.text, depth, col)?;
                col = if let Some((_, last)) = rendered.rsplit_once('\n') {
                    last.chars().count()
                } else {
                    col + rendered.chars().count()
                };
                out.push_str(&rendered);
            } else {
                out.push_str(t.text);
                col += t.text.chars().count();
            }
            if t.kind == Kind::Comment {
                newline = newline || split_comment;
                continue;
            }
            newline = false;
            if matches!(t.text, "(" | "[" | "{") {
                let block = self.blocks.contains(&t.start);
                let wrap = block
                    || self.delimited.get(&t.start).is_some_and(|end| {
                        let len = tokens.partition_point(|t| t.start <= *end);
                        src[t.start..*end].contains('\n') || col - 1 + flat_width(&tokens[i..len], self) > 110
                    });
                groups.push(Group { block, wrap });
                if wrap {
                    newline = true;
                    depth += 1;
                }
            } else if let Some(group) = groups.last()
                && group.wrap
                && !group.block
            {
                if t.text == "," {
                    newline = true;
                } else if tokens[i + 1..]
                    .iter()
                    .find(|t| t.kind != Kind::Comment)
                    .is_some_and(|t| matches!(t.text, ")" | "]" | "}"))
                {
                    out.push(',');
                    newline = true;
                }
            }
        }
        if !out.is_empty() {
            out.push('\n');
        }
        Ok(out)
    }
}
