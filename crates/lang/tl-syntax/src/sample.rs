//! The preview is itself a compilable snapshot. Keep the literal prefix in
//! source so planning, run capture and subsequent inspection all see it.
use super::{Expr, Item, Parser, Result, invalid, parse_items};

pub const PREVIEW_ROWS: usize = 5;

pub fn sample_source(mut text: String) -> Result<String> {
    let mut parser = Parser::new(&text)?;
    let mut cuts = Vec::new();
    for (range, item) in parse_items(&mut parser)? {
        let Item::Let(binding) = item else { continue };
        let Expr::List(items) = binding.value.producer() else { continue };
        if items.len() <= PREVIEW_ROWS || matches!(items.first(), Some(Expr::Spread(_))) {
            continue;
        }
        // Only the outer list after the assignment is a table. Expressions
        // inside a row can contain nested lists, commas and comments.
        parser.pos = parser.tokens.partition_point(|t| t.start < range.start);
        while parser.at() < range.end && parser.peek() != "=" {
            parser.pos += 1;
        }
        parser.expect("=")?;
        while parser.eat("(") {}
        let end = *parser.layout.delimited.get(&parser.at()).ok_or_else(|| invalid("missing table end"))?;
        parser.expect("[")?;
        for i in 0..PREVIEW_ROWS {
            if i != 0 {
                parser.expect(",")?;
            }
            parser.expr()?;
        }
        let start = parser.at();
        parser.expect(",")?;
        if start >= end || end >= range.end {
            return Err(invalid("invalid table bounds"));
        }
        cuts.push(start..end);
    }
    for cut in cuts.into_iter().rev() {
        text.replace_range(cut, "");
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_trim_table_literals() {
        let src = r#"let a = ([1, 2, 3, 4, 5, 6])
let b = [{x: [0,1,2,3,4,5]}, {x: [2]}, {x:[3]}, {x: [4]}, {x:[5]}, {x:[6]},] pick {x}
let c = [...a,...a,...a,...a,...a,...a]
let d = f(a, config = [1,2,3,4,5,6])"#;
        let result = sample_source(src.into()).unwrap();
        assert_eq!(result, src.replace("5, 6])", "5])").replace(", {x:[6]},", ""));
        assert_eq!(sample_source(result.clone()).unwrap(), result);
    }
}
