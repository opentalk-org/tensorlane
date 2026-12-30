//! The parameters `$1`, `$2` and so on of a statement, and what a client learns before it sends values for them.
use super::guard::SqlGuardError;
use super::lexer::{Token, tokenize};

/// For each parameter, the type that the statement casts it to, as in `$1::int`.
pub(crate) fn casts(sql: &str) -> Result<Vec<Option<&str>>, SqlGuardError> {
    let tokens = tokenize(sql)?;
    let mut found = Vec::new();
    for (at, pair) in tokens.windows(2).enumerate() {
        let [dollar, number] = pair else { continue };
        let digits = number.text.bytes().all(|byte| byte.is_ascii_digit());
        if dollar.text != "$" || number.start != dollar.end() || !digits {
            continue;
        }
        let position = number.text.parse::<u16>().ok().and_then(|number| usize::from(number).checked_sub(1));
        let position = position
            .ok_or_else(|| SqlGuardError::parameter(format!("there is no parameter ${}", number.text)))?;
        if found.len() <= position {
            found.resize(position + 1, None);
        }
        if let [first, second, name, ..] = &tokens[at + 2..]
            && (first.text, second.text) == (":", ":")
        {
            found[position] = Some(whole_name(name.text, &tokens[at + 5..]));
        }
    }
    Ok(found)
}

/// The name of a type, which goes on after its first word for `timestamp (3) with time zone`.
fn whole_name<'a>(name: &'a str, after: &[Token<'_>]) -> &'a str {
    let after = match after {
        [open, _, close, after @ ..] if (open.text, close.text) == ("(", ")") => after,
        _ => after,
    };
    match after {
        [with, time, zone, ..]
            if name.eq_ignore_ascii_case("timestamp")
                && with.is_word("WITH")
                && time.is_word("TIME")
                && zone.is_word("ZONE") =>
        {
            "timestamptz"
        }
        _ => name,
    }
}

/// The same statement without any rows, which tells its columns and costs next to nothing.
pub(crate) fn without_rows(sql: &str) -> Result<String, SqlGuardError> {
    let mut tokens = tokenize(sql)?;
    while tokens.last().is_some_and(|token| token.text == ";") {
        tokens.pop();
    }
    let (Some(first), Some(last)) = (tokens.first(), tokens.last()) else { return Ok(sql.to_owned()) };
    if first.is_word("EXPLAIN") {
        return Ok(sql.to_owned());
    }
    Ok(format!("({}) LIMIT 0", &sql[first.start..last.end()]))
}
