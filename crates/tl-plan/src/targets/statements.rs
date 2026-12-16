use super::{Result, error};

pub(super) enum Statement<'a> {
    Keep { undo: bool, selectors: Vec<&'a str> },
    Refresh { undo: bool, target: &'a str, predicate: Option<&'a str> },
}

fn next_word(src: &str) -> (&str, &str) {
    src.split_once(char::is_whitespace).map_or((src, ""), |(a, b)| (a, b.trim()))
}

fn parse(src: &str) -> Result<Statement<'_>> {
    let (verb, args) = next_word(src);
    let verb = verb.to_ascii_uppercase();
    let undo = verb.starts_with("UN");
    match verb.as_str() {
        "KEEP" | "UNKEEP" => {
            let selectors = args.split(',').map(str::trim).collect::<Vec<_>>();
            if selectors.iter().any(|s| s.is_empty() || s.contains(char::is_whitespace)) {
                return Err(error("expected a comma-separated list of cache selectors"));
            }
            Ok(Statement::Keep { undo, selectors })
        }
        "REFRESH" | "UNREFRESH" => {
            let (target, tail) = next_word(args);
            let predicate = if tail.is_empty() {
                None
            } else {
                let (kw, sql) = next_word(tail);
                if !kw.eq_ignore_ascii_case("WHERE") || sql.is_empty() {
                    return Err(error("expected WHERE followed by a SQL predicate"));
                }
                Some(sql)
            };
            if target.is_empty() || target == "*" && (!undo || predicate.is_some()) {
                return Err(error("expected a table path, only UNREFRESH * accepts a wildcard"));
            }
            Ok(Statement::Refresh { undo, target, predicate })
        }
        _ => Err(error("expected KEEP, UNKEEP, REFRESH or UNREFRESH")),
    }
}

/// Preserve SQL bytes verbatim. Only semicolons outside quoted strings,
/// identifiers and comments delimit statements. SQL validation belongs to
/// the logical validator and DataFusion, never the pure planner.
pub(super) fn split(src: &str) -> Result<Vec<Statement<'_>>> {
    let mut out = vec![];
    let mut start = 0;
    let bytes = src.as_bytes();
    let mut i = 0;
    let mut sql = false;
    while i < bytes.len() {
        match bytes[i] {
            b'w' | b'W'
                if !sql
                    && i > start
                    && bytes[i - 1].is_ascii_whitespace()
                    && bytes.get(i..i + 5).is_some_and(|s| s.eq_ignore_ascii_case(b"where"))
                    && bytes.get(i + 5).is_some_and(u8::is_ascii_whitespace) =>
            {
                sql = true;
                i += 5;
            }
            delimiter @ (b'\'' | b'"' | b'`') if sql => {
                i += 1;
                loop {
                    if i == bytes.len() {
                        return Err(error("unterminated quoted cache predicate"));
                    }
                    let c = bytes[i];
                    i += 1;
                    if c == delimiter {
                        if bytes.get(i) != Some(&delimiter) {
                            break;
                        }
                        i += 1;
                    }
                }
            }
            b'-' if sql && bytes.get(i + 1) == Some(&b'-') => {
                i += src[i..].find('\n').unwrap_or(bytes.len() - i);
            }
            b'/' if sql && bytes.get(i + 1) == Some(&b'*') => {
                let mut depth = 1;
                i += 2;
                while depth > 0 {
                    match bytes.get(i..i + 2) {
                        Some(b"/*") => {
                            depth += 1;
                            i += 2;
                        }
                        Some(b"*/") => {
                            depth -= 1;
                            i += 2;
                        }
                        Some(_) => i += 1,
                        None => return Err(error("unterminated comment in cache predicate")),
                    }
                }
            }
            b';' => {
                out.push(parse(src[start..i].trim())?);
                i += 1;
                start = i;
                sql = false;
            }
            _ => i += 1,
        }
    }
    let tail = src[start..].trim();
    if !tail.is_empty() {
        out.push(parse(tail)?);
    }
    if out.is_empty() {
        return Err(error("empty cache directive"));
    }
    Ok(out)
}
