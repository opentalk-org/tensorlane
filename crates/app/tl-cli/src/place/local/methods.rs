//! Methods of Python classes, read from the text without running it. A server reads the same with Python itself.
use tl_core::{Map, Set};

/// Where a statement starts.
struct Line<'a> {
    indent: usize,
    /// The file from there on.
    code: &'a str,
}

/// Statements as they start, without comments and without the lines that go on inside brackets or strings.
fn statements(text: &str) -> Vec<Line<'_>> {
    let (mut found, mut depth, mut quote, mut goes_on) = (Vec::new(), 0usize, None::<&str>, false);
    let mut next = text;
    while !next.is_empty() {
        let from_here = next;
        let (line, after) = next.split_once('\n').unwrap_or((next, ""));
        next = after;
        let code = line.trim_start();
        if depth == 0 && quote.is_none() && !goes_on && !code.is_empty() && !code.starts_with('#') {
            let indent = line.len() - code.len();
            found.push(Line { indent, code: &from_here[indent..] });
        }
        let mut rest = line;
        goes_on = false;
        while let Some(first) = rest.chars().next() {
            if first == '\\' {
                goes_on = rest.len() == 1;
                rest = rest.get(1..).unwrap_or_default();
                rest = rest.get(rest.chars().next().map_or(0, char::len_utf8)..).unwrap_or_default();
                continue;
            }
            if let Some(end) = quote {
                let ends = rest.starts_with(end);
                rest = &rest[if ends { end.len() } else { first.len_utf8() }..];
                if ends {
                    quote = None;
                }
                continue;
            }
            let opened = ["\"\"\"", "'''", "\"", "'"].into_iter().find(|mark| rest.starts_with(mark));
            if let Some(mark) = opened {
                quote = Some(mark);
                rest = &rest[mark.len()..];
                continue;
            }
            match first {
                '#' => break,
                '(' | '[' | '{' => depth += 1,
                ')' | ']' | '}' => depth = depth.saturating_sub(1),
                _ => {}
            }
            rest = &rest[first.len_utf8()..];
        }
        // Only a string of three quotes goes over a line, or one that a backslash continues.
        if quote.is_some_and(|mark| mark.len() == 1) && !goes_on {
            quote = None;
        }
    }
    found
}

/// The name after `keyword`, and what follows it.
fn named<'a>(code: &'a str, keyword: &str) -> Option<(&'a str, &'a str)> {
    let rest = code.strip_prefix(keyword)?;
    let name = rest.trim_start();
    if name.len() == rest.len() {
        return None;
    }
    let end = name.find(|c: char| !c.is_alphanumeric() && c != '_').unwrap_or(name.len());
    Some((&name[..end], &name[end..]))
}

#[derive(Default)]
struct Class {
    bases: Vec<String>,
    methods: Set<String>,
}

fn classes(text: &str) -> Map<String, Class> {
    let mut found = Map::<String, Class>::new();
    // The class whose body this is, and how far its members are indented.
    let mut open: Option<(String, Option<usize>)> = None;
    for Line { indent, code } in statements(text) {
        if indent == 0 {
            open = named(code, "class").map(|(name, rest)| {
                let list = rest.trim_start().strip_prefix('(').and_then(|list| list.split(')').next());
                let bases = list.unwrap_or_default().split(',').map(|base| base.trim().to_owned()).collect();
                found.insert(name.to_owned(), Class { bases, methods: Set::new() });
                (name.to_owned(), None)
            });
            continue;
        }
        let Some((class, members)) = &mut open else { continue };
        if *members.get_or_insert(indent) != indent {
            continue;
        }
        let function = code.strip_prefix("async").map_or(code, str::trim_start);
        if let Some((name, _)) = named(function, "def")
            && (!name.starts_with('_') || name == "__call__")
            && let Some(class) = found.get_mut(class)
        {
            class.methods.insert(name.to_owned());
        }
    }
    found
}

/// What callers may call on `class`: its own methods and those of its bases in the same file.
pub(super) fn methods(text: &str, class: &str) -> Set<String> {
    let classes = classes(text);
    let (mut rest, mut seen, mut methods) = (vec![class.to_owned()], Set::new(), Set::new());
    while let Some(name) = rest.pop() {
        if let Some(found) = classes.get(&name)
            && seen.insert(name)
        {
            methods.extend(found.methods.iter().cloned());
            rest.extend(found.bases.iter().cloned());
        }
    }
    methods
}

#[test]
fn public_methods_are_found_with_those_of_bases_in_the_file() {
    let text = r#"
import base  # class Fake:

class Base(base.Other):
    def shared(self): ...

@actor
class Echo(
    Base,
    metaclass=Meta,
):
    """
    def in_a_text(self): ...
    """
    note = "def in_a_string(" + '#'
    def __init__(self, x: int = (1 +
        2)):
        def inner(): ...
        self.x = x

    @staticmethod
    async def add(
self, y): return y

    if True:
        def hidden(self): ...
    def _own(self): ...
    def __call__(self): ...
    define = 3

def after(self): ...
class Loop(Loop):
    def once(self): ...
"#;
    let of = |class: &str| methods(text, class).into_iter().collect::<Vec<_>>();
    assert_eq!(of("Echo"), ["__call__", "add", "shared"]);
    assert_eq!((of("Base"), of("Loop")), (vec!["shared".to_owned()], vec!["once".to_owned()]));
    assert!(of("Fake").is_empty() && of("Missing").is_empty());
}
