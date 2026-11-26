//! Dependencies between nodes, and feedback loops: a table declared by name and filled
//! later by a node downstream of its readers (design §3.10). The nodes of a loop are one
//! node: they run together and are cached as a whole.

use std::collections::{BTreeMap, BTreeSet};

use fg_protocol::{ArgValue, NodeKind, NodeSpec};

use crate::index::GraphIndex;

impl<'a> GraphIndex<'a> {
    /// Whether `node` reads `column` of `table`, a column this graph need not define (a
    /// table reopened by name has the columns of its current recipes).
    pub fn reads_column(&self, node: &NodeSpec, table: &str, column: &str) -> bool {
        match &node.kind {
            NodeKind::Call { args, .. } => args.iter().any(|a| match &a.value {
                ArgValue::Column {
                    table: t,
                    column: c,
                    ..
                } => t == table && c == column,
                ArgValue::Stream {
                    table: t,
                    column: c,
                    ..
                } => t == table && c.as_ref().is_none_or(|c| c == column),
                _ => false,
            }),
            NodeKind::View { inputs, sql, .. } => {
                inputs.iter().any(|t| t == table) && (selects_all(sql) || names(sql, column))
            }
            NodeKind::Of { .. } | NodeKind::Graph { .. } => false,
        }
    }

    /// The tables `node` reads, each with the computed columns it reads (`None`: every
    /// one; a stream or SQL read takes every column, a row passed as a record none).
    pub fn reads(&self, node: &'a NodeSpec) -> Vec<(&'a str, Option<Vec<&'a str>>)> {
        let mut out: Vec<(&'a str, Option<Vec<&'a str>>)> = Vec::new();
        let mut read = |t: &'a str, columns: Option<&[&'a str]>| {
            let at = match out.iter().position(|(x, _)| *x == t) {
                Some(i) => i,
                None => {
                    out.push((t, Some(Vec::new())));
                    out.len() - 1
                }
            };
            match (&mut out[at].1, columns) {
                (Some(have), Some(cs)) => {
                    for c in cs {
                        if !have.contains(c) {
                            have.push(c);
                        }
                    }
                }
                (all, None) => *all = None,
                (None, Some(_)) => {}
            }
        };
        match &node.kind {
            NodeKind::Call {
                args, row_table, ..
            } => {
                if let Some(t) = row_table {
                    read(t, Some(&[]));
                }
                for a in args {
                    match &a.value {
                        ArgValue::Column {
                            table: t, column, ..
                        } => read(t, Some(&[column.as_str()])),
                        ArgValue::Rows { table: t } => read(t, Some(&[])),
                        ArgValue::Stream {
                            table: t, column, ..
                        } => match column {
                            Some(c) => read(t, Some(&[c.as_str()])),
                            None => read(t, None),
                        },
                        ArgValue::Value { .. }
                        | ArgValue::Const { .. }
                        | ArgValue::Secret { .. } => {}
                    }
                }
            }
            // A writer's copy reads its table's columns but those the table it writes into
            // computes, which take their place.
            NodeKind::View { sources, .. } if !sources.is_empty() => {
                let own: Vec<&str> = self
                    .table_of(&node.id)
                    .and_then(|t| self.table(t).ok())
                    .map(|s| s.columns.iter().map(|c| c.name.as_str()).collect())
                    .unwrap_or_default();
                for a in sources {
                    let mut named: Vec<&str> = self.table(&a.table).map_or(Vec::new(), |s| {
                        s.columns
                            .iter()
                            .map(|c| c.name.as_str())
                            .filter(|c| !own.contains(c))
                            .collect()
                    });
                    named.extend(a.column.as_deref());
                    read(&a.table, Some(&named));
                }
            }
            NodeKind::View { inputs, sql, .. } => {
                for t in inputs {
                    match self.table(t) {
                        Ok(spec) if !selects_all(sql) => {
                            let named: Vec<&str> = spec
                                .columns
                                .iter()
                                .map(|c| c.name.as_str())
                                .filter(|c| names(sql, c))
                                .collect();
                            read(t, Some(&named));
                        }
                        _ => read(t, None),
                    }
                }
            }
            NodeKind::Of { table: t, .. } => read(t, Some(&[])),
            NodeKind::Graph { .. } => {}
        }
        out
    }

    /// The nodes whose outputs `node` reads: the producers of the tables it reads, the
    /// columns it reads (`reads`), and the calls of the Values it takes.
    pub fn deps(&self, node: &'a NodeSpec) -> BTreeSet<&'a str> {
        let mut out = BTreeSet::new();
        for (t, columns) in self.reads(node) {
            let Ok(spec) = self.table(t) else { continue };
            out.extend(spec.source.nodes());
            for c in &spec.columns {
                if columns
                    .as_ref()
                    .is_none_or(|cs| cs.contains(&c.name.as_str()))
                {
                    out.insert(c.node.as_str());
                }
            }
        }
        if let NodeKind::Call { args, .. } = &node.kind {
            for a in args {
                if let ArgValue::Value { node } = &a.value
                    && let Ok(n) = self.try_node(node)
                {
                    out.insert(n.id.as_str());
                }
            }
            if let Some(op) = self.op_of(&node.id) {
                for v in &op.init_values {
                    if let Ok(n) = self.try_node(&v.node) {
                        out.insert(n.id.as_str());
                    }
                }
            }
        }
        out.remove(node.id.as_str());
        out
    }

    /// Feedback loops: strongly connected sets of two or more nodes (Tarjan).
    pub fn loops(&self) -> Vec<BTreeSet<String>> {
        let nodes: Vec<&NodeSpec> = self
            .spec
            .nodes
            .iter()
            .filter(|n| !matches!(n.kind, NodeKind::Graph { .. }))
            .collect();
        let pos: BTreeMap<&str, usize> = nodes
            .iter()
            .enumerate()
            .map(|(i, n)| (n.id.as_str(), i))
            .collect();
        let edges: Vec<Vec<usize>> = nodes
            .iter()
            .map(|n| {
                self.deps(n)
                    .into_iter()
                    .filter_map(|d| pos.get(d).copied())
                    .collect()
            })
            .collect();
        let n = nodes.len();
        let mut index = vec![usize::MAX; n];
        let mut low = vec![0; n];
        let mut on_stack = vec![false; n];
        let mut stack = Vec::new();
        let mut next = 0;
        let mut out = Vec::new();
        // Iterative Tarjan: (node, next edge to visit).
        for root in 0..n {
            if index[root] != usize::MAX {
                continue;
            }
            let mut work = vec![(root, 0usize)];
            index[root] = next;
            low[root] = next;
            next += 1;
            stack.push(root);
            on_stack[root] = true;
            while let Some(&mut (v, ref mut e)) = work.last_mut() {
                if *e < edges[v].len() {
                    let w = edges[v][*e];
                    *e += 1;
                    if index[w] == usize::MAX {
                        index[w] = next;
                        low[w] = next;
                        next += 1;
                        stack.push(w);
                        on_stack[w] = true;
                        work.push((w, 0));
                    } else if on_stack[w] {
                        low[v] = low[v].min(index[w]);
                    }
                    continue;
                }
                work.pop();
                if let Some(&(parent, _)) = work.last() {
                    low[parent] = low[parent].min(low[v]);
                }
                if low[v] == index[v] {
                    let mut scc = BTreeSet::new();
                    loop {
                        let w = stack.pop().unwrap();
                        on_stack[w] = false;
                        scc.insert(nodes[w].id.clone());
                        if w == v {
                            break;
                        }
                    }
                    if scc.len() > 1 {
                        out.push(scc);
                    }
                }
            }
        }
        out
    }
}

/// Whether `sql` selects every column somewhere (`*`, `t.*`); `count(*)` and arithmetic `*`
/// do not, and `*` inside string/identifier literals or comments is ignored.
pub fn sql_reads_column(sql: &str, name: &str) -> bool {
    selects_all(sql) || names(sql, name)
}

fn selects_all(sql: &str) -> bool {
    #[derive(PartialEq, Eq)]
    enum Tok<'a> {
        Word(&'a str),
        Quoted,
        Number,
        Star,
        Dot,
        Comma,
        LParen,
        RParen,
        Other,
    }
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            let quote = b;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if bytes.get(i + 1) == Some(&quote) {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            tokens.push(Tok::Quoted);
            continue;
        }
        if b.is_ascii_digit() || (b == b'.' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            i += 1;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if b != b'.' && bytes.get(i) == Some(&b'.') {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            if matches!(bytes.get(i), Some(b'e' | b'E')) {
                let mut j = i + 1;
                if matches!(bytes.get(j), Some(b'+' | b'-')) {
                    j += 1;
                }
                if bytes.get(j).is_some_and(u8::is_ascii_digit) {
                    i = j + 1;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                }
            }
            tokens.push(Tok::Number);
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(Tok::Word(&sql[start..i]));
            continue;
        }
        let tok = match b {
            b'*' => Tok::Star,
            b'.' => Tok::Dot,
            b',' => Tok::Comma,
            b'(' => Tok::LParen,
            b')' => Tok::RParen,
            _ => Tok::Other,
        };
        tokens.push(tok);
        i += 1;
    }
    let after_wildcard = |tok: Option<&Tok<'_>>| match tok {
        None | Some(Tok::Comma | Tok::Other) => true,
        Some(Tok::Word(w)) => {
            w.eq_ignore_ascii_case("from")
                || w.eq_ignore_ascii_case("except")
                || w.eq_ignore_ascii_case("exclude")
                || w.eq_ignore_ascii_case("replace")
        }
        _ => false,
    };
    tokens.iter().enumerate().any(|(idx, tok)| {
        if *tok != Tok::Star {
            return false;
        }
        let prev = idx.checked_sub(1).and_then(|j| tokens.get(j));
        let next = tokens.get(idx + 1);
        match prev {
            Some(Tok::Dot) => true,
            Some(Tok::Comma) => next != Some(&Tok::RParen),
            Some(Tok::Word(w))
                if w.eq_ignore_ascii_case("select")
                    || w.eq_ignore_ascii_case("distinct")
                    || w.eq_ignore_ascii_case("all") =>
            {
                next != Some(&Tok::RParen)
            }
            Some(Tok::RParen) => after_wildcard(next),
            _ => false,
        }
    })
}

/// Whether `sql` names the identifier `name` (a whole word, any case).
fn names(sql: &str, name: &str) -> bool {
    let word = |c: char| c.is_alphanumeric() || c == '_';
    sql.to_lowercase()
        .split(|c: char| !word(c))
        .any(|w| w == name.to_lowercase())
}

#[cfg(test)]
mod tests {
    use fg_protocol::GraphSpec;

    use super::*;

    fn op(name: &str) -> serde_json::Value {
        serde_json::json!({"name": name, "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
            "is_class": false, "is_async": false, "is_generator": true, "params": [{"name": "xs", "stream": true}],
            "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}})
    }

    #[test]
    fn a_declared_table_filled_downstream_closes_a_loop() {
        let s: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [op("play"), op("train")],
            "nodes": [
                {"id": "p", "kind": "call", "op": "play", "shape": "stream", "key_base": "1".repeat(64), "row_table": null,
                 "args": [{"param": "xs", "arg": "stream", "table": "ckpts"}]},
                {"id": "t", "kind": "call", "op": "train", "shape": "stream", "key_base": "2".repeat(64), "row_table": null,
                 "args": [{"param": "xs", "arg": "stream", "table": "episodes"}]},
                {"id": "o", "kind": "of", "table": "run", "type_name": "C", "fields": null}
            ],
            "tables": [
                {"name": "episodes", "source": "node", "node": "p", "named": true, "columns": []},
                {"name": "run", "source": "node", "node": "t", "named": false, "columns": []},
                {"name": "ckpts", "source": "node", "node": "o", "named": true, "columns": []}
            ]
        }))
        .unwrap();
        let g = GraphIndex::new(&s).unwrap();
        let loops = g.loops();
        assert_eq!(loops.len(), 1);
        assert_eq!(
            loops[0].iter().map(String::as_str).collect::<Vec<_>>(),
            vec!["o", "p", "t"]
        );
    }

    #[test]
    fn columns_reading_their_own_row_are_not_a_loop() {
        // raw["common"] = f(raw); raw["audio"] = g(raw.common): the record f gets holds the
        // row's own columns, so nothing feeds back.
        let s: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [op("f"), op("g")],
            "nodes": [
                {"id": "f", "kind": "call", "op": "f", "shape": "row", "key_base": "1".repeat(64), "row_table": "raw",
                 "args": [{"param": "row", "arg": "rows", "table": "raw"}]},
                {"id": "g", "kind": "call", "op": "g", "shape": "row", "key_base": "2".repeat(64), "row_table": "raw",
                 "args": [{"param": "x", "arg": "column", "table": "raw", "column": "common", "fields": ["audio"]}]}
            ],
            "tables": [
                {"name": "raw", "source": "editable", "named": true, "columns": [
                    {"name": "common", "node": "f", "stored": true},
                    {"name": "audio", "node": "g", "stored": false}
                ]}
            ]
        }))
        .unwrap();
        assert!(GraphIndex::new(&s).unwrap().loops().is_empty());
    }

    #[test]
    fn init_values_enter_deps_and_close_loops() {
        let s: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [
                {"name": "play", "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                 "is_class": true, "is_async": false, "is_generator": true, "params": [],
                 "init_values": [{"param": "model", "node": "t"}],
                 "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                op("train")
            ],
            "nodes": [
                {"id": "p", "kind": "call", "op": "play", "shape": "source", "key_base": "1".repeat(64), "row_table": null, "args": []},
                {"id": "t", "kind": "call", "op": "train", "shape": "reduce", "key_base": "2".repeat(64), "row_table": null,
                 "args": [{"param": "xs", "arg": "stream", "table": "episodes"}]}
            ],
            "tables": [
                {"name": "episodes", "source": "node", "node": "p", "named": true, "columns": []}
            ]
        }))
        .unwrap();
        let g = GraphIndex::new(&s).unwrap();
        assert!(g.deps(g.node("p")).contains("t"));
        let loops = g.loops();
        assert_eq!(loops.len(), 1);
        assert_eq!(
            loops[0].iter().map(String::as_str).collect::<Vec<_>>(),
            vec!["p", "t"]
        );
    }

    #[test]
    fn selects_all_distinguishes_wildcards_from_arithmetic_and_literals() {
        for sql in [
            "SELECT * FROM t",
            "SELECT DISTINCT * FROM t",
            "SELECT ALL * FROM t",
            "SELECT a, * FROM t",
            "SELECT *, a FROM t",
            "SELECT t.* FROM t",
            "SELECT \"t\".* FROM t",
            "SELECT a * b, t.* FROM t",
            "SELECT DISTINCT ON (a) * FROM t",
            "SELECT /* comment */ * FROM t",
        ] {
            assert!(selects_all(sql), "expected selects_all=true for: {sql}");
        }
        for sql in [
            "SELECT count(*) FROM t",
            "SELECT COUNT( * ) FROM t",
            "SELECT a * b FROM t",
            "SELECT a * 2 FROM t",
            "SELECT 2 * a FROM t",
            "SELECT 1. * 2 FROM t",
            "SELECT (a + 1) * b FROM t",
            "SELECT a * (b + 1) FROM t",
            "SELECT '*' FROM t",
            "SELECT 'it''s *' FROM t",
            "SELECT \"col*name\" FROM t",
            "SELECT a -- * comment\n FROM t",
            "SELECT /* * */ a FROM t",
            "SELECT a FROM t WHERE x * y > 10",
        ] {
            assert!(!selects_all(sql), "expected selects_all=false for: {sql}");
        }
    }
}
