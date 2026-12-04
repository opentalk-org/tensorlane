//! Name-independent structural `derivation_key` for every user-defined table and view in `Lowered`.

use crate::plan::Lowered;
use fg_logic::ir::{Name, Node, Param};
use fg_model::ids::{Domain, Key};
use std::collections::{BTreeMap, BTreeSet};

/// Compute a deterministic, name-independent `derivation_key` for every user-defined table and view.
/// Root tables keep their identity (`hash("root", name)`); derived tables/views hash only structure.
pub fn derivation_keys(lowered: &Lowered) -> BTreeMap<String, Key> {
    let mut ctx = DerivCtx::new(lowered);
    ctx.user_tables().into_iter().map(|n| { let k = ctx.table_key(&n); (n, k) }).collect()
}

/// Returns `true` when `name` is a derived table or view (has `Rows`, `View`, or `Writer` nodes).
pub fn is_derived_table(lowered: &Lowered, name: &str) -> bool {
    !is_internal(name)
        && lowered.graph.nodes.keys().any(|n| {
            matches!(n, Name::Rows(t) | Name::View(t) | Name::Writer { table: t, .. } if t == name)
        })
}

struct DerivCtx<'a> {
    lowered: &'a Lowered,
    all_tables: BTreeSet<String>,
    memo: BTreeMap<String, Key>,
    visiting: BTreeSet<String>,
}

impl<'a> DerivCtx<'a> {
    fn new(lowered: &'a Lowered) -> Self {
        let mut all_tables: BTreeSet<String> = lowered.tables.iter().map(|t| t.name.clone()).collect();
        for name in lowered.graph.nodes.keys() {
            match name {
                Name::Rows(t) | Name::View(t) | Name::Column { table: t, .. } => { all_tables.insert(t.clone()); }
                Name::Writer { table, source } => { all_tables.insert(table.clone()); all_tables.insert(source.clone()); }
                Name::Value(_) | Name::Actor(_) => {}
            }
        }
        Self { lowered, all_tables, memo: BTreeMap::new(), visiting: BTreeSet::new() }
    }

    fn user_tables(&self) -> Vec<String> {
        self.all_tables.iter().filter(|n| !is_internal(n)).cloned().collect()
    }

    fn table_key(&mut self, name: &str) -> Key {
        if let Some(&k) = self.memo.get(name) { return k; }
        if !self.visiting.insert(name.to_owned()) { return Key::derive(Domain::Recipe, &[b"cycle"]); }

        let (mut base_keys, mut writer_keys, mut col_keys) = (Vec::new(), Vec::new(), Vec::new());
        for (n, node) in &self.lowered.graph.nodes {
            match (n, node) {
                (Name::Rows(t), Node::Rows { op, params, constants, over, id_field, by }) if t == name => {
                    let over_k = over.as_deref().map(|o| self.table_key(o)).unwrap_or_default();
                    let (pk, ik) = (self.param_map_key(name, params), self.param_map_key(name, &op.init));
                    base_keys.push(Key::derive(Domain::Recipe, &[
                        b"rows", &over_k.0, &pk.0, &ik.0, &op.op_key.0, &constants.0,
                        id_field.as_bytes(), by.as_deref().unwrap_or("").as_bytes(),
                    ]));
                }
                (Name::View(t), Node::View { sql, params }) if t == name => {
                    let norm_sql = self.normalize_sql(sql);
                    let norm_p = match params.trim() { "" | "null" | "{}" => "{}", other => other };
                    base_keys.push(Key::derive(Domain::Recipe, &[b"view", norm_sql.as_bytes(), norm_p.as_bytes()]));
                }
                (Name::Writer { table, source }, Node::Writer { column, .. }) if table == name => {
                    let src_k = self.table_key(source);
                    writer_keys.push(Key::derive(Domain::Recipe, &[b"writer", &src_k.0, column.as_deref().unwrap_or("").as_bytes()]));
                }
                (Name::Column { table, column }, Node::Column { op, params, constants, .. })
                    if table == name && !is_internal(column) =>
                {
                    col_keys.push((column.clone(), self.column_key(name, op.op_key, &op.init, params, *constants)));
                }
                _ => {}
            }
        }
        if base_keys.is_empty() && writer_keys.is_empty() {
            base_keys.push(Key::derive(Domain::Recipe, &[b"root", name.as_bytes()]));
        }
        base_keys.sort();
        writer_keys.sort();
        col_keys.sort_by(|a, b| a.0.cmp(&b.0));

        let key = if base_keys.len() == 1 && writer_keys.is_empty() && col_keys.is_empty() {
            base_keys[0]
        } else {
            let mut parts: Vec<&[u8]> = vec![b"table"];
            parts.extend(base_keys.iter().map(|k| k.0.as_slice()));
            parts.extend(writer_keys.iter().map(|k| k.0.as_slice()));
            for (cname, ck) in &col_keys {
                parts.push(cname.as_bytes());
                parts.push(ck.0.as_slice());
            }
            Key::derive(Domain::Recipe, &parts)
        };
        self.visiting.remove(name);
        self.memo.insert(name.to_owned(), key);
        key
    }

    fn value_key(&mut self, name: &str) -> Key {
        let cid = format!("$val:{name}");
        if let Some(&k) = self.memo.get(&cid) { return k; }
        if !self.visiting.insert(cid.clone()) { return Key::derive(Domain::Recipe, &[b"cycle"]); }
        let key = match self.lowered.graph.nodes.get(&Name::Value(name.to_owned())) {
            Some(Node::Value { op, params, constants }) => {
                let (pk, ik) = (self.param_map_key("", params), self.param_map_key("", &op.init));
                Key::derive(Domain::Recipe, &[b"value", &pk.0, &ik.0, &op.op_key.0, &constants.0])
            }
            _ => match self.lowered.graph.nodes.get(&Name::Actor(name.to_owned())) {
                Some(Node::Actor { op, params, constants }) => {
                    let pk = self.param_map_key("", params);
                    Key::derive(Domain::Recipe, &[b"actor", &pk.0, &op.op_key.0, &constants.0])
                }
                _ => Key::derive(Domain::Recipe, &[b"ext_val", name.as_bytes()]),
            },
        };
        self.visiting.remove(&cid);
        self.memo.insert(cid, key);
        key
    }

    fn column_key(&mut self, table: &str, op_key: Key, init: &BTreeMap<String, Param>, params: &BTreeMap<String, Param>, constants: Key) -> Key {
        let (pk, ik) = (self.param_map_key(table, params), self.param_map_key(table, init));
        Key::derive(Domain::Recipe, &[b"col", &pk.0, &ik.0, &op_key.0, &constants.0])
    }

    fn param_map_key(&mut self, table: &str, params: &BTreeMap<String, Param>) -> Key {
        let owned: Vec<(String, Key)> = params.iter().map(|(k, v)| (k.clone(), self.param_key(table, v))).collect();
        let mut parts: Vec<&[u8]> = vec![b"params"];
        for (k, v) in &owned { parts.push(k.as_bytes()); parts.push(v.0.as_slice()); }
        Key::derive(Domain::Recipe, &parts)
    }

    fn param_key(&mut self, table: &str, p: &Param) -> Key {
        match p {
            Param::Column { column, fields } => {
                let mut parts: Vec<&[u8]> = vec![b"pcol"];
                let eph = is_internal(column).then(|| {
                    let n = Name::Column { table: table.to_owned(), column: column.clone() };
                    match self.lowered.graph.nodes.get(&n) {
                        Some(Node::Column { op, params, constants, .. }) => {
                            Some(self.column_key(table, op.op_key, &op.init, params, *constants))
                        }
                        _ => None,
                    }
                }).flatten();
                match &eph { Some(ek) => parts.push(&ek.0), None => parts.push(column.as_bytes()) }
                fields.iter().for_each(|f| parts.push(f.as_bytes()));
                Key::derive(Domain::Recipe, &parts)
            }
            Param::Value { value, fields } => {
                let vk = self.value_key(value);
                let mut parts: Vec<&[u8]> = vec![b"pval", &vk.0];
                fields.iter().for_each(|f| parts.push(f.as_bytes()));
                Key::derive(Domain::Recipe, &parts)
            }
            Param::Stream { table: t, column, fields } => {
                let tk = self.table_key(t);
                let mut parts: Vec<&[u8]> = vec![b"pstream", &tk.0, column.as_deref().unwrap_or("").as_bytes()];
                fields.iter().for_each(|f| parts.push(f.as_bytes()));
                Key::derive(Domain::Recipe, &parts)
            }
            Param::Result { table: t, fields } => {
                let tk = self.table_key(t);
                let mut parts: Vec<&[u8]> = vec![b"presult", &tk.0];
                fields.iter().for_each(|f| parts.push(f.as_bytes()));
                Key::derive(Domain::Recipe, &parts)
            }
            Param::Constant { hash, .. } => Key::derive(Domain::Recipe, &[b"pconst", &hash.0]),
            Param::Secret(s) => Key::derive(Domain::Recipe, &[b"psec", s.as_bytes()]),
            Param::List(xs) => {
                let ks: Vec<Key> = xs.iter().map(|x| self.param_key(table, x)).collect();
                let mut parts: Vec<&[u8]> = vec![b"plist"];
                ks.iter().for_each(|k| parts.push(&k.0));
                Key::derive(Domain::Recipe, &parts)
            }
            Param::Map(m) => self.param_map_key(table, m),
        }
    }

    fn normalize_sql(&mut self, sql: &str) -> String {
        let (bytes, mut out, mut i) = (sql.as_bytes(), String::with_capacity(sql.len()), 0);
        while i < bytes.len() {
            if bytes[i] == b'\'' {
                let start = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' && bytes.get(i + 1) == Some(&b'\'') { i += 2; continue; }
                    if bytes[i] == b'\'' { i += 1; break; }
                    i += 1;
                }
                out.push_str(&sql[start..i]);
            } else if bytes[i] == b'"' {
                let start = i + 1;
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' { i += 1; }
                let inner = &sql[start..i];
                if i < bytes.len() { i += 1; }
                let (tbl, tag) = inner.split_once('@').map_or((inner, None), |(t, g)| (t, Some(g)));
                if self.all_tables.contains(tbl) {
                    let dk = self.table_key(tbl).to_string();
                    match tag {
                        Some(g) => out.push_str(&format!("\"{dk}@{g}\"")),
                        None => out.push_str(&format!("\"{dk}\"")),
                    }
                } else {
                    out.push('"'); out.push_str(inner); out.push('"');
                }
            } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
                let prev_dot = i > 0 && bytes[i - 1] == b'.';
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') { i += 1; }
                let tok = &sql[start..i];
                if !prev_dot && self.all_tables.contains(tok) {
                    out.push_str(&self.table_key(tok).to_string());
                } else {
                    out.push_str(tok);
                }
            } else {
                out.push(bytes[i] as char);
                i += 1;
            }
        }
        out.split_whitespace().collect::<Vec<_>>().join(" ")
    }
}

fn is_internal(name: &str) -> bool { name.starts_with('_') || name.starts_with("fg.") }
