//! Each argument retains its own domain and delivery. Keyed membership
//! comes from the execution driver, in original input order.
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use serde_json::Value as Json;
use std::collections::HashMap;
use std::io::{Error, Result};
use std::ops::Range;
use std::sync::Arc;

#[derive(Clone)]
pub(super) enum Members {
    Batch,
    All(usize),
    Windows(usize, usize),
    Ranks(usize, usize),
    Keyed(Arc<HashMap<usize, Arc<Vec<usize>>>>),
}

impl Members {
    pub fn positions(&self, rows: Range<usize>) -> impl Iterator<Item = usize> + use<> {
        let i = rows.start;
        let (range, stride, order) = match self {
            Self::Batch => (rows, 1, None),
            Self::All(n) => (0..*n, 1, None),
            Self::Windows(n, width) => (i * width..(*n).min((i + 1) * width), 1, None),
            Self::Ranks(n, stride) => (i..*n, *stride, None),
            Self::Keyed(groups) => {
                let order = groups.get(&i).cloned();
                (0..order.as_deref().map_or(0, Vec::len), 1, order)
            }
        };
        range.step_by(stride).map(move |pos| order.as_ref().map_or(pos, |v| v[pos]))
    }
}

type Key = (Arc<Vec<ArrayRef>>, u32);

pub(super) struct Layout {
    pub live: std::collections::HashSet<String>,
    pub scopes: usize,
    pub scoped: bool,
    pub width: Option<usize>,
    domains: HashMap<String, Members>,
    lengths: HashMap<String, usize>,
    rows: usize,
    // Prefix columns are shared by all parents that first occur in this domain.
    keys: Vec<Option<Key>>,
}

impl Layout {
    fn length(&self, domain: &str) -> usize {
        self.lengths.get(domain).copied().unwrap_or(self.rows)
    }

    pub fn members(&self, arg: &Json) -> Result<Members> {
        let domain = domain(arg)?;
        Ok(match arg["delivery"].as_str() {
            Some("List" | "Iterator") => self.domains.get(domain).cloned().ok_or_else(missing)?,
            Some("Broadcast") => Members::All(self.length(domain)),
            _ => Members::Batch,
        })
    }

    pub fn prefix(&self, parent: usize, n: usize) -> Result<Vec<ArrayRef>> {
        if self.keys.is_empty() {
            return Ok(Vec::new());
        }
        let (fields, i) = self.keys.get(parent).and_then(Option::as_ref).ok_or_else(missing)?;
        if n <= 1 {
            return Ok(fields.iter().map(|a| a.slice(*i as usize, n)).collect());
        }
        let indices = UInt32Array::from(vec![*i; n]);
        fields.iter().map(|a| arrow_select::take::take(a, &indices, None).map_err(Error::other)).collect()
    }

    pub fn new(op: &Json, batch: &RecordBatch) -> Result<Self> {
        let metadata = batch.schema_ref().metadata();
        let lengths = match metadata.get("tl.lengths") {
            Some(s) => serde_json::from_str(s)?,
            None => HashMap::new(),
        };
        let mut layout = Self {
            live: match metadata.get("tl.more") {
                Some(s) => serde_json::from_str(s)?,
                None => Default::default(),
            },
            scopes: 0,
            scoped: matches!(
                op["kind"]["Compute"]["shape"].as_str(),
                Some("Expand1ToN" | "Reduce" | "ManyToMany")
            ),
            width: op["hints"]["batch"]
                .as_str()
                .map(|s| s.parse::<usize>().map_err(Error::other))
                .transpose()?,
            domains: HashMap::new(),
            lengths,
            rows: batch.num_rows(),
            keys: Vec::new(),
        };
        let spec = &op["kind"]["Compute"]["call"];
        let scope = &spec["scope"];
        if layout.width == Some(0) {
            return Err(Error::other("expected positive vector width"));
        }
        match scope.as_str() {
            Some("Row") => layout.scopes = layout.length("row"),
            Some("Once" | "Global") => layout.scopes = 1,
            _ => {}
        }
        let mut total = 0usize;
        for arg in spec["args"].as_object().ok_or_else(missing)?.values() {
            let input = &arg["Input"];
            if !matches!(input["delivery"].as_str(), Some("List" | "Iterator")) {
                continue;
            }
            let name = domain(input)?;
            if layout.domains.contains_key(name) {
                continue;
            }
            let n = layout.length(name);
            let members = if scope == "Global" {
                Members::All(n)
            } else if let Some(count) = scope["Ranks"]["count"].as_u64() {
                layout.scopes = count as usize;
                Members::Ranks(n, layout.scopes)
            } else if scope["Window"]["keys"] == 0 {
                let width = scope["Window"]["count"].as_u64().ok_or_else(missing)? as usize;
                layout.scopes = n.div_ceil(width);
                Members::Windows(n, width)
            } else {
                let fields = scope["Keyed"]["keys"]
                    .as_u64()
                    .or_else(|| scope["Window"]["keys"].as_u64())
                    .ok_or_else(missing)?;
                let keys = Arc::new(
                    (0..fields)
                        .map(|k| batch.column_by_name(&format!("{name}.by:{k}")).cloned().ok_or_else(missing))
                        .collect::<Result<Vec<_>>>()?,
                );
                let ids = batch
                    .column_by_name(name)
                    .and_then(|a| a.as_any().downcast_ref::<UInt32Array>())
                    .ok_or_else(missing)?;
                let mut groups = HashMap::<usize, Arc<Vec<usize>>>::new();
                total += n;
                for i in 0..n {
                    let parent = ids.value(i) as usize;
                    if parent >= total {
                        return Err(Error::other("unassigned group ordinal"));
                    }
                    // Window ordinals may be visited in a different order than first appearance.
                    if parent >= layout.keys.len() {
                        layout.keys.resize(parent + 1, None);
                    }
                    Arc::make_mut(groups.entry(parent).or_insert_with(|| {
                        layout.keys[parent].get_or_insert_with(|| (keys.clone(), i as u32));
                        Arc::default()
                    }))
                    .push(i);
                }
                layout.scopes = layout.keys.len();
                Members::Keyed(Arc::new(groups))
            };
            layout.domains.insert(name.to_string(), members);
        }
        Ok(layout)
    }
}

fn missing() -> Error {
    Error::other("missing worker input domain")
}
fn domain(arg: &Json) -> Result<&str> {
    arg["domain"].as_str().ok_or_else(missing)
}
