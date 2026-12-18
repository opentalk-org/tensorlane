//! A projected Rust argument may read a finite ordered selection or pull
//! independent Arrow pages. A record's columns always advance together.
use crate::{
    Value,
    groups::{Layout, Members},
    ipc,
};
use arrow_array::{ArrayRef, RecordBatch};
use serde_json::Value as Json;
use std::io::{Error, Result};
use std::ops::Range;
use std::os::unix::net::UnixStream;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

pub(super) struct Link {
    pub socket: Mutex<UnixStream>,
    pub failed: AtomicBool,
}

#[derive(Clone)]
pub struct Input {
    names: Vec<String>,
    columns: Vec<ArrayRef>,
    shared: bool,
    cell: bool,
    members: Members,
    pull: Option<String>,
    link: Arc<Link>,
}

fn missing() -> Error {
    Error::other("missing projected Rust input")
}

fn bind(names: &[String], batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
    names.iter().map(|name| batch.column_by_name(name).cloned().ok_or_else(missing)).collect()
}

impl Input {
    pub(super) fn open(
        args: &Json,
        batch: &RecordBatch,
        layout: &Layout,
        link: &Arc<Link>,
        position: usize,
        name: &str,
        fields: &[&str],
    ) -> Result<Self> {
        let mut slot = format!("pos:{position}");
        if args.get(&slot).is_none() {
            slot = format!("kw:{name}");
        }
        let input = &args[&slot]["Input"];
        let value = &input["value"];
        let names = if fields.is_empty() {
            vec![value["Slot"].as_str().ok_or_else(missing)?.to_owned()]
        } else {
            fields
                .iter()
                .map(|field| value["Record"][1][*field].as_str().map(str::to_string).ok_or_else(missing))
                .collect::<Result<_>>()?
        };
        let pull = layout.live.contains(&slot).then_some(slot);
        Ok(Self {
            columns: bind(&names, batch)?,
            names,
            cell: matches!(input["delivery"].as_str(), Some("Row" | "Value" | "Latest")),
            shared: input["delivery"] == "Value" || input["delivery"] == "Latest",
            members: if pull.is_some() { Members::All(0) } else { layout.members(input)? },
            pull,
            link: link.clone(),
        })
    }

    pub fn get<T: Value>(&self, column: usize, row: usize) -> Result<T> {
        let i = if self.shared { 0 } else { row };
        let array = self.columns.get(column).ok_or_else(missing)?;
        if i >= array.len() {
            return Err(Error::other("incomplete input"));
        }
        T::read(array, i)
    }

    pub fn list<T: Value>(&self, rows: Range<usize>) -> Result<Vec<T>> {
        if self.cell {
            self.get(0, rows.start)
        } else {
            self.gather(rows, |input, index| input.get(0, index))
        }
    }

    pub fn gather<T>(
        &self,
        rows: Range<usize>,
        mut read: impl FnMut(&Self, usize) -> Result<T>,
    ) -> Result<Vec<T>> {
        self.members.positions(rows).map(|row| read(self, row)).collect()
    }

    fn advance(&mut self, slot: &str) -> Result<Range<usize>> {
        let mut socket = self.link.socket.lock().map_err(|_| missing())?;
        ipc::reply(&mut socket, b'I', slot.as_bytes())?;
        let (page, _) = ipc::batch(&mut socket)?;
        let more = page.schema_ref().metadata().contains_key("tl.more");
        self.columns = bind(&self.names, &page)?;
        if more {
            self.pull = Some(slot.to_owned());
        } else if page.num_rows() != 0 {
            return Err(Error::other("missing final empty iterator page"));
        }
        Ok(0..page.num_rows())
    }

    pub fn iter<T, F: FnMut(&Self, usize) -> Result<T>>(
        &self,
        rows: Range<usize>,
        mut read: F,
    ) -> impl Iterator<Item = T> + use<T, F> {
        let mut input = self.clone();
        let mut initial = self.members.positions(rows);
        let mut page = 0..0;
        let mut next = move || -> Result<Option<T>> {
            loop {
                if let Some(i) = initial.next().or_else(|| page.next()) {
                    return read(&input, i).map(Some);
                }
                let Some(slot) = input.pull.take() else { return Ok(None) };
                page = input.advance(&slot)?;
            }
        };
        let link = self.link.clone();
        std::iter::from_fn(move || {
            next().unwrap_or_else(|_| {
                // The declared iterator yields T, with no error variant. A caught
                // panic cannot turn a failed input into a successful terminal.
                link.failed.store(true, Ordering::Relaxed);
                panic!("Rust worker iterator input failed")
            })
        })
    }
}
