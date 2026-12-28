//! SQL and its rows.
use crate::{
    Project,
    error::{Error, Result},
    value::{Cell, Column, Nested, Type},
    wire::{Answer, How, READ, missing, split},
};
use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamDecoder;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::VecDeque;
use tl_api::{Inspection, Operation, Parameters, Query, Scalar, Snapshot};

/// A query. Nothing is asked before `rows`, `all`, `first` or `arrow`.
pub struct Sql {
    db: Project,
    query: Query,
    at: Option<String>,
    read: Option<Inspection>,
}

impl Sql {
    pub(crate) fn new(db: Project, statement: impl Into<String>, read: Option<Inspection>) -> Self {
        let query = Query { statement: statement.into(), parameters: Parameters::default() };
        Sql { db, query, at: None, read }
    }
    /// The value of the next `?`.
    pub fn bind(mut self, value: impl Into<Scalar>) -> Self {
        self.query.parameters.positional.push(value.into());
        self
    }
    /// The value of `:name`.
    pub fn set(mut self, name: &str, value: impl Into<Scalar>) -> Self {
        self.query.parameters.named.insert(name.into(), value.into());
        self
    }
    /// A branch, tag or commit.
    pub fn at(mut self, at: impl Into<String>) -> Self {
        self.at = Some(at.into());
        self
    }

    async fn send(self, arrow: bool) -> Result<Answer> {
        let (branch, commit) = self.db.place(self.at.as_deref()).await?;
        let operation = match self.read {
            Some(read) => Operation::Inspect { branch, query: self.query, read },
            None => Operation::Sql { branch, query: self.query, pin: commit.map(|commit| (None, commit)) },
        };
        let (name, body) = split(&operation)?;
        self.db.wire.send(&name, body, How { arrow, ..READ }).await
    }
    pub async fn rows<T: DeserializeOwned>(self) -> Result<Rows<T>> {
        let mut answer = self.send(false).await?;
        let mut snapshot = None;
        while let Some((name, body)) = answer.next().await? {
            match name.as_str() {
                "Snapshot" => snapshot = Some(serde_json::from_str(body.get())?),
                "Columns" => {
                    let kind = Type::Nested(Nested::Struct(serde_json::from_str(body.get())?));
                    let ready = VecDeque::new();
                    return Ok(Rows {
                        answer,
                        kind,
                        snapshot,
                        ready,
                        ended: false,
                        of: std::marker::PhantomData,
                    });
                }
                _ => {}
            }
        }
        Err(missing("Columns"))
    }
    pub async fn all<T: DeserializeOwned>(self) -> Result<Vec<T>> {
        let (mut rows, mut all) = (self.rows().await?, Vec::new());
        while let Some(row) = rows.next().await {
            all.push(row?);
        }
        Ok(all)
    }
    pub async fn first<T: DeserializeOwned>(self) -> Result<Option<T>> {
        self.rows().await?.next().await.transpose()
    }
    pub async fn arrow(self) -> Result<Batches> {
        let (answer, decoder) = (self.send(true).await?, StreamDecoder::new());
        Ok(Batches { answer, decoder, rest: arrow_buffer::Buffer::from(Vec::<u8>::new()), ended: false })
    }
}

/// Rows as they arrive.
pub struct Rows<T> {
    answer: Answer,
    kind: Type,
    /// The version's tables, which `inspect` answers too.
    pub snapshot: Option<Snapshot>,
    ready: VecDeque<Value>,
    ended: bool,
    of: std::marker::PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> Rows<T> {
    pub fn columns(&self) -> &[Column] {
        match &self.kind {
            Type::Nested(Nested::Struct(columns)) => columns,
            _ => unreachable!("rows are records"),
        }
    }
    pub async fn next(&mut self) -> Option<Result<T>> {
        let row = self.record().await?;
        Some(row.and_then(|row| self.typed(row)))
    }
    pub(crate) fn typed(&self, row: Value) -> Result<T> {
        T::deserialize(Cell(&self.kind, row)).map_err(Error::from)
    }
    /// The next row as the wire has it.
    pub(crate) async fn record(&mut self) -> Option<Result<Value>> {
        while self.ready.is_empty() && !self.ended {
            match self.answer.next().await {
                Ok(Some((name, body))) if name == "Rows" => match serde_json::from_str(body.get()) {
                    Ok(rows) => self.ready = rows,
                    Err(error) => return Some(Err(error.into())),
                },
                Ok(Some(_)) => {}
                Ok(None) => self.ended = true,
                Err(error) => {
                    self.ended = true;
                    return Some(Err(error));
                }
            }
        }
        self.ready.pop_front().map(Ok)
    }
}

/// Arrow record batches as they arrive.
pub struct Batches {
    answer: Answer,
    decoder: StreamDecoder,
    rest: arrow_buffer::Buffer,
    ended: bool,
}

impl Batches {
    pub async fn next(&mut self) -> Option<Result<RecordBatch>> {
        if self.ended {
            return None;
        }
        let next = self.advance().await.transpose();
        self.ended = !matches!(next, Some(Ok(_)));
        next
    }
    async fn advance(&mut self) -> Result<Option<RecordBatch>> {
        let cut = |why: String| Error::lost(format!("the answer was cut short: {why}"), false);
        loop {
            if let Some(batch) = self.decoder.decode(&mut self.rest).map_err(|e| cut(e.to_string()))? {
                return Ok(Some(batch));
            }
            match self.answer.response.chunk().await.map_err(|e| cut(e.to_string()))? {
                Some(chunk) => self.rest = arrow_buffer::Buffer::from(chunk),
                None => return self.decoder.finish().map(|()| None).map_err(|e| cut(e.to_string())),
            }
        }
    }
}
