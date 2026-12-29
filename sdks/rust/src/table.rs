//! Tables of a project.
use crate::{
    Events, Project,
    error::{Error, Kind, Result},
    value::{Column, Exact, Type},
    wire::{How, READ, lines, missing, once},
};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::collections::BTreeMap;
use tl_api::{
    CommitDelta, EditAction, EditBody, EditRequest, Inspection, Operation, Parameters, Query, Scalar,
    Snapshot, Source, SubscribeRequest,
};
use tl_run::CommitId;

/// Of rows, in one part of a hosted edit.
const PART_BYTES: usize = 7 << 20;

fn name(text: &str) -> String {
    format!("\"{}\"", text.replace('"', "\"\""))
}

pub struct Table {
    pub(crate) db: Project,
    pub address: String,
}

/// What an edit made.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct Edited {
    #[serde(rename = "commit_id")]
    pub commit: CommitId,
    pub rows: u64,
}

/// Which rows a page has. The default is the first 100.
#[derive(Clone, Debug, Default)]
pub struct Select {
    /// A condition in SQL, with `:name` for `parameters`.
    pub filter: Option<String>,
    pub parameters: BTreeMap<String, Scalar>,
    /// A column, `-column` downward.
    pub sort: Option<String>,
    pub columns: Option<Vec<String>>,
    /// `next` of the page before.
    pub after: Option<After>,
    pub limit: Option<usize>,
    /// A branch, tag or commit.
    pub at: Option<String>,
}
#[derive(Clone, Debug)]
pub struct After {
    position: i64,
    /// None for a type whose order SQL cannot continue.
    value: Option<(&'static str, Scalar)>,
}

impl After {
    /// The last value of a page in SQL, with its parameter, which holds no
    /// bytes, NaN or infinity.
    fn value(of: Option<&Type>, value: Option<Value>) -> Option<(&'static str, Scalar)> {
        let kind = match of {
            Some(Type::Plain(kind)) => kind.as_str(),
            Some(_) => "",
            None => "Null",
        };
        Some(match (value.unwrap_or_default(), kind) {
            (Value::Null, _) => ("", Scalar::Null),
            (_, "" | "File") => return None,
            (Value::Bool(value), _) => (":tl_value", value.into()),
            (Value::Number(value), _) => match value.as_i64() {
                Some(value) => (":tl_value", value.into()),
                None => (":tl_value", value.as_f64()?.into()),
            },
            (Value::String(text), "Int64") => (":tl_value", text.parse::<i64>().ok()?.into()),
            (Value::String(text), "UInt64") => ("arrow_cast(:tl_value, 'UInt64')", text.into()),
            (Value::String(text), "Float64" | "Float32" | "Float16") => {
                ("CAST(:tl_value AS DOUBLE)", text.into())
            }
            (Value::String(text), "Bytes") => ("decode(:tl_value, 'hex')", text.into()),
            (Value::String(text), _) => (":tl_value", text.into()),
            (Value::Array(_) | Value::Object(_), _) => return None,
        })
    }
}
/// What follows a page that ended on a zero. `=` holds between 0.0 and -0.0,
/// but the order puts -0.0 first.
fn after_zero(key: &str, past: char, negative: bool) -> String {
    let (same, other) = if negative { ('<', '>') } else { ('>', '<') };
    let crossing = if past == other { format!(" OR 1e0 / {key} {other} 0") } else { String::new() };
    format!(
        "({key} IS NULL OR (abs({key}) <> 0 AND {key} {past} 0) OR (abs({key}) = 0 AND \
         ((1e0 / {key} {same} 0 AND _pos > :tl_pos){crossing})))"
    )
}
#[derive(Debug)]
pub struct Page<T> {
    pub rows: Vec<T>,
    pub columns: Vec<Column>,
    pub next: Option<After>,
}

impl Table {
    /// One page. A `serde_json::Value` cannot hold NaN or an infinity, which it reads as null.
    pub async fn rows<T: DeserializeOwned>(&self, select: Select) -> Result<Page<T>> {
        let down = select.sort.as_deref().is_some_and(|sort| sort.starts_with('-'));
        let key = select.sort.as_deref().map(|sort| name(&sort[usize::from(down)..]));
        let limit = select.limit.unwrap_or(100);
        let mut conditions: Vec<_> = select.filter.iter().map(|filter| format!("({filter})")).collect();
        let mut given = select.parameters;
        if let Some(After { position, value }) = select.after {
            given.insert("tl_pos".into(), position.into());
            conditions.push(match (&key, value) {
                (None, _) => "_pos > :tl_pos".into(),
                (Some(_), None) => {
                    let order =
                        "pages cannot follow the order of lists, records or files; sort by another column";
                    return Err(Error::new(Kind::Definition, order));
                }
                (Some(key), Some((_, Scalar::Null))) => format!("({key} IS NULL AND _pos > :tl_pos)"),
                (Some(key), Some((_, Scalar::Float(zero)))) if zero == 0.0 => {
                    after_zero(key, if down { '<' } else { '>' }, zero.is_sign_negative())
                }
                (Some(key), Some((last, value))) => {
                    given.insert("tl_value".into(), value);
                    let past = if down { '<' } else { '>' };
                    format!("({key} IS NULL OR {key} {past} {last} OR ({key} = {last} AND _pos > :tl_pos))")
                }
            });
        }
        let columns = select.columns.map(|c| c.iter().map(|c| name(c)).collect::<Vec<_>>().join(", "));
        let mut statement = format!("SELECT {}, _pos AS tl_pos", columns.as_deref().unwrap_or("*"));
        if let Some(key) = &key {
            statement += &format!(", {key} AS tl_value");
        }
        statement += &format!(" FROM {}", name(&self.address));
        if !conditions.is_empty() {
            statement += &format!(" WHERE {}", conditions.join(" AND "));
        }
        let order = key
            .map(|key| format!("{key} {} NULLS LAST, ", if down { "DESC" } else { "ASC" }))
            .unwrap_or_default();
        let mut query = self.db.sql(format!("{statement} ORDER BY {order}_pos LIMIT {limit}"));
        for (name, value) in given {
            query = query.set(&name, value);
        }
        if let Some(at) = select.at {
            query = query.at(at);
        }
        let mut found = query.rows::<T>().await?;
        let sorted =
            found.columns().iter().find(|column| column.name == "tl_value").map(|column| column.of.clone());
        let columns = found.columns().iter().filter(|c| !["tl_pos", "tl_value"].contains(&c.name.as_str()));
        let (columns, mut rows, mut last) = (columns.cloned().collect(), Vec::new(), None);
        while let Some(row) = found.record().await {
            let mut row = row?;
            let own = row.as_object_mut().ok_or_else(|| missing("a row"))?;
            let position = own.remove("tl_pos").and_then(|p| p.as_i64()).ok_or_else(|| missing("_pos"))?;
            let value = After::value(sorted.as_ref(), own.remove("tl_value"));
            last = Some(After { position, value });
            rows.push(found.typed(row)?);
        }
        let next = last.filter(|_| rows.len() == limit);
        Ok(Page { rows, columns, next })
    }

    pub async fn append<T: Serialize>(&self, rows: &[T]) -> Result<Edited> {
        self.edit(EditAction::Append, rows, None).await
    }
    pub async fn upsert<T: Serialize>(&self, rows: &[T]) -> Result<Edited> {
        self.edit(EditAction::Upsert, rows, None).await
    }
    /// `keys` has the key columns of each row.
    pub async fn delete<T: Serialize>(&self, keys: &[T]) -> Result<Edited> {
        self.edit(EditAction::Delete, keys, None).await
    }
    /// Sent again after a lost answer, it still happens once. `coalesce_ms`
    /// groups frequent writes in one commit.
    pub async fn edit<T: Serialize>(
        &self,
        action: EditAction,
        rows: &[T],
        coalesce_ms: Option<u64>,
    ) -> Result<Edited> {
        let (path, table) = self.address.rsplit_once(':').unwrap_or(("", &self.address));
        let request = EditRequest {
            source: Source::Current,
            path: path.into(),
            name: table.into(),
            branch: Some(self.db.at().await?),
            local_branch: None,
            user_branch: None,
            locked: false,
            action,
            data_only: true,
            coalesce_ms,
        };
        let wire = &self.db.wire;
        let encoded: Vec<Vec<u8>> =
            rows.iter().map(|value| lines(&[&Exact { value, refuse: false }])).collect::<Result<_>>()?;
        if wire.direct().is_none() {
            // Only a first edit has to ask how this server takes rows.
            self.db.permissions().await?;
        }
        let (mut request, how) = (lines(&[&request])?, once());
        if wire.direct() != Some(true) {
            encoded.iter().for_each(|row| request.extend_from_slice(row));
            return wire
                .send("Edit", request, how)
                .await?
                .collect("Edited")
                .await?
                .pop()
                .ok_or_else(|| missing("Edited"));
        }
        match self.upload(&request, &encoded, how.clone()).await {
            Err(error) if error.kind == Kind::ConnectionLost => self.upload(&request, &encoded, how).await,
            done => done,
        }
    }

    /// Rows go to storage with a grant for each part, and only their receipts to the server.
    async fn upload(&self, request: &[u8], rows: &[Vec<u8>], how: How) -> Result<Edited> {
        #[derive(Deserialize)]
        struct Grant {
            len: usize,
            url: String,
            headers: BTreeMap<String, String>,
        }
        let mut parts = vec![Vec::new()];
        for row in rows {
            let part = parts.last_mut().expect("never empty");
            if !part.is_empty() && part.len() + row.len() > PART_BYTES {
                parts.push(row.clone());
            } else {
                part.extend_from_slice(row);
            }
        }
        let place = self.db.wire.place().await?;
        // The client of a socket reaches nothing else.
        let http = place.url.as_ref().map_or_else(reqwest::Client::new, |_| place.http.clone());
        let sizes: Vec<_> = parts.iter().map(|part| part.len() as u64).collect();
        let body = [request, &lines(&[&EditBody::Rows(sizes[0])])?].concat();
        let mut answer = self.db.wire.send("Edit", body, how).await?;
        for (i, part) in parts.into_iter().enumerate() {
            let (mut grants, mut then, mut edited, part) =
                (None::<Vec<Grant>>, None, None, Bytes::from(part));
            while let Some((name, body)) = answer.next().await? {
                match name.as_str() {
                    "Grants" => grants = Some(serde_json::from_str(body.get())?),
                    "Edited" => edited = Some(serde_json::from_str(body.get())?),
                    "Continue" => then = Some(body),
                    _ => {}
                }
            }
            // A key that was answered before uploads nothing again.
            let Some(grants) = grants else { return edited.ok_or_else(|| missing("Edited")) };
            let then = then.ok_or_else(|| missing("Continue"))?;
            let mut start = 0_usize;
            let puts = grants.into_iter().map(|grant| {
                let end = start.checked_add(grant.len).filter(|end| *end <= part.len());
                let end =
                    end.ok_or_else(|| Error::new(Kind::Execution, "a grant is longer than the rows"))?;
                let data = part.slice(start..end);
                start = end;
                let request = grant
                    .headers
                    .iter()
                    .fold(http.put(&grant.url), |to, (name, value)| to.header(name, value));
                Ok(async move {
                    let lost = |_| Error::lost("storage did not answer", false);
                    let done = request.header("Content-Type", "application/octet-stream").body(data).send();
                    let done = done.await.map_err(lost)?;
                    let tag = done.headers().get("ETag").and_then(|tag| tag.to_str().ok()).map(str::to_owned);
                    if !done.status().is_success() {
                        let refused = format!("storage refused the rows: HTTP {}", done.status());
                        return Err(Error::new(Kind::Execution, refused));
                    }
                    Ok((tag, None::<()>))
                })
            });
            let puts = puts.collect::<Result<Vec<_>>>()?;
            if start != part.len() {
                return Err(Error::new(Kind::Execution, "the grants are shorter than the rows"));
            }
            let receipts: Vec<_> = stream::iter(puts).buffered(8).try_collect().await?;
            let next =
                sizes.get(i + 1).map_or(EditBody::End(rows.len() as u64), |size| EditBody::Rows(*size));
            let body = lines(&[&then, &receipts, &next])?;
            answer = self.db.wire.send("Continue", body, How::default()).await?;
        }
        answer.collect("Edited").await?.pop().ok_or_else(|| missing("Edited"))
    }

    /// The rows and code that made a value. `row` is its position, `_pos` in SQL. Await it, after `.at()` for
    /// another version.
    pub fn trace(&self, row: u64, column: Option<&str>) -> Trace {
        let (db, address) = (self.db.clone(), self.address.clone());
        Trace { db, address, row, column: column.map(str::to_owned), at: None }
    }

    /// Each change of the table's rows after the commit `since`, or else from its first one on.
    pub async fn watch(&self, since: Option<CommitId>) -> Result<Events<CommitDelta>> {
        let (branch, table) = (self.db.at().await?, self.address.clone());
        Ok(Events::new(self.db.wire.clone(), "Delta", since, move |since| {
            Operation::Subscribe(SubscribeRequest { branch: branch.clone(), table: table.clone(), since })
        }))
    }
}

/// `Table::trace` before it is asked.
#[must_use = "nothing is asked before it is awaited"]
pub struct Trace {
    db: Project,
    address: String,
    row: u64,
    column: Option<String>,
    at: Option<String>,
}

impl Trace {
    /// A branch, tag or commit.
    pub fn at(mut self, at: impl Into<String>) -> Self {
        self.at = Some(at.into());
        self
    }
    async fn ask(self) -> Result<Snapshot> {
        let commit = self.db.pinned(self.at.as_deref()).await?;
        let shown = self.column.as_deref().map(|column| format!(", {}", name(column))).unwrap_or_default();
        let statement = format!("SELECT _pos{shown} FROM {} LIMIT 0", name(&self.address));
        let read = Inspection {
            commit,
            live: false,
            block: Some(0),
            position: Some(self.row),
            trace: true,
            trace_column: self.column,
        };
        let (branch, _) = self.db.place(self.at.as_deref()).await?;
        let query = Query { statement, parameters: Parameters::default() };
        // Read to its end, so that a cut answer is an error and the connection is used again.
        self.db.wire.one(&Operation::Inspect { branch, query, read }, "Snapshot", READ).await
    }
}

impl IntoFuture for Trace {
    type Output = Result<Snapshot>;
    type IntoFuture = BoxFuture<'static, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.ask())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_page_goes_on_after_values_that_json_holds_as_text() {
        let after = |kind: &str, value: Value| After::value(Some(&Type::Plain(kind.into())), Some(value));
        for text in ["9007199254740993", "18446744073709551615"] {
            let expected = ("arrow_cast(:tl_value, 'UInt64')", Scalar::from(text.to_owned()));
            assert_eq!(after("UInt64", json!(text)), Some(expected));
        }
        assert_eq!(after("UInt64", json!(7)), Some((":tl_value", 7_i64.into())));
        for (kind, text) in [("Float16", "NaN"), ("Float16", "-Infinity"), ("Float64", "Infinity")] {
            let expected = ("CAST(:tl_value AS DOUBLE)", Scalar::from(text.to_owned()));
            assert_eq!(after(kind, json!(text)), Some(expected));
        }
    }
}
