//! Files of a project.
use crate::{
    Project,
    error::{Error, Kind, Result},
    value::{File, FileRef},
    wire::{lines, missing, once},
};
use bytes::Bytes;
use futures::future::BoxFuture;
use std::ops::Range;
use tl_api::{BlobPutRequest, BlobReceipt, BlobSignRequest, Operation, SignedMedia};

/// Files that rows refer to.
pub struct Files(pub(crate) Project);

impl Files {
    /// Store a file. The result goes into a row. Await it, after `.ttl_s()` for how long to keep it.
    pub fn put(&self, data: impl Into<Bytes>) -> Put {
        Put { db: self.0.clone(), data: data.into(), ttl_s: None }
    }
    async fn sign(&self, file: &FileRef, ttl_s: u64) -> Result<(String, SignedMedia)> {
        let request = BlobSignRequest { descriptor: file.descriptor().to_vec(), ttl_s: Some(ttl_s) };
        let signed: SignedMedia = self.0.wire.read(&Operation::BlobSign(request), "SignedMedia").await?;
        Ok((format!("/File/{}", signed.ticket), signed))
    }
    /// A link that opens this one file for `ttl_s` seconds.
    pub async fn url(&self, file: &FileRef, ttl_s: u64) -> Result<String> {
        let place = self.0.wire.place().await?;
        if place.url.is_none() {
            let why = "a unix: address has no links that a page could open; send the bytes of files.read";
            return Err(Error::new(Kind::Definition, why));
        }
        Ok(place.route(&self.sign(file, ttl_s).await?.0))
    }
    /// Its bytes, or those of `range`.
    pub async fn read(&self, file: &File, range: Option<Range<u64>>) -> Result<Vec<u8>> {
        let Range { mut start, end } = range.unwrap_or(0..u64::MAX);
        let file = match file {
            File::Stored(file) => file,
            File::Inline(bytes) => {
                let end = end.min(bytes.len() as u64) as usize;
                return Ok(bytes[(start as usize).min(end)..end].to_vec());
            }
        };
        let (route, signed) = self.sign(file, 600).await?;
        let (place, end, mut found) = (self.0.wire.place().await?, end.min(signed.length), Vec::new());
        while start < end {
            let lost = |_| Error::lost("the file was cut short", false);
            let part =
                place.http.get(place.route(&route)).header("Range", format!("bytes={start}-{}", end - 1));
            let part = part.send().await.map_err(lost)?;
            if !part.status().is_success() {
                return Err(Error::new(
                    Kind::Execution,
                    format!("could not read the file: HTTP {}", part.status()),
                ));
            }
            let part = part.bytes().await.map_err(lost)?;
            if part.is_empty() {
                return Err(Error::lost("the file was cut short", false));
            }
            start += part.len() as u64;
            found.extend_from_slice(&part);
        }
        Ok(found)
    }
}

/// `Files::put` before it is sent.
#[must_use = "nothing is sent before it is awaited"]
pub struct Put {
    db: Project,
    data: Bytes,
    ttl_s: Option<u64>,
}

impl Put {
    /// How many seconds the server is asked to keep it, `ttl_s` of the API.
    pub fn ttl_s(mut self, seconds: u64) -> Self {
        self.ttl_s = Some(seconds);
        self
    }
    async fn send(self) -> Result<FileRef> {
        let mut body = lines(&[&BlobPutRequest { length: self.data.len() as u64, ttl_s: self.ttl_s }])?;
        body.extend_from_slice(&self.data);
        let answer = self.db.wire.send("BlobPut", body, once()).await?;
        let found = answer.collect::<BlobReceipt>("Blob").await?.pop();
        found.map(|receipt| FileRef::new(receipt.descriptor)).ok_or_else(|| missing("Blob"))
    }
}

impl IntoFuture for Put {
    type Output = Result<FileRef>;
    type IntoFuture = BoxFuture<'static, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}
