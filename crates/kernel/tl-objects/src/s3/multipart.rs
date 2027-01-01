//! Streaming uploads in bounded memory. One in parts is aborted on failure and on cancellation.
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::{Method, StatusCode};
use tl_core::{Result, runtime};
use tl_types::CasToken;

use super::client::{Body, Client, Condition, Request};
use super::{Provider, S3Objects, xml};
use crate::pieces::{Pieces, exactly};
use crate::{ByteStream, Objects};

/// Parts of one upload in flight, and so held in memory.
const PARALLEL_PARTS: usize = 8;
const MAX_PARTS: u64 = 10_000;

/// Aborts the upload when dropped open, so cancelling a `put` leaves no parts behind.
struct Upload {
    client: Arc<Client>,
    key: String,
    id: String,
    open: bool,
}

impl Upload {
    async fn abort(client: &Client, key: &str, id: String) {
        let mut request = Request::new(Method::DELETE, Some(key));
        request.query = vec![("uploadId", id)];
        // The original failure is what the caller needs. The bucket's lifecycle rule for incomplete
        // uploads collects the parts if this fails too.
        let _ = client.send(request).await;
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        if let (true, Ok(runtime)) = (self.open, tokio::runtime::Handle::try_current()) {
            let (client, key, id) = (self.client.clone(), self.key.clone(), self.id.clone());
            runtime.spawn(async move { Self::abort(&client, &key, id).await });
        }
    }
}

impl S3Objects {
    /// Create an object that is too large for one buffered PUT.
    pub(super) async fn create_large(
        &self,
        key: &str,
        len: u64,
        stream: ByteStream,
    ) -> Result<Option<CasToken>> {
        let condition = self.0.if_absent();
        match self.0.provider {
            Provider::S3 => self.put_multipart(key, len, stream, Some(condition)).await,
            // GCS refuses conditions on every request of a multipart upload, so this is one long PUT.
            Provider::Gcs => {
                let fault = Arc::new(Mutex::new(None));
                let noted = fault.clone();
                let parts = exactly(len, stream).inspect_err(move |error| {
                    *noted.lock().unwrap_or_else(PoisonError::into_inner) = Some(error.clone());
                });
                let body = Body::Once { len, parts: Mutex::new(Some(parts.boxed())) };
                let created = self.put_if(key, body, condition).await;
                // The connection only says that the body broke off, and the caller needs to know why.
                let fault = fault.lock().unwrap_or_else(PoisonError::into_inner).take();
                created.map_err(|error| fault.unwrap_or(error))
            }
        }
    }

    /// Upload in parts, or return `None` if the condition does not hold once all of them are there.
    pub(super) async fn put_multipart(
        &self,
        key: &str,
        len: u64,
        stream: ByteStream,
        condition: Option<Condition>,
    ) -> Result<Option<CasToken>> {
        let mut request = Request::new(Method::POST, Some(key));
        request.query = vec![("uploads", String::new())];
        let created = self.0.send(request).await?.ok(key)?;
        let id = xml::parse::<xml::CreatedUpload>(&created.body)?.upload_id;
        let mut upload = Upload { client: self.0.clone(), key: key.to_owned(), id, open: true };
        let result = self.fill(&upload, len, Pieces::new(stream), condition).await;
        if !matches!(result, Ok(Some(_))) {
            Upload::abort(&self.0, key, upload.id.clone()).await;
        }
        // Only now, so that a caller cancelled during the abort still leaves it to the guard.
        upload.open = false;
        result
    }

    async fn fill(
        &self,
        upload: &Upload,
        len: u64,
        pieces: Pieces,
        condition: Option<Condition>,
    ) -> Result<Option<CasToken>> {
        // Every part but the last has the same size, as R2 requires.
        let size = self.0.part_size.max(len.div_ceil(MAX_PARTS));
        let parts = stream::try_unfold((Some(pieces), 1, 0_u64), |(pieces, number, start)| async move {
            let Some(mut pieces) = pieces else { return Ok(None) };
            let end = len.min(start.saturating_add(size));
            let piece = pieces.take(usize::try_from(end - start).map_err(runtime)?).await?;
            let rest = if end == len {
                pieces.finish().await?;
                None
            } else {
                Some(pieces)
            };
            Ok(Some(((number, piece), (rest, number + 1, end))))
        });
        let send = |(number, piece)| self.upload_part(upload, number, piece);
        let mut etags: Vec<(u64, String)> =
            parts.map_ok(send).try_buffer_unordered(PARALLEL_PARTS).try_collect().await?;
        etags.sort_unstable();
        self.complete(upload, &etags, condition).await
    }

    async fn upload_part(&self, upload: &Upload, number: u64, piece: Bytes) -> Result<(u64, String)> {
        let mut request = Request::new(Method::PUT, Some(&upload.key));
        request.query = vec![("partNumber", number.to_string()), ("uploadId", upload.id.clone())];
        request.body = Body::Data(piece);
        let reply = self.0.send(request).await?.ok(&upload.key)?;
        let etag = reply.header("etag").ok_or_else(|| runtime("uploaded part has no ETag"))?;
        Ok((number, etag.to_owned()))
    }

    async fn complete(
        &self,
        upload: &Upload,
        etags: &[(u64, String)],
        condition: Option<Condition>,
    ) -> Result<Option<CasToken>> {
        let (key, conditional) = (&upload.key, condition.is_some());
        let mut request = Request::new(Method::POST, Some(key));
        request.query = vec![("uploadId", upload.id.clone())];
        request.headers.extend(condition);
        request.body = Body::Signed(xml::complete_request(etags).into());
        let reply = self.0.send(request).await?;
        if conditional {
            match reply.status {
                StatusCode::PRECONDITION_FAILED | StatusCode::CONFLICT => return Ok(None),
                // The reply to an earlier attempt was lost. It completed the upload, or R2 gave the upload up because
                // the condition did not hold, and equal content does not tell which.
                StatusCode::NOT_FOUND if self.head(key).await?.is_some() => return Ok(None),
                _ => {}
            }
        } else if reply.status == StatusCode::NOT_FOUND
            && let Some(etag) = xml::multipart_etag(etags)
            && let Some(token) = self.stored(key, &etag).await?
        {
            // An earlier attempt completed the upload and its reply was lost.
            return Ok(Some(token));
        }
        let reply = reply.ok(key)?;
        let etag = xml::parse::<xml::CompletedUpload>(&reply.body)?.etag;
        let token = match self.0.provider {
            Provider::S3 => self.0.token(&reply, Some(&etag)),
            // This is the one GCS write whose reply is not documented to name the generation.
            Provider::Gcs => self.stored(key, &etag).await?.ok_or_else(|| {
                runtime(format!("{key}: another write replaced the upload before its generation was read"))
            }),
        };
        token.map(Some)
    }

    /// Token of the stored object if its ETag proves that it consists of exactly the uploaded parts.
    async fn stored(&self, key: &str, etag: &str) -> Result<Option<CasToken>> {
        let same = |token: &CasToken| token.etag.trim_matches('"') == etag.trim_matches('"');
        Ok(self.head(key).await?.map(|meta| meta.token).filter(same))
    }
}
