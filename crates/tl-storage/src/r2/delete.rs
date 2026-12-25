//! Only an explicit provider generation can authorize remote deletion.
//! An ETag alone can repeat when the same bytes are uploaded again.
use super::{Bucket, BucketKeys, GCS, R2, Reply, condition};
use crate::{Condition, Delete, ObjectDeleter, ObjectMeta, ObjectStore, Provider};
use reqwest::{Method, StatusCode, header::HeaderMap};
use tl_core::{Error, Map, Result, invalid, runtime};

fn version(value: &str, google: bool) -> Result<&str> {
    if value.is_empty()
        || value.len() > 1024
        || value == "null"
        || !value.bytes().all(|c| c.is_ascii_graphic())
        || google && value.parse::<u64>().ok().is_none_or(|n| n == 0)
    {
        return Err(invalid("invalid immutable object generation"));
    }
    Ok(value)
}

impl Reply {
    pub(super) fn generation(&self) -> Result<Option<String>> {
        let google = self.response.url().host_str() == Some(GCS);
        let name = if google { "x-goog-generation" } else { "x-amz-version-id" };
        let mut values = self.response.headers().get_all(name).iter();
        let Some(value) = values.next() else { return Ok(None) };
        if values.next().is_some() {
            return Err(Error::PlanStale);
        }
        let value = value.to_str().map_err(|_| Error::PlanStale)?;
        if !google && value == "null" {
            return Ok(None);
        }
        Ok(Some(version(value, google)?.into()))
    }
}

impl Bucket {
    pub fn open_owner(
        &self,
        keys: BucketKeys,
        concurrency: usize,
        limit: u64,
    ) -> Result<(R2, Option<Delete>)> {
        let store = self.open(keys, concurrency, limit)?;
        let owner = matches!(self.provider.as_str(), "s3" | "gcs")
            .then(|| Delete(Provider::R2(Box::new(store.clone()))));
        Ok((store, owner))
    }
}

impl R2 {
    async fn retire(&self, object: ObjectMeta) -> Result<u64> {
        let google = self.bucket.host_str() == Some(GCS);
        let generation = version(object.generation.as_deref().ok_or(Error::PlanStale)?, google)?;
        let query = [(if google { "generation" } else { "versionId" }, generation)];
        // S3 may return 204 even for an already absent object. A HEAD on
        // this version keeps interrupted page retries out of byte totals.
        let bytes = match self.request(Method::HEAD, &object.key, &query, HeaderMap::new(), &[]).await {
            Ok(reply)
                if reply.response.status() == StatusCode::OK
                    && reply.generation()? == object.generation
                    && reply.etag()? == object.etag
                    && super::objects::length(&reply)? == object.size =>
            {
                object.size
            }
            Ok(_) => return Err(Error::PlanStale),
            // A HEAD 404 alone doesn't establish absence. Require the exact
            // version DELETE to succeed or return an unambiguous XML error.
            Err(Error::NotFound(_)) => 0,
            Err(error) => return Err(error),
        };
        let headers = if google {
            let mut headers = HeaderMap::new();
            headers.insert("x-goog-if-generation-match", generation.parse().map_err(|_| Error::PlanStale)?);
            headers
        } else {
            condition(&Condition::Match(object.etag))?
        };
        match self.request(Method::DELETE, &object.key, &query, headers, &[]).await {
            Ok(reply)
                if reply.response.status() == StatusCode::NO_CONTENT
                    && reply.response.headers().get("x-amz-delete-marker").is_none_or(|v| v == "false")
                    && reply.generation()?.as_deref().is_none_or(|id| id == generation) =>
            {
                Ok(bytes)
            }
            Ok(_) => Err(runtime("unexpected version deletion response")),
            Err(Error::NotFound(_)) => Ok(0),
            Err(error) => Err(error),
        }
    }
}

impl ObjectDeleter for Delete {
    fn namespace(&self) -> Option<&str> {
        self.0.namespace()
    }

    async fn delete(&mut self, objects: &[ObjectMeta]) -> Result<u64> {
        let store = match &self.0 {
            Provider::Local(local) => return local.retire(objects).await,
            Provider::R2(store) => store,
        };
        if objects.len() > 1024 {
            return Err(invalid("delete batch too large"));
        }
        let mut keys = Map::new();
        for object in objects {
            store.object_url(&object.key)?;
            crate::tag_value(&object.etag)?;
            let id = object.generation.as_deref().ok_or_else(|| invalid("missing object generation"))?;
            version(id, store.bucket.host_str() == Some(GCS))?;
            if keys.insert(&object.key, object).is_some_and(|prior| prior != object) {
                return Err(Error::PlanStale);
            }
        }
        let mut total = 0u64;
        let mut tasks = tokio::task::JoinSet::new();
        let mut keys = keys.into_values();
        loop {
            for object in keys.by_ref().take(4 - tasks.len()) {
                let (store, object) = (store.clone(), object.clone());
                tasks.spawn(async move { store.retire(object).await });
            }
            let Some(done) = tasks.join_next().await else { return Ok(total) };
            total = total.checked_add(done.map_err(runtime)??).ok_or(Error::PlanStale)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn r2_and_unversioned_receipts_cannot_authorize_deletion() -> Result<()> {
        let keys = || BucketKeys {
            access_key_id: "key".into(),
            secret_access_key: "secret".into(),
            session_token: None,
        };
        let mut bucket = Bucket {
            provider: "r2".into(),
            name: "test".into(),
            account_id: Some("a".repeat(32)),
            region: None,
            endpoint: None,
        };
        assert!(bucket.open_owner(keys(), 1, 128)?.1.is_none());
        bucket.account_id = None;
        for provider in ["s3", "gcs"] {
            bucket.provider = provider.into();
            bucket.region = (provider == "s3").then(|| "us-east-1".into());
            let mut owner = bucket.open_owner(keys(), 1, 128)?.1.unwrap();
            for generation in [None, Some("null"), Some(""), Some("a b")] {
                let receipt = ObjectMeta {
                    key: "key".into(),
                    etag: "\"abc\"".into(),
                    generation: generation.map(str::to_string),
                    size: 5,
                    modified_s: 0,
                };
                assert!(owner.delete(&[receipt]).await.is_err());
            }
        }
        assert!(version("0", true).is_err());
        assert!(version("4294967299", true).is_ok());
        Ok(())
    }
}
