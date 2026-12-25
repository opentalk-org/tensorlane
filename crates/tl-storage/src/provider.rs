//! Choose one physical backend for the lifetime of an owner. The coordinator
//! and all its scoped readers share that selection.
use crate::{
    Condition, Local, LocalUpload, Multipart, ObjectMeta, ObjectReader, ObjectStore, ObjectWriter, Part, R2,
    R2Upload, Read,
};
use tl_core::Result;

#[derive(Clone)]
pub enum Provider {
    Local(Local),
    // Boxed: the R2 client and credentials dwarf the local handle.
    R2(Box<R2>),
}

pub enum Upload {
    Local(LocalUpload),
    R2(Box<R2Upload>),
}

impl ObjectReader for Provider {
    async fn head(&self, key: &str) -> Result<ObjectMeta> {
        match self {
            Self::Local(store) => store.head(key).await,
            Self::R2(store) => store.head(key).await,
        }
    }
    async fn get(&self, request: Read<'_>) -> Result<Vec<u8>> {
        match self {
            Self::Local(store) => store.get(request).await,
            Self::R2(store) => store.get(request).await,
        }
    }
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectMeta>> {
        match self {
            Self::Local(store) => store.list(prefix, after, limit).await,
            Self::R2(store) => store.list(prefix, after, limit).await,
        }
    }
}

impl ObjectWriter for Provider {
    async fn put(&self, key: &str, bytes: &[u8], condition: Condition) -> Result<ObjectMeta> {
        match self {
            Self::Local(store) => store.put(key, bytes, condition).await,
            Self::R2(store) => store.put(key, bytes, condition).await,
        }
    }
}

impl ObjectStore for Provider {
    type Upload = Upload;
    fn r2(&self) -> Result<&R2> {
        match self {
            Self::Local(store) => store.r2(),
            Self::R2(store) => Ok(store),
        }
    }
    fn namespace(&self) -> Option<&str> {
        match self {
            Self::Local(store) => store.namespace(),
            Self::R2(store) => store.namespace(),
        }
    }

    async fn begin(&self, key: &str, condition: Condition) -> Result<Upload> {
        match self {
            Self::Local(store) => store.begin(key, condition).await.map(Upload::Local),
            Self::R2(store) => store.begin(key, condition).await.map(Box::new).map(Upload::R2),
        }
    }
}

impl Multipart for Upload {
    fn ordered(&self) -> bool {
        match self {
            Self::Local(upload) => upload.ordered(),
            Self::R2(upload) => upload.ordered(),
        }
    }
    fn recovery_id(&self) -> Option<&str> {
        match self {
            Self::Local(upload) => upload.recovery_id(),
            Self::R2(upload) => upload.recovery_id(),
        }
    }
    async fn upload(&self, number: u32, bytes: &[u8]) -> Result<Part> {
        match self {
            Self::Local(upload) => upload.upload(number, bytes).await,
            Self::R2(upload) => upload.upload(number, bytes).await,
        }
    }
    async fn complete(self, parts: Vec<Part>) -> Result<ObjectMeta> {
        match self {
            Self::Local(upload) => upload.complete(parts).await,
            Self::R2(upload) => upload.complete(parts).await,
        }
    }
    async fn abort(self) -> Result<()> {
        match self {
            Self::Local(upload) => upload.abort().await,
            Self::R2(upload) => upload.abort().await,
        }
    }
}
