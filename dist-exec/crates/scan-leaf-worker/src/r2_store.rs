//! A `CommitStore` over an R2 Worker binding (wasm32 only): the output store of `/v3/tasks`.
//!
//! `put_if_absent` is `put(key, bytes, { onlyIf: { etagDoesNotMatch: "*" } })` and
//! `put_if_match` is `put(key, bytes, { onlyIf: { etagMatches: etag } })` (a bare ETag); R2
//! answers a failed precondition with `null`. Local R2 (`wrangler dev --local`, Wrangler 4.169.1)
//! honours both (`crates/object-commit/scripts/r2-conditional-parity.sh`); hosted R2 parity is a
//! later gate. A binding call that throws is ambiguous (the write may have landed), so the
//! protocol resolves it by reading back.
use axon_object_commit::{
    CommitStore, ETag, ListedObject, PutIfAbsent, PutIfMatch, StoreError, StoreFuture, StoredObject,
};
use bytes::Bytes;
use worker::{Bucket, Conditional};

pub struct R2CommitStore {
    pub bucket: Bucket,
}

fn ambiguous(op: &'static str, key: &str, e: worker::Error) -> StoreError {
    StoreError::Ambiguous {
        op,
        key: key.into(),
        message: e.to_string(),
    }
}

impl CommitStore for R2CommitStore {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            let op = "put_if_absent";
            let put = self
                .bucket
                .put(key, Vec::<u8>::from(bytes))
                .only_if(Conditional {
                    etag_does_not_match: Some("*".into()),
                    ..Conditional::default()
                })
                .execute()
                .await
                .map_err(|e| ambiguous(op, key, e))?;
            if put.is_some() {
                return Ok(PutIfAbsent::Created);
            }
            match self
                .bucket
                .head(key)
                .await
                .map_err(|e| ambiguous(op, key, e))?
            {
                Some(object) => Ok(PutIfAbsent::AlreadyExists(ETag(object.etag()))),
                None => Err(StoreError::Ambiguous {
                    op,
                    key: key.into(),
                    message: "reported existing, then not found".into(),
                }),
            }
        })
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            let op = "get";
            let Some(object) = self
                .bucket
                .get(key)
                .execute()
                .await
                .map_err(|e| ambiguous(op, key, e))?
            else {
                return Ok(None);
            };
            // The size is metadata: an oversized object's body is never read.
            if object.size() > max_bytes {
                return Err(StoreError::TooLarge {
                    op,
                    key: key.into(),
                    limit: max_bytes,
                    size: object.size(),
                });
            }
            let etag = ETag(object.etag());
            let body = object.body().ok_or_else(|| StoreError::Ambiguous {
                op,
                key: key.into(),
                message: "object body missing".into(),
            })?;
            let bytes = body.bytes().await.map_err(|e| ambiguous(op, key, e))?;
            Ok(Some(StoredObject {
                bytes: Bytes::from(bytes),
                etag,
            }))
        })
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            let op = "put_if_match";
            let put = self
                .bucket
                .put(key, Vec::<u8>::from(bytes))
                .only_if(Conditional {
                    etag_matches: Some(etag.0.clone()),
                    ..Conditional::default()
                })
                .execute()
                .await
                .map_err(|e| ambiguous(op, key, e))?;
            Ok(match put {
                Some(object) => PutIfMatch::Updated(ETag(object.etag())),
                None => PutIfMatch::PreconditionFailed,
            })
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            self.bucket
                .delete(key)
                .await
                .map_err(|e| ambiguous("delete", key, e))
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        Box::pin(async move {
            let mut out = Vec::new();
            let mut cursor: Option<String> = None;
            loop {
                let mut request = self.bucket.list().prefix(prefix);
                if let Some(c) = cursor.take() {
                    request = request.cursor(c);
                }
                let page = request
                    .execute()
                    .await
                    .map_err(|e| ambiguous("list", prefix, e))?;
                for object in page.objects() {
                    out.push(ListedObject {
                        key: object.key(),
                        size: object.size(),
                        last_modified_ms: object.uploaded().as_millis(),
                    });
                }
                if !page.truncated() {
                    return Ok(out);
                }
                cursor = page.cursor();
                if cursor.is_none() {
                    return Ok(out);
                }
            }
        })
    }

    fn backend(&self) -> String {
        "r2-binding".into()
    }
}
