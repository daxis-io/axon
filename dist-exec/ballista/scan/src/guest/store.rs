use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use hyper::StatusCode;
use hyper::header::{CONTENT_RANGE, HeaderValue};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetRange, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, Result,
};
use serde::Deserialize;
use url::form_urlencoded;

use super::gate::{Gate, Reply};

const CACHE_BYTES: usize = 64 << 20;
const OBJECT_BYTES: usize = 8 << 20;
const RANGE_BYTES: u64 = 1 << 20;

#[derive(Clone)]
pub(crate) struct GateStore {
    gate: Arc<Gate>,
    prefix: String,
    log: String,
}

type CacheKey = (String, Option<(u64, u64)>);

#[derive(Default)]
pub(super) struct Cache {
    bytes: usize,
    replies: HashMap<CacheKey, Reply>,
}

#[cfg(test)]
impl Cache {
    pub(super) fn leave_capacity(&mut self, bytes: usize) {
        self.bytes = CACHE_BYTES - bytes;
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    objects: Vec<ListEntry>,
    cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListEntry {
    key: String,
    size: u64,
    uploaded: String,
}

impl GateStore {
    pub(crate) fn new(gate: Arc<Gate>, prefix: String) -> Self {
        Self {
            gate,
            log: format!("{prefix}_delta_log/"),
            prefix,
        }
    }

    async fn cached(&self, uri: String, range: Option<Range<u64>>, log: bool) -> Result<Reply> {
        let key = (uri, range.as_ref().map(|r| (r.start, r.end)));
        // Serialize misses so identical concurrent requests share one send and
        // only one uncached reply can be buffered next to the cache.
        let mut cache = self.gate.cache.lock().await;
        if let Some(reply) = cache.replies.get(&key) {
            return Ok(reply.clone());
        }
        let structural = key.0.len() + 512;
        let remaining = (CACHE_BYTES - cache.bytes)
            .checked_sub(structural)
            .ok_or_else(|| storage_error(self.gate.reject("guest_metadata_limit")))?;
        let header = range
            .map(|r| HeaderValue::from_str(&format!("bytes={}-{}", r.start, r.end - 1)).unwrap());
        let reply = self
            .gate
            .metadata(&key.0, header, log, remaining.min(OBJECT_BYTES))
            .await
            .map_err(storage_error)?;
        if reply.status.is_success() || reply.status == StatusCode::NOT_FOUND {
            let headers: usize = reply
                .headers
                .iter()
                .map(|(name, value)| name.as_str().len() + value.as_bytes().len() + 64)
                .sum();
            let size = reply.body.len() + structural + headers;
            if size > CACHE_BYTES - cache.bytes {
                return Err(storage_error(self.gate.reject("guest_metadata_limit")));
            }
            cache.bytes += size;
            cache.replies.insert(key, reply.clone());
        }
        Ok(reply)
    }

    async fn read(&self, path: &Path, range: Option<Range<u64>>) -> Result<Reply> {
        let key = path.as_ref();
        if !key.starts_with(&self.prefix) || key.len() == self.prefix.len() {
            return Err(storage_error(self.gate.reject("guest_metadata_scope")));
        }
        let log = key.starts_with(&self.log);
        if !log && range.is_none() {
            return Err(storage_error(
                self.gate.reject("guest_metadata_range_required"),
            ));
        }
        let query = form_urlencoded::Serializer::new(String::from("/v1/metadata/object?"))
            .append_pair("key", key)
            .finish();
        let reply = self.cached(query, range.clone(), log).await?;
        match reply.status {
            StatusCode::OK if range.is_none() => Ok(reply),
            StatusCode::PARTIAL_CONTENT if range.is_some() => Ok(reply),
            StatusCode::NOT_FOUND => Err(Error::NotFound {
                path: "admitted object".into(),
                source: std::io::Error::other("guest_metadata_not_found").into(),
            }),
            StatusCode::BAD_REQUEST if log && range.is_none() => {
                Err(storage_error(self.gate.reject("guest_log_object_limit")))
            }
            _ => Err(storage_error(self.gate.reject("guest_metadata_refused"))),
        }
    }

    async fn list_log(&self, prefix: Option<&Path>) -> Result<Vec<ObjectMeta>> {
        if prefix.is_none_or(|path| path.as_ref() != self.log.trim_end_matches('/')) {
            return Err(storage_error(self.gate.reject("guest_metadata_scope")));
        }
        let mut objects = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let uri = {
                let mut query =
                    form_urlencoded::Serializer::new(String::from("/v1/metadata/list?"));
                query.append_pair("prefix", &self.log);
                if let Some(cursor) = &cursor {
                    query.append_pair("cursor", cursor);
                }
                query.finish()
            };
            let reply = self.cached(uri, None, true).await?;
            if reply.status != StatusCode::OK {
                return Err(storage_error(self.gate.reject("guest_metadata_refused")));
            }
            let page: Page = serde_json::from_slice(&reply.body)
                .map_err(|_| storage_error(self.gate.reject("guest_metadata_protocol")))?;
            if page.objects.len() > 1000 {
                return Err(storage_error(self.gate.reject("guest_metadata_protocol")));
            }
            for entry in page.objects {
                if !entry
                    .key
                    .strip_prefix(&self.log)
                    .is_some_and(|name| !name.is_empty() && !name.contains('/'))
                {
                    return Err(storage_error(self.gate.reject("guest_metadata_scope")));
                }
                objects.push(ObjectMeta {
                    location: Path::parse(entry.key)
                        .map_err(|_| storage_error(self.gate.reject("guest_metadata_protocol")))?,
                    size: entry.size,
                    last_modified: entry
                        .uploaded
                        .parse()
                        .map_err(|_| storage_error(self.gate.reject("guest_metadata_protocol")))?,
                    e_tag: None,
                    version: None,
                });
            }
            let Some(next) = page.cursor else {
                break;
            };
            if next.is_empty() || next.len() > 4096 || !seen.insert(next.clone()) {
                return Err(storage_error(self.gate.reject("guest_metadata_protocol")));
            }
            cursor = Some(next);
        }
        objects.sort_unstable_by(|a, b| a.location.cmp(&b.location));
        Ok(objects)
    }

    async fn range(&self, path: &Path, range: Range<u64>) -> Result<(Bytes, u64)> {
        let reply = self.read(path, Some(range.clone())).await?;
        let total = content_range(&reply, &range)
            .ok_or_else(|| storage_error(self.gate.reject("guest_metadata_protocol")))?;
        Ok((reply.body, total))
    }
}

fn content_range(reply: &Reply, expected: &Range<u64>) -> Option<u64> {
    let mut values = reply.headers.get_all(CONTENT_RANGE).iter();
    let header = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    let (span, len) = header.strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    let (start, end, total) = (
        start.parse::<u64>().ok()?,
        end.parse::<u64>().ok()?.checked_add(1)?,
        len.parse::<u64>().ok()?,
    );
    (start == expected.start
        && end <= total
        && end == expected.end.min(total)
        && end.checked_sub(start)? == reply.body.len() as u64)
        .then_some(total)
}

impl fmt::Debug for GateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for GateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("guest table storage")
    }
}

fn storage_error(code: &'static str) -> Error {
    Error::Generic {
        store: "guest table storage",
        source: std::io::Error::other(code).into(),
    }
}

fn read_only() -> Error {
    storage_error("guest_metadata_read_only")
}

#[async_trait::async_trait]
impl ObjectStore for GateStore {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        if options.version.is_some() {
            return Err(read_only());
        }
        let mut payload = Vec::<Bytes>::new();
        let (requested, size) = match (options.head, options.range.as_ref()) {
            (true, _) => (0..0, self.range(path, 0..1).await?.1),
            (false, None) => {
                let reply = self.read(path, None).await?;
                let size = reply.body.len() as u64;
                payload.push(reply.body);
                (0..size, size)
            }
            (false, Some(range)) => {
                let (span, known_size) = match range {
                    GetRange::Bounded(span) => (span.clone(), None),
                    range => {
                        let size = self.range(path, 0..1).await?.1;
                        let span = range
                            .as_range(size)
                            .map_err(|_| storage_error("guest_metadata_range_invalid"))?;
                        (span, Some(size))
                    }
                };
                if span.is_empty() || span.end - span.start > CACHE_BYTES as u64 {
                    return Err(storage_error(
                        self.gate.reject("guest_metadata_range_invalid"),
                    ));
                }
                let mut start = span.start;
                let mut size = known_size;
                while start < span.end.min(size.unwrap_or(u64::MAX)) {
                    let end = start
                        .saturating_add(RANGE_BYTES)
                        .min(span.end)
                        .min(size.unwrap_or(u64::MAX));
                    let (bytes, total) = self.range(path, start..end).await?;
                    if size.is_some_and(|size| size != total) || bytes.is_empty() {
                        return Err(storage_error(self.gate.reject("guest_metadata_protocol")));
                    }
                    size = Some(total);
                    start += bytes.len() as u64;
                    payload.push(bytes);
                }
                let size = size.ok_or_else(|| storage_error("guest_metadata_range_invalid"))?;
                (span.start..span.end.min(size), size)
            }
        };
        let meta = ObjectMeta {
            location: path.clone(),
            size,
            last_modified: Default::default(),
            e_tag: None,
            version: None,
        };
        options.check_preconditions(&meta)?;
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::iter(payload.into_iter().map(Ok)).boxed()),
            meta,
            range: requested,
            attributes: Default::default(),
            extensions: options.extensions,
        })
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.list_with_offset(prefix, &Path::default())
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        // The stream owns only the cheap handle. Every page is cached by the store.
        let store = self.clone();
        let prefix = prefix.cloned();
        let offset = offset.clone();
        stream::once(async move { store.list_log(prefix.as_ref()).await })
            .map(move |result| match result {
                Ok(mut objects) => {
                    objects.retain(|meta| meta.location > offset);
                    stream::iter(objects.into_iter().map(Ok)).boxed()
                }
                Err(error) => stream::once(async { Err(error) }).boxed(),
            })
            .flatten()
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        Ok(ListResult {
            common_prefixes: Vec::new(),
            objects: self.list_log(prefix).await?,
            extensions: Default::default(),
        })
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(read_only())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(read_only())
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Err(read_only()) }).boxed()
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(read_only())
    }
}
