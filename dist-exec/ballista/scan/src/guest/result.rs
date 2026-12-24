use std::fmt::Write as _;
use std::io::{self, Write};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ipc::MetadataVersion;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use bytes::Bytes;
use hyper::header::CONTENT_TYPE;
use hyper::{Method, Request, StatusCode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::time::{Instant, sleep_until};

use super::gate::{AMBIGUOUS, Gate, Result};
use super::{query_failure, result_compaction};
use crate::{GuestResultBudget, MAX_PART_BYTES, QueryEvent, TrustedQuery};

const END_BYTES: usize = 8;
const CONTROL_BYTES: usize = 1024;
const SEND_TIMEOUT: Duration = Duration::from_secs(65);

#[derive(Default)]
struct PartBuffer {
    bytes: Vec<u8>,
    finishing: bool,
    full: bool,
}

impl Write for PartBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let reserve = if self.finishing { 0 } else { END_BYTES };
        if bytes.len() > MAX_PART_BYTES - reserve - self.bytes.len() {
            self.full = true;
            return Err(io::Error::other("part capacity"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Part {
    writer: StreamWriter<PartBuffer>,
    has_rows: bool,
}

impl Part {
    fn new(schema: &SchemaRef) -> Result<Self> {
        let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5)
            .map_err(|_| "guest_result_encoding")?;
        let writer = StreamWriter::try_new_with_options(
            PartBuffer {
                bytes: Vec::with_capacity(MAX_PART_BYTES),
                ..Default::default()
            },
            schema,
            options,
        )
        .map_err(|_| "guest_result_encoding")?;
        Ok(Self {
            writer,
            has_rows: false,
        })
    }

    fn append(&mut self, batch: &RecordBatch) -> Result<bool> {
        let start = self.writer.get_ref().bytes.len();
        if self.writer.write(batch).is_ok() {
            self.has_rows = true;
            return Ok(true);
        }
        let buffer = self.writer.get_mut();
        if !buffer.full {
            return Err("guest_result_encoding");
        }
        // The Arrow writer may have advanced its dictionary state. Seal or
        // discard this part before attempting to encode another batch.
        buffer.bytes.truncate(start);
        Ok(false)
    }

    fn seal(mut self) -> Result<Bytes> {
        self.writer.get_mut().finishing = true;
        let buffer = self
            .writer
            .into_inner()
            .map_err(|_| "guest_result_encoding")?;
        Ok(Bytes::from(buffer.bytes))
    }
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Summary {
    count: usize,
    total_bytes: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Confirmation {
    ok: bool,
    result: Summary,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Accepted {
    ok: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Refusal<'a> {
    error: &'a str,
}

struct UploadUnits {
    first: usize,
    retry: usize,
}

impl UploadUnits {
    fn new(limit: usize) -> Self {
        let retry = limit.div_ceil(5);
        Self {
            first: limit - retry,
            retry,
        }
    }

    fn share(&mut self, retry: bool) -> &mut usize {
        if retry {
            &mut self.retry
        } else {
            &mut self.first
        }
    }
}

fn active(gate: &Gate) -> Result<()> {
    if let Some(code) = *gate.stopped.borrow() {
        return Err(code);
    }
    if Instant::now() >= gate.deadline {
        return Err("guest_query_deadline");
    }
    Ok(())
}

async fn upload(gate: &Gate, units: &mut UploadUnits, number: usize, bytes: Bytes) -> Result<()> {
    let mut digest = String::with_capacity(64);
    for byte in Sha256::digest(&bytes) {
        write!(&mut digest, "{byte:02x}").expect("String writes cannot fail");
    }
    let path = format!("/v1/parts/{number}");
    let mut failures = 0;
    let mut delay = 1;
    let mut stopped = gate.stopped.subscribe();
    loop {
        active(gate)?;
        let share = units.share(failures != 0);
        *share = share.checked_sub(1).ok_or("guest_upload_units")?;
        let request = Request::builder()
            .method(Method::PUT)
            .uri(path.as_str())
            .header("x-axon-sha256", &digest);
        let cutoff = gate.deadline.min(Instant::now() + SEND_TIMEOUT);
        let reply = tokio::select! {
            biased;
            reason = stopped.wait_for(Option::is_some) => {
                return Err(reason.ok().and_then(|value| *value).unwrap_or("guest_query_failed"));
            }
            reply = gate.credentials.exchange(request, bytes.clone(), CONTROL_BYTES, true, cutoff) => reply,
        };
        match reply {
            Ok(reply) if reply.status == StatusCode::OK => {
                return if serde_json::from_slice::<Accepted>(&reply.body).is_ok_and(|ack| ack.ok) {
                    Ok(())
                } else {
                    Err("guest_upload_protocol")
                };
            }
            Ok(reply) if reply.status == StatusCode::CONFLICT => {
                return Err(gate.reject("guest_gate_conflict"));
            }
            Ok(reply)
                if reply.status == StatusCode::SERVICE_UNAVAILABLE
                    && serde_json::from_slice::<Refusal>(&reply.body)
                        .is_ok_and(|msg| msg.error == "busy") =>
            {
                // The gate returns busy before taking an upload unit.
                *share += 1;
                tokio::select! {
                    biased;
                    reason = stopped.wait_for(Option::is_some) => {
                        return Err(reason.ok().and_then(|value| *value).unwrap_or("guest_query_failed"));
                    }
                    _ = sleep_until(gate.deadline.min(Instant::now() + Duration::from_secs(delay))) => {}
                }
                delay = (delay * 2).min(4);
            }
            Ok(reply) if reply.status == StatusCode::BAD_GATEWAY => failures += 1,
            Err(AMBIGUOUS) => failures += 1,
            _ => return Err("guest_upload_refused"),
        }
        active(gate)?;
        if failures == 3 {
            return Err("guest_upload_unavailable");
        }
    }
}

async fn send_part(
    part: Part,
    budget: &mut GuestResultBudget,
    units: &mut UploadUnits,
    gate: &Gate,
) -> Result<()> {
    let bytes = part.seal()?;
    let (number, _) = budget.totals();
    budget.add_part(bytes.len()).map_err(query_failure)?;
    upload(gate, units, number, bytes).await
}

pub(super) async fn save(mut query: TrustedQuery, gate: &Gate) -> Result<Summary> {
    let pending = match provisional_parts(&mut query, gate).await {
        Ok(pending) => pending,
        Err(code) => {
            query.cancel();
            // Wait for the host to remove its scratch before the process exits.
            let _ = query.finish().await;
            return Err(code);
        }
    };
    query.finish().await.map_err(query_failure)?;
    let (part, mut budget, mut units) = pending.ok_or("guest_result_encoding")?;
    send_part(part, &mut budget, &mut units, gate).await?;
    let (count, total_bytes) = budget.totals();
    Ok(Summary { count, total_bytes })
}

async fn provisional_parts(
    query: &mut TrustedQuery,
    gate: &Gate,
) -> Result<Option<(Part, GuestResultBudget, UploadUnits)>> {
    let Some(QueryEvent::Schema(schema)) = query.next_event().await else {
        // A refused query may end before it has a schema. Its final error comes from finish.
        return Ok(None);
    };
    let mut part = Part::new(&schema)?;
    let mut budget = GuestResultBudget::default();
    let mut units = UploadUnits::new(query.guest_upload_limit().ok_or("guest_upload_units")?);
    while let Some(event) = query.next_event().await {
        let QueryEvent::Batch(batch) = event else {
            return Err("guest_result_encoding");
        };
        let mut offset = 0;
        while offset < batch.num_rows() {
            active(gate)?;
            let remaining = batch.slice(offset, batch.num_rows() - offset);
            if part.append(&remaining)? {
                break;
            }
            if part.has_rows {
                send_part(part, &mut budget, &mut units, gate).await?;
                part = Part::new(&schema)?;
            } else {
                drop(part);
                let (next, rows) = split_part(&remaining, || active(gate))?;
                part = next;
                offset += rows;
            }
        }
    }

    Ok(Some((part, budget, units)))
}

// The rejected writer may have changed its dictionary state. Give each
// candidate a fresh writer and drop its compacted arrays before sending.
fn split_part(batch: &RecordBatch, active: impl Fn() -> Result<()>) -> Result<(Part, usize)> {
    let compact = batch
        .schema_ref()
        .fields()
        .iter()
        .any(|field| result_compaction::applies(field.data_type()));
    let mut rows = if compact {
        batch.num_rows()
    } else {
        batch.num_rows() / 2
    };
    while rows > 0 {
        active()?;
        let slice = batch.slice(0, rows);
        let candidate = if compact {
            result_compaction::batch(&slice)?
        } else {
            Some(slice)
        };
        if let Some(candidate) = candidate {
            let mut part = Part::new(&batch.schema())?;
            if part.append(&candidate)? {
                return Ok((part, rows));
            }
        }
        rows /= 2;
    }
    Err("guest_row_too_large")
}

pub(super) async fn publish(gate: &Gate, summary: Summary) -> Result<()> {
    let body = Bytes::from(serde_json::to_vec(&summary).map_err(|_| "guest_result_encoding")?);
    let mut delay = 1;
    let mut send_started = false;
    for attempt in 0..=5 {
        let now = Instant::now();
        if now >= gate.deadline {
            break;
        }
        let request = Request::builder()
            .method(Method::POST)
            .uri("/v1/publish")
            .header(CONTENT_TYPE, "application/json");
        let cutoff = gate.deadline.min(now + SEND_TIMEOUT);
        match gate
            .credentials
            .exchange_tracked(
                request,
                body.clone(),
                CONTROL_BYTES,
                false,
                cutoff,
                &mut send_started,
            )
            .await
        {
            Ok(reply) if reply.status == StatusCode::OK => {
                return if serde_json::from_slice::<Confirmation>(&reply.body)
                    .is_ok_and(|ack| ack.ok && ack.result == summary)
                {
                    Ok(())
                } else {
                    Err("guest_publish_unconfirmed")
                };
            }
            Ok(reply) if reply.status == StatusCode::CONFLICT => return Err("guest_gate_conflict"),
            Ok(reply) if reply.status == StatusCode::BAD_GATEWAY => {}
            Err(AMBIGUOUS) => {}
            Ok(_) => return Err("guest_publish_refused"),
            Err(_) => return Err("guest_publish_unconfirmed"),
        }
        if attempt < 5 {
            sleep_until(
                gate.deadline
                    .min(Instant::now() + Duration::from_secs(delay)),
            )
            .await;
            delay = (delay * 2).min(4);
        }
    }
    // An expired deadline also precludes sending fail.
    Err(if !send_started && Instant::now() >= gate.deadline {
        "guest_publish_deadline"
    } else {
        "guest_publish_unconfirmed"
    })
}

pub(super) async fn fail(gate: &Gate) {
    let request = Request::builder()
        .method(Method::POST)
        .uri("/v1/fail")
        .header(CONTENT_TYPE, "application/json");
    let cutoff = gate.deadline.min(Instant::now() + Duration::from_secs(2));
    let _ = gate
        .credentials
        .exchange(
            request,
            Bytes::from_static(br#"{"reason":"job_failed"}"#),
            CONTROL_BYTES,
            false,
            cutoff,
        )
        .await;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, BinaryArray, BinaryViewArray, DictionaryArray, Int32Array, ListArray,
        ListViewArray, RunArray, StringArray, StringViewArray, StringViewBuilder, StructArray,
        UnionArray,
    };
    use arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};
    use arrow::datatypes::{DataType, Field, Int32Type, UnionFields};
    use arrow::ipc::reader::StreamReader;

    use super::*;

    fn binary(payload: &[u8]) -> RecordBatch {
        RecordBatch::try_from_iter([("value", Arc::new(BinaryArray::from_vec(vec![payload])) as _)])
            .unwrap()
    }

    #[test]
    fn eight_mib_includes_the_end_marker() {
        let batch = binary(&[]);
        let mut small = Part::new(&batch.schema()).unwrap();
        assert!(small.append(&batch).unwrap());
        let overhead = small.seal().unwrap().len();
        let payload = vec![7; MAX_PART_BYTES - overhead + 1];
        let mut exact = Part::new(&batch.schema()).unwrap();
        assert!(
            exact
                .append(&binary(&payload[..payload.len() - 1]))
                .unwrap()
        );
        let bytes = exact.seal().unwrap();
        assert_eq!(bytes.len(), MAX_PART_BYTES);
        assert_eq!(&bytes[bytes.len() - 8..], &[255, 255, 255, 255, 0, 0, 0, 0]);
        let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 1);
        assert!(reader.next().is_none());
        drop(bytes);

        let mut over = Part::new(&batch.schema()).unwrap();
        assert!(!over.append(&binary(&payload)).unwrap());
    }

    #[test]
    fn rejected_batch_leaves_the_previous_rows_readable() {
        let first = binary(b"first");
        let mut part = Part::new(&first.schema()).unwrap();
        assert!(part.append(&first).unwrap());
        assert!(!part.append(&binary(&vec![0; MAX_PART_BYTES])).unwrap());
        let bytes = part.seal().unwrap();
        let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), first);
        assert!(reader.next().is_none());
    }

    const ROWS: usize = 8192;

    fn strings() -> impl Iterator<Item = Option<String>> {
        // The dictionary still exceeds one part after pruning values for null keys.
        let body = "x".repeat(1400);
        (0..ROWS).map(move |i| (i % 13 != 0).then(|| format!("{i:04}{body}")))
    }

    fn dictionary() -> DictionaryArray<Int32Type> {
        let keys = Int32Array::from_iter((0..ROWS).map(|i| (i % 11 != 0).then_some(i as i32)));
        DictionaryArray::new(keys, Arc::new(StringArray::from_iter(strings())))
    }

    fn assert_split_roundtrip(array: ArrayRef) {
        let batch = RecordBatch::try_from_iter([("value", array)]).unwrap();
        let mut parts = 0;
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rest = batch.slice(offset, batch.num_rows() - offset);
            let mut part = Part::new(&batch.schema()).unwrap();
            let (part, rows) = if part.append(&rest).unwrap() {
                assert_ne!(offset, 0, "fixture must exceed one part");
                (part, rest.num_rows())
            } else {
                drop(part);
                split_part(&rest, || Ok(())).expect("small rows split")
            };
            let bytes = part.seal().unwrap();
            assert!(bytes.len() <= MAX_PART_BYTES);
            let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
            assert_eq!(reader.schema(), batch.schema());
            assert_eq!(reader.next().unwrap().unwrap(), batch.slice(offset, rows));
            assert!(reader.next().is_none());
            offset += rows;
            parts += 1;
        }
        assert!(parts > 1);
    }

    #[test]
    fn splits_utf8_view_rows() {
        assert_split_roundtrip(Arc::new(StringViewArray::from_iter(strings())));
    }

    #[test]
    fn splits_binary_view_rows() {
        let values =
            BinaryViewArray::from_iter(strings().map(|value| value.map(String::into_bytes)));
        assert_split_roundtrip(Arc::new(values));
    }

    #[test]
    fn splits_dictionary_rows() {
        assert_split_roundtrip(Arc::new(dictionary()));
    }

    #[test]
    fn splits_list_of_utf8_view_rows() {
        let child = Arc::new(StringViewArray::from_iter(strings()));
        let list = ListArray::new(
            Arc::new(Field::new_list_field(child.data_type().clone(), true)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(1, ROWS)),
            child,
            Some((0..ROWS).map(|i| i % 17 != 0).collect::<NullBuffer>()),
        );
        assert_split_roundtrip(Arc::new(list));
    }

    #[test]
    fn splits_struct_with_dictionary_rows() {
        let child = Arc::new(dictionary());
        let nested = StructArray::new(
            vec![Field::new("dict", child.data_type().clone(), true)].into(),
            vec![child],
            Some((0..ROWS).map(|i| i % 17 != 0).collect::<NullBuffer>()),
        );
        assert_split_roundtrip(Arc::new(nested));
    }

    #[test]
    fn compacts_list_view_without_expanding_shared_bytes() {
        let mut views = StringViewBuilder::new();
        let first = views.append_block(Buffer::from_vec(vec![b'a'; MAX_PART_BYTES]));
        let second = views.append_block(Buffer::from_vec(vec![b'b'; MAX_PART_BYTES]));
        views.try_append_view(first, 2048, 1 << 20).unwrap();
        views.try_append_view(second, 4096, 1 << 20).unwrap();
        views.try_append_view(first, 0, 1 << 20).unwrap();
        let views = Arc::new(views.finish());
        let list = ListViewArray::new(
            Arc::new(Field::new_list_field(views.data_type().clone(), true)),
            vec![2, 0, 2, 0].into(),
            vec![1, 3, 1, 2].into(),
            views,
            Some(NullBuffer::from(vec![true, true, true, false])),
        );
        let batch = RecordBatch::try_from_iter([("value", Arc::new(list) as ArrayRef)]).unwrap();
        let mut part = Part::new(&batch.schema()).unwrap();
        assert!(!part.append(&batch).unwrap());
        drop(part);
        let (part, rows) = split_part(&batch, || Ok(())).unwrap();
        assert_eq!(rows, batch.num_rows());
        let bytes = part.seal().unwrap();
        assert!(bytes.len() < 3 << 20);
        let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), batch);
        assert!(reader.next().is_none());
    }

    #[test]
    fn compacts_sliced_run_ends_with_dense_union_values() {
        let views = StringViewArray::from_iter([
            Some("v".repeat(MAX_PART_BYTES)),
            Some("a retained value".into()),
            None,
        ]);
        let fields = UnionFields::try_new(
            [3, 7],
            [
                Field::new("text", DataType::Utf8View, true),
                Field::new("number", DataType::Int32, false),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            vec![3, 3, 3, 7, 3].into(),
            Some(vec![0, 1, 2, 0, 1].into()),
            vec![Arc::new(views), Arc::new(Int32Array::from(vec![7]))],
        )
        .unwrap();
        let runs = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![4, 7, 9, 10, 14]), &union)
            .unwrap();
        let batch = RecordBatch::try_from_iter([("value", Arc::new(runs.slice(5, 7)) as ArrayRef)])
            .unwrap();
        let compact = result_compaction::batch(&batch).unwrap().unwrap();
        assert_eq!(compact, batch);
        let mut part = Part::new(&batch.schema()).unwrap();
        assert!(part.append(&compact).unwrap());
        assert!(part.seal().unwrap().len() < 4096);
    }

    #[test]
    fn compacts_dictionary_of_views_without_copying_null_payload() {
        let source =
            StringViewArray::from_iter([Some("x".repeat(MAX_PART_BYTES)), Some("value".into())]);
        let values = StringViewArray::try_new(
            source.views().clone(),
            source.data_buffers().clone(),
            Some(NullBuffer::from(vec![false, true])),
        )
        .unwrap();
        let keys = Int32Array::from(vec![Some(1), Some(0), None]);
        let array = DictionaryArray::new(keys, Arc::new(values));
        let batch = RecordBatch::try_from_iter([("value", Arc::new(array) as ArrayRef)]).unwrap();
        let mut part = Part::new(&batch.schema()).unwrap();
        assert!(!part.append(&batch).unwrap());
        drop(part);

        let (part, rows) = split_part(&batch, || Ok(())).unwrap();
        assert_eq!(rows, 3);
        let bytes = part.seal().unwrap();
        assert!(bytes.len() < 4096);
        let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
        assert_eq!(reader.schema(), batch.schema());
        assert_eq!(reader.next().unwrap().unwrap(), batch);
        assert!(reader.next().is_none());
    }

    #[test]
    fn refuses_one_truly_oversized_view_row() {
        let values = BinaryViewArray::from_iter([Some(vec![0; MAX_PART_BYTES])]);
        let batch = RecordBatch::try_from_iter([("value", Arc::new(values) as ArrayRef)]).unwrap();
        let mut part = Part::new(&batch.schema()).unwrap();
        assert!(!part.append(&batch).unwrap());
        drop(part);
        assert!(matches!(
            split_part(&batch, || Ok(())),
            Err("guest_row_too_large")
        ));
    }

    #[test]
    fn upload_unit_shares_are_separate_and_round_up() {
        for (limit, first, retry) in [(0, 0, 0), (2, 1, 1), (6, 4, 2), (160, 128, 32)] {
            let mut units = UploadUnits::new(limit);
            assert_eq!(*units.share(false), first);
            assert_eq!(*units.share(true), retry);
        }
    }
}
