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
use super::result_compaction::Split;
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
    schema: SchemaRef,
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
            schema: schema.clone(),
            writer,
            has_rows: false,
        })
    }

    fn append(&mut self, batch: &RecordBatch) -> Result<bool> {
        let fields = self.schema.fields();
        if fields.len() != batch.num_columns()
            || fields
                .iter()
                .zip(batch.columns())
                .any(|(field, column)| field.data_type() != column.data_type())
        {
            return Err("guest_result_schema_mismatch");
        }
        let start = self.writer.get_ref().bytes.len();
        if self.writer.write(batch).is_ok() {
            self.has_rows = true;
            return Ok(true);
        }
        let buffer = self.writer.get_mut();
        if !std::mem::take(&mut buffer.full) {
            return Err("guest_result_encoding");
        }
        // Dictionary-free batches leave no stream state to roll back.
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

            let kind = result_compaction::split_kind(&schema);
            let compacted = if kind == Split::Views {
                result_compaction::batch(&remaining)?
            } else {
                None
            };
            if let Some(candidate) = &compacted
                && part.append(candidate)?
            {
                break;
            }
            if part.has_rows {
                send_part(part, &mut budget, &mut units, gate).await?;
                part = Part::new(&schema)?;
                let candidate = if kind == Split::Views {
                    compacted.as_ref()
                } else {
                    Some(&remaining)
                };
                if let Some(candidate) = candidate
                    && part.append(candidate)?
                {
                    break;
                }
            }

            drop(compacted);
            drop(part);
            let (next, rows) = split_part(&schema, &remaining, kind, || active(gate))?;
            part = next;
            offset += rows;
        }
    }

    Ok(Some((part, budget, units)))
}

fn split_part(
    schema: &SchemaRef,
    batch: &RecordBatch,
    kind: Split,
    active: impl Fn() -> Result<()>,
) -> Result<(Part, usize)> {
    if kind == Split::Unsupported {
        return Err("guest_result_split_unsupported");
    }

    // The full slice already failed in an empty part or exceeded a view cap.
    let mut rows = batch.num_rows() / 2;
    while rows > 0 {
        active()?;
        let slice = batch.slice(0, rows);
        let candidate = if kind == Split::Views {
            result_compaction::batch(&slice)?
        } else {
            Some(slice)
        };
        if let Some(candidate) = candidate {
            let mut part = Part::new(schema)?;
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
        Array, ArrayRef, BinaryArray, BinaryViewArray, FixedSizeListArray, GenericListArray,
        GenericListViewArray, Int32Array, MapArray, OffsetSizeTrait, RunArray, StringArray,
        StringViewArray, StructArray, UnionArray,
    };
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow::datatypes::{DataType, Field, Int32Type, Schema, UnionFields};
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
        assert!(
            !over.append(&binary(&payload)).unwrap(),
            "the end marker must count toward the part limit",
        );
    }

    #[test]
    fn rejected_batch_leaves_the_previous_rows_readable() {
        let first = binary(b"first");
        let mut part = Part::new(&first.schema()).unwrap();
        assert!(part.append(&first).unwrap());
        assert!(!part.append(&binary(&vec![0; MAX_PART_BYTES])).unwrap());
        let next = binary(b"next");
        assert!(part.append(&next).unwrap());
        let bytes = part.seal().unwrap();
        let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), first);
        assert_eq!(reader.next().unwrap().unwrap(), next);
        assert!(reader.next().is_none());
    }

    #[test]
    fn refuses_batch_with_mismatched_types_before_encoding() {
        let first = binary(b"first");
        let wrong = RecordBatch::try_from_iter([(
            "value",
            Arc::new(StringArray::from(vec!["wrong"])) as ArrayRef,
        )])
        .unwrap();
        let mut part = Part::new(&first.schema()).unwrap();
        assert!(part.append(&first).unwrap());
        assert_eq!(
            part.append(&wrong),
            Err("guest_result_schema_mismatch"),
            "batch types must match the declared result schema",
        );
        let bytes = part.seal().unwrap();
        let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), first);
        assert!(reader.next().is_none());
    }

    const ROWS: usize = 8192;

    fn strings() -> impl Iterator<Item = Option<String>> {
        let body = "x".repeat(1400);
        (0..ROWS).map(move |i| (i % 13 != 0).then(|| format!("{i:04}{body}")))
    }

    fn assert_split_roundtrip(array: ArrayRef) {
        let batch = RecordBatch::try_from_iter([("value", array)]).unwrap();
        let batch = batch.slice(3, batch.num_rows() - 8);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "declared",
            batch.column(0).data_type().clone(),
            true,
        )]));
        let mut parts = 0;
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rest = batch.slice(offset, batch.num_rows() - offset);
            let mut part = Part::new(&schema).unwrap();
            let (part, rows) = if part.append(&rest).unwrap() {
                assert_ne!(offset, 0, "fixture must exceed one part");
                (part, rest.num_rows())
            } else if let Some(compact) = result_compaction::batch(&rest).unwrap()
                && part.append(&compact).unwrap()
            {
                (part, rest.num_rows())
            } else {
                drop(part);
                split_part(&schema, &rest, Split::Views, || Ok(())).expect("small rows split")
            };
            let bytes = part.seal().unwrap();
            assert!(bytes.len() <= MAX_PART_BYTES);
            let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
            assert_eq!(reader.schema(), schema);
            assert_eq!(
                reader.next().unwrap().unwrap().columns(),
                batch.slice(offset, rows).columns(),
            );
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
    fn splits_list_of_utf8_view_rows() {
        assert_split_roundtrip(Arc::new(list_of_views::<i32>()));
    }

    #[test]
    fn splits_large_list_of_utf8_view_rows() {
        assert_split_roundtrip(Arc::new(list_of_views::<i64>()));
    }

    fn list_of_views<O: OffsetSizeTrait>() -> GenericListArray<O> {
        let child = Arc::new(StringViewArray::from_iter(strings()));
        GenericListArray::new(
            Arc::new(Field::new_list_field(child.data_type().clone(), true)),
            // Vary the start and end positions after slicing, with some empty rows.
            OffsetBuffer::from_lengths((0..ROWS / 3).flat_map(|_| [0, 1, 2])),
            child,
            Some(nested_nulls(ROWS / 3 * 3)),
        )
    }

    fn nested_nulls(len: usize) -> NullBuffer {
        (0..len).map(|i| i % 17 != 0).collect()
    }

    #[test]
    fn splits_struct_with_utf8_view_rows() {
        let child = Arc::new(StringViewArray::from_iter(strings()));
        let nested = StructArray::new(
            vec![Field::new("view", child.data_type().clone(), true)].into(),
            vec![child],
            Some(nested_nulls(ROWS)),
        );
        assert_split_roundtrip(Arc::new(nested));
    }

    #[test]
    fn splits_fixed_size_list_of_utf8_view_rows() {
        let child = Arc::new(StringViewArray::from_iter(strings()));
        let list = FixedSizeListArray::new(
            Arc::new(Field::new_list_field(child.data_type().clone(), true)),
            2,
            child,
            Some(nested_nulls(ROWS / 2)),
        );
        assert_split_roundtrip(Arc::new(list));
    }

    #[test]
    fn splits_map_with_utf8_view_values() {
        let child = Arc::new(StringViewArray::from_iter(strings()));
        let entries = StructArray::new(
            vec![
                Field::new("key", DataType::Int32, false),
                Field::new("value", DataType::Utf8View, true),
            ]
            .into(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..ROWS as i32)),
                child,
            ],
            None,
        );
        let map = MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(2, ROWS / 2)),
            entries,
            Some(nested_nulls(ROWS / 2)),
            true,
        );
        assert_split_roundtrip(Arc::new(map));
    }

    #[test]
    fn compacts_view_without_copying_null_payload() {
        let source =
            StringViewArray::from_iter([Some("x".repeat(MAX_PART_BYTES)), Some("value".into())]);
        let values = StringViewArray::new(
            source.views().clone(),
            source.data_buffers().clone(),
            Some(NullBuffer::from(vec![false, true])),
        );
        let batch = RecordBatch::try_from_iter([("value", Arc::new(values) as ArrayRef)]).unwrap();
        let mut part = Part::new(&batch.schema()).unwrap();
        assert!(!part.append(&batch).unwrap());
        let compact = result_compaction::batch(&batch).unwrap().unwrap();
        assert!(part.append(&compact).unwrap());
        let bytes = part.seal().unwrap();
        assert!(bytes.len() < 4096);
        let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), batch);
        assert!(reader.next().is_none());
    }

    fn assert_unsupported_split(small: ArrayRef, large: ArrayRef) {
        let small = RecordBatch::try_from_iter([("value", small)]).unwrap();
        let large = RecordBatch::try_from_iter([("value", large)]).unwrap();
        let schema = small.schema();
        assert_eq!(large.schema(), schema);
        let mut part = Part::new(&schema).unwrap();
        assert!(part.append(&small).unwrap());
        let bytes = part.seal().unwrap();
        let mut reader = StreamReader::try_new(bytes.as_ref(), None).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), small);
        assert!(reader.next().is_none());

        let mut part = Part::new(&schema).unwrap();
        assert!(!part.append(&large).unwrap());
        assert!(matches!(
            split_part(
                &schema,
                &large,
                result_compaction::split_kind(&schema),
                || Ok(())
            ),
            Err("guest_result_split_unsupported")
        ));
    }

    #[test]
    fn list_views_fit_but_cannot_be_split() {
        fn list<O: OffsetSizeTrait>(values: ArrayRef) -> ArrayRef {
            Arc::new(GenericListViewArray::<O>::new(
                Arc::new(Field::new_list_field(DataType::Utf8View, true)),
                vec![O::usize_as(0), O::usize_as(0)].into(),
                vec![O::usize_as(1), O::usize_as(1)].into(),
                values,
                Some(NullBuffer::from(vec![false, true])),
            ))
        }
        let small = Arc::new(StringViewArray::from_iter([Some("a short value")]));
        let large = Arc::new(StringViewArray::from_iter([Some(
            "v".repeat(MAX_PART_BYTES),
        )]));
        assert_unsupported_split(list::<i32>(small.clone()), list::<i32>(large.clone()));
        assert_unsupported_split(list::<i64>(small), list::<i64>(large));
    }

    #[test]
    fn unions_fit_but_cannot_be_split() {
        fn union(value: &str, dense: bool) -> ArrayRef {
            let values = Arc::new(StringViewArray::from_iter([None, Some(value)]));
            let fields =
                UnionFields::try_new([3], [Field::new("view", DataType::Utf8View, true)]).unwrap();
            Arc::new(
                UnionArray::try_new(
                    fields,
                    vec![3, 3].into(),
                    dense.then(|| vec![0, 1].into()),
                    vec![values],
                )
                .unwrap(),
            )
        }
        let large = "v".repeat(MAX_PART_BYTES);
        for dense in [true, false] {
            assert_unsupported_split(union("a short value", dense), union(&large, dense));
        }
    }

    #[test]
    fn run_ends_fit_but_cannot_be_split() {
        let small = StringViewArray::from_iter([None, Some("a short value")]);
        let large = StringViewArray::from_iter([None, Some("v".repeat(MAX_PART_BYTES))]);
        let ends = Int32Array::from(vec![4, 7]);
        let small = RunArray::<Int32Type>::try_new(&ends, &small).unwrap();
        let large = RunArray::<Int32Type>::try_new(&ends, &large).unwrap();
        assert_unsupported_split(Arc::new(small.slice(2, 4)), Arc::new(large.slice(2, 4)));
    }

    #[test]
    fn refuses_one_truly_oversized_view_row() {
        let values = BinaryViewArray::from_iter([Some(vec![0; MAX_PART_BYTES])]);
        let batch = RecordBatch::try_from_iter([("value", Arc::new(values) as ArrayRef)]).unwrap();
        let mut part = Part::new(&batch.schema()).unwrap();
        assert!(!part.append(&batch).unwrap());
        drop(part);
        assert!(matches!(
            split_part(&batch.schema(), &batch, Split::Views, || Ok(())),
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
