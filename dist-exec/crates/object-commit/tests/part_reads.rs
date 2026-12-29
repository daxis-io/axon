//! Acceptance may overlap two GETs, but inspects in manifest order under one byte cap.
mod support;

use std::sync::Mutex;

use axon_object_commit::{
    conformance::{part_bytes, payload, schema, LineInspector},
    AttemptWriter, CommitStore, CoordError, Coordinator, FaultyStore, ManualClock,
    MemoryCommitStore, Op, PartInspector, VerifyError, WriterOptions,
};
use axon_scan_task::v3::{CompletionReceiptRefV3, PartCodecV3, PartEntryV3, TaskIdentityV3};
use futures::executor::block_on;
use support::*;

#[derive(Default)]
struct Observed(Mutex<Vec<String>>);

impl PartInspector for Observed {
    fn schema_fingerprint(&self, codec: PartCodecV3, bytes: &[u8]) -> Result<String, String> {
        self.0.lock().unwrap().push(payload(bytes));
        LineInspector.schema_fingerprint(codec, bytes)
    }
}

async fn one_page(
    store: &MemoryCommitStore,
    clock: &ManualClock,
    schemas: [&str; 3],
) -> (TaskIdentityV3, CompletionReceiptRefV3, Vec<PartEntryV3>) {
    let root = root();
    setup(store, &root, clock, "e", &[("t", None)]).await;
    let id = coord(store, &root, clock, "owner")
        .begin_attempt("e", "s", "t")
        .await
        .unwrap()
        .identity("inv");
    let mut writer = AttemptWriter::for_sink(
        store,
        id.clone(),
        &sink(&root),
        &root,
        WriterOptions::default(),
    )
    .unwrap();
    let mut entries = Vec::new();
    for (name, text) in schemas.into_iter().zip(["x", "y", "z"]) {
        let bytes = part_bytes(&schema(name), text);
        entries.push(writer.write_part(0, None, 1, bytes).await.unwrap());
    }
    let receipt = writer.finish().await.unwrap();
    assert_eq!(receipt.totals.pages, 1);
    (id, receipt, entries)
}

#[test]
fn lookahead_is_one_part_and_shares_the_serial_byte_budget() {
    block_on(async {
        for (width, short_by, ahead) in [(1, 0, 0), (2, 1, 0), (2, 0, 1)] {
            let (clock, store) = mem();
            let (id, receipt, entries) = one_page(&store, &clock, ["a"; 3]).await;
            let counted = FaultyStore::new(&store);
            let paused = Pause::new(&counted, "get", &entries[0].key, 0);
            let mut opts = options("observer");
            opts.max_part_bytes = entries[0].bytes + entries[1].bytes - short_by;
            let inspector = Observed::default();
            let c = Coordinator::new(&paused, root(), clock.as_ref(), &inspector, opts)
                .with_paired_io(width > 1);
            let parts_read = || {
                counted
                    .log()
                    .iter()
                    .filter(|r| r.op == Op::Get && entries.iter().any(|e| e.key == r.key))
                    .count()
            };
            let mut call = Box::pin(c.accept(&id, &receipt));
            assert!(futures::poll!(call.as_mut()).is_pending());
            assert!(paused.gate.is_reached());
            assert_eq!(parts_read(), ahead);
            assert!(inspector.0.lock().unwrap().is_empty());
            paused.gate.release();
            assert!(call.await.unwrap().newly_accepted);
            assert_eq!(parts_read(), 3);
            assert_eq!(*inspector.0.lock().unwrap(), ["x", "y", "z"]);
        }
    });
}

#[test]
fn an_earlier_bad_schema_wins_over_a_later_missing_part() {
    block_on(async {
        let (clock, store) = mem();
        let (id, receipt, entries) = one_page(&store, &clock, ["b", "a", "a"]).await;
        store.delete(&entries[1].key).await.unwrap();
        let paused = Pause::new(&store, "get", &entries[0].key, 0);
        let inspector = Observed::default();
        let c = Coordinator::new(
            &paused,
            root(),
            clock.as_ref(),
            &inspector,
            options("observer"),
        )
        .with_paired_io(true);
        let mut call = Box::pin(c.accept(&id, &receipt));
        assert!(futures::poll!(call.as_mut()).is_pending());
        paused.gate.release();
        assert!(matches!(call.await,
            Err(CoordError::Rejected(VerifyError::SchemaMismatch {key,..})) if key == entries[0].key));
        assert_eq!(*inspector.0.lock().unwrap(), ["x"]);
        assert!(c.task_record("e", "s", "t").await.unwrap().winner.is_none());
    });
}

#[test]
fn errors_on_the_second_part_prevent_acceptance() {
    block_on(async {
        let (clock, store) = mem();
        let (id, receipt, entries) = one_page(&store, &clock, ["a", "b", "a"]).await;
        let c = coord(&store, &root(), &clock, "observer").with_paired_io(true);
        assert!(matches!(c.accept(&id, &receipt).await,
            Err(CoordError::Rejected(VerifyError::SchemaMismatch {key,..})) if key == entries[1].key));
        store.delete(&entries[1].key).await.unwrap();
        assert!(matches!(c.accept(&id, &receipt).await,
            Err(CoordError::Rejected(VerifyError::Missing {key,..})) if key == entries[1].key));
        assert!(c.task_record("e", "s", "t").await.unwrap().winner.is_none());
    });
}

#[test]
fn oversized_first_part_prevents_both_reads() {
    block_on(async {
        let (clock, store) = mem();
        let (id, receipt, entries) = one_page(&store, &clock, ["a"; 3]).await;
        let counted = FaultyStore::new(&store);
        let mut opts = options("observer");
        opts.max_part_bytes = entries[0].bytes - 1;
        let c = Coordinator::new(&counted, root(), clock.as_ref(), &LineInspector, opts)
            .with_paired_io(true);
        assert!(matches!(c.accept(&id, &receipt).await,
            Err(CoordError::Rejected(VerifyError::TooLarge {key,..})) if key == entries[0].key));
        assert!(!counted
            .log()
            .iter()
            .any(|r| entries.iter().any(|e| e.key == r.key)));
    });
}
