//! Exactly-once object commit for contract version 3.
//!
//! Workers and native executors write task output straight to object storage (R2, S3), and the
//! coordinator decides which output is visible without ever handling rows. Exactly-once is a
//! property of **acceptance**, not execution: any number of attempts and invocations may run
//! and write, but each task accepts at most one invocation, a stage becomes readable only when
//! its immutable seal names one winner for every planned task, and an execution publishes at
//! most one result. The protocol needs two conditional writes and nothing else:
//! `put_if_absent` (create-only) and `put_if_match` (ETag compare-and-swap). It never lists to
//! decide visibility and never renames.
//!
//! - [`writer::AttemptWriter`]: create-only parts, paged manifest, one immutable receipt.
//! - [`coordinator::Coordinator`]: fences, winners, seals and the execution state, all in the
//!   store, so a restarted coordinator resumes from the store alone.
//! - [`consumer::SealedInput`]: reads only sealed stages and verifies every receipt, page and
//!   part (size, checksum, schema fingerprint, identity) before use, with bounded reads.
//! - [`gc::sweep_stage`]: deletes only attempts that can never be accepted, after the task's
//!   latest lease plus a clock-skew allowance; never winners, seals or records.
//!
//! The crate README's "State machine and invariants" section is the normative description.
//!
//! The core is wasm32-clean: no Tokio, no `std::time` (time comes from an injected
//! [`clock::Clock`]) and `?Send` futures on wasm32. Feature `native` adds an `object_store`
//! backend and a wall clock; feature `conformance` exposes the backend-agnostic scenario suite.
pub mod checksum;
pub mod clock;
pub mod consumer;
pub mod coordinator;
pub mod doc;
pub mod faults;
pub mod gc;
pub mod memory;
pub mod ops;
pub mod probe;
pub mod store;
pub mod synthetic;
pub mod verify;
pub mod writer;

#[cfg(feature = "conformance")]
pub mod conformance;
#[cfg(feature = "native")]
pub mod count_store;
#[cfg(feature = "native")]
pub mod native;

pub use clock::{Clock, ManualClock};
pub use consumer::{
    ConsumeError, ConsumerOptions, EntryCursor, PartCursor, SealedInput, VerifiedPart,
};
pub use coordinator::{Acceptance, AttemptGrant, CoordError, Coordinator, CoordinatorOptions};
pub use faults::{Fault, FaultRule, FaultyStore, Op};
pub use gc::{sweep_stage, GcError, GcOptions, GcReport};
pub use memory::MemoryCommitStore;
pub use ops::{
    clear_stop, fence_running, is_control_key, mark_running, read_stop, running_marker_key,
    set_stop, stop_record_key, unmark_running, CountingStore, FenceReport, MarkerError, OpCounts,
    OpSnapshot, RunningMarkerV1, SplitStore, StopFencedStore, StopRecordV1, RUNNING_DIR,
    STOP_RECORD,
};
pub use store::{
    CommitStore, ETag, ListedObject, MaybeSendSync, PutIfAbsent, PutIfMatch, StoreError,
    StoreFuture, StoredObject,
};
pub use verify::{PartInspector, VerifyError, DEFAULT_MAX_PART_BYTES};
pub use writer::{task_result, AttemptWriter, WriteError, WriterOptions};
