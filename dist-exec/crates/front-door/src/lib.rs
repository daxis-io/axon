//! The coordinator front door of dist-exec (Milestone 3, PR 7).
//!
//! ```text
//! client ──x-axon-coordinator-secret──▶ front door Worker ──▶ execution Durable Object (one per
//!   execution, idFromName(execution_id)) ──▶ coordinator (this crate's `axon-front-door serve`:
//!   a Container in the hosted shape, a local process in the dry run)
//!     plan (metadata) ─▶ estimate ─▶ per-execution caps ─▶ global ledger ─▶ admission
//!     ─▶ execution actor: the existing drivers (`axon-dist-harness`) with RunControl + deadline
//!        ├─ leaf tasks ──x-leaf-shared-secret──▶ scan Worker pool (`/v3/tasks`)
//!        └─ native tasks ──x-leaf-shared-secret──▶ native executor service binding
//!              (front door Worker `/native/*` ─▶ NativeExecutor Container DO ─▶ native executor)
//!     ◀── the published manifest reference (never rows)
//! STOP: `<authorized root>/_ops/stop.json`, read by the front door Worker, the coordinator and
//! every executor; set and cleared by `axon-front-door stop` / `resume`.
//! ```
//!
//! See `README.md` beside this crate for the topology, the auth matrix, the guards and the
//! hosted configuration (placeholders only).
pub mod admission;
pub mod api;
pub mod budget;
pub mod deploy;
pub mod hosted;
pub mod ops;
pub mod plan;
mod private_export;
pub mod run;
pub mod server;
pub mod synthetic;
mod tenant;

pub use api::{ManifestRefV1, QueryRequestV1, QueryResponseV1, COORDINATOR_SECRET_HEADER};
pub use budget::{EstimateV1, PricingV1, SpendGuardV1, UsageV1};
pub use hosted::{check_hosted, mask, HostedGuard, HostedGuardInput, HostedTarget};
pub use plan::{Catalog, PlanDefaults};
pub use run::RunContext;
pub use server::{app, FrontDoor, FrontDoorConfig};
