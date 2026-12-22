use std::hint::black_box;

use axon_scan_coordinator::ScanCoordinator;
use ballista_core::serde::{BallistaLogicalExtensionCodec, BallistaPhysicalExtensionCodec};
use ballista_executor::executor_process::start_executor_process;
use ballista_scheduler::scheduler_process::start_server;

#[test]
fn links_ballista_processes_and_axon_scan_coordinator() {
    let coordinator = ScanCoordinator::try_new("file:///tmp/")
        .expect("construct the native Kernel planner");
    black_box(coordinator);
    black_box(BallistaLogicalExtensionCodec::default());
    black_box(BallistaPhysicalExtensionCodec::default());
    black_box(start_executor_process as fn(_) -> _);
    black_box(start_server as fn(_, _, _) -> _);
}
