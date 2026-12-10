//! Opt-in per-thread diagnostics for steady-state persistence and kernel work.
//!
//! Disabled by default. Enable on the thread that owns the runtime, and read
//! snapshots there. Counters cover attempted instrumented operations, including
//! failures. Snapshot publication, recovery and WAL reclamation
//! expose their whole operation and constituent phases separately.
//! Timing runs should disable diagnostics and use a separate diagnostic run.

use std::{
    cell::RefCell,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime},
};

/// An instrumented steady-state operation, not an inferred durability promise.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
#[repr(usize)]
pub enum Stage {
    /// Deterministic kernel execution, excluding persistence.
    Kernel,
    /// Log frame encoding and validation for an append batch.
    LogEncode,
    /// Log file write syscall loop.
    LogWrite,
    /// Log file data sync.
    LogSync,
    /// Hard-state encoding.
    HardStateEncode,
    /// Hard-state file write syscall loop.
    HardStateWrite,
    /// Hard-state file data sync.
    HardStateSync,
    /// Replacement hard-state parent-directory sync.
    HardStateDirectorySync,
    /// Shared WAL batch encoding.
    BatchEncode,
    /// Shared WAL batch write syscall loop.
    BatchWrite,
    /// Shared WAL batch data sync.
    BatchSync,
    /// Full physical WAL reclamation after the logical compaction marker.
    WalReclamation,
    /// Immutable checkpoint, fresh segment, and their directory fence.
    WalCheckpointPrepare,
    /// Manifest replacement and directory fence selecting the new generation.
    WalManifestPublish,
    /// Obsolete generation deletion and its directory fence.
    WalCleanup,
    /// Full immutable snapshot publication, including selection and staging cleanup.
    SnapshotPublication,
    /// Snapshot source reads, envelope checksumming, and file writes before the data sync.
    SnapshotDataWrite,
    /// Snapshot envelope data sync.
    SnapshotDataSync,
    /// Snapshot-file rename and directory fence.
    SnapshotFilePublish,
    /// Current-snapshot manifest write, replacement, and directory fence.
    SnapshotManifestPublish,
    /// Snapshot inventory, obsolete-file deletion, and directory fence.
    SnapshotPrune,
    /// Kernel validation and retained-state preparation before snapshot persistence.
    SnapshotKernelPrepare,
    /// Kernel installation of an already-durable local snapshot boundary.
    SnapshotKernelCommit,
    /// Destruction of WAL entries on the owner when the drop worker cannot take them.
    WalEntryRetirementFallback,
    /// WAL data sync started while a local snapshot worker was preparing its file.
    BatchSyncDuringSnapshotPreparation,
    /// Full recovery-style snapshot lookup while rotating the live WAL.
    WalSnapshotReference,
    /// Read and verify a snapshot envelope before its recovery sync.
    SnapshotRecoveryVerify,
    /// Linux thread CPU time spent reading and verifying the same envelope.
    SnapshotRecoveryVerifyCpu,
    /// Recover the snapshot manifest's file contents.
    SnapshotRecoveryManifestSync,
    /// Recover the selected snapshot's file contents.
    SnapshotRecoveryFileSync,
    /// Complete publication in the recovered snapshot directory.
    SnapshotRecoveryDirectorySync,
    /// Recover publication of the snapshot directory in its parent.
    SnapshotRecoveryParentSync,
    /// Use the current owner's verified publication to bind a WAL checkpoint.
    WalPublishedSnapshotReference,
}

const NAMES: [&str; 33] = [
    "kernel",
    "log_encode",
    "log_write",
    "log_sync",
    "hard_state_encode",
    "hard_state_write",
    "hard_state_sync",
    "hard_state_directory_sync",
    "batch_encode",
    "batch_write",
    "batch_sync",
    "wal_reclamation",
    "wal_checkpoint_prepare",
    "wal_manifest_publish",
    "wal_cleanup",
    "snapshot_publication",
    "snapshot_data_write",
    "snapshot_data_sync",
    "snapshot_file_publish",
    "snapshot_manifest_publish",
    "snapshot_prune",
    "snapshot_kernel_prepare",
    "snapshot_kernel_commit",
    "wal_entry_retirement_fallback",
    "batch_sync_during_snapshot_preparation",
    "wal_snapshot_reference",
    "snapshot_recovery_verify",
    "snapshot_recovery_verify_cpu",
    "snapshot_recovery_manifest_sync",
    "snapshot_recovery_file_sync",
    "snapshot_recovery_directory_sync",
    "snapshot_recovery_parent_sync",
    "wal_published_snapshot_reference",
];

/// Cumulative timings on the owning thread; no percentile subtraction is valid.
#[derive(Clone, Debug, Default)]
pub struct Metric {
    /// Attempted operations, including failed operations.
    pub calls: u64,
    /// Sum of elapsed nanoseconds.
    pub total_ns: u64,
    /// Maximum elapsed nanoseconds.
    pub max_ns: u64,
    /// Base-two nanosecond bucket counts; bucket 0 contains zero and one.
    pub buckets: Vec<u64>,
}

type WalSpanReporter = dyn Fn(Stage, SystemTime, Duration);

struct WalTrace {
    minimum: Duration,
    report: Arc<WalSpanReporter>,
    include_writes: bool,
}

struct State {
    enabled: bool,
    metrics: [Metric; NAMES.len()],
    snapshot_preparation_active: Option<Arc<AtomicBool>>,
    wal_trace: Option<WalTrace>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            enabled: false,
            metrics: std::array::from_fn(|_| Metric::default()),
            snapshot_preparation_active: None,
            wal_trace: None,
        }
    }
}

std::thread_local! {
    static STATE: RefCell<State> = RefCell::new(State::default());
}

/// Enables or disables diagnostics on the calling thread without resetting counts.
pub fn set_enabled(enabled: bool) {
    STATE.with_borrow_mut(|state| state.enabled = enabled);
}

/// Associates this owner's WAL samples with the local snapshot worker's activity.
/// A sync is attributed according to activity observed when the sync starts.
pub fn track_snapshot_preparation(active: Arc<AtomicBool>) {
    STATE.with_borrow_mut(|state| {
        state.snapshot_preparation_active = Some(active);
    });
}

/// Reports slow WAL data sync intervals on this diagnostics-enabled thread.
pub fn trace_slow_wal_syncs(minimum: Duration, report: impl Fn(SystemTime, Duration) + 'static) {
    configure_wal_trace(minimum, false, move |_, at, elapsed| report(at, elapsed));
}

/// Reports slow WAL record writes and data syncs on this diagnostics-enabled thread.
pub fn trace_slow_wal_io(
    minimum: Duration,
    report: impl Fn(Stage, SystemTime, Duration) + 'static,
) {
    configure_wal_trace(minimum, true, report);
}

fn configure_wal_trace(
    minimum: Duration,
    include_writes: bool,
    report: impl Fn(Stage, SystemTime, Duration) + 'static,
) {
    STATE.with_borrow_mut(|state| {
        state.wal_trace = Some(WalTrace {
            minimum,
            report: Arc::new(report),
            include_writes,
        });
    });
}

/// Returns named cumulative counters for the calling thread.
#[must_use]
pub fn snapshot() -> Vec<(&'static str, Metric)> {
    STATE.with_borrow(|state| {
        NAMES
            .into_iter()
            .zip(state.metrics.iter().cloned())
            .collect()
    })
}

/// Times one operation; dropping the guard also records a failed early return.
#[derive(Debug)]
pub struct Timer {
    stage: Stage,
    started: Option<Instant>,
    snapshot_preparation_active: bool,
    wal_wall_start: Option<SystemTime>,
}
impl Timer {
    /// Starts a timer only when diagnostics are enabled on this thread.
    #[must_use]
    pub fn start(stage: Stage) -> Self {
        STATE.with_borrow(|state| Self {
            stage,
            started: state.enabled.then(Instant::now),
            wal_wall_start: (state.enabled
                && state.wal_trace.as_ref().is_some_and(|trace| {
                    matches!(stage, Stage::BatchSync)
                        || (trace.include_writes && matches!(stage, Stage::BatchWrite))
                }))
            .then(SystemTime::now),
            snapshot_preparation_active: state.enabled
                && matches!(stage, Stage::BatchSync)
                && state
                    .snapshot_preparation_active
                    .as_ref()
                    .is_some_and(|active| active.load(Ordering::Acquire)),
        })
    }
}
impl Drop for Timer {
    fn drop(&mut self) {
        if let Some(started) = self.started {
            let elapsed = started.elapsed();
            let ns = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
            let trace = STATE.with_borrow_mut(|state| {
                state.metrics[self.stage as usize].record(ns);
                if self.snapshot_preparation_active {
                    state.metrics[Stage::BatchSyncDuringSnapshotPreparation as usize].record(ns);
                }
                let start = self.wal_wall_start?;
                let trace = state.wal_trace.as_ref()?;
                (elapsed >= trace.minimum).then(|| (start, trace.report.clone()))
            });
            if let Some((start, report)) = trace {
                report(self.stage, start, elapsed);
            }
        }
    }
}

impl Metric {
    fn record(&mut self, ns: u64) {
        self.calls = self.calls.saturating_add(1);
        self.total_ns = self.total_ns.saturating_add(ns);
        self.max_ns = self.max_ns.max(ns);
        self.buckets.resize(64, 0);
        let bucket = 63 - ns.max(1).leading_zeros() as usize;
        self.buckets[bucket] = self.buckets[bucket].saturating_add(1);
    }
}

/// Runs and records one operation when diagnostics are enabled.
pub fn measure<T>(stage: Stage, operation: impl FnOnce() -> T) -> T {
    let _timer = Timer::start(stage);
    operation()
}

pub(crate) fn measure_snapshot_verification<T>(operation: impl FnOnce() -> T) -> T {
    let timer = Timer::start(Stage::SnapshotRecoveryVerify);
    let cpu_start = timer.started.and_then(|_| thread_cpu_time_ns());
    let result = operation();
    if let Some(elapsed) = cpu_start.and_then(|start| thread_cpu_time_ns()?.checked_sub(start)) {
        STATE.with_borrow_mut(|state| {
            state.metrics[Stage::SnapshotRecoveryVerifyCpu as usize].record(elapsed);
        });
    }
    result
}

#[cfg(target_os = "linux")]
fn thread_cpu_time_ns() -> Option<u64> {
    // The first schedstat field is time spent executing on the current thread, in ns.
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .ok()?
        .split_ascii_whitespace()
        .next()?
        .parse()
        .ok()
}

#[cfg(not(target_os = "linux"))]
fn thread_cpu_time_ns() -> Option<u64> {
    None
}

#[cfg(test)]
#[path = "telemetry_test.rs"]
mod tests;
