//! Standard file-backed store bundle construction.
//!
//! This module owns the replica-directory layout and coordinated opening of
//! hard state, retained log, and snapshots; each store owns its own recovery.

use std::{
    error::Error,
    fmt, fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    durable_fs::ParentDirectorySyncBatch,
    raft_hard_state_store::{
        FileRaftHardStateStore, OpenRaftHardStateStoreError, RaftHardStateStore,
    },
    raft_log_segment::{FileRaftLogSegment, OpenRaftLogSegmentError},
    raft_snapshot_store::{FileRaftSnapshotStore, OpenRaftSnapshotStoreError},
    StorageIoError,
};

mod compatibility;

pub(crate) use compatibility::acquire_compatible_file_store_ownership;

/// File-backed store bundle for one Raft replica.
///
/// The bundle owns the standard durable hard-state, log, and snapshot stores
/// under one replica directory and can be split back into those stores with
/// [`FileRaftNodeStores::into_parts`]. Opening the bundle acquires exclusive
/// cooperating-process ownership of the directory before any store can repair
/// or publish bytes.
///
/// # Format compatibility
///
/// The optional reserved file `required-storage-format` contains a
/// canonical ASCII decimal version followed by one newline. These readers
/// accept `1\n`. An absent file declares v1. Current writers preserve the
/// declaration. Both file-backed node-store openers check it before taking
/// ownership and again under the directory lock. Future writers must hold
/// that ownership and make the higher requirement durable before publishing
/// incompatible files.
///
///
/// The example is `no_run` because opening the bundle takes that ownership lock
/// on a real replica directory and replays whatever bytes it finds there; a
/// documentation example has no such directory, and this crate carries no
/// temporary-directory dependency to give it one.
///
/// ```no_run
/// use rafter_storage::{FileRaftNodeStores, RaftHardStateStore, RaftLogSegment};
///
/// let stores = FileRaftNodeStores::open("/var/lib/rafter/replica-1")
///     .expect("replica directory opens");
/// let (hard_state_store, log_segment, snapshot_store) = stores.into_parts();
///
/// // What survived the last process: the promises, and where replay resumes.
/// let durable = hard_state_store.current();
/// assert!(log_segment.next_index() > log_segment.compacted_through());
/// println!(
///     "term {} committed through {}, log resumes at {}",
///     durable.current_term.0,
///     durable.commit_index.0,
///     log_segment.next_index().0,
/// );
///
/// // These three are the whole durable truth of a replica. `rafter-runtime`
/// // recovers a node from them; nothing here interprets them as Raft state.
/// drop(snapshot_store);
/// ```
#[derive(Debug)]
pub struct FileRaftNodeStores {
    hard_state: FileRaftHardStateStore,
    log_segment: FileRaftLogSegment,
    snapshot_store: FileRaftSnapshotStore,
}

/// Errors returned while opening the standard file-backed store bundle.
///
/// This enum is exhaustive so callers can distinguish which durable store or
/// directory operation failed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OpenFileRaftNodeStoresError {
    /// Another cooperating process already owns the replica directory.
    AlreadyOpen {
        /// Replica directory whose ownership lock was already held.
        directory: PathBuf,
    },
    /// Opening or recovering the hard-state store failed.
    HardState(OpenRaftHardStateStoreError),
    /// Opening, replaying, or repairing the log store failed.
    Log(OpenRaftLogSegmentError),
    /// Opening or recovering the snapshot store failed.
    Snapshot(OpenRaftSnapshotStoreError),
    /// A replica-directory operation failed.
    Io {
        /// Stable name of the failed filesystem operation.
        operation: &'static str,
        /// Path on which the operation failed.
        path: PathBuf,
        /// Preserved I/O failure.
        source: StorageIoError,
    },
}

impl FileRaftNodeStores {
    /// Opens the standard file-backed stores under an existing replica
    /// directory.
    ///
    /// The layout is:
    ///
    /// ```text
    /// <directory>/.rafter-storage.lock
    /// <directory>/hard-state
    /// <directory>/log
    /// <directory>/snapshots/
    /// ```
    ///
    /// Each store synchronizes the authoritative files it adopts. Their
    /// shared parent-directory barrier is batched and flushed before any
    /// store is returned.
    ///
    /// # Errors
    ///
    /// Returns [`OpenFileRaftNodeStoresError::AlreadyOpen`] when another bundle
    /// owns the directory. Otherwise returns [`OpenFileRaftNodeStoresError`]
    /// when a store cannot be opened, replayed, verified, or when the batched
    /// parent-directory sync fails.
    pub fn open(directory: impl AsRef<Path>) -> Result<Self, OpenFileRaftNodeStoresError> {
        Self::open_with_log_repair(directory, LogOpenMode::Strict)
    }

    /// Opens the standard file-backed stores, repairing a corrupt, partial,
    /// or non-contiguous uncommitted log tail when the durable hard-state
    /// commit index proves the retained prefix is sufficient.
    ///
    /// Exclusive directory ownership is acquired before any repair. Hard state
    /// then supplies the durable commit floor, and log open remains fail-loud
    /// for corruption at or below that floor. Unsupported formats in the
    /// retained log or selected snapshots are refused before any tail repair.
    ///
    /// # Errors
    ///
    /// Returns [`OpenFileRaftNodeStoresError::AlreadyOpen`] when another bundle
    /// owns the directory. Otherwise returns [`OpenFileRaftNodeStoresError`]
    /// when a store cannot be opened, replayed, verified, repaired, or when the
    /// batched parent-directory sync fails.
    pub fn open_repairing_uncommitted_log_tail(
        directory: impl AsRef<Path>,
    ) -> Result<Self, OpenFileRaftNodeStoresError> {
        Self::open_with_log_repair(directory, LogOpenMode::RepairUncommittedTail)
    }

    fn open_with_log_repair(
        directory: impl AsRef<Path>,
        log_open_mode: LogOpenMode,
    ) -> Result<Self, OpenFileRaftNodeStoresError> {
        let directory = directory.as_ref().to_path_buf();
        let metadata = fs::metadata(&directory)
            .map_err(|error| io_error("open raft node store directory", &directory, error))?;
        if !metadata.is_dir() {
            return Err(OpenFileRaftNodeStoresError::Io {
                operation: "open raft node store directory",
                path: directory,
                source: io::Error::new(io::ErrorKind::InvalidInput, "not a directory").into(),
            });
        }

        let ownership = acquire_compatible_file_store_ownership(&directory)?;
        let mut sync_batch = ParentDirectorySyncBatch::new();
        let mut hard_state = FileRaftHardStateStore::open_with_parent_sync_batch(
            &directory.join("hard-state"),
            &mut sync_batch,
        )
        .map_err(OpenFileRaftNodeStoresError::HardState)?;

        let commit_floor = match log_open_mode {
            LogOpenMode::Strict => None,
            LogOpenMode::RepairUncommittedTail => {
                // Tail repair interprets hard state as a durable commit floor.
                sync_batch
                    .flush()
                    .map_err(|error| sync_error(&directory, error))?;
                Some(hard_state.current().commit_index)
            }
        };
        let prepared_log = FileRaftLogSegment::prepare_open(directory.join("log"), commit_floor)
            .map_err(OpenFileRaftNodeStoresError::Log)?;

        // Opening snapshots may discard obsolete staging. Classify the log
        // first, then check snapshots before creating or repairing the log.
        let mut snapshot_store = FileRaftSnapshotStore::open_with_parent_sync_batch(
            directory.join("snapshots"),
            &mut sync_batch,
        )
        .map_err(OpenFileRaftNodeStoresError::Snapshot)?;
        let mut log_segment = prepared_log
            .finish_with_parent_sync_batch(&mut sync_batch)
            .map_err(OpenFileRaftNodeStoresError::Log)?;

        sync_batch
            .flush()
            .map_err(|error| sync_error(&directory, error))?;

        hard_state.attach_ownership(Arc::clone(&ownership));
        log_segment.attach_ownership(Arc::clone(&ownership));
        snapshot_store.attach_ownership(ownership);

        Ok(Self {
            hard_state,
            log_segment,
            snapshot_store,
        })
    }

    /// Splits the bundle into its hard-state, log, and snapshot stores.
    ///
    /// This is the normal handoff point for runtimes that want the standard
    /// on-disk layout but still own the concrete store instances separately.
    /// The three stores share the directory-ownership guard; another bundle can
    /// open the directory only after every returned store has been dropped.
    #[must_use]
    pub fn into_parts(
        self,
    ) -> (
        FileRaftHardStateStore,
        FileRaftLogSegment,
        FileRaftSnapshotStore,
    ) {
        (self.hard_state, self.log_segment, self.snapshot_store)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LogOpenMode {
    Strict,
    RepairUncommittedTail,
}

pub(crate) fn io_error(
    operation: &'static str,
    path: &Path,
    error: io::Error,
) -> OpenFileRaftNodeStoresError {
    OpenFileRaftNodeStoresError::Io {
        operation,
        path: path.to_path_buf(),
        source: error.into(),
    }
}

fn sync_error(directory: &Path, error: io::Error) -> OpenFileRaftNodeStoresError {
    io_error("sync raft node store directory", directory, error)
}

impl fmt::Display for OpenFileRaftNodeStoresError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyOpen { directory } => write!(
                formatter,
                "Raft node store directory {} is already open by another owner",
                directory.display()
            ),
            Self::HardState(error) => write!(formatter, "could not open hard-state store: {error}"),
            Self::Log(error) => write!(formatter, "could not open log segment: {error}"),
            Self::Snapshot(error) => write!(formatter, "could not open snapshot store: {error}"),
            Self::Io {
                operation,
                path,
                source,
            } => write!(
                formatter,
                "could not {operation} at {}: {source}",
                path.display()
            ),
        }
    }
}

impl Error for OpenFileRaftNodeStoresError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::AlreadyOpen { .. } => None,
            Self::HardState(error) => Some(error),
            Self::Log(error) => Some(error),
            Self::Snapshot(error) => Some(error),
            Self::Io { source, .. } => Some(source.as_io_error()),
        }
    }
}

#[cfg(test)]
#[path = "file_node_stores_test.rs"]
mod tests;

#[cfg(test)]
#[path = "file_node_stores/compatibility_test.rs"]
mod compatibility_test;
