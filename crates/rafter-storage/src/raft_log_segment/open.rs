//! File-backed log opening, streaming replay, and commit-floor-bounded tail repair.
//!
//! Replay keeps only decoded entries resident: raw segment bytes are consumed
//! incrementally, and malformed-tail offsets remain exact for safe repair.

use std::{
    fs::{File, OpenOptions},
    io::{self, BufReader, Read},
    path::{Path, PathBuf},
};

use rafter::LogIndex;

use super::{
    compaction_marker_path, frames::RaftLogFrameScan, read_raft_log_frames, ContiguousLogEntries,
    FileRaftLogSegment, NonContiguousRaftEntry, OpenRaftLogSegmentError,
};
use crate::{
    durable_fs::{sync_parent_directory, sync_recovered_file, ParentDirectorySyncBatch},
    file_store_health::FileStoreHealth,
    raft_log_compaction::decode_raft_log_compaction_marker,
};

impl FileRaftLogSegment {
    /// Opens a Raft log segment at `path` and replays existing entries.
    ///
    /// The raw file is consumed incrementally; startup memory is the decoded
    /// physical entries plus at most one encoded frame and a bounded read buffer.
    ///
    /// # Errors
    ///
    /// Returns [`OpenRaftLogSegmentError::Replay`] when existing bytes are
    /// corrupt or end in a partial frame, [`OpenRaftLogSegmentError::NonContiguous`]
    /// when replayed entries skip an index, and [`OpenRaftLogSegmentError::Io`]
    /// when the files or their directory cannot be opened, read, or synced.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, OpenRaftLogSegmentError> {
        Self::prepare_open(path.as_ref().to_path_buf(), None)?.finish(ParentSync::Immediate)
    }

    /// Opens a Raft log segment, truncating only a corrupt, partial, or
    /// non-contiguous uncommitted tail when the durable `commit_index` proves
    /// the retained prefix is sufficient to recover safely. The resulting
    /// log and directory are synced before the segment is returned.
    ///
    /// This is intentionally separate from [`Self::open`], which remains
    /// fail-loud. Repair is allowed only when the log's compacted prefix plus
    /// its valid contiguous frame prefix already covers `durable_commit_index`.
    ///
    /// # Errors
    ///
    /// Returns [`OpenRaftLogSegmentError::Replay`] or
    /// [`OpenRaftLogSegmentError::NonContiguous`] instead of truncating when
    /// the first bad frame or gap may contain committed state. Unsupported
    /// versions or entry kinds are errors even above the durable commit floor.
    pub fn open_repairing_uncommitted_tail(
        path: impl AsRef<Path>,
        durable_commit_index: LogIndex,
    ) -> Result<Self, OpenRaftLogSegmentError> {
        Self::prepare_open(path.as_ref().to_path_buf(), Some(durable_commit_index))?
            .finish(ParentSync::Immediate)
    }

    /// Classifies replay and computes any repair without creating or altering the log.
    pub(crate) fn prepare_open(
        path: PathBuf,
        durable_commit_index: Option<LogIndex>,
    ) -> Result<PreparedLogOpen, OpenRaftLogSegmentError> {
        let mut file = match OpenOptions::new().read(true).append(true).open(&path) {
            Ok(file) => Some(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(log_io_error("open raft log segment", &path, error)),
        };
        let scan = if let Some(file) = &mut file {
            let file_len = file
                .metadata()
                .map_err(|error| log_io_error("stat raft log segment", &path, error))?
                .len();
            read_raft_log_frames(BufReader::new(file), file_len)
                .map_err(|error| log_io_error("read raft log segment", &path, error))?
        } else {
            RaftLogFrameScan {
                frames: Vec::new(),
                replay_error: None,
            }
        };
        let compacted_through = read_compaction_marker(&path)?;
        let (entries, truncate_at) = match durable_commit_index {
            Some(commit) => {
                replay_entries_repairing_uncommitted_tail(scan, compacted_through, commit)?
            }
            None => (replay_entries_strict(scan, compacted_through)?, None),
        };
        Ok(PreparedLogOpen {
            path,
            file,
            compacted_through,
            entries,
            truncate_at,
        })
    }
}

#[derive(Debug)]
pub(crate) struct PreparedLogOpen {
    path: PathBuf,
    file: Option<File>,
    compacted_through: LogIndex,
    entries: ContiguousLogEntries,
    truncate_at: Option<u64>,
}

impl PreparedLogOpen {
    pub(crate) fn finish_with_parent_sync_batch(
        self,
        batch: &mut ParentDirectorySyncBatch,
    ) -> Result<FileRaftLogSegment, OpenRaftLogSegmentError> {
        self.finish(ParentSync::Batched(batch))
    }

    fn finish(
        self,
        parent_sync: ParentSync<'_>,
    ) -> Result<FileRaftLogSegment, OpenRaftLogSegmentError> {
        let path = self.path;
        let file = match self.file {
            Some(file) => file,
            None => OpenOptions::new()
                .create_new(true)
                .read(true)
                .append(true)
                .open(&path)
                .map_err(|error| log_io_error("create raft log segment", &path, error))?,
        };
        if let Some(offset) = self.truncate_at {
            file.set_len(offset).map_err(|error| {
                log_io_error("truncate corrupt uncommitted raft log tail", &path, error)
            })?;
        }
        sync_recovered_file(&file)
            .map_err(|error| log_io_error("sync recovered raft log segment", &path, error))?;
        match parent_sync {
            ParentSync::Immediate => sync_parent_directory(&path)
                .map_err(|error| log_io_error("sync raft log segment directory", &path, error))?,
            ParentSync::Batched(batch) => batch.record_parent_of(&path),
        }
        Ok(FileRaftLogSegment {
            file,
            path,
            compacted_through: self.compacted_through,
            entries: self.entries,
            health: FileStoreHealth::Healthy,
            ownership: None,
        })
    }
}

fn log_io_error(
    operation: &'static str,
    path: &Path,
    source: io::Error,
) -> OpenRaftLogSegmentError {
    OpenRaftLogSegmentError::Io {
        operation,
        path: path.to_path_buf(),
        source: source.into(),
    }
}

enum ParentSync<'a> {
    Immediate,
    Batched(&'a mut ParentDirectorySyncBatch),
}

fn replay_entries_strict(
    scan: RaftLogFrameScan,
    compacted_through: LogIndex,
) -> Result<ContiguousLogEntries, OpenRaftLogSegmentError> {
    let RaftLogFrameScan {
        frames,
        replay_error,
    } = scan;
    if let Some((_, error)) = replay_error {
        return Err(OpenRaftLogSegmentError::Replay(error));
    }
    let entries = frames
        .into_iter()
        .map(|frame| frame.entry)
        .filter(|entry| entry.index > compacted_through)
        .collect::<Vec<_>>();
    ContiguousLogEntries::from_entries(compacted_through.next(), entries).map_err(
        |NonContiguousRaftEntry { expected, actual }| OpenRaftLogSegmentError::NonContiguous {
            expected,
            actual,
        },
    )
}

fn replay_entries_repairing_uncommitted_tail(
    scan: RaftLogFrameScan,
    compacted_through: LogIndex,
    durable_commit_index: LogIndex,
) -> Result<(ContiguousLogEntries, Option<u64>), OpenRaftLogSegmentError> {
    let RaftLogFrameScan {
        frames,
        replay_error,
    } = scan;
    // An earlier gap or corrupt frame cannot authorize truncating an
    // incompatible entry later in the same physical suffix.
    let replay_error = match replay_error {
        Some((_, error)) if error.is_incompatible() => {
            return Err(OpenRaftLogSegmentError::Replay(error));
        }
        replay_error => replay_error,
    };
    let mut expected = compacted_through.next();
    let mut entries = Vec::new();
    let mut truncate_at = None;

    for frame in frames {
        if frame.entry.index <= compacted_through {
            continue;
        }
        if frame.entry.index != expected {
            if expected <= durable_commit_index {
                return Err(OpenRaftLogSegmentError::NonContiguous {
                    expected,
                    actual: frame.entry.index,
                });
            }
            truncate_at = Some(frame.offset);
            break;
        }
        expected = expected.next();
        entries.push(frame.entry);
    }

    if truncate_at.is_none() {
        if let Some((error_offset, error)) = replay_error {
            if expected <= durable_commit_index {
                return Err(OpenRaftLogSegmentError::Replay(error));
            }
            truncate_at = Some(error_offset);
        }
    }

    let entries = ContiguousLogEntries::from_entries(compacted_through.next(), entries).map_err(
        |NonContiguousRaftEntry { expected, actual }| OpenRaftLogSegmentError::NonContiguous {
            expected,
            actual,
        },
    )?;
    Ok((entries, truncate_at))
}

fn read_compaction_marker(path: &Path) -> Result<LogIndex, OpenRaftLogSegmentError> {
    let marker_path = compaction_marker_path(path);
    let mut file = match File::open(&marker_path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(LogIndex::ZERO);
        }
        Err(error) => {
            return Err(OpenRaftLogSegmentError::Io {
                operation: "open raft log compaction marker",
                path: marker_path,
                source: error.into(),
            });
        }
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| OpenRaftLogSegmentError::Io {
            operation: "read raft log compaction marker",
            path: marker_path.clone(),
            source: error.into(),
        })?;
    let compacted = decode_raft_log_compaction_marker(&bytes)
        .map_err(OpenRaftLogSegmentError::CompactionMarker)?;
    sync_recovered_file(&file).map_err(|error| OpenRaftLogSegmentError::Io {
        operation: "sync recovered raft log compaction marker",
        path: marker_path,
        source: error.into(),
    })?;
    Ok(compacted)
}
