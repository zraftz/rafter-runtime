//! A single durable, unpublished local snapshot envelope per owned store.

use std::{
    borrow::Cow,
    fs::{self, OpenOptions},
    io,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use rafter::RaftSnapshot;

use crate::{
    file_store_ownership::SharedFileStoreOwnership,
    raft_snapshot_codec::encode_raft_snapshot_header,
    telemetry::{Stage, Timer},
};

use super::{
    publish::{snapshot_temp_io, write_snapshot_envelope},
    FileRaftSnapshotStore, RaftSnapshotStoreWriteError,
};

const PREPARED_FILE: &str = ".prepared-local-snapshot.tmp";

#[derive(Debug)]
struct SnapshotFileLease {
    path: PathBuf,
    published: bool,
    slot: Arc<AtomicBool>,
    _ownership: SharedFileStoreOwnership,
}

impl Drop for SnapshotFileLease {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_file(&self.path);
        }
        self.slot.store(false, Ordering::Release);
    }
}

/// Reservation for preparing one local snapshot without borrowing the store.
#[derive(Debug)]
pub struct SnapshotFilePreparation {
    lease: SnapshotFileLease,
    selected_at_capture: Option<String>,
    descriptor: RaftSnapshot,
}

/// A synced snapshot envelope that has not yet changed recovery authority.
#[derive(Debug)]
pub struct PreparedSnapshotFile {
    reservation: SnapshotFilePreparation,
    payload_offset: u64,
}

impl SnapshotFilePreparation {
    /// Writes and syncs the reserved envelope. May run on a worker thread.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes differ from the descriptor or the
    /// temporary file cannot be prepared. Authority is unchanged on failure.
    pub fn prepare(
        self,
        payload: &[u8],
    ) -> Result<PreparedSnapshotFile, RaftSnapshotStoreWriteError> {
        let path = &self.lease.path;
        if payload.len() as u64 != self.descriptor.application_payload_len {
            return Err(RaftSnapshotStoreWriteError::SourceChunkUnavailable {
                transfer_id: self.descriptor.transfer_id(),
                offset: payload.len() as u64,
            });
        }
        let header = encode_raft_snapshot_header(
            &self.descriptor.metadata,
            self.descriptor.application_payload_len,
        )
        .map_err(RaftSnapshotStoreWriteError::EncodeSnapshot)?;
        // This slot belongs to this incarnation until the reservation drops.
        // An old file here can only be abandoned by a previous process.
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(snapshot_temp_io(
                    "remove abandoned prepared raft snapshot",
                    path,
                    error,
                ))
            }
        }
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)
            .map_err(|error| snapshot_temp_io("open prepared raft snapshot", path, error))?;
        write_snapshot_envelope(
            &mut file,
            path,
            &header,
            self.descriptor.application_payload_len,
            Some(self.descriptor.application_payload_crc32),
            &mut |offset, len| {
                let start = usize::try_from(offset).map_err(|_| {
                    RaftSnapshotStoreWriteError::SourceChunkUnavailable {
                        transfer_id: self.descriptor.transfer_id(),
                        offset,
                    }
                })?;
                Ok(Cow::Borrowed(&payload[start..start + len as usize]))
            },
        )?;
        Ok(PreparedSnapshotFile {
            reservation: self,
            payload_offset: header.len() as u64,
        })
    }
}

impl PreparedSnapshotFile {
    /// Descriptor whose envelope was written and synced.
    #[must_use]
    pub fn descriptor(&self) -> &RaftSnapshot {
        &self.reservation.descriptor
    }
}

impl FileRaftSnapshotStore {
    /// Reserves one local preparation slot and records the current snapshot identity.
    ///
    /// Returns no reservation if the store lacks exclusive directory ownership,
    /// a preparation is already live, or the payload exceeds the supplied budget.
    ///
    /// # Errors
    ///
    /// Returns a store health error if authoritative publication requires reopen.
    pub fn reserve_snapshot_file_preparation(
        &mut self,
        descriptor: RaftSnapshot,
        max_payload_bytes: u64,
    ) -> Result<Option<SnapshotFilePreparation>, RaftSnapshotStoreWriteError> {
        self.ensure_writable()?;
        let Some(ownership) = self.ownership.clone() else {
            return Ok(None);
        };
        if descriptor.application_payload_len > max_payload_bytes
            || self.local_preparation.swap(true, Ordering::Acquire)
        {
            return Ok(None);
        }
        let lease = SnapshotFileLease {
            path: self.directory.join(PREPARED_FILE),
            published: false,
            slot: self.local_preparation.clone(),
            _ownership: ownership,
        };
        Ok(Some(SnapshotFilePreparation {
            lease,
            selected_at_capture: self.current_snapshot_file_name().map(str::to_owned),
            descriptor,
        }))
    }

    /// Checks that a completion belongs to this live store and its captured authority.
    #[must_use]
    pub fn is_prepared_snapshot_current(&self, prepared: &PreparedSnapshotFile) -> bool {
        let reservation = &prepared.reservation;
        Arc::ptr_eq(&self.local_preparation, &reservation.lease.slot)
            && self.current_snapshot_file_name() == reservation.selected_at_capture.as_deref()
    }

    /// Makes a prepared file authoritative. Returns false for a stale completion.
    ///
    /// The caller must validate the consensus boundary before publication
    /// and compact its log only after success.
    ///
    /// # Errors
    ///
    /// Returns a typed publication error if either publication barrier fails.
    pub fn publish_prepared_snapshot_file(
        &mut self,
        mut prepared: PreparedSnapshotFile,
    ) -> Result<bool, RaftSnapshotStoreWriteError> {
        self.ensure_writable()?;
        if !self.is_prepared_snapshot_current(&prepared) {
            return Ok(false);
        }
        let _publication = Timer::start(Stage::SnapshotPublication);
        let (path, file_name, sequence) = self.snapshot_path_for_write(prepared.descriptor())?;
        self.commit_snapshot_file(
            &prepared.reservation.lease.path,
            &path,
            file_name,
            sequence,
            prepared.descriptor(),
            prepared.payload_offset,
        )?;
        prepared.reservation.lease.published = true;
        Ok(true)
    }
}
