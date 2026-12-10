//! One coordinator owns the durable file, acknowledged views, and poison state.
use super::{
    codec::{self, Record},
    reclamation::{self, Authority, FileRetirement},
    retirement::EntryDropper,
    DurableReceipt, PersistenceDomain, RaftPersistenceBatchError as Error,
};
use crate::telemetry::{measure, Stage, Timer};
use crate::{file_store_ownership::SharedFileStoreOwnership, PersistedRaftLogEntry, RaftHardState};
use rafter::LogIndex;
#[cfg(test)]
use std::sync::Barrier;
use std::{
    fs::File,
    io::{self, Write},
    num::NonZeroU64,
    path::PathBuf,
    sync::{Arc, Mutex},
};

#[cfg(test)]
#[derive(Debug)]
pub(super) struct ReclamationGate {
    entered: Barrier,
    release: Barrier,
}
#[cfg(test)]
impl ReclamationGate {
    pub(super) fn new() -> Self {
        Self {
            entered: Barrier::new(2),
            release: Barrier::new(2),
        }
    }
    pub(super) fn wait_until_entered(&self) {
        self.entered.wait();
    }
    pub(super) fn release(&self) {
        self.release.wait();
    }
    fn hold(&self) {
        self.entered.wait();
        self.release.wait();
    }
}

pub(super) type Shared = Arc<Mutex<State>>;
#[derive(Debug)]
pub(super) struct State {
    pub file: File,
    pub path: PathBuf,
    pub authority: Authority,
    pub snapshot_directory: PathBuf,
    pub domain: PersistenceDomain,
    pub hard: RaftHardState,
    pub entries: Vec<PersistedRaftLogEntry>,
    pub retired_entries: EntryDropper<PersistedRaftLogEntry>,
    pub compacted: LogIndex,
    pub operation: u64,
    pub poisoned: bool,
    pub syncs: u64,
    pub batch_encode_buffer: Vec<u8>,
    pub reclamation_threshold_bytes: Option<NonZeroU64>,
    pub file_retirement: Option<FileRetirement>,
    pub segment_bytes: u64,
    pub checkpoint_bytes: u64,
    pub ownership: SharedFileStoreOwnership,
    #[cfg(test)]
    pub fail_after_write: bool,
    #[cfg(test)]
    pub reclaim_gate: Option<Arc<ReclamationGate>>,
}
impl State {
    pub(super) fn next_index(&self) -> LogIndex {
        self.entries
            .last()
            .map_or(self.compacted, |e| e.index)
            .next()
    }
    pub(super) fn receipt(&self) -> DurableReceipt {
        DurableReceipt {
            domain: self.domain.clone(),
            operation: self.operation,
            hard_state: self.hard,
            next_index: self.next_index(),
            compacted_through: self.compacted,
        }
    }
    pub(super) fn generation_bytes(&self) -> u64 {
        self.segment_bytes.saturating_add(self.checkpoint_bytes)
    }
    pub(super) fn reclamation_due(&self) -> io::Result<bool> {
        if self
            .file_retirement
            .as_ref()
            .is_some_and(FileRetirement::busy)
        {
            return Ok(false);
        }
        match self.reclamation_threshold_bytes {
            None => Ok(true),
            Some(threshold) => Ok(self.file.metadata()?.len() >= threshold.get()),
        }
    }
    pub(super) fn validate(&self, record: &Record) -> Result<(), Error> {
        if record.compact.is_some() && (record.truncate.is_some() || !record.entries.is_empty()) {
            return Err(Error::InvalidBatch(
                "compaction must be a separate operation",
            ));
        }
        let mut next = self.next_index();
        if let Some(from) = record.truncate {
            if from <= self.compacted || from > next {
                return Err(Error::InvalidBatch("truncate outside retained suffix"));
            }
            if from <= self.hard.commit_index {
                return Err(Error::InvalidBatch(
                    "cannot truncate durable committed entries",
                ));
            }
            next = from;
        }
        for entry in &record.entries {
            if entry.index != next || entry.index.0 == u64::MAX {
                return Err(Error::InvalidBatch(
                    "append must be contiguous and leave a successor",
                ));
            }
            next = next.next();
        }
        if let Some(through) = record.compact {
            if through.0 == u64::MAX {
                return Err(Error::InvalidBatch("compaction leaves no successor"));
            }
            next = next.max(through.next());
        }
        if let Some(hard) = record.hard {
            if hard.current_term < self.hard.current_term
                || hard.commit_index < self.hard.commit_index
                || (hard.current_term == self.hard.current_term
                    && self.hard.voted_for.is_some()
                    && hard.voted_for != self.hard.voted_for)
            {
                return Err(Error::InvalidBatch("hard-state promises cannot regress"));
            }
            if hard.commit_index >= next {
                return Err(Error::InvalidBatch(
                    "commit exceeds durable log or compacted prefix",
                ));
            }
        }
        Ok(())
    }
    pub(super) fn apply(&mut self, record: Record) {
        self.apply_record(record, true);
    }
    pub(super) fn apply_replayed(&mut self, record: Record) {
        self.apply_record(record, false);
    }
    fn apply_record(&mut self, record: Record, defer_compacted_drop: bool) {
        if let Some(from) = record.truncate {
            let count = self.entries.partition_point(|entry| entry.index < from);
            self.entries.truncate(count);
        }
        if let Some(through) = record.compact {
            let count = self.entries.partition_point(|entry| entry.index <= through);
            if defer_compacted_drop && count != 0 {
                let retained_suffix = self.entries.split_off(count);
                let retired_prefix = std::mem::replace(&mut self.entries, retained_suffix);
                self.retired_entries.retire(retired_prefix);
            } else {
                self.entries.drain(..count);
            }
            self.compacted = self.compacted.max(through);
        }
        self.entries.extend(record.entries);
        if let Some(hard) = record.hard {
            self.hard = hard;
        }
        self.operation = record.operation;
    }
    pub(super) fn publish(&mut self, mut record: Record) -> Result<DurableReceipt, Error> {
        if self.poisoned {
            return Err(Error::StoreRequiresReopen);
        }
        self.validate(&record)?;
        if record.entries.is_empty()
            && record.truncate.is_none()
            && record.compact.is_none()
            && record.hard.is_none_or(|hard| hard == self.hard)
        {
            return Ok(self.receipt());
        }
        record.operation = self
            .operation
            .checked_add(1)
            .ok_or(Error::InvalidBatch("publication number exhausted"))?;
        let encode_result = measure(Stage::BatchEncode, || {
            codec::encode_reusing(&record, &mut self.batch_encode_buffer)
        });
        if let Err(source) = encode_result {
            codec::clear_encode_buffer(&mut self.batch_encode_buffer);
            return Err(Error::Io {
                operation: "encode Raft WAL batch",
                source: source.into(),
            });
        }
        let bytes = self.batch_encode_buffer.len() as u64;
        if let Some(retirement) = &self.file_retirement {
            // Normal appends leave room for the logical compaction marker.
            let reserve = if record.compact.is_some() { 0 } else { 128 };
            if self
                .generation_bytes()
                .saturating_add(bytes)
                .saturating_add(reserve)
                > retirement.limit()
            {
                codec::clear_encode_buffer(&mut self.batch_encode_buffer);
                return Err(Error::InvalidBatch(
                    "WAL generation would exhaust its retirement budget",
                ));
            }
        }
        self.poisoned = true;
        let write_result = measure(Stage::BatchWrite, || {
            self.file.write_all(&self.batch_encode_buffer)
        });
        codec::clear_encode_buffer(&mut self.batch_encode_buffer);
        write_result.map_err(|source| Error::Io {
            operation: "append Raft WAL batch",
            source: source.into(),
        })?;
        #[cfg(test)]
        if self.fail_after_write {
            return Err(Error::Io {
                operation: "injected before WAL sync",
                source: std::io::Error::other("injected failure").into(),
            });
        }
        measure(Stage::BatchSync, || self.file.sync_data()).map_err(|source| Error::Io {
            operation: "sync Raft WAL batch",
            source: source.into(),
        })?;
        self.syncs += 1;
        self.segment_bytes = self.segment_bytes.saturating_add(bytes);
        self.apply(record);
        self.poisoned = false;
        Ok(self.receipt())
    }

    /// Persists an append-only suffix in records that each fit the WAL.
    /// The caller fences hard-state publication and output release after all
    /// records complete. A failure may leave an uncommitted durable prefix.
    pub(super) fn append_records(
        &mut self,
        entries: Vec<PersistedRaftLogEntry>,
    ) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error::StoreRequiresReopen);
        }
        let prefix = codec::record_prefix_bytes(false);
        if entries
            .iter()
            .any(|entry| codec::framed_entry_bytes(&entry.kind) > codec::MAX_BODY - prefix)
        {
            return Err(Error::InvalidBatch(
                "one entry exceeds the WAL record limit",
            ));
        }

        let record = |entries| Record {
            operation: 0,
            compact: None,
            truncate: None,
            hard: None,
            entries,
        };
        let mut chunk = Vec::new();
        let mut bytes = prefix;
        for entry in entries {
            let size = codec::framed_entry_bytes(&entry.kind);
            if bytes + size > codec::MAX_BODY {
                self.publish(record(std::mem::take(&mut chunk)))?;
                bytes = prefix;
            }
            chunk.push(entry);
            bytes += size;
        }
        self.publish(record(chunk)).map(|_| ())
    }

    pub(super) fn reclaim(&mut self) -> Result<(), reclamation::Failure> {
        let _reclamation = Timer::start(Stage::WalReclamation);
        self.poisoned = true;
        #[cfg(test)]
        if let Some(gate) = self.reclaim_gate.take() {
            gate.hold();
        }
        let ownership = cfg!(feature = "reuse-published-snapshot").then(|| self.ownership.clone());
        // Retain the guard through generation selection so publication cannot
        // replace the descriptor while this checkpoint is being bound to it.
        let publication = ownership
            .as_ref()
            .and_then(|owner| owner.published_snapshot());
        let snapshot = match publication.as_deref().and_then(Option::as_ref) {
            Some(current) => measure(Stage::WalPublishedSnapshotReference, || {
                reclamation::reference_covering(current.descriptor(), self.compacted)
            }),
            None => reclamation::snapshot_reference(&self.snapshot_directory, self.compacted),
        }
        .map_err(|source| reclamation::Failure {
            operation: "bind WAL checkpoint to current snapshot",
            source,
        })?;
        let prepared = measure(Stage::WalCheckpointPrepare, || {
            reclamation::prepare(self, snapshot)
        })?;
        let mut new_sizes = None;
        if let Some(retirement) = &self.file_retirement {
            let generation_sizes = || -> io::Result<(u64, u64)> {
                let directory = prepared
                    .segment_path
                    .parent()
                    .ok_or_else(|| codec::invalid("prepared WAL segment has no parent"))?;
                let checkpoint =
                    reclamation::checkpoint_path(directory, prepared.manifest.generation);
                Ok((
                    prepared.segment.metadata()?.len(),
                    std::fs::metadata(checkpoint)?.len(),
                ))
            };
            let (segment, checkpoint) =
                generation_sizes().map_err(|source| reclamation::Failure {
                    operation: "measure prepared WAL generation",
                    source,
                })?;
            if segment.saturating_add(checkpoint).saturating_add(128) > retirement.limit() {
                return Err(reclamation::Failure {
                    operation: "reserve budget for the prepared WAL generation",
                    source: io::Error::other("retained WAL suffix exceeds the retirement budget"),
                });
            }
            new_sizes = Some((segment, checkpoint));
        }
        measure(Stage::WalManifestPublish, || {
            reclamation::publish_manifest(&self.path, &prepared.manifest)
        })?;
        // Checkpoint, fresh segment header, and manifest temp are three
        // additional successful data-sync calls beyond the compaction record.
        self.syncs += 3;

        let old_bytes = self.generation_bytes();
        let old_file = std::mem::replace(&mut self.file, prepared.segment);
        let old_path = std::mem::replace(&mut self.path, prepared.segment_path);
        let old_authority = std::mem::replace(
            &mut self.authority,
            Authority::Generation(prepared.manifest.generation),
        );
        if let (Some(retirement), Some((segment, checkpoint))) = (&self.file_retirement, new_sizes)
        {
            self.segment_bytes = segment;
            self.checkpoint_bytes = checkpoint;
            retirement.retire(old_file, old_path, old_authority, old_bytes);
            self.poisoned = false;
            return Ok(());
        }
        drop(old_file);

        let directory = self.path.parent().ok_or_else(|| reclamation::Failure {
            operation: "resolve WAL cleanup directory",
            source: codec::invalid("opened WAL path has no parent"),
        })?;
        measure(Stage::WalCleanup, || {
            reclamation::cleanup(directory, &self.authority, true)
        })?;
        self.poisoned = false;
        Ok(())
    }
}
