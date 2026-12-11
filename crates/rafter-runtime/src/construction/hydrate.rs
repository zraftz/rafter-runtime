//! The single path from durable storage to a live kernel.
//!
//! Opening repairs the two crash windows a reopen can still see — a complete
//! staging that was never promoted, and a promotion whose compaction never
//! ran — then bootstraps the kernel from the snapshot descriptor and the
//! retained suffix above it. Every other constructor arrives here.

use rafter::{
    BootstrapLogEntry, BootstrapState, LogEntryKind, LogIndex, Node as RaftNode,
    NodeConfig as RaftNodeConfig, PendingSnapshotTransferResumeError, RaftSnapshot,
};
use rafter_storage::{RaftHardStateStore, RaftLogSegment, RaftSnapshotStore};

use crate::{DurableRaftNode, RaftRuntimeError};

impl<H: RaftHardStateStore, L: RaftLogSegment, S: RaftSnapshotStore> DurableRaftNode<H, L, S> {
    /// Hydrates a deterministic Raft node from supplied hard-state, retained
    /// log, and a durable snapshot store.
    ///
    /// # Errors
    ///
    /// Returns [`RaftRuntimeError::Bootstrap`] when persisted hard state,
    /// snapshot metadata, or the retained log suffix is invalid for the
    /// supplied configuration.
    pub fn with_storage_and_snapshot_store(
        config: RaftNodeConfig,
        hard_state_store: H,
        log_segment: L,
        snapshot_store: S,
    ) -> Result<Self, RaftRuntimeError> {
        Self::with_storage_and_snapshot_store_applied_through(
            config,
            hard_state_store,
            log_segment,
            snapshot_store,
            LogIndex::ZERO,
        )
    }

    /// Like [`DurableRaftNode::with_storage_and_snapshot_store`], but the
    /// application declares it has already durably applied entries through
    /// `applied_through`; committed entries at or below the floor are not
    /// re-emitted after this restart.
    ///
    /// Prefer
    /// [`DurableRaftNode::recover_with_storage_and_snapshot_store_applied_through`]
    /// for restart paths that need committed replay outputs immediately.
    ///
    /// # Errors
    ///
    /// As the plain constructor, plus a bootstrap error when the floor lies
    /// beyond the persisted log.
    pub fn with_storage_and_snapshot_store_applied_through(
        config: RaftNodeConfig,
        hard_state_store: H,
        mut log_segment: L,
        mut snapshot_store: S,
        applied_through: LogIndex,
    ) -> Result<Self, RaftRuntimeError> {
        let hard_state = hard_state_store.current();

        promote_complete_staging(
            &mut log_segment,
            &mut snapshot_store,
            hard_state.commit_index,
        )?;

        // Read after promotion, so bootstrap sees the newly installed snapshot.
        // Only the descriptor moves into the kernel, not the payload.
        let snapshot = snapshot_store.current_snapshot();
        let snapshot_index = snapshot.as_ref().map_or(LogIndex::ZERO, |snapshot| {
            snapshot.metadata.last_included_index
        });
        repair_interrupted_compaction(&mut log_segment, snapshot_index)?;

        let log = log_segment
            .replay_entries()
            .into_iter()
            .filter(|entry| entry.index >= snapshot_index)
            .map(persisted_entry_to_bootstrap)
            .collect();
        let mut node = RaftNode::from_bootstrap_applied_through(
            config,
            BootstrapState {
                current_term: hard_state.current_term,
                voted_for: hard_state.voted_for,
                commit_index: hard_state.commit_index,
                committed_configuration: hard_state.committed_configuration,
                snapshot,
                log,
            },
            applied_through,
        )
        .map_err(RaftRuntimeError::Bootstrap)?;

        resume_pending_transfer(&mut node, &mut snapshot_store)?;

        Ok(Self {
            persisted_tail: Some(crate::log_repair::PersistedTail::of_node(&node)),
            node,
            hard_state_store,
            log_segment,
            snapshot_store,
            fatal_error: None,
        })
    }
}

fn promote_complete_staging<L: RaftLogSegment, S: RaftSnapshotStore>(
    log_segment: &mut L,
    snapshot_store: &mut S,
    commit_index: LogIndex,
) -> Result<(), RaftRuntimeError> {
    let Some(transfer) = snapshot_store.current_pending_snapshot_transfer() else {
        return Ok(());
    };
    let staged_boundary = transfer.metadata.last_included_index;
    let current_boundary = snapshot_store
        .current_snapshot()
        .map_or(LogIndex::ZERO, |snapshot| {
            snapshot.metadata.last_included_index
        });

    // Partial staging is resumable; a completed copy at or below the current
    // snapshot is stale. Leave both to resume_pending_transfer.
    if !transfer.is_complete() || staged_boundary <= current_boundary {
        return Ok(());
    }

    // Finish the interrupted install, removing any conflicting log suffix
    // before promotion can discard the staging needed for recovery.
    let descriptor = RaftSnapshot::new(
        transfer.metadata.clone(),
        transfer.total_payload_len,
        transfer.application_payload_crc32,
    );
    crate::snapshot_install::install_staged_snapshot(
        log_segment,
        snapshot_store,
        &descriptor,
        commit_index,
    )
}

fn repair_interrupted_compaction(
    log_segment: &mut impl RaftLogSegment,
    snapshot_index: LogIndex,
) -> Result<(), RaftRuntimeError> {
    let compacted_through = log_segment.compacted_through();
    if compacted_through > snapshot_index {
        return Err(RaftRuntimeError::CompactionAheadOfSnapshot {
            compacted_through,
            snapshot_index,
        });
    }

    // A crash can leave a promoted snapshot beyond the log's tail. Complete
    // compaction so the next append starts immediately after the boundary.
    // A retained log reaching the boundary is validated during bootstrap.
    if compacted_through < snapshot_index && log_segment.next_index() <= snapshot_index {
        log_segment
            .compact_prefix_through(snapshot_index)
            .map_err(RaftRuntimeError::LogCompact)?;
    }
    Ok(())
}

fn resume_pending_transfer(
    node: &mut RaftNode,
    snapshot_store: &mut impl RaftSnapshotStore,
) -> Result<(), RaftRuntimeError> {
    let Some(transfer) = snapshot_store.current_pending_snapshot_transfer() else {
        return Ok(());
    };
    match node.resume_pending_snapshot_transfer(transfer) {
        Ok(()) => Ok(()),
        Err(PendingSnapshotTransferResumeError::StaleSnapshot { .. }) => snapshot_store
            .clear_pending_snapshot_transfer()
            .map_err(RaftRuntimeError::SnapshotWrite),
        Err(error) => Err(RaftRuntimeError::PendingSnapshotTransferResume(error)),
    }
}

fn persisted_entry_to_bootstrap(entry: rafter_storage::PersistedRaftLogEntry) -> BootstrapLogEntry {
    match entry.kind {
        LogEntryKind::Application(payload) => {
            BootstrapLogEntry::application(entry.index, entry.term, payload.to_vec())
        }
        LogEntryKind::Configuration(configuration) => {
            BootstrapLogEntry::configuration(entry.index, entry.term, configuration)
        }
        LogEntryKind::Noop => BootstrapLogEntry::noop(entry.index, entry.term),
    }
}
