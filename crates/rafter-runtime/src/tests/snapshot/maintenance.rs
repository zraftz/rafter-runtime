//! Runtime-owned snapshot retention over the file-backed store.

use std::{fs, num::NonZeroU64};

use rafter::{
    Input as RaftInput, LogIndex, Output as RaftOutput, SnapshotChunkRequest, SnapshotChunkSource,
};
use rafter_storage::{
    durable_batch::{
        WalRaftHardStateStore, WalRaftLogSegment, WalRaftNodeStores, WalRaftNodeStoresOptions,
    },
    FileRaftHardStateStore, FileRaftLogSegment, FileRaftNodeStores, FileRaftSnapshotStore,
    RaftSnapshotStore, SnapshotRetention,
};

use super::*;
use crate::tests::file_backed_fixture::TestDirectory;

type FileNode = DurableRaftNode<FileRaftHardStateStore, FileRaftLogSegment, FileRaftSnapshotStore>;

fn open_node(directory: &TestDirectory) -> FileNode {
    let (hard_state, log, snapshots) = FileRaftNodeStores::open(directory.path())
        .expect("file stores open")
        .into_parts();
    DurableRaftNode::with_storage_and_snapshot_store(
        raft_config(1, &[]),
        hard_state,
        log,
        snapshots,
    )
    .expect("single-voter runtime opens")
}

fn commit<H: RaftHardStateStore, L: RaftLogSegment>(
    runtime: &mut DurableRaftNode<H, L, FileRaftSnapshotStore>,
    payload: &[u8],
    index: u64,
) {
    let outputs = runtime
        .step(RaftInput::ClientProposal {
            payload: payload.to_vec(),
        })
        .expect("single-voter proposal persists and commits");
    assert!(outputs.iter().any(
        |output| matches!(output, RaftOutput::Apply { index: applied, .. } if *applied == LogIndex(index))
    ));
}

#[test]
fn runtime_prunes_only_noncurrent_snapshot_history_and_reopens_from_current() {
    let directory = TestDirectory::new("snapshot-maintenance");
    let unknown = directory.path().join("snapshots/operator-note.txt");
    let mut runtime = open_node(&directory);
    assert!(runtime
        .step(RaftInput::Tick)
        .expect("single voter elects")
        .is_empty());

    commit(&mut runtime, b"first", 2);
    runtime
        .compact_log_with_snapshot(raft_snapshot_for_writer(
            2,
            1,
            1,
            1,
            b"application through two",
        ))
        .expect("first snapshot publishes and compacts");
    commit(&mut runtime, b"second", 3);
    runtime
        .compact_log_with_snapshot(raft_snapshot_for_writer(
            3,
            1,
            1,
            1,
            b"application through three",
        ))
        .expect("second snapshot publishes and compacts");
    fs::write(&unknown, b"operator owned").expect("unknown file writes");

    let before = runtime
        .snapshot_store()
        .snapshot_inventory()
        .expect("snapshot inventory is authoritative");
    assert_eq!(before.retained.len(), 1);
    assert_eq!(
        before
            .current
            .as_ref()
            .and_then(|file| file.identity)
            .map(|identity| identity.last_included_index),
        Some(LogIndex(3))
    );

    let report = runtime
        .prune_snapshot_files(SnapshotRetention::CurrentOnly)
        .expect("noncurrent snapshot prunes durably");
    assert_eq!(report.removed_snapshots.len(), 1);
    assert!(report.removed_temporary_files.is_empty());

    let abandoned = directory
        .path()
        .join(format!("snapshots/.snapshot-{}.tmp", std::process::id()));
    fs::write(&abandoned, b"interrupted publication").expect("abandoned temp writes");
    let cleanup = runtime
        .cleanup_abandoned_snapshot_temporary_files()
        .expect("abandoned snapshot temp cleans durably");
    assert!(cleanup.removed_snapshots.is_empty());
    assert_eq!(cleanup.removed_temporary_files.len(), 1);
    assert!(!abandoned.exists());

    let current = runtime
        .snapshot()
        .expect("current descriptor remains")
        .clone();
    let bytes = runtime
        .snapshot_store()
        .snapshot_chunk(SnapshotChunkRequest {
            transfer_id: current.transfer_id(),
            metadata: &current.metadata,
            total_payload_len: current.application_payload_len,
            application_payload_crc32: current.application_payload_crc32,
            offset: 0,
            len: u32::try_from(current.application_payload_len)
                .expect("test snapshot length fits u32"),
        })
        .expect("current payload remains serviceable");
    assert_eq!(bytes, b"application through three".to_vec());
    assert!(unknown.is_file());

    let after = runtime
        .snapshot_store()
        .snapshot_inventory()
        .expect("post-prune inventory succeeds");
    assert!(after.retained.is_empty());
    assert!(after.unreferenced.is_empty());
    assert!(after.temporary.is_empty());
    assert_eq!(after.unrecognized, vec!["operator-note.txt".to_string()]);

    drop(runtime);
    let reopened = open_node(&directory);
    assert_eq!(reopened.snapshot_index(), LogIndex(3));
    assert_eq!(reopened.commit_index(), LogIndex(3));
    assert_eq!(reopened.last_log_index(), LogIndex(3));
    assert_eq!(
        reopened
            .snapshot_store()
            .current_snapshot()
            .expect("selected snapshot reopens"),
        current
    );
}

#[test]
fn prepared_snapshot_keeps_committed_suffix_across_reopen() {
    let directory = TestDirectory::new("prepared-snapshot-suffix");
    let mut runtime = open_node(&directory);
    runtime.step(RaftInput::Tick).expect("elect single voter");
    commit(&mut runtime, b"first", 2);
    let candidate = raft_snapshot_for_writer(2, 1, 1, 1, b"application through two");
    let descriptor = RaftSnapshot::from_payload(candidate.metadata, &candidate.application_payload);

    assert!(runtime
        .reserve_local_snapshot_file(descriptor.clone(), 1)
        .unwrap()
        .is_none());
    let reservation = runtime
        .reserve_local_snapshot_file(descriptor.clone(), 1024)
        .expect("boundary validates")
        .expect("preparation reserved");
    assert!(runtime
        .reserve_local_snapshot_file(descriptor, 1024)
        .unwrap()
        .is_none());

    let worker = std::thread::spawn(move || reservation.prepare(&candidate.application_payload));
    commit(&mut runtime, b"newer durable write", 3);
    let prepared = worker.join().unwrap().expect("envelope synced");
    assert!(runtime.snapshot_store().current_snapshot().is_none());
    assert_eq!(runtime.log_segment.replay_entries().len(), 3);

    let retired = runtime
        .compact_log_with_prepared_snapshot_file(prepared)
        .expect("candidate remains valid")
        .expect("publication retires the prefix");
    assert_eq!(retired.len(), 2);
    drop(runtime);

    let reopened = open_node(&directory);
    assert_eq!(reopened.snapshot_index(), LogIndex(2));
    assert_eq!(reopened.commit_index(), LogIndex(3));
    let retained = reopened.log_segment.replay_entries();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].index, LogIndex(3));
}

#[test]
fn prepared_snapshot_is_rejected_after_another_snapshot_is_installed() {
    let directory = TestDirectory::new("prepared-snapshot-stale");
    let mut runtime = open_node(&directory);
    runtime.step(RaftInput::Tick).expect("elect single voter");
    commit(&mut runtime, b"first", 2);
    let candidate = raft_snapshot_for_writer(2, 1, 1, 1, b"obsolete candidate");
    let descriptor = RaftSnapshot::from_payload(candidate.metadata, &candidate.application_payload);
    let prepared = runtime
        .reserve_local_snapshot_file(descriptor, 1024)
        .unwrap()
        .unwrap()
        .prepare(&candidate.application_payload)
        .unwrap();

    let current = raft_snapshot_for_writer(2, 1, 1, 1, b"new authority");
    runtime.compact_log_with_snapshot(current).unwrap();
    let selected = runtime.snapshot_store().current_snapshot().unwrap();
    assert!(runtime
        .compact_log_with_prepared_snapshot_file(prepared)
        .unwrap()
        .is_none());
    assert_eq!(runtime.snapshot_store().current_snapshot(), Some(selected));
}

#[test]
fn prepared_file_holds_ownership_until_abandoned() {
    let directory = TestDirectory::new("prepared-snapshot-ownership");
    let mut runtime = open_node(&directory);
    runtime.step(RaftInput::Tick).expect("elect single voter");
    commit(&mut runtime, b"first", 2);
    let candidate = raft_snapshot_for_writer(2, 1, 1, 1, b"unpublished");
    let descriptor = RaftSnapshot::from_payload(candidate.metadata, &candidate.application_payload);
    let prepared = runtime
        .reserve_local_snapshot_file(descriptor, 1024)
        .unwrap()
        .unwrap()
        .prepare(&candidate.application_payload)
        .unwrap();

    drop(runtime);
    assert!(FileRaftNodeStores::open(directory.path()).is_err());
    drop(prepared);
    let reopened = open_node(&directory);
    assert_eq!(reopened.snapshot_index(), LogIndex(0));
    assert_eq!(reopened.commit_index(), LogIndex(2));
}

type WalNode = DurableRaftNode<WalRaftHardStateStore, WalRaftLogSegment, FileRaftSnapshotStore>;

fn open_wal_node(directory: &TestDirectory) -> WalNode {
    let options = WalRaftNodeStoresOptions::new()
        .with_background_retirement(NonZeroU64::new(1024 * 1024).unwrap());
    let (hard, log, snapshots) = WalRaftNodeStores::open_with_options(directory.path(), options)
        .expect("shared WAL opens")
        .into_parts();
    DurableRaftNode::with_storage_and_snapshot_store(raft_config(1, &[]), hard, log, snapshots)
        .expect("node opens from authoritative files")
}

fn prepare_wal_snapshot(runtime: &mut WalNode) -> rafter_storage::PreparedSnapshotFile {
    runtime.step(RaftInput::Tick).expect("elect single voter");
    commit(runtime, b"snapshot prefix", 2);
    let candidate = raft_snapshot_for_writer(2, 1, 1, 1, b"application through two");
    let descriptor = RaftSnapshot::from_payload(candidate.metadata, &candidate.application_payload);
    let reservation = runtime
        .reserve_local_snapshot_file(descriptor, 1024)
        .unwrap()
        .unwrap();
    let preparation =
        std::thread::spawn(move || reservation.prepare(&candidate.application_payload));
    commit(runtime, b"committed during preparation", 3);
    preparation.join().unwrap().unwrap()
}

#[test]
fn staged_snapshot_reclaims_shared_wal_and_restores_committed_suffix() {
    let directory = TestDirectory::new("staged-snapshot-wal");
    let mut runtime = open_wal_node(&directory);
    let prepared = prepare_wal_snapshot(&mut runtime);
    assert_eq!(runtime.log_store().compacted_through(), LogIndex(0));
    assert!(runtime
        .compact_log_with_prepared_snapshot_file(prepared)
        .unwrap()
        .is_some());
    assert!(directory.path().join("raft-wal-current").is_file());
    assert_eq!(runtime.log_store().compacted_through(), LogIndex(2));
    drop(runtime);

    let reopened = open_wal_node(&directory);
    assert_eq!(reopened.snapshot_index(), LogIndex(2));
    assert_eq!(reopened.commit_index(), LogIndex(3));
    let retained = reopened.log_store().replay_entries();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].index, LogIndex(3));
}

#[test]
fn failed_staged_snapshot_publication_leaves_shared_wal_prefix() {
    let directory = TestDirectory::new("staged-snapshot-wal-publication-failure");
    let mut runtime = open_wal_node(&directory);
    let prepared = prepare_wal_snapshot(&mut runtime);
    let blocked = directory.path().join("snapshots/current.snapshot");
    fs::create_dir(&blocked).unwrap();
    let result = runtime.compact_log_with_prepared_snapshot_file(prepared);
    assert!(
        matches!(result, Err(RaftRuntimeError::SnapshotWrite(_))),
        "{result:?}"
    );
    assert_eq!(runtime.log_store().compacted_through(), LogIndex(0));
    drop(runtime);
    fs::remove_dir(blocked).unwrap();

    let reopened = open_wal_node(&directory);
    assert_eq!(reopened.snapshot_index(), LogIndex(0));
    assert_eq!(reopened.commit_index(), LogIndex(3));
    assert_eq!(reopened.log_store().replay_entries().len(), 3);
}

#[test]
fn staged_snapshot_survives_shared_wal_reclamation_publication_failure() {
    let directory = TestDirectory::new("staged-snapshot-wal-reclamation-failure");
    let mut runtime = open_wal_node(&directory);
    let prepared = prepare_wal_snapshot(&mut runtime);
    let blocked = directory.path().join("raft-wal-current");
    fs::create_dir(&blocked).unwrap();
    let result = runtime.compact_log_with_prepared_snapshot_file(prepared);
    assert!(
        matches!(result, Err(RaftRuntimeError::LogCompact(_))),
        "{result:?}"
    );
    assert!(runtime.snapshot_store().current_snapshot().is_some());
    drop(runtime);
    fs::remove_dir(blocked).unwrap();

    let reopened = open_wal_node(&directory);
    assert_eq!(reopened.snapshot_index(), LogIndex(2));
    assert_eq!(reopened.commit_index(), LogIndex(3));
    assert_eq!(reopened.log_store().replay_entries()[0].index, LogIndex(3));
}

#[test]
fn staged_snapshot_rejects_stale_completion_with_shared_wal() {
    let directory = TestDirectory::new("staged-snapshot-wal-stale");
    let mut runtime = open_wal_node(&directory);
    let prepared = prepare_wal_snapshot(&mut runtime);
    runtime
        .compact_log_with_snapshot(raft_snapshot_for_writer(3, 1, 1, 1, b"newer"))
        .unwrap();
    assert!(runtime
        .compact_log_with_prepared_snapshot_file(prepared)
        .unwrap()
        .is_none());
    drop(runtime);
    let reopened = open_wal_node(&directory);
    assert_eq!(reopened.snapshot_index(), LogIndex(3));
    assert_eq!(reopened.commit_index(), LogIndex(3));
}
