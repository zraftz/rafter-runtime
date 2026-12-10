//! Checkpoint publication, crash windows, reclamation, and selected-generation corruption.

use super::*;
use crate::{storage_failpoint_test::arm, storage_failpoint_test::DurabilityPoint};

const CHECKPOINT_PREFIX: &str = "raft-wal-checkpoint-";
const SEGMENT_PREFIX: &str = "raft-wal-segment-";

#[test]
fn compaction_bounds_physical_history_and_continues_publication_sequence() {
    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    let entries: Vec<_> = (1..=100)
        .map(|index| entry(index, &[u8::try_from(index).unwrap(); 128]))
        .collect();
    let first = publish(&h, &mut l, &entries, 100, None).unwrap();
    assert_eq!(first.operation, 1);
    let legacy_bytes = fs::metadata(dir.0.join("hard-state")).unwrap().len();

    s.write_snapshot(snapshot(90)).unwrap();
    l.compact_prefix_through(LogIndex(90)).unwrap();
    assert!(l.0.lock().unwrap().retired_entries.worker_started());
    assert_eq!(l.sync_count(), 5);
    assert_eq!(l.compacted_through(), LogIndex(90));
    assert_eq!(l.replay_entries(), entries[90..]);
    assert!(!dir.0.join("hard-state").exists());
    assert_eq!(managed_generation_files(&dir), 3);
    assert!(managed_generation_bytes(&dir) < legacy_bytes);

    let receipt = publish(&h, &mut l, &[entry(101, b"next")], 101, None).unwrap();
    assert_eq!(receipt.operation, 3);
    drop((h, l, s));

    let (h, l, _s) = dir.open();
    assert_eq!(h.current(), hard(101));
    assert_eq!(l.compacted_through(), LogIndex(90));
    assert_eq!(l.replay_entries().last(), Some(&entry(101, b"next")));
}

#[test]
fn rotation_times_verification_and_each_snapshot_recovery_sync() {
    use crate::telemetry::{set_enabled, snapshot as timings};

    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one")], 1, None).unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    drop((h, l, s));
    let (_h, mut l, _s) = dir.open();

    set_enabled(true);
    l.compact_prefix_through(LogIndex(1)).unwrap();
    set_enabled(false);
    let metrics = timings();
    for name in [
        "wal_snapshot_reference",
        "snapshot_recovery_verify",
        "snapshot_recovery_manifest_sync",
        "snapshot_recovery_file_sync",
        "snapshot_recovery_directory_sync",
        "snapshot_recovery_parent_sync",
    ] {
        assert_eq!(
            metrics
                .iter()
                .find(|(key, _)| *key == name)
                .unwrap()
                .1
                .calls,
            1,
            "{name}"
        );
    }
}

#[cfg(feature = "reuse-published-snapshot")]
#[test]
fn rotation_reuses_the_current_publication_and_reopen_still_verifies_payload() {
    use crate::telemetry::{set_enabled, snapshot as timings};

    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    let path = dir
        .0
        .join("snapshots")
        .join(s.current_snapshot_file_name().unwrap());

    set_enabled(true);
    l.compact_prefix_through(LogIndex(1)).unwrap();
    set_enabled(false);
    let metrics = timings();
    let calls = |stage| {
        metrics
            .iter()
            .find(|(name, _)| *name == stage)
            .unwrap()
            .1
            .calls
    };
    assert_eq!(calls("wal_published_snapshot_reference"), 1);
    assert_eq!(calls("wal_snapshot_reference"), 0);
    assert_eq!(l.replay_entries(), [entry(2, b"two")]);
    drop((h, l, s));

    let mut bytes = fs::read(&path).unwrap();
    let index = bytes.len() - 9;
    bytes[index] ^= 1;
    fs::write(&path, bytes).unwrap();
    let error = WalRaftNodeStores::open(&dir.0).unwrap_err();
    assert!(error.to_string().contains("checksum"), "{error}");
}

#[cfg(feature = "reuse-published-snapshot")]
#[test]
fn interrupted_publication_revokes_the_previous_reference() {
    use crate::telemetry::{set_enabled, snapshot as timings};

    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    let interrupted = arm(DurabilityPoint::SnapshotAfterManifestRename);
    assert!(s.write_snapshot(snapshot(2)).is_err());
    interrupted.assert_triggered();
    drop(interrupted);

    set_enabled(true);
    l.compact_prefix_through(LogIndex(2)).unwrap();
    set_enabled(false);
    let metrics = timings();
    let calls = |stage| {
        metrics
            .iter()
            .find(|(name, _)| *name == stage)
            .unwrap()
            .1
            .calls
    };
    assert_eq!(calls("wal_snapshot_reference"), 1);
    assert_eq!(calls("wal_published_snapshot_reference"), 0);
    drop((h, l, s));

    let (_h, l, s) = dir.open();
    assert_eq!(
        s.current_snapshot().unwrap().metadata.last_included_index,
        LogIndex(2)
    );
    assert_eq!(l.compacted_through(), LogIndex(2));
}

#[test]
fn later_checkpoint_reclaims_the_previous_generation() {
    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    let entries: Vec<_> = (1..=4)
        .map(|index| entry(index, &[u8::try_from(index).unwrap()]))
        .collect();
    publish(&h, &mut l, &entries, 4, None).unwrap();
    s.write_snapshot(snapshot(2)).unwrap();
    l.compact_prefix_through(LogIndex(2)).unwrap();
    let first_names = managed_names(&dir);
    assert!(first_names
        .iter()
        .any(|name| name.contains("00000000000000000001")));

    s.write_snapshot(snapshot(3)).unwrap();
    l.compact_prefix_through(LogIndex(3)).unwrap();
    let second_names = managed_names(&dir);
    assert_eq!(second_names.len(), 3);
    assert!(second_names
        .iter()
        .filter(|name| name.starts_with(CHECKPOINT_PREFIX) || name.starts_with(SEGMENT_PREFIX))
        .all(|name| name.contains("00000000000000000002")));
    assert!(second_names
        .iter()
        .all(|name| !name.contains("00000000000000000001")));
}

#[test]
fn repeated_checkpoint_restart_soak_keeps_only_live_wal_state() {
    let dir = Directory::new();
    let mut first_generation_bytes = None;
    for index in 1..=64 {
        let (h, mut l, mut s) = dir.open();
        publish(
            &h,
            &mut l,
            &[entry(index, &[u8::try_from(index).unwrap(); 32])],
            index,
            None,
        )
        .unwrap();
        s.write_snapshot(snapshot(index)).unwrap();
        l.compact_prefix_through(LogIndex(index)).unwrap();
        assert_eq!(l.compacted_through(), LogIndex(index));
        assert!(l.replay_entries().is_empty());
        assert_eq!(managed_generation_files(&dir), 3);
        let bytes = managed_generation_bytes(&dir);
        let first = *first_generation_bytes.get_or_insert(bytes);
        assert_eq!(bytes, first, "generation {index}");
        drop((h, l, s));
    }

    let (h, l, _s) = dir.open();
    assert_eq!(h.current(), hard(64));
    assert_eq!(l.compacted_through(), LogIndex(64));
    assert!(l.replay_entries().is_empty());
    assert_eq!(managed_generation_files(&dir), 3);
}

#[test]
fn every_checkpoint_publication_failure_reopens_to_committed_compaction() {
    for point in [
        DurabilityPoint::WalCheckpointAfterWrite,
        DurabilityPoint::WalCheckpointAfterSync,
        DurabilityPoint::WalCheckpointAfterDirectorySync,
        DurabilityPoint::WalManifestAfterRename,
        DurabilityPoint::WalManifestAfterDirectorySync,
        DurabilityPoint::WalCleanupAfterDelete,
    ] {
        let dir = Directory::new();
        let (h, mut l, mut s) = dir.open();
        publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
        s.write_snapshot(snapshot(1)).unwrap();

        let guard = arm(point);
        let error = l
            .compact_prefix_through(LogIndex(1))
            .expect_err("injected checkpoint publication failure");
        guard.assert_triggered();
        assert!(matches!(
            error,
            crate::RaftLogSegmentCompactError::CompactedButReclamationFailed {
                compacted_through: LogIndex(1),
                ..
            }
        ));
        assert_eq!(l.compacted_through(), LogIndex(1));
        drop((h, l, s));

        let (h, l, _s) = dir.open();
        assert_eq!(h.current(), hard(2), "point {point:?}");
        assert_eq!(l.compacted_through(), LogIndex(1), "point {point:?}");
        assert_eq!(
            l.replay_entries(),
            vec![entry(2, b"two")],
            "point {point:?}"
        );
    }
}

#[test]
fn missing_covering_snapshot_reports_committed_compaction_and_fails_reopen() {
    let dir = Directory::new();
    let (h, mut l, s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
    let error = l.compact_prefix_through(LogIndex(1)).unwrap_err();
    assert!(matches!(
        error,
        crate::RaftLogSegmentCompactError::CompactedButReclamationFailed {
            compacted_through: LogIndex(1),
            ..
        }
    ));
    assert_eq!(l.compacted_through(), LogIndex(1));
    assert!(matches!(
        l.append_entries(&[entry(3, b"blocked")]),
        Err(crate::RaftLogSegmentAppendError::StoreRequiresReopen)
    ));
    drop((h, l, s));

    let error = WalRaftNodeStores::open(&dir.0).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(error
        .to_string()
        .contains("compacted WAL requires a current snapshot"));
}

#[test]
fn old_manifest_outcome_after_ambiguous_replacement_still_recovers_compaction() {
    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    publish(
        &h,
        &mut l,
        &[entry(1, b"one"), entry(2, b"two"), entry(3, b"three")],
        3,
        None,
    )
    .unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    l.compact_prefix_through(LogIndex(1)).unwrap();
    let manifest_path = dir.0.join("raft-wal-current");
    let old_manifest = fs::read(&manifest_path).unwrap();

    s.write_snapshot(snapshot(2)).unwrap();
    let guard = arm(DurabilityPoint::WalManifestAfterRename);
    let error = l.compact_prefix_through(LogIndex(2)).unwrap_err();
    guard.assert_triggered();
    assert!(matches!(
        error,
        crate::RaftLogSegmentCompactError::CompactedButReclamationFailed {
            compacted_through: LogIndex(2),
            ..
        }
    ));

    // Model a crash where the replacement rename was visible to the process but
    // its missing directory fence allowed the previous manifest to survive.
    fs::write(&manifest_path, old_manifest).unwrap();
    drop((h, l, s));
    let (h, l, _s) = dir.open();
    assert_eq!(h.current(), hard(3));
    assert_eq!(l.compacted_through(), LogIndex(2));
    assert_eq!(l.replay_entries(), vec![entry(3, b"three")]);
    assert!(managed_names(&dir)
        .iter()
        .filter(|name| name.starts_with(CHECKPOINT_PREFIX) || name.starts_with(SEGMENT_PREFIX))
        .all(|name| name.contains("00000000000000000001")));
}

#[test]
fn selected_checkpoint_and_segment_corruption_fail_closed() {
    for kind in [CHECKPOINT_PREFIX, SEGMENT_PREFIX] {
        let dir = checkpointed_directory();
        let path = managed_path(&dir, kind);
        let mut bytes = fs::read(&path).unwrap();
        let offset = bytes.len() / 2;
        bytes[offset] ^= 1;
        fs::write(path, bytes).unwrap();
        let error = WalRaftNodeStores::open(&dir.0).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "kind {kind}");
    }
}

#[test]
fn selected_generation_preserves_uncommitted_suffix_entries() {
    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    let entries: Vec<_> = (1..=4)
        .map(|index| entry(index, &[u8::try_from(index).unwrap()]))
        .collect();
    publish(&h, &mut l, &entries, 2, None).unwrap();
    s.write_snapshot(snapshot(2)).unwrap();
    l.compact_prefix_through(LogIndex(2)).unwrap();
    drop((h, l, s));

    let (h, l, _s) = dir.open();
    assert_eq!(h.current(), hard(2));
    assert_eq!(l.replay_entries(), entries[2..]);
    assert_eq!(l.next_index(), LogIndex(5));
}

#[test]
fn complete_corruption_in_selected_generation_record_is_rejected() {
    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    l.compact_prefix_through(LogIndex(1)).unwrap();
    publish(&h, &mut l, &[entry(3, b"three")], 3, None).unwrap();
    drop((h, l, s));

    let segment = managed_path(&dir, SEGMENT_PREFIX);
    let mut bytes = fs::read(&segment).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(segment, bytes).unwrap();
    let error = WalRaftNodeStores::open(&dir.0).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn corrupt_selected_manifest_never_falls_back_to_obsolete_state() {
    let dir = checkpointed_directory();
    fs::write(dir.0.join("hard-state"), codec::MAGIC).unwrap();
    let manifest = dir.0.join("raft-wal-current");
    let mut bytes = fs::read(&manifest).unwrap();
    bytes[8] ^= 1;
    fs::write(manifest, bytes).unwrap();
    let error = WalRaftNodeStores::open(&dir.0).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
}

#[test]
fn cleanup_preserves_foreign_files_in_the_replica_directory() {
    let dir = Directory::new();
    let foreign = dir.0.join("raft-wal-operator-notes.txt");
    fs::write(&foreign, b"not owned by the WAL").unwrap();
    let (h, mut l, mut s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one")], 1, None).unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    l.compact_prefix_through(LogIndex(1)).unwrap();
    drop((h, l, s));
    let stores = dir.open();
    assert_eq!(fs::read(foreign).unwrap(), b"not owned by the WAL");
    drop(stores);
}

#[test]
fn partial_final_generation_record_is_discarded_as_a_whole() {
    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    l.compact_prefix_through(LogIndex(1)).unwrap();
    publish(&h, &mut l, &[entry(3, b"three")], 3, None).unwrap();
    drop((h, l, s));

    let segment = managed_path(&dir, SEGMENT_PREFIX);
    let complete = fs::read(&segment).unwrap();
    fs::write(segment, &complete[..complete.len() - 1]).unwrap();
    let (h, l, _s) = dir.open();
    assert_eq!(h.current(), hard(2));
    assert_eq!(l.replay_entries(), vec![entry(2, b"two")]);
    assert_eq!(l.next_index(), LogIndex(3));
}

#[test]
fn checkpoint_snapshot_identity_rejects_a_conflicting_same_boundary_snapshot() {
    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    l.compact_prefix_through(LogIndex(1)).unwrap();
    let mut conflict = snapshot(1);
    conflict.application_payload = b"conflicting-state".to_vec();
    s.write_snapshot(conflict).unwrap();
    drop((h, l, s));

    let error = WalRaftNodeStores::open(&dir.0).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
}

fn checkpointed_directory() -> Directory {
    let dir = Directory::new();
    let (h, mut l, mut s) = dir.open();
    publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
    s.write_snapshot(snapshot(1)).unwrap();
    l.compact_prefix_through(LogIndex(1)).unwrap();
    drop((h, l, s));
    dir
}

fn managed_names(dir: &Directory) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with("raft-wal-"))
        .collect();
    names.sort();
    names
}

pub(super) fn managed_generation_files(dir: &Directory) -> usize {
    managed_names(dir).len()
}

fn managed_generation_bytes(dir: &Directory) -> u64 {
    fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("raft-wal-"))
        .map(|entry| entry.metadata().unwrap().len())
        .sum()
}

fn managed_path(dir: &Directory, prefix: &str) -> PathBuf {
    fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| entry.unwrap())
        .find(|entry| entry.file_name().to_string_lossy().starts_with(prefix))
        .unwrap()
        .path()
}

#[test]
fn background_retirement_preserves_the_selected_generation_and_reopens() {
    let dir = Directory::new();
    let policy = WalRaftNodeStoresOptions::new()
        .with_background_retirement(NonZeroU64::new(1 << 20).unwrap());
    let (h, mut l, mut snapshots) = WalRaftNodeStores::open_with_options(&dir.0, policy)
        .unwrap()
        .into_parts();
    publish(&h, &mut l, &[entry(1, b"one"), entry(2, b"two")], 2, None).unwrap();
    snapshots.write_snapshot(snapshot(1)).unwrap();
    l.compact_prefix_through(LogIndex(1)).unwrap();
    publish(&h, &mut l, &[entry(3, b"three")], 3, None).unwrap();
    wait_for_retirement(|| l.retirement_status().unwrap().completed == 1);
    assert!(!dir.0.join("hard-state").exists());

    snapshots.write_snapshot(snapshot(2)).unwrap();
    l.compact_prefix_through(LogIndex(2)).unwrap();
    publish(&h, &mut l, &[entry(4, b"four")], 4, None).unwrap();
    wait_for_retirement(|| l.retirement_status().unwrap().completed == 2);
    assert_eq!(managed_generation_files(&dir), 3);
    drop((h, l, snapshots));

    let (h, l, _snapshots) = dir.open();
    assert_eq!(h.current(), hard(4));
    assert_eq!(l.compacted_through(), LogIndex(2));
    assert_eq!(
        l.replay_entries(),
        vec![entry(3, b"three"), entry(4, b"four")]
    );
}

#[test]
fn failed_background_retirement_retries_only_its_owned_paths() {
    use crate::durable_batch::reclamation::{
        checkpoint_path, segment_path, Authority, FileRetirement,
    };
    use crate::file_store_ownership::acquire_file_store_ownership;

    let dir = Directory::new();
    let old_segment = segment_path(&dir.0, 1);
    let obstructed = checkpoint_path(&dir.0, 1);
    let future_segment = segment_path(&dir.0, 2);
    let manifest_temp = dir.0.join(".raft-wal-current-another-publication.tmp");
    fs::create_dir(&obstructed).unwrap();
    fs::write(&old_segment, b"retired").unwrap();
    let retirement = FileRetirement::start(
        NonZeroU64::new(1 << 20).unwrap(),
        acquire_file_store_ownership(&dir.0).unwrap(),
    )
    .unwrap();
    retirement.retire(
        fs::File::open(&old_segment).unwrap(),
        old_segment.clone(),
        Authority::Generation(1),
        7,
    );
    wait_for_retirement(|| retirement.status().failures > 0);
    assert_eq!(retirement.status().pending_bytes, 7);
    assert!(acquire_file_store_ownership(&dir.0).is_err());
    fs::write(&future_segment, b"future").unwrap();
    fs::write(&manifest_temp, b"future manifest").unwrap();
    fs::remove_dir(&obstructed).unwrap();
    wait_for_retirement(|| retirement.status().completed == 1);
    assert_eq!(retirement.status().pending_bytes, 0);
    assert!(!old_segment.exists());
    assert!(future_segment.exists() && manifest_temp.exists());
    drop(retirement);
    assert!(acquire_file_store_ownership(&dir.0).is_ok());
}

#[test]
fn background_budget_rejects_oversized_append_before_writing_it() {
    let dir = Directory::new();
    let options =
        WalRaftNodeStoresOptions::new().with_background_retirement(NonZeroU64::new(4096).unwrap());
    let (h, mut l, _snapshots) = WalRaftNodeStores::open_with_options(&dir.0, options)
        .unwrap()
        .into_parts();
    let before = fs::metadata(dir.0.join("hard-state")).unwrap().len();
    assert!(matches!(
        publish(&h, &mut l, &[entry(1, &[7; 4096])], 1, None),
        Err(RaftPersistenceBatchError::InvalidBatch(_)),
    ));
    assert_eq!(
        fs::metadata(dir.0.join("hard-state")).unwrap().len(),
        before
    );
    publish(&h, &mut l, &[entry(1, b"small")], 1, None).unwrap();
    assert_eq!(h.current(), hard(1));
}

fn wait_for_retirement(done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while !done() {
        assert!(
            std::time::Instant::now() < deadline,
            "retirement did not settle"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}
