//! Tests that startup rejects incompatible bytes without changing the replica.

use super::{compatibility::REQUIRED_STORAGE_FORMAT_FILE, tests::test_directory, *};
use crate::{
    crc32, encode_raft_log_entry, file_store_ownership::FILE_STORE_OWNERSHIP_LOCK_NAME,
    raft_snapshot_store::RaftSnapshotManifestDecodeError, DecodePendingSnapshotTransferError,
    DecodeRaftLogEntryError, PersistedRaftLogEntry, PersistedRaftSnapshot, RaftHardState,
    RaftHardStateStore, RaftLogReplayError, RaftLogSegment, RaftSnapshotStore,
};
use rafter::{
    ApplicationSnapshotKind, ApplicationSnapshotMetadata, ApplicationSnapshotVersion, LogIndex,
    NodeId, RaftSnapshot, RaftSnapshotMetadata, SnapshotGroupId, StagedSnapshotChunk, Term,
};
use std::{collections::BTreeMap, fs, io::Write};

#[test]
fn incompatible_format_declaration_refuses_before_lock_creation_or_repairs() {
    for declaration in [b"2\n".as_slice(), b"1\nextra", b"01\n", b""] {
        let directory = test_directory("incompatible-directory-format");
        fs::create_dir_all(&directory).expect("replica directory creates");
        fs::write(directory.join(REQUIRED_STORAGE_FORMAT_FILE), declaration)
            .expect("compatibility declaration writes");
        fs::write(directory.join("log"), [0, 0]).expect("repairable partial log writes");
        let before = directory_contents(&directory);

        assert!(matches!(
            FileRaftNodeStores::open_repairing_uncommitted_log_tail(&directory),
            Err(OpenFileRaftNodeStoresError::Io {
                operation: "check required storage format",
                source,
                ..
            }) if source.as_io_error().kind() == io::ErrorKind::InvalidData
        ));
        let error = crate::durable_batch::WalRaftNodeStores::open(&directory)
            .expect_err("the WAL opener also checks the directory format before ownership");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error
            .to_string()
            .contains("unsupported or malformed required storage format"));
        assert!(!directory.join(FILE_STORE_OWNERSHIP_LOCK_NAME).exists());
        assert_eq!(directory_contents(&directory), before);
        fs::remove_dir_all(directory).expect("test directory removes");
    }
}

#[test]
fn compatible_format_declaration_allows_v1_open() {
    let directory = test_directory("compatible-directory-format");
    fs::create_dir_all(&directory).expect("replica directory creates");
    let declaration = directory.join(REQUIRED_STORAGE_FORMAT_FILE);
    fs::write(&declaration, b"1\n").expect("compatibility declaration writes");

    drop(FileRaftNodeStores::open(&directory).expect("v1 declaration is accepted"));
    assert_eq!(fs::read(&declaration).expect("declaration reads"), b"1\n");
    fs::remove_dir_all(directory).expect("test directory removes");
}

#[test]
fn incompatible_current_snapshot_refuses_before_repairing_the_log() {
    let directory = test_directory("incompatible-current-snapshot");
    let (_, mut snapshots) = prepared_directory(&directory);
    let (metadata, data) = snapshot_fixture();
    snapshots
        .write_snapshot(PersistedRaftSnapshot {
            metadata,
            application_payload: data,
        })
        .expect("current snapshot publishes");
    drop(snapshots);

    rewrite_envelope_version(&directory.join("snapshots/current.snapshot"), 2);
    append_to_log(&directory, &[0, 0]);
    let before = directory_contents(&directory);

    assert!(matches!(
        FileRaftNodeStores::open_repairing_uncommitted_log_tail(&directory),
        Err(OpenFileRaftNodeStoresError::Snapshot(
            OpenRaftSnapshotStoreError::Manifest(
                RaftSnapshotManifestDecodeError::UnsupportedVersion(2)
            )
        ))
    ));
    assert_eq!(directory_contents(&directory), before);
    fs::remove_dir_all(directory).expect("test directory removes");
}

#[test]
fn incompatible_pending_snapshot_refuses_before_repairing_the_log() {
    let directory = test_directory("incompatible-staged-snapshot");
    let (_, mut snapshots) = prepared_directory(&directory);
    stage_snapshot(&mut snapshots);
    drop(snapshots);

    rewrite_envelope_version(&directory.join("snapshots/pending.snapshot-transfer"), 2);
    append_to_log(&directory, &[0, 0]);
    let before = directory_contents(&directory);

    assert!(matches!(
        FileRaftNodeStores::open_repairing_uncommitted_log_tail(&directory),
        Err(OpenFileRaftNodeStoresError::Snapshot(
            OpenRaftSnapshotStoreError::PendingTransfer(
                DecodePendingSnapshotTransferError::UnsupportedVersion(2)
            )
        ))
    ));
    assert_eq!(directory_contents(&directory), before);
    fs::remove_dir_all(directory).expect("test directory removes");
}

#[test]
fn incompatible_log_refuses_before_discarding_staging_or_repairing_earlier_frames() {
    let directory = test_directory("incompatible-log-staging");
    let (log, mut snapshots) = prepared_directory(&directory);
    stage_snapshot(&mut snapshots);
    drop((log, snapshots));

    let short_body = directory.join("snapshots/pending.snapshot-transfer.body");
    fs::write(short_body, b"").expect("model an interrupted staging update");
    let mut corrupt = framed_entry(2);
    *corrupt.last_mut().expect("entry checksum has bytes") ^= 1;
    append_to_log(&directory, &corrupt);
    let mut unsupported = framed_entry(3);
    unsupported[8] = 2;
    // This future entry has a recognizable version prefix but its body
    // publication was interrupted.
    append_to_log(&directory, &unsupported[..9]);
    let before = directory_contents(&directory);

    assert!(matches!(
        FileRaftNodeStores::open_repairing_uncommitted_log_tail(&directory),
        Err(OpenFileRaftNodeStoresError::Log(
            OpenRaftLogSegmentError::Replay(RaftLogReplayError::CorruptEntry {
                source: DecodeRaftLogEntryError::UnsupportedVersion(2),
                ..
            })
        ))
    ));
    assert_eq!(directory_contents(&directory), before);
    fs::remove_dir_all(directory).expect("test directory removes");
}

fn prepared_directory(directory: &Path) -> (FileRaftLogSegment, FileRaftSnapshotStore) {
    fs::create_dir_all(directory).expect("replica directory creates");
    let (mut hard, mut log, snapshots) = FileRaftNodeStores::open(directory)
        .expect("node stores open")
        .into_parts();
    log.append_entries(&[PersistedRaftLogEntry::application(
        LogIndex(1),
        Term(1),
        b"committed".to_vec(),
    )])
    .expect("committed entry appends");
    hard.write_hard_state(RaftHardState {
        commit_index: LogIndex(1),
        ..RaftHardState::default()
    })
    .expect("hard state writes");
    fs::write(
        directory.join("hard-state.tmp"),
        b"abandoned hard-state publication",
    )
    .expect("test retains an abandoned publication");
    (log, snapshots)
}

fn snapshot_fixture() -> (RaftSnapshotMetadata, Vec<u8>) {
    let metadata = RaftSnapshotMetadata::new(
        SnapshotGroupId::new("compatibility-check").expect("valid group id"),
        NodeId(1),
        LogIndex(1),
        Term(1),
        Term(1),
        ApplicationSnapshotMetadata::new(
            ApplicationSnapshotKind::new("test").expect("valid kind"),
            ApplicationSnapshotVersion::new(1).expect("valid version"),
        ),
    )
    .expect("snapshot metadata is valid");
    (metadata, b"test payload".to_vec())
}

fn stage_snapshot(snapshots: &mut FileRaftSnapshotStore) {
    let (metadata, data) = snapshot_fixture();
    let snapshot = RaftSnapshot::new(metadata.clone(), data.len() as u64, crc32(&data));
    snapshots
        .stage_snapshot_chunk(&StagedSnapshotChunk {
            leader_id: NodeId(1),
            transfer_id: snapshot.transfer_id(),
            metadata,
            total_payload_len: snapshot.application_payload_len,
            application_payload_crc32: snapshot.application_payload_crc32,
            offset: 0,
            bytes: data[..1].to_vec(),
            done: false,
        })
        .expect("pending snapshot stages");
}

fn framed_entry(index: u64) -> Vec<u8> {
    let entry = PersistedRaftLogEntry::application(LogIndex(index), Term(1), b"entry".to_vec());
    let envelope = encode_raft_log_entry(&entry).expect("entry encodes");
    let len = u32::try_from(envelope.len()).expect("framed entry length fits in u32");
    let mut frame = len.to_be_bytes().to_vec();
    frame.extend_from_slice(&envelope);
    frame
}

fn append_to_log(directory: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .append(true)
        .open(directory.join("log"))
        .expect("log opens for append")
        .write_all(bytes)
        .expect("bytes appended");
}

fn rewrite_envelope_version(path: &Path, version: u8) {
    let mut bytes = fs::read(path).expect("envelope reads");
    bytes[4] = version;
    let checksum_offset = bytes.len() - 4;
    let checksum = crc32(&bytes[..checksum_offset]);
    bytes[checksum_offset..].copy_from_slice(&checksum.to_be_bytes());
    fs::write(path, bytes).expect("unsupported envelope writes");
}

fn directory_contents(directory: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(directory).expect("test directory reads") {
        let path = entry.expect("directory entry reads").path();
        if path.is_dir() {
            files.extend(directory_contents(&path));
        } else {
            let bytes = fs::read(&path).expect("durable bytes read");
            files.insert(path, bytes);
        }
    }
    files
}
