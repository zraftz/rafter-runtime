//! A single-voter example of persistent application progress and snapshot recovery.

use std::{
    error::Error,
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

use rafter::{
    ApplicationSnapshotKind, ApplicationSnapshotMetadata, ApplicationSnapshotVersion, Input,
    LogIndex, NodeConfig, NodeId, Output, RaftSnapshot, RaftSnapshotMetadata, ReadId,
    SnapshotChunkRequest, SnapshotChunkSource, SnapshotGroupId,
};
use rafter_runtime::DurableRaftNode;
use rafter_storage::{
    FileRaftHardStateStore, FileRaftLogSegment, FileRaftNodeStores, FileRaftSnapshotStore,
    PersistedRaftSnapshot,
};

type Node = DurableRaftNode<FileRaftHardStateStore, FileRaftLogSegment, FileRaftSnapshotStore>;
type ExampleResult<T> = Result<T, Box<dyn Error>>;
const GROUP: &str = "persistent-counter";
const KIND: &str = "counter";
const FORMAT_VERSION: u16 = 1;
const STATE_BYTES: usize = 16;
const SNAPSHOT_BYTES: u32 = 16;
const ELECTION_TICKS: u64 = 3;

#[derive(Clone, Copy, Default)]
struct Counter {
    applied: LogIndex,
    value: u64,
}

impl Counter {
    fn load(path: &Path) -> io::Result<Self> {
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(error),
        };
        let mut bytes = Vec::new();
        Read::by_ref(&mut file)
            .take(u64::from(SNAPSHOT_BYTES) + 1)
            .read_to_end(&mut bytes)?;
        let state = Self::decode(&bytes)?;
        file.sync_all()?;
        sync_parent(path)?;
        Ok(state)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != STATE_BYTES {
            return Err(invalid("invalid counter state length"));
        }
        Ok(Self {
            applied: LogIndex(decode_u64(&bytes[..8])?),
            value: decode_u64(&bytes[8..])?,
        })
    }

    fn encode(self) -> [u8; STATE_BYTES] {
        let mut bytes = [0; STATE_BYTES];
        bytes[..8].copy_from_slice(&self.applied.0.to_be_bytes());
        bytes[8..].copy_from_slice(&self.value.to_be_bytes());
        bytes
    }

    fn store(self, path: &Path) -> io::Result<()> {
        // A replacement publishes the value and applied floor together.
        let temporary = path.with_extension("tmp");
        let mut file = File::create(&temporary)?;
        file.write_all(&self.encode())?;
        file.sync_all()?;
        fs::rename(temporary, path)?;
        sync_parent(path)
    }

    fn restore(&mut self, node: &Node, snapshot: &RaftSnapshot, path: &Path) -> io::Result<()> {
        if snapshot.metadata.group_id.as_str() != GROUP
            || snapshot.metadata.application.kind.as_str() != KIND
            || snapshot.metadata.application.version.get() != FORMAT_VERSION
            || snapshot.application_payload_len != u64::from(SNAPSHOT_BYTES)
        {
            return Err(invalid("unexpected counter snapshot schema"));
        }
        let bytes = node
            .snapshot_store()
            .snapshot_chunk(SnapshotChunkRequest {
                transfer_id: snapshot.transfer_id(),
                metadata: &snapshot.metadata,
                total_payload_len: snapshot.application_payload_len,
                application_payload_crc32: snapshot.application_payload_crc32,
                offset: 0,
                len: SNAPSHOT_BYTES,
            })
            .ok_or_else(|| invalid("counter snapshot payload is unavailable"))?;
        let restored = Self::decode(&bytes)?;
        if restored.applied != snapshot.metadata.last_included_index {
            return Err(invalid("counter snapshot has the wrong applied index"));
        }
        restored.store(path)?;
        *self = restored;
        Ok(())
    }

    fn apply(&mut self, node: &Node, outputs: Vec<Output>, path: &Path) -> io::Result<()> {
        for output in outputs {
            match output {
                Output::ApplySnapshot { snapshot } => self.restore(node, &snapshot, path)?,
                Output::Apply { index, payload, .. } => {
                    if index <= self.applied {
                        return Err(invalid("counter apply index did not advance"));
                    }
                    let next = Self {
                        applied: index,
                        value: self
                            .value
                            .checked_add(decode_u64(payload.as_slice())?)
                            .ok_or_else(|| invalid("counter overflow"))?,
                    };
                    next.store(path)?;
                    *self = next;
                }
                _ => {}
            }
        }
        Ok(())
    }
}

fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(
        path.parent()
            .ok_or_else(|| invalid("missing parent directory"))?,
    )?
    .sync_all()
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn decode_u64(bytes: &[u8]) -> io::Result<u64> {
    bytes
        .try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| invalid("expected an eight-byte integer"))
}

#[derive(Clone, Copy)]
enum Checkpoint {
    Resume,
    Rebuild,
}

fn recover(
    directory: &Path,
    path: &Path,
    checkpoint: Checkpoint,
) -> ExampleResult<(Node, Counter)> {
    let config =
        NodeConfig::new(NodeId(1), Vec::new(), ELECTION_TICKS)?.with_election_jitter_ticks(0);
    let (hard_state, log, snapshots) = FileRaftNodeStores::open(directory)?.into_parts();
    let mut counter = match checkpoint {
        Checkpoint::Resume => Counter::load(path)?,
        Checkpoint::Rebuild => Counter::default(),
    };
    let (node, replay) = Node::recover_with_storage_and_snapshot_store_applied_through(
        config,
        hard_state,
        log,
        snapshots,
        counter.applied,
    )?
    .into_parts();

    if let Some(snapshot) = node.snapshot() {
        if counter.applied < snapshot.metadata.last_included_index {
            counter.restore(&node, snapshot, path)?;
        }
    }
    counter.apply(&node, replay, path)?;
    Ok((node, counter))
}

fn elect(node: &mut Node, counter: &mut Counter, path: &Path) -> ExampleResult<()> {
    for _ in 0..ELECTION_TICKS {
        let outputs = node.step(Input::Tick)?;
        counter.apply(node, outputs, path)?;
    }
    Ok(())
}

fn compact(node: &mut Node, counter: Counter) -> ExampleResult<()> {
    let term = node
        .term_at_index(counter.applied)
        .ok_or_else(|| invalid("the application's boundary is missing from Raft"))?;
    let metadata = RaftSnapshotMetadata::new(
        SnapshotGroupId::new(GROUP)?,
        node.id(),
        counter.applied,
        term,
        node.current_term(),
        ApplicationSnapshotMetadata::new(
            ApplicationSnapshotKind::new(KIND)?,
            ApplicationSnapshotVersion::new(FORMAT_VERSION)?,
        ),
    )?;
    node.compact_log_with_snapshot(PersistedRaftSnapshot {
        metadata,
        application_payload: counter.encode().to_vec(),
    })?;
    Ok(())
}

fn run() -> ExampleResult<()> {
    let directory = std::env::args_os()
        .nth(1)
        .map(PathBuf::from)
        .ok_or_else(|| invalid("pass a directory for the counter replica"))?;
    let path = directory.join("counter.state");
    let (mut node, mut counter) = recover(&directory, &path, Checkpoint::Resume)?;
    elect(&mut node, &mut counter, &path)?;

    let outputs = node.step(Input::ClientProposal {
        payload: 1_u64.to_be_bytes().to_vec(),
    })?;
    counter.apply(&node, outputs, &path)?;
    compact(&mut node, counter)?;

    // Simulate stopping after Raft persists a second command and before
    // the application processes its output. No success is returned here.
    let _unapplied = node.step(Input::ClientProposal {
        payload: 2_u64.to_be_bytes().to_vec(),
    })?;
    drop(node);

    // Exercise a rebuild from the durable snapshot and committed suffix.
    // An ordinary restart resumes from the existing application checkpoint.
    let (mut node, mut rebuilt) = recover(&directory, &path, Checkpoint::Rebuild)?;
    elect(&mut node, &mut rebuilt, &path)?;
    let outputs = node.step(Input::ReadIndex { read_id: ReadId(1) })?;
    let barrier = outputs
        .iter()
        .find_map(|output| match output {
            Output::ReadIndexGranted {
                read_id: ReadId(1),
                read_index,
            } => Some(*read_index),
            _ => None,
        })
        .ok_or_else(|| invalid("the read barrier did not complete"))?;
    rebuilt.apply(&node, outputs, &path)?;
    if rebuilt.applied < node.committed_application_index_through(barrier) {
        return Err(invalid("application has not durably reached the read barrier").into());
    }

    let message = format!(
        "Recovered counter {} through index {}\n",
        rebuilt.value, rebuilt.applied
    );
    io::stdout().lock().write_all(message.as_bytes())?;
    Ok(())
}

fn main() -> ExampleResult<()> {
    run()
}
