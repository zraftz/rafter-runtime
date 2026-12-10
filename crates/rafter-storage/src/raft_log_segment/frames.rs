//! Length-framed retained-log encoding and corruption-aware streaming replay.
//!
//! This module owns the outer u32 frame boundary around RFLE entries. It reads
//! one frame at a time and writes replacement logs one frame at a time; logical
//! continuity, file publication, and repair policy live elsewhere.

use std::io::{self, Write};

mod read;

#[cfg(test)]
use crate::encode_raft_log_entry;
use crate::{
    encode_borrowed_raft_log_entry, BorrowedPersistedRaftLogEntry, EncodeRaftLogEntryError,
    PersistedRaftLogEntry,
};

use super::RaftLogReplayError;
pub(super) use read::read_raft_log_frames;
#[cfg(test)]
use read::STREAM_READ_CHUNK_LEN;

const RAFT_LOG_FRAME_HEADER_LEN: usize = 4;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ReplayedRaftLogFrame {
    pub offset: u64,
    pub entry: PersistedRaftLogEntry,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct RaftLogFrameScan {
    pub frames: Vec<ReplayedRaftLogFrame>,
    pub replay_error: Option<(u64, RaftLogReplayError)>,
}

#[derive(Debug)]
pub(super) enum RaftLogFrameReadError {
    Io(io::Error),
    Replay {
        offset: u64,
        source: RaftLogReplayError,
    },
}

#[derive(Debug)]
pub(super) enum WriteRaftLogFramesError {
    Encode(EncodeRaftLogEntryError),
    Io(io::Error),
}

#[cfg(test)]
pub(super) fn append_raft_log_frame(
    output: &mut Vec<u8>,
    entry: &PersistedRaftLogEntry,
) -> Result<(), EncodeRaftLogEntryError> {
    let encoded = encode_raft_log_entry(entry)?;
    append_encoded_frame(output, &encoded)
}

pub(super) fn append_borrowed_raft_log_frame(
    output: &mut Vec<u8>,
    entry: BorrowedPersistedRaftLogEntry<'_>,
) -> Result<(), EncodeRaftLogEntryError> {
    let encoded = encode_borrowed_raft_log_entry(entry)?;
    append_encoded_frame(output, &encoded)
}

fn append_encoded_frame(
    output: &mut Vec<u8>,
    encoded: &[u8],
) -> Result<(), EncodeRaftLogEntryError> {
    let len = encoded_frame_len(encoded)?;
    output.extend_from_slice(&len.to_be_bytes());
    output.extend_from_slice(encoded);
    Ok(())
}

#[cfg(test)]
pub(super) fn append_raft_log_frames(
    output: &mut Vec<u8>,
    entries: &[PersistedRaftLogEntry],
) -> Result<(), EncodeRaftLogEntryError> {
    for entry in entries {
        append_raft_log_frame(output, entry)?;
    }
    Ok(())
}

pub(super) fn write_raft_log_frames(
    output: &mut impl Write,
    entries: &[PersistedRaftLogEntry],
) -> Result<(), WriteRaftLogFramesError> {
    let mut encoded = Vec::new();
    for entry in entries {
        crate::format::v1::log_entry::encode_raft_log_entry_reusing(entry, &mut encoded)
            .map_err(WriteRaftLogFramesError::Encode)?;
        let len = encoded_frame_len(&encoded).map_err(WriteRaftLogFramesError::Encode)?;
        output
            .write_all(&len.to_be_bytes())
            .and_then(|()| output.write_all(&encoded))
            .map_err(WriteRaftLogFramesError::Io)?;
    }
    Ok(())
}

fn encoded_frame_len(encoded: &[u8]) -> Result<u32, EncodeRaftLogEntryError> {
    u32::try_from(encoded.len())
        .map_err(|_| EncodeRaftLogEntryError::PayloadTooLarge { len: encoded.len() })
}

#[cfg(test)]
#[path = "frames_test.rs"]
mod tests;
