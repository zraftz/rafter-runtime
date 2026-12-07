//! Reads length-framed entries and recognizes incompatible envelopes before repair.

use std::io::{self, Read};

use super::{
    RaftLogFrameReadError, RaftLogFrameScan, RaftLogReplayError, ReplayedRaftLogFrame,
    RAFT_LOG_FRAME_HEADER_LEN,
};
use crate::{
    decode_raft_log_entry,
    format::v1::log_entry::{RAFT_LOG_ENTRY_MAGIC, RAFT_LOG_ENTRY_VERSION},
    DecodeRaftLogEntryError,
};

const RAFT_LOG_FRAME_HEADER_LEN_U64: u64 = RAFT_LOG_FRAME_HEADER_LEN as u64;
pub(super) const STREAM_READ_CHUNK_LEN: usize = 64 * 1024;

struct RaftLogFrameReader<R> {
    reader: R,
    offset: u64,
    remaining: u64,
    finished: bool,
}

impl<R: Read> RaftLogFrameReader<R> {
    fn new(reader: R, file_len: u64) -> Self {
        Self {
            reader,
            offset: 0,
            remaining: file_len,
            finished: false,
        }
    }

    fn next_frame(&mut self) -> Result<Option<ReplayedRaftLogFrame>, RaftLogFrameReadError> {
        if self.finished || self.remaining == 0 {
            self.finished = true;
            return Ok(None);
        }

        let frame_offset = self.offset;
        if self.remaining < RAFT_LOG_FRAME_HEADER_LEN_U64 {
            return Err(self.replay_error(
                frame_offset,
                RaftLogReplayError::PartialFrameHeader {
                    offset: diagnostic_usize(frame_offset),
                    remaining: diagnostic_usize(self.remaining),
                },
            ));
        }

        let mut header = [0u8; RAFT_LOG_FRAME_HEADER_LEN];
        let header_bytes =
            read_to_fill(&mut self.reader, &mut header).map_err(RaftLogFrameReadError::Io)?;
        if header_bytes != header.len() {
            return Err(self.replay_error(
                frame_offset,
                RaftLogReplayError::PartialFrameHeader {
                    offset: diagnostic_usize(frame_offset),
                    remaining: header_bytes,
                },
            ));
        }
        self.offset += RAFT_LOG_FRAME_HEADER_LEN_U64;
        self.remaining -= RAFT_LOG_FRAME_HEADER_LEN_U64;

        let encoded_len_u64 = u64::from(u32::from_be_bytes(header));
        if encoded_len_u64 > self.remaining {
            let mut prefix = [0u8; RAFT_LOG_ENTRY_MAGIC.len() + 1];
            if self.remaining >= prefix.len() as u64 {
                let len = read_to_fill(&mut self.reader, &mut prefix)
                    .map_err(RaftLogFrameReadError::Io)?;
                if let Some(source) = unsupported_version(&prefix[..len]) {
                    return Err(
                        self.replay_error(frame_offset, corrupt_entry(frame_offset, source))
                    );
                }
            }
            return Err(self.replay_error(
                frame_offset,
                RaftLogReplayError::PartialEntry {
                    offset: diagnostic_usize(frame_offset),
                    expected: diagnostic_usize(encoded_len_u64),
                    remaining: diagnostic_usize(self.remaining),
                },
            ));
        }
        let Ok(encoded_len) = usize::try_from(encoded_len_u64) else {
            return Err(self.replay_error(
                frame_offset,
                RaftLogReplayError::PartialEntry {
                    offset: diagnostic_usize(frame_offset),
                    expected: usize::MAX,
                    remaining: diagnostic_usize(self.remaining),
                },
            ));
        };

        let encoded =
            read_frame_bytes(&mut self.reader, encoded_len).map_err(RaftLogFrameReadError::Io)?;
        if let Some(source) = unsupported_version(&encoded) {
            return Err(self.replay_error(frame_offset, corrupt_entry(frame_offset, source)));
        }
        if encoded.len() != encoded_len {
            return Err(self.replay_error(
                frame_offset,
                RaftLogReplayError::PartialEntry {
                    offset: diagnostic_usize(frame_offset),
                    expected: encoded_len,
                    remaining: encoded.len(),
                },
            ));
        }

        self.offset += encoded_len_u64;
        self.remaining -= encoded_len_u64;

        let entry =
            decode_raft_log_entry(&encoded).map_err(|source| RaftLogFrameReadError::Replay {
                offset: frame_offset,
                source: corrupt_entry(frame_offset, source),
            })?;

        Ok(Some(ReplayedRaftLogFrame {
            offset: frame_offset,
            entry,
        }))
    }

    fn replay_error(&mut self, offset: u64, source: RaftLogReplayError) -> RaftLogFrameReadError {
        self.finished = true;
        RaftLogFrameReadError::Replay { offset, source }
    }
}

pub(in crate::raft_log_segment) fn read_raft_log_frames(
    reader: impl Read,
    file_len: u64,
) -> Result<RaftLogFrameScan, io::Error> {
    let mut reader = RaftLogFrameReader::new(reader, file_len);
    let mut frames = Vec::new();
    let mut replay_error = None;
    loop {
        match reader.next_frame() {
            Ok(Some(frame)) => {
                if replay_error.is_none() {
                    frames.push(frame);
                }
            }
            Ok(None) => {
                return Ok(RaftLogFrameScan {
                    frames,
                    replay_error,
                })
            }
            Err(RaftLogFrameReadError::Io(error)) => return Err(error),
            Err(RaftLogFrameReadError::Replay { offset, source }) => {
                // A complete corrupt payload leaves later frame boundaries intact.
                // Inspect them before declaring the preceding corruption repairable.
                if source.is_incompatible() {
                    return Ok(RaftLogFrameScan {
                        frames,
                        replay_error: Some((offset, source)),
                    });
                }
                replay_error.get_or_insert((offset, source));
            }
        }
    }
}

fn unsupported_version(encoded: &[u8]) -> Option<DecodeRaftLogEntryError> {
    let version = *encoded.get(RAFT_LOG_ENTRY_MAGIC.len())?;
    (encoded.starts_with(&RAFT_LOG_ENTRY_MAGIC) && version != RAFT_LOG_ENTRY_VERSION)
        .then_some(DecodeRaftLogEntryError::UnsupportedVersion(version))
}

fn corrupt_entry(offset: u64, source: DecodeRaftLogEntryError) -> RaftLogReplayError {
    RaftLogReplayError::CorruptEntry {
        offset: diagnostic_usize(offset),
        source,
    }
}

fn read_frame_bytes(reader: &mut impl Read, len: usize) -> io::Result<Vec<u8>> {
    let mut encoded = vec![0; len];
    let mut filled = 0;
    while filled < len {
        let chunk_end = filled.saturating_add(STREAM_READ_CHUNK_LEN).min(len);
        let read = read_to_fill(reader, &mut encoded[filled..chunk_end])?;
        filled += read;
        if filled < chunk_end {
            encoded.truncate(filled);
            break;
        }
    }
    Ok(encoded)
}

fn read_to_fill(reader: &mut impl Read, output: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < output.len() {
        let read = read_retrying_interrupts(reader, &mut output[filled..])?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    Ok(filled)
}

fn read_retrying_interrupts(reader: &mut impl Read, output: &mut [u8]) -> io::Result<usize> {
    loop {
        match reader.read(output) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            result => return result,
        }
    }
}

fn diagnostic_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}
