//! Checks the directory format before either file bundle can recover data.

use std::{
    fs::File,
    io::{self, Read},
    path::Path,
};

use super::{io_error, OpenFileRaftNodeStoresError};
use crate::file_store_ownership::{
    acquire_file_store_ownership, AcquireFileStoreOwnershipError, SharedFileStoreOwnership,
};

pub(super) const REQUIRED_STORAGE_FORMAT_FILE: &str = "required-storage-format";
const V1_STORAGE_DECLARATION: &[u8] = b"1\n";

pub(crate) fn acquire_compatible_file_store_ownership(
    directory: &Path,
) -> Result<SharedFileStoreOwnership, OpenFileRaftNodeStoresError> {
    // Existing incompatible directories can be refused without creating a
    // lock file. Repeat under ownership to close the race with format changes.
    check_required_storage_format(directory)?;
    let ownership = acquire_file_store_ownership(directory).map_err(ownership_error)?;
    check_required_storage_format(directory)?;
    Ok(ownership)
}

fn check_required_storage_format(directory: &Path) -> Result<(), OpenFileRaftNodeStoresError> {
    let path = directory.join(REQUIRED_STORAGE_FORMAT_FILE);
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io_error("open required storage format", &path, error)),
    };
    // One extra byte is sufficient to detect a declaration with trailing data.
    let mut declaration = Vec::with_capacity(V1_STORAGE_DECLARATION.len() + 1);
    file.take((V1_STORAGE_DECLARATION.len() + 1) as u64)
        .read_to_end(&mut declaration)
        .map_err(|error| io_error("read required storage format", &path, error))?;
    if declaration == V1_STORAGE_DECLARATION {
        Ok(())
    } else {
        Err(io_error(
            "check required storage format",
            &path,
            io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported or malformed required storage format (expected version 1)",
            ),
        ))
    }
}

fn ownership_error(error: AcquireFileStoreOwnershipError) -> OpenFileRaftNodeStoresError {
    match error {
        AcquireFileStoreOwnershipError::AlreadyHeld { directory } => {
            OpenFileRaftNodeStoresError::AlreadyOpen { directory }
        }
        AcquireFileStoreOwnershipError::Io {
            operation,
            path,
            source,
        } => OpenFileRaftNodeStoresError::Io {
            operation,
            path,
            source,
        },
    }
}
