//! Windows publication and recovery for the directory store. Flush the
//! contents first, then move the staging name with write-through and no
//! replacement. Recovery deletes through the handle whose identity it checked.

#![allow(unsafe_code)]

use crate::series::{Error, Result};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::windows::{ffi::OsStrExt, fs::OpenOptionsExt, io::AsRawHandle};
use std::path::Path;
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, DELETE, FILE_ATTRIBUTE_REPARSE_POINT, FILE_DISPOSITION_INFO,
    FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FileDispositionInfo, GetDiskFreeSpaceExW,
    GetFileInformationByHandle, MOVEFILE_WRITE_THROUGH, MoveFileExW, SetFileInformationByHandle,
};

/// Reject embedded NULs before passing a path to a Win32 function.
fn wide(path: &Path) -> Result<Vec<u16>> {
    let mut name: Vec<_> = path.as_os_str().encode_wide().collect();
    if name.contains(&0) {
        return Err(Error::Invalid("NUL in store path".into()));
    }
    name.push(0);
    Ok(name)
}

/// Do not allow cross-volume copies or overwrite a racing destination.
pub(super) fn publish(from: &Path, to: &Path) -> Result<()> {
    let from = wide(from)?;
    let to = wide(to)?;
    // SAFETY: Both buffers are terminated and live until the call returns.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), MOVEFILE_WRITE_THROUGH) } == 0 {
        return Err(Error::backend(io::Error::last_os_error()));
    }
    Ok(())
}

/// Respect the calling user's quota, including for a mounted staging volume.
pub(super) fn available(path: &Path) -> Result<u64> {
    let name = wide(path)?;
    let mut bytes = 0;
    // SAFETY: The path is terminated, the output is writable, and both
    // optional totals are omitted.
    if unsafe {
        GetDiskFreeSpaceExW(
            name.as_ptr(),
            &mut bytes,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(Error::backend(io::Error::last_os_error()));
    }
    Ok(bytes)
}

/// A replacement can inherit a recently deleted file's creation time on
/// NTFS. Also compare the volume and file index, stable across the rename.
pub(super) fn identity(file: &File) -> Result<String> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: The borrowed file keeps the handle live and info is writable.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(Error::backend(io::Error::last_os_error()));
    }
    if info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(Error::Invalid("unexpected segment reparse point".into()));
    }
    Ok(format!(
        "win:{}:{:08x}{:08x}:{:08x}{:08x}",
        info.dwVolumeSerialNumber,
        info.nFileIndexHigh,
        info.nFileIndexLow,
        info.ftCreationTime.dwHighDateTime,
        info.ftCreationTime.dwLowDateTime
    ))
}

/// Open the leaf itself. A replacement after this open cannot redirect
/// deletion to another file, even if the old name is reused immediately.
pub(super) fn open_leaf(path: &Path, delete: bool) -> Result<Option<File>> {
    let access = FILE_READ_ATTRIBUTES | if delete { DELETE } else { 0 };
    match OpenOptions::new()
        .access_mode(access)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)
    {
        Ok(file) => Ok(Some(file)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::backend(e)),
    }
}

/// Mark only the checked file for deletion when the last handle closes.
pub(super) fn unlink(path: &Path, token: &str) -> Result<()> {
    let Some(file) = open_leaf(path, true)? else {
        return Ok(());
    };
    if identity(&file)? != token {
        return Ok(());
    }
    let disposition = FILE_DISPOSITION_INFO { DeleteFile: true };
    // SAFETY: The live handle has DELETE access. The structure and its
    // byte count match FileDispositionInfo for the duration of the call.
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfo,
            std::ptr::from_ref(&disposition).cast(),
            std::mem::size_of_val(&disposition) as u32,
        )
    } == 0
    {
        return Err(Error::backend(io::Error::last_os_error()));
    }
    Ok(())
}

#[test]
fn publication_never_overwrites_a_racing_destination() {
    let parent = tempfile::tempdir().unwrap();
    let staged = parent.path().join("staged");
    let dest = parent.path().join("published");
    std::fs::write(&staged, b"staged").unwrap();
    std::fs::write(&dest, b"other").unwrap();
    assert!(publish(&staged, &dest).is_err());
    assert_eq!(std::fs::read(dest).unwrap(), b"other");
    assert_eq!(std::fs::read(staged).unwrap(), b"staged");
}
