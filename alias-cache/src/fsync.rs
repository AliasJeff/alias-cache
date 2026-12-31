//! Making a rename last.

use std::io;
use std::path::Path;

/// Flush the directory that holds `path`: a file renamed into place is only
/// there after a power cut once its directory is on disk too.
pub(crate) fn sync_parent(path: &Path) -> io::Result<()> {
    match path.parent() {
        Some(parent) => open_directory(parent)?.sync_all(),
        None => Ok(()),
    }
}

#[cfg(not(windows))]
fn open_directory(path: &Path) -> io::Result<std::fs::File> {
    std::fs::File::open(path)
}

/// Windows opens a directory only when asked to by this flag, and flushes
/// only what was opened for writing.
#[cfg(windows)]
fn open_directory(path: &Path) -> io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}
