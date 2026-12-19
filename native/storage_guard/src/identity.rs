use std::fs::{File, Metadata, OpenOptions};
use std::io;
use std::path::Path;

/// Volume and object numbers from the open handle, not a second path lookup.
/// They identify a live object; they are not a version or proof of ownership.
///
/// ```no_run
/// let f = std::fs::File::open("input")?;
/// let id = fluxdown_storage_guard::identity;
/// assert_eq!(id(&f)?, id(&f.try_clone()?)?);
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn identity(file: &File) -> io::Result<(u64, u64)> {
    Ok(inspect(file)?.0)
}

#[cfg(unix)]
fn inspect(file: &File) -> io::Result<((u64, u64), u64)> {
    use std::os::unix::fs::MetadataExt as _;
    let meta = file.metadata()?;
    Ok(((meta.dev(), meta.ino()), meta.nlink()))
}

#[cfg(windows)]
fn inspect(file: &File) -> io::Result<((u64, u64), u64)> {
    use std::os::windows::io::AsRawHandle as _;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };
    let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
    // SAFETY: file owns the live handle; the output has the exact ABI size and alignment.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle() as _, info.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful query initialized the complete structure.
    let info = unsafe { info.assume_init() };
    let index = (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow);
    Ok((
        (u64::from(info.dwVolumeSerialNumber), index),
        u64::from(info.nNumberOfLinks),
    ))
}

#[cfg(not(any(unix, windows)))]
fn inspect(_: &File) -> io::Result<((u64, u64), u64)> {
    Err(io::ErrorKind::Unsupported.into())
}

fn regular(meta: &Metadata) -> io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other("reparse point in guarded file"));
        }
    }
    if !meta.is_file() {
        return Err(io::Error::other("expected a regular file"));
    }
    Ok(())
}

/// Open a directory itself, not a redirection at its final name.
///
/// ```no_run
/// let dir = fluxdown_storage_guard::open_directory(std::path::Path::new("state"))?;
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn open_directory(path: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        };
        options
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let directory = options.open(path)?;
    let meta = directory.metadata()?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt as _;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other("reparse point in guarded directory"));
        }
    }
    if !meta.is_dir() {
        return Err(io::Error::other("expected a directory"));
    }
    Ok(directory)
}

pub(crate) fn open_leaf(path: &Path, create: bool) -> io::Result<File> {
    open_file(path, create, create)
}

pub(crate) fn open_existing_lock(path: &Path) -> io::Result<File> {
    open_file(path, false, true)
}

fn open_file(path: &Path, create: bool, writable: bool) -> io::Result<File> {
    match path.symlink_metadata() {
        Ok(meta) => regular(&meta)?,
        Err(error) if create && error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(writable)
        .create(create)
        .truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE,
        };
        options
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE);
    }
    let file = options.open(path)?;
    regular(&file.metadata()?)?;
    single_identity(&file)?;
    Ok(file)
}

/// Return the handle identity only while the object has exactly one directory link.
/// This does not establish which name owns that link or prevent later changes.
///
/// ```no_run
/// let file = std::fs::File::open("partial")?;
/// let id = fluxdown_storage_guard::single_identity(&file)?;
/// assert_eq!(id, fluxdown_storage_guard::identity(&file)?);
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn single_identity(file: &File) -> io::Result<(u64, u64)> {
    let (id, links) = inspect(file)?;
    if links != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "guarded file is unlinked or has aliases",
        ));
    }
    Ok(id)
}
