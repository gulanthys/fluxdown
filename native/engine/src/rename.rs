//! Same-directory moves: never replace a competing name, including on rollback.
use std::fs::File;
use std::io;
use std::path::Path;

pub(crate) fn sync_parent(path: &Path) -> io::Result<()> {
    let dir = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    #[cfg(unix)]
    return fluxdown_storage_guard::open_directory(dir)?.sync_all();
    #[cfg(windows)]
    return crate::bt_durability::sync_dir(dir);
    #[cfg(not(any(unix, windows)))]
    {
        let _ = dir;
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Keep both actual NTFS directories open without delete sharing. Volume
/// serial numbers in the journal alone do not prove a common volume.
#[cfg(windows)]
pub(crate) fn pin_parents(
    src: &Path,
    dst: &Path,
    expected: [(u64, u64); 2],
) -> io::Result<(File, Option<File>)> {
    use crate::bt_durability::{pin_stage_parent, require_same_volume};
    use fluxdown_storage_guard::identity;

    let left = src.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let right = dst.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let first = pin_stage_parent(left)?;
    let second = (left != right)
        .then(|| pin_stage_parent(right))
        .transpose()?;
    let id = identity(&first)?;
    let other = match &second {
        Some(dir) => {
            require_same_volume(&first, dir)?;
            identity(dir)?
        }
        None => id,
    };
    if [id, other] != expected {
        return Err(io::Error::other("publication parents changed"));
    }
    Ok((first, second))
}

pub(crate) fn open_regular(path: &Path) -> io::Result<File> {
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let _directory = fluxdown_storage_guard::open_directory(if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    })?;
    if !path.symlink_metadata()?.is_file() {
        return Err(io::Error::other("rename requires a regular file"));
    }
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;
        options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::other("rename source is not a regular file"));
    }
    Ok(file)
}

// std::fs::rename replaces existing files. A create_new placeholder followed
// by rename is also replaceable; hard links are not supported on all volumes.
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
pub(crate) fn exclusive(from: &Path, to: &Path) -> io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt as _;
    let from = CString::new(from.as_os_str().as_bytes())?;
    let to = CString::new(to.as_os_str().as_bytes())?;
    #[cfg(target_vendor = "apple")]
    // SAFETY: both paths are live, NUL-terminated C strings for this synchronous call.
    let result = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    #[cfg(any(target_os = "linux", target_os = "android"))]
    // SAFETY: renameat2 takes two (dirfd, live C path) pairs and an integer flag.
    // The syscall also works on Android levels without a bionic renameat2 symbol.
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(windows)]
pub(crate) fn exclusive(from: &Path, to: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt as _;
    use windows_sys::Win32::Storage::FileSystem::MoveFileExW;
    let wide = |path: &Path| -> io::Result<Vec<u16>> {
        let mut units: Vec<_> = path.as_os_str().encode_wide().collect();
        if units.contains(&0) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        units.push(0);
        Ok(units)
    };
    let (from, to) = (wide(from)?, wide(to)?);
    // SAFETY: both UTF-16 buffers are live and terminated; flags exclude replacement.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), 0) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(any(
    windows,
    target_vendor = "apple",
    target_os = "linux",
    target_os = "android"
)))]
pub(crate) fn exclusive(_from: &Path, _to: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}
