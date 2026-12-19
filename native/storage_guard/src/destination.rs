//! Evidence for reusing a previously authorized destination, not a grant or a
//! file capability. Stamps must come from the original trusted task record.
use crate::{identity, open_directory};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::io;
use std::path::{Component, Path, PathBuf};

type DirectoryId = (u64, u64);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stamp<'a> {
    #[serde(borrow)]
    path: Cow<'a, str>,
    // One entry per component, including the root. Only a suffix can be absent.
    chain: Vec<Option<DirectoryId>>,
}

fn denied() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, "unverified destination")
}

/// Record the exact requested path and every existing directory on its route.
/// A missing suffix is recorded without creating anything.
pub fn capture(path: &Path) -> io::Result<String> {
    let mut stamp = Stamp {
        path: Cow::Borrowed(path.to_str().ok_or_else(denied)?),
        chain: Vec::new(),
    };
    walk(path, |entry| {
        stamp.chain.push(entry);
        Ok(())
    })?;
    serde_json::to_string(&stamp).map_err(io::Error::other)
}

/// Require the original path and objects. Newly present components must also
/// open as real directories; they do not become new grants.
pub fn verify(path: &Path, stamp: &str) -> io::Result<()> {
    let original: Stamp<'_> = serde_json::from_str(stamp).map_err(|_| denied())?;
    if path.to_str() != Some(original.path.as_ref())
        || !matches!(original.chain.first(), Some(Some(_)))
    {
        return Err(denied());
    }
    verify_chain(path, &original.chain)
}

/// Relocate an iOS Documents stamp only after the caller has matched both
/// sandbox paths. A container rename must preserve the entire physical chain,
/// including Documents itself. Never capture a replacement or fill a missing
/// suffix that happened to materialize after task creation.
pub fn relocate_documents(
    old: &Path,
    new: &Path,
    documents: &Path,
    stamp: &str,
) -> io::Result<String> {
    let original: Stamp<'_> = serde_json::from_str(stamp).map_err(|_| denied())?;
    let suffix = new.strip_prefix(documents).map_err(|_| denied())?;
    if old.to_str() != Some(original.path.as_ref())
        || !old.is_absolute()
        || !documents.ends_with("Documents")
        || !old.ends_with(Path::new("Documents").join(suffix))
    {
        return Err(denied());
    }
    #[cfg(target_vendor = "apple")]
    let old = system_path(old)?;
    let depth = old.components().count();
    if original.chain.len() != depth
        || !matches!(original.chain.first(), Some(Some(_)))
        || !matches!(
            original.chain.iter().rev().nth(suffix.components().count()),
            Some(Some(_))
        )
    {
        return Err(denied());
    }
    verify_chain(new, &original.chain)?;
    serde_json::to_string(&Stamp {
        path: Cow::Borrowed(new.to_str().ok_or_else(denied)?),
        chain: original.chain,
    })
    .map_err(io::Error::other)
}

fn verify_chain(path: &Path, chain: &[Option<DirectoryId>]) -> io::Result<()> {
    let mut entries = chain.iter().copied();
    let mut in_suffix = false;
    walk(path, |current| {
        match entries.next() {
            Some(None) => in_suffix = true,
            Some(expected) if !in_suffix && current == expected => {}
            _ => return Err(denied()),
        }
        Ok(())
    })?;
    if entries.next().is_some() {
        return Err(denied());
    }
    Ok(())
}

fn walk(
    path: &Path,
    mut visit: impl FnMut(Option<DirectoryId>) -> io::Result<()>,
) -> io::Result<()> {
    if !path.is_absolute() {
        return Err(denied());
    }
    #[cfg(target_vendor = "apple")]
    let path = system_path(path)?;
    let mut dir = PathBuf::new();
    let mut missing = false;
    for component in path.components() {
        match component {
            #[cfg(windows)]
            Component::Prefix(prefix)
                if matches!(
                    prefix.kind(),
                    std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)
                ) =>
            {
                dir.push(prefix.as_os_str());
                continue;
            }
            #[cfg(windows)]
            Component::Normal(name) if name.as_encoded_bytes().contains(&b':') => {
                return Err(denied());
            }
            Component::RootDir | Component::Normal(_) => {}
            _ => return Err(denied()),
        }
        if missing {
            visit(None)?;
            continue;
        }
        dir.push(component.as_os_str());
        let entry = existing_directory(&dir)?;
        if entry.is_none() {
            if component == Component::RootDir {
                return Err(denied());
            }
            missing = true;
        }
        visit(entry)?;
    }
    Ok(())
}

// Apple's system aliases are the only links allowed. Check their exact target
// and walk the physical route from /, including /private itself.
#[cfg(target_vendor = "apple")]
fn system_path(path: &Path) -> io::Result<Cow<'_, Path>> {
    for (alias, physical) in [
        ("/var", "/private/var"),
        ("/tmp", "/private/tmp"),
        ("/etc", "/private/etc"),
    ] {
        if let Ok(suffix) = path.strip_prefix(alias) {
            if Path::new("/").join(std::fs::read_link(alias)?) != Path::new(physical) {
                return Err(denied());
            }
            return Ok(Cow::Owned(Path::new(physical).join(suffix)));
        }
    }
    Ok(Cow::Borrowed(path))
}

/// Shared no-follow probe. Product scopes additionally enforce their own
/// canonical spelling, volume and lease checks.
pub(crate) fn existing_directory(path: &Path) -> io::Result<Option<DirectoryId>> {
    match open_directory(path) {
        Ok(file) => identity(&file).map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            // A dangling link must never be mistaken for a missing component.
            match path.symlink_metadata() {
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error),
                Ok(_) => Err(denied()),
            }
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[cfg(unix)]
    #[test]
    fn relocation_keeps_original_objects_and_missing_suffix() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let old = tmp.path().join("old");
        let new = tmp.path().join("new");
        let original = old.join("Documents/media/next");
        fs::create_dir_all(original.parent().unwrap())?;
        let stamp = capture(&original)?;
        fs::rename(&old, &new)?;
        let docs = new.join("Documents");
        let moved = docs.join("media/next");
        fs::create_dir(&moved)?;
        let relocated = relocate_documents(&original, &moved, &docs, &stamp)?;
        verify(&moved, &relocated)?;
        fs::remove_dir(&moved)?;
        verify(&moved, &relocated)?;
        assert!(relocate_documents(&original, &docs.join("media/other"), &docs, &stamp).is_err());
        fs::rename(docs.join("media"), docs.join("saved"))?;
        fs::create_dir(docs.join("media"))?;
        assert!(relocate_documents(&original, &moved, &docs, &stamp).is_err());
        Ok(())
    }

    #[test]
    fn replacement_of_leaf_or_ancestor_invalidates_evidence() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let parent = tmp.path().join("parent");
        let leaf = parent.join("leaf");
        fs::create_dir_all(&leaf)?;
        let stamp = capture(&leaf)?;
        verify(&leaf, &stamp)?;
        let saved = tmp.path().join("saved");
        fs::rename(&parent, &saved)?;
        fs::create_dir(&parent)?;
        fs::rename(saved.join("leaf"), &leaf)?;
        // Even the same leaf object is insufficient under a new parent.
        assert!(verify(&leaf, &stamp).is_err());
        let stamp = capture(&leaf)?;
        fs::rename(&leaf, saved.join("leaf"))?;
        assert!(verify(&leaf, &stamp).is_err());
        fs::create_dir(&leaf)?;
        assert!(verify(&leaf, &stamp).is_err());
        Ok(())
    }

    #[test]
    fn missing_suffix_may_materialize_only_at_the_recorded_path() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let parent = tmp.path().join("new");
        let leaf = parent.join("downloads");
        let stamp = capture(&leaf)?;
        assert!(!parent.try_exists()?);
        verify(&leaf, &stamp)?;
        assert!(verify(&parent.join("other"), &stamp).is_err());
        fs::create_dir(&parent)?;
        verify(&leaf, &stamp)?;
        fs::write(&leaf, b"not a directory")?;
        assert!(verify(&leaf, &stamp).is_err());
        fs::remove_file(&leaf)?;
        fs::create_dir(&leaf)?;
        verify(&leaf, &stamp)
    }

    #[test]
    fn rejects_relative_traversal_and_missing_or_truncated_evidence() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let leaf = tmp.path().join("missing");
        assert!(capture(Path::new("relative")).is_err());
        assert!(capture(&leaf.join("../outside")).is_err());
        assert!(verify(&leaf, "").is_err());
        let mut stamp: serde_json::Value = serde_json::from_str(&capture(&leaf)?)?;
        let chain = stamp["chain"].as_array_mut().unwrap();
        chain.pop().unwrap();
        assert!(verify(&leaf, &stamp.to_string()).is_err());
        stamp["chain"] = serde_json::json!([]);
        assert!(verify(&leaf, &stamp.to_string()).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn rejects_links_in_new_suffix_even_when_dangling() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let link = tmp.path().join("new");
        let leaf = link.join("downloads");
        let stamp = capture(&leaf)?;
        let target = tmp.path().join("target");
        std::os::unix::fs::symlink(&target, &link)?;
        assert!(verify(&leaf, &stamp).is_err());
        assert!(capture(&leaf).is_err());
        fs::create_dir_all(target.join("downloads"))?;
        assert!(verify(&leaf, &stamp).is_err());
        assert!(capture(&leaf).is_err());
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_drive_root_is_not_drive_relative() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let canonical = tmp.path().canonicalize()?;
        let leaf = canonical.join("downloads");
        let stamp = capture(&leaf)?;
        fs::create_dir(&leaf)?;
        verify(&leaf, &stamp)?;
        assert!(capture(Path::new(r"C:downloads")).is_err());
        assert!(capture(Path::new(r"\downloads")).is_err());
        assert!(capture(&leaf.join("sub:stream")).is_err());
        Ok(())
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn apple_alias_keeps_its_original_spelling() -> io::Result<()> {
        let alias = Path::new("/var");
        let stamp = capture(alias)?;
        verify(alias, &stamp)?;
        assert!(verify(Path::new("/private/var"), &stamp).is_err());
        Ok(())
    }
}
