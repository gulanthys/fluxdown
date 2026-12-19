use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use fluxdown_storage_guard::{identity, open_directory};

use super::land;
use crate::file_hash::PersistentFileVersion;

const ORIGINAL: &[u8] = b"payload";
const FOREIGN: &[u8] = b"another";

#[test]
fn installation_replays_each_decision_without_consuming_foreign_versions() -> io::Result<()> {
    for committed in [false, true] {
        let file = Delivery::new()?;
        let backup = file.dst.with_file_name("saved");
        fs::write(&file.dst, FOREIGN)?;
        let old = version(&file.dst)?;
        let apply = |decision| {
            super::install_durable(
                &file.src,
                &file.dst,
                &backup,
                file.parents,
                &file.expected,
                Some(&old),
                decision,
            )
        };
        #[cfg(windows)]
        if let Err(error) =
            crate::bt_durability::WindowsVolumeBarrier::open(file.dst.parent().unwrap())
        {
            if error.kind() != io::ErrorKind::PermissionDenied {
                return Err(error);
            }
            assert_eq!(
                apply(None).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert_eq!(fs::read(&file.src)?, ORIGINAL);
            assert_eq!(fs::read(&file.dst)?, FOREIGN);
            assert!(!backup.try_exists()?);
            // A prior authorized installation may still need rollback after
            // restarting without elevation. Neither inverse move is an unlink.
            super::move_durable(&file.dst, &backup, [file.parents[1]; 2], &old)?;
            file.deliver()?;
            if committed {
                assert_eq!(
                    apply(Some(true)).unwrap_err().kind(),
                    io::ErrorKind::PermissionDenied
                );
                assert_eq!(fs::read(&backup)?, FOREIGN);
                assert_eq!(fs::read(&file.dst)?, ORIGINAL);
                continue;
            }
        } else {
            apply(None)?;
        }
        #[cfg(not(windows))]
        apply(None)?;
        assert_eq!(fs::read(&backup)?, FOREIGN);
        apply(Some(committed))?;
        apply(Some(committed))?;
        assert!(!backup.try_exists()?);
        if committed {
            assert_eq!(fs::read(&file.dst)?, ORIGINAL);
            assert!(!file.src.try_exists()?);
        } else {
            assert_eq!(fs::read(&file.src)?, ORIGINAL);
            assert_eq!(fs::read(&file.dst)?, FOREIGN);
        }
        fs::rename(&file.dst, file.dst.with_file_name("displaced"))?;
        fs::write(&file.dst, b"unknown")?;
        assert!(apply(Some(committed)).is_err());
        assert_eq!(fs::read(&file.dst)?, b"unknown");
    }
    Ok(())
}

impl super::Member for Delivery {
    fn place(&self) -> io::Result<()> {
        self.deliver().map(|_| ())
    }

    fn verify_destination(&self) -> io::Result<()> {
        if !self.expected.same_after_rename(&version(&self.dst)?) {
            return Err(io::Error::other("group member changed"));
        }
        Ok(())
    }

    fn restore(&self) -> io::Result<()> {
        if !self.src.try_exists()? {
            self.verify_destination()?;
            let [left, right] = self.parents;
            land(&self.dst, &self.src, [right, left], &version(&self.dst)?)?;
        }
        Ok(())
    }
}

#[test]
fn partial_group_rolls_back_without_claiming_the_second_destination() -> io::Result<()> {
    let video = Delivery::new()?;
    let audio = Delivery::new()?;
    fs::write(&audio.dst, FOREIGN)?;
    let apply = |decision| {
        super::group(
            &video,
            Some(&audio),
            decision,
            || Ok(()),
            || Err(io::Error::other("cannot retire an uncommitted group")),
        )
    };
    assert!(apply(None).is_err());
    assert_eq!(fs::read(&video.dst)?, ORIGINAL);
    apply(Some(false))?;
    apply(Some(false))?;
    assert_eq!(fs::read(&video.src)?, ORIGINAL);
    assert_eq!(fs::read(&audio.src)?, ORIGINAL);
    assert_eq!(fs::read(&audio.dst)?, FOREIGN);
    Ok(())
}

#[test]
fn committed_group_rechecks_companion_before_retiring_inputs() -> io::Result<()> {
    let video = Delivery::new()?;
    let audio = Delivery::new()?;
    let raw = video.src.with_file_name("raw");
    fs::write(&raw, ORIGINAL)?;
    let apply = |decision| {
        super::group(
            &video,
            Some(&audio),
            decision,
            || File::open(&raw).map(|_| ()),
            || fs::remove_file(&raw),
        )
    };
    apply(None)?;
    fs::write(&audio.dst, FOREIGN)?;
    assert!(apply(Some(true)).is_err());
    assert_eq!(fs::read(&raw)?, ORIGINAL);
    assert_eq!(fs::read(&audio.dst)?, FOREIGN);
    Ok(())
}

fn version(path: &Path) -> io::Result<PersistentFileVersion> {
    PersistentFileVersion::of(&File::open(path)?)
}

struct Delivery {
    root: tempfile::TempDir,
    src: PathBuf,
    dst: PathBuf,
    parents: [(u64, u64); 2],
    expected: PersistentFileVersion,
}

impl Delivery {
    fn new() -> io::Result<Self> {
        let root = tempfile::tempdir()?;
        let staging = root.path().join("staging");
        let output = root.path().join("output");
        fs::create_dir(&staging)?;
        fs::create_dir(&output)?;
        let parents = [
            identity(&open_directory(&staging)?)?,
            identity(&open_directory(&output)?)?,
        ];
        let src = staging.join("partial");
        let dst = output.join("complete");
        fs::write(&src, ORIGINAL)?;
        let expected = version(&src)?;
        Ok(Self {
            root,
            src,
            dst,
            parents,
            expected,
        })
    }

    fn deliver(&self) -> io::Result<PersistentFileVersion> {
        land(&self.src, &self.dst, self.parents, &self.expected)
    }
}

#[test]
fn fresh_installation_replays_without_a_predecessor_or_volume_access() -> io::Result<()> {
    for committed in [true, false] {
        let file = Delivery::new()?;
        let backup = file.dst.with_file_name("saved");
        let apply = |decision| {
            super::install_durable(
                &file.src,
                &file.dst,
                &backup,
                file.parents,
                &file.expected,
                None,
                decision,
            )
        };
        apply(None)?;
        apply(Some(committed))?;
        apply(Some(committed))?;
        let (retained, absent) = if committed {
            (&file.dst, &file.src)
        } else {
            (&file.src, &file.dst)
        };
        assert_eq!(fs::read(retained)?, ORIGINAL);
        assert!(!absent.try_exists()?);
        assert!(!backup.try_exists()?);
    }
    Ok(())
}

#[cfg(windows)]
#[test]
fn committed_replay_rejects_a_reoccupied_stage() -> io::Result<()> {
    let file = Delivery::new()?;
    file.deliver()?;
    fs::write(&file.src, FOREIGN)?;
    super::install_durable(
        &file.src,
        &file.dst,
        &file.dst.with_file_name("saved"),
        file.parents,
        &file.expected,
        None,
        Some(true),
    )
    .expect_err("the old source name was reclaimed");
    assert_eq!(fs::read(&file.src)?, FOREIGN);
    assert_eq!(fs::read(&file.dst)?, ORIGINAL);
    Ok(())
}

#[cfg(windows)]
#[test]
fn publication_requires_writer_handoff_but_allows_a_shared_read_pin() -> io::Result<()> {
    let file = Delivery::new()?;
    let writer = File::options().write(true).open(&file.src)?;
    assert!(super::sync_data(&file.src, &file.expected).is_err());
    assert!(file.deliver().is_err());
    assert!(!file.dst.try_exists()?);
    assert_eq!(fs::read(&file.src)?, ORIGINAL);
    drop(writer);

    let pin = File::open(&file.src)?;
    super::sync_data(&file.src, &file.expected)?;
    let landed = file.deliver()?;
    assert_eq!(PersistentFileVersion::of(&pin)?, landed);
    assert_eq!(fs::read(&file.dst)?, ORIGINAL);
    Ok(())
}

#[test]
fn lost_acknowledgement_replays_the_original_move() -> io::Result<()> {
    let delivery = Delivery::new()?;
    let landed = delivery.deliver()?;
    assert!(!delivery.src.try_exists()?);
    assert!(delivery.expected.same_after_rename(&landed));
    assert_eq!(landed, version(&delivery.dst)?);

    assert_eq!(delivery.deliver()?, landed);
    assert!(!delivery.src.try_exists()?);
    assert_eq!(version(&delivery.dst)?, landed);
    assert_eq!(fs::read(&delivery.dst)?, ORIGINAL);
    Ok(())
}

#[test]
fn a_reoccupied_source_prevents_acknowledging_the_destination() -> io::Result<()> {
    let delivery = Delivery::new()?;
    let landed = delivery.deliver()?;
    fs::write(&delivery.src, FOREIGN)?;
    let replacement = version(&delivery.src)?;
    delivery
        .deliver()
        .expect_err("source name is no longer vacant");
    assert_eq!(version(&delivery.src)?, replacement);
    assert_eq!(version(&delivery.dst)?, landed);
    assert_eq!(fs::read(&delivery.src)?, FOREIGN);
    assert_eq!(fs::read(&delivery.dst)?, ORIGINAL);
    Ok(())
}

#[test]
fn replay_rejects_an_in_place_edit_of_the_landed_file() -> io::Result<()> {
    let delivery = Delivery::new()?;
    let landed = delivery.deliver()?;
    fs::write(&delivery.dst, FOREIGN)?;
    File::options()
        .write(true)
        .open(&delivery.dst)?
        .set_modified(std::time::UNIX_EPOCH)?;
    let edited = version(&delivery.dst)?;
    assert_eq!(edited.len(), landed.len());
    delivery.deliver().expect_err("the landed file was edited");
    assert!(!delivery.src.try_exists()?);
    assert_eq!(version(&delivery.dst)?, edited);
    assert_eq!(fs::read(&delivery.dst)?, FOREIGN);
    Ok(())
}

#[test]
fn a_competing_destination_preserves_both_files() -> io::Result<()> {
    let delivery = Delivery::new()?;
    fs::write(&delivery.dst, FOREIGN)?;
    let competitor = version(&delivery.dst)?;
    delivery
        .deliver()
        .expect_err("must not replace the competing file");
    assert_eq!(version(&delivery.src)?, delivery.expected);
    assert_eq!(version(&delivery.dst)?, competitor);
    assert_eq!(fs::read(&delivery.src)?, ORIGINAL);
    assert_eq!(fs::read(&delivery.dst)?, FOREIGN);
    Ok(())
}

#[test]
fn a_replaced_parent_blocks_the_move_even_with_the_original_source() -> io::Result<()> {
    for replace_source_parent in [true, false] {
        let mut delivery = Delivery::new()?;
        let child = if replace_source_parent {
            &delivery.src
        } else {
            &delivery.dst
        };
        let parent = child.parent().unwrap();
        let detached = delivery.root.path().join("detached");
        fs::rename(parent, &detached)?;
        fs::create_dir(parent)?;
        if replace_source_parent {
            fs::rename(detached.join(child.file_name().unwrap()), child)?;
            // Moving the original back can change ctime. Isolate the stale directory identity.
            delivery.expected = version(child)?;
        }
        delivery.deliver().expect_err("parent identity changed");
        assert_eq!(version(&delivery.src)?, delivery.expected);
        assert_eq!(fs::read(&delivery.src)?, ORIGINAL);
        assert!(!delivery.dst.try_exists()?);
        assert!(fs::read_dir(detached)?.next().is_none());
    }
    Ok(())
}

#[test]
fn the_first_move_requires_even_the_change_time_to_match() -> io::Result<()> {
    let mut delivery = Delivery::new()?;
    // Model a stale receipt without depending on the filesystem clock's resolution.
    match &mut delivery.expected {
        PersistentFileVersion::Unix { changed, .. } => changed.0 ^= 1,
        PersistentFileVersion::Windows { changed, .. } => *changed ^= 1,
    }
    let current = version(&delivery.src)?;
    assert!(delivery.expected.same_after_rename(&current));
    delivery
        .deliver()
        .expect_err("rename tolerance is only valid on replay");
    assert_eq!(version(&delivery.src)?, current);
    assert_eq!(fs::read(&delivery.src)?, ORIGINAL);
    assert!(!delivery.dst.try_exists()?);
    Ok(())
}

#[test]
fn an_extra_link_blocks_both_first_move_and_replay() -> io::Result<()> {
    for replay in [false, true] {
        let mut delivery = Delivery::new()?;
        let (present, absent) = if replay {
            delivery.deliver()?;
            (&delivery.dst, &delivery.src)
        } else {
            (&delivery.src, &delivery.dst)
        };
        let alias = delivery.root.path().join("alias");
        fs::hard_link(present, &alias)?;
        let linked = version(present)?;
        if !replay {
            // A stale version must not be the reason this case is rejected.
            delivery.expected = linked.clone();
        }
        delivery.deliver().expect_err("file has another link");
        assert!(!absent.try_exists()?);
        assert_eq!(version(present)?, linked);
        assert_eq!(version(&alias)?, linked);
        assert_eq!(fs::read(present)?, ORIGINAL);
        assert_eq!(fs::read(alias)?, ORIGINAL);
    }
    Ok(())
}

#[test]
fn same_length_and_mtime_cannot_substitute_for_the_original_file() -> io::Result<()> {
    for replay in [false, true] {
        let delivery = Delivery::new()?;
        let (present, absent) = if replay {
            delivery.deliver()?;
            (&delivery.dst, &delivery.src)
        } else {
            (&delivery.src, &delivery.dst)
        };
        let original = delivery.root.path().join("saved");
        fs::rename(present, &original)?;
        let modified = fs::metadata(&original)?.modified()?;
        fs::write(present, FOREIGN)?;
        File::options()
            .write(true)
            .open(present)?
            .set_modified(modified)?;
        let replacement = version(present)?;
        assert_eq!(replacement.len(), delivery.expected.len());
        assert_eq!(fs::metadata(present)?.modified()?, modified);

        delivery
            .deliver()
            .expect_err("the original object was replaced");
        assert!(!absent.try_exists()?);
        assert_eq!(version(present)?, replacement);
        assert_eq!(fs::read(present)?, FOREIGN);
        assert_eq!(fs::read(original)?, ORIGINAL);
    }
    Ok(())
}
