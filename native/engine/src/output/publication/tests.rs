use super::{Db, Object, Replacement, ReusePublication, parents, replace_dash};
use std::fs;

#[tokio::test]
async fn raw_track_recovery_respects_decision_and_competing_files() -> anyhow::Result<()> {
    for cut in [
        "placed",
        "committed",
        "replaced",
        "modified",
        "reclaimed",
        "video",
    ] {
        let (_root, db, dir) = Db::isolated_output().await;
        let base = dir.to_str().unwrap();
        db.insert_task(
            "id",
            "https://example.org",
            "original",
            base,
            1,
            37,
            "",
            "",
            "",
            1,
        )
        .await?;
        let run = db.claim_run("id", 1).await?;
        let video = cut == "video";
        if !video {
            run.record_audio_partial("id", "partial").await?;
        }
        let src = dir.join("partial");
        let dst = dir.join("track");
        fs::write(&src, b"track")?;
        let plan = super::Installation {
            durable_move: true,
            copy: None,
            video_track: Some(video),
            partial: src.clone(),
            destination: dst.clone(),
            parents: parents(&src, &dst)?,
            stage: super::inspect(&src)?.unwrap(),
            predecessor: None,
        };
        let gate = ReusePublication::lock(&run).await;
        let op = plan.prepare(&run, &gate, "id", "original").await?;
        plan.apply(&plan.backup(&op), None)?;
        match cut {
            "committed" | "video" => {
                run.decide_track(&op, "id", "track", "partial", video.then_some("manifest"))
                    .await?
            }
            "replaced" => {
                fs::rename(&dst, dir.join("saved"))?;
                fs::write(&dst, b"other")?;
            }
            "modified" => fs::write(&dst, b"edited in place")?,
            "reclaimed" => fs::write(&src, b"new")?,
            _ => {}
        }
        drop(gate);
        let recovery = super::recover(&db).await;
        match cut {
            "placed" => {
                recovery?;
                assert_eq!(fs::read(&src)?, b"track");
                assert!(!dst.try_exists()?);
            }
            "committed" | "video" => {
                recovery?;
                assert_eq!(fs::read(&dst)?, b"track");
                assert!(!src.try_exists()?);
                if video {
                    assert_eq!(db.load_task_name("id").await?.0, "track");
                    assert_eq!(
                        db.get_config("hls_resume_id").await?.as_deref(),
                        Some("manifest")
                    );
                } else {
                    assert_eq!(db.audio_output_name("id").await?, "track");
                    assert_eq!(db.audio_partial_name("id").await?, "");
                }
            }
            _ => {
                assert!(recovery.is_err());
                assert_eq!(db.pending_publications().await?.len(), 1);
                if cut == "reclaimed" {
                    assert_eq!(fs::read(&src)?, b"new");
                    assert_eq!(fs::read(&dst)?, b"track");
                } else {
                    assert!(!src.try_exists()?);
                    if cut == "replaced" {
                        assert_eq!(fs::read(dir.join("saved"))?, b"track");
                        assert_eq!(fs::read(&dst)?, b"other");
                    } else {
                        assert_eq!(fs::read(&dst)?, b"edited in place");
                    }
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn transfer_recovery_uses_only_the_committed_direction() -> anyhow::Result<()> {
    for cut in [
        "prepared",
        "backup",
        "placed",
        "committed",
        "drift",
        "linked",
        "reparented",
        "exclusive",
    ] {
        let (_root, db, dir) = Db::isolated_output().await;
        let dir = if cut == "reparented" {
            let output = dir.join("output");
            fs::create_dir(&output)?;
            output
        } else {
            dir
        };
        let base = dir.to_str().unwrap();
        db.insert_task(
            "id",
            "https://example.org",
            "original",
            base,
            1,
            3,
            "",
            "",
            "",
            1,
        )
        .await?;
        let run = db.claim_run("id", 1).await?;
        let src = dir.join("original.fdownloading");
        let dst = dir.join("chosen");
        fs::write(&src, b"new")?;
        if cut != "exclusive" {
            fs::write(&dst, b"old")?;
        }
        let op = super::PublicationId::new();
        let plan = super::Installation {
            durable_move: true,
            copy: None,
            video_track: None,
            partial: src.clone(),
            destination: dst.clone(),
            parents: parents(&src, &dst)?,
            stage: super::inspect(&src)?.unwrap(),
            predecessor: super::inspect(&dst)?,
        };
        let backup = plan.backup(&op);
        run.prepare_publication(&op, "id", base, "original", &serde_json::to_string(&plan)?)
            .await?;
        match cut {
            "prepared" => {}
            "backup" => fs::rename(&dst, &backup)?,
            _ => plan.apply(&backup, None)?,
        }
        if matches!(cut, "committed" | "drift" | "linked" | "reparented") {
            let version = super::inspect(&dst)?.unwrap();
            assert!(
                run.bind_installed(
                    "id",
                    base,
                    "original",
                    "chosen",
                    &version,
                    (None, None, Some(&op))
                )
                .await?
                .is_none()
            );
        }
        run.release_run().await?;
        if matches!(cut, "drift" | "linked" | "reparented") {
            let alias = dir.join("alias");
            match cut {
                "drift" => fs::write(&dst, b"bad")?,
                "linked" => fs::hard_link(&dst, &alias)?,
                _ => {
                    let original = dir.with_file_name("original-parent");
                    fs::rename(&dir, &original)?;
                    fs::create_dir(&dir)?;
                    for path in [&dst, &backup] {
                        fs::rename(original.join(path.file_name().unwrap()), path)?;
                    }
                    // Only the directory changed; both original objects still match.
                    super::delivery::moved_version(&dst, &plan.stage)?;
                    super::delivery::moved_version(&backup, plan.predecessor.as_ref().unwrap())?;
                }
            }
            assert!(super::recover(&db).await.is_err(), "{cut}");
            assert!(db.recovery_direction(&op, "chosen", 3, None).await?);
            assert_eq!(fs::read(&backup)?, b"old");
            assert_eq!(
                fs::read(&dst)?,
                if cut == "drift" { b"bad" } else { b"new" }
            );
            assert!(!src.try_exists()?);
            if cut == "linked" {
                assert!(crate::file_hash::same_file(
                    &fs::File::open(&alias)?,
                    &fs::File::open(&dst)?,
                )?);
            }
            continue;
        }
        super::recover(&db).await?;
        super::recover(&db).await?;
        assert!(!backup.try_exists()?);
        assert!(db.pending_publications().await?.is_empty());
        if cut == "committed" {
            assert_eq!(fs::read(&dst)?, b"new");
            assert!(!src.try_exists()?);
            assert!(db.recover_delivery("id").await?);
        } else {
            assert_eq!(fs::read(&src)?, b"new");
            if cut == "exclusive" {
                assert!(!dst.try_exists()?);
            } else {
                assert_eq!(fs::read(&dst)?, b"old");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn plugin_rejects_foreign_target_and_replaced_source() -> anyhow::Result<()> {
    let (_root, db, dir) = Db::isolated_output().await;
    let old = dir.join("source");
    let new = dir.join("plugin");
    fs::write(&old, b"old")?;
    fs::write(&new, b"new")?;
    for (task, name) in [("p", "source"), ("q", "plugin")] {
        db.insert_task(
            task,
            "https://example.org",
            name,
            dir.to_str().unwrap(),
            1,
            3,
            "",
            "",
            "",
            1,
        )
        .await?;
    }
    let run = db.claim_run("p", 1).await?;
    let gate = ReusePublication::lock(&run).await;
    let stamp = crate::file_hash::PersistentFileVersion::capture(&old)
        .await?
        .unwrap();
    let returned = super::record_test_return(&run, &old, &new, &stamp).await?;
    assert!(
        super::replace_plugin(&run, &gate, "p", old.clone(), new.clone(), returned)
            .await
            .is_err()
    );
    fs::rename(&old, dir.join("saved"))?;
    fs::write(&old, b"bad")?;
    let other = dir.join("other");
    fs::write(&other, b"converted")?;
    let returned = super::record_test_return(&run, &old, &other, &stamp).await?;
    assert!(
        super::replace_plugin(&run, &gate, "p", old.clone(), other.clone(), returned)
            .await
            .is_err()
    );
    assert_eq!(fs::read(old)?, b"bad");
    assert_eq!(fs::read(new)?, b"new");
    assert_eq!(fs::read(other)?, b"converted");
    assert!(db.pending_publications().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn plugin_decision_protects_both_files_until_commit() -> anyhow::Result<()> {
    let (_root, db, dir) = Db::isolated_output().await;
    let old = dir.join("source");
    let new = dir.join("plugin");
    fs::write(&old, b"old")?;
    fs::write(&new, b"converted")?;
    let base = dir.to_str().unwrap();
    db.insert_task(
        "p",
        "https://example.org",
        "source",
        base,
        1,
        3,
        "",
        "",
        "",
        1,
    )
    .await?;
    let run = db.claim_run("p", 1).await?;
    let gate = ReusePublication::lock(&run).await;
    let stamp = crate::file_hash::PersistentFileVersion::capture(&old)
        .await?
        .unwrap();
    let attempt = async || {
        let returned = super::record_test_return(&run, &old, &new, &stamp).await?;
        super::replace_plugin(&run, &gate, "p", old.clone(), new.clone(), returned).await
    };
    fs::hard_link(&new, dir.join("alias"))?;
    assert!(attempt().await.is_err());
    fs::remove_file(dir.join("alias"))?;
    sqlx::query("CREATE TRIGGER reject_plugin BEFORE UPDATE OF file_name ON tasks BEGIN SELECT RAISE(IGNORE); END").execute(db.pool()).await?;
    assert!(attempt().await.is_err());
    assert_eq!(fs::read(&old)?, b"old");
    assert_eq!(fs::read(&new)?, b"converted");
    assert!(db.pending_publications().await?.is_empty());
    assert_eq!(db.load_task_by_id("p").await?.unwrap().file_name, "source");
    run.require_uncontested_output("p", base, "source").await?;
    sqlx::query("CREATE TRIGGER keep_plugin BEFORE DELETE ON output_publications BEGIN SELECT RAISE(IGNORE); END").execute(db.pool()).await?;
    assert!(attempt().await.is_err());
    assert!(
        run.require_uncontested_output("p", base, "source")
            .await
            .is_err()
    );
    let pending = db.pending_publications().await?;
    assert_eq!(pending.len(), 1);
    sqlx::query("DROP TRIGGER keep_plugin")
        .execute(db.pool())
        .await?;
    run.retire_publication(&pending[0].0, false).await?;
    sqlx::query("DROP TRIGGER reject_plugin")
        .execute(db.pool())
        .await?;
    let (bytes, version) = attempt().await?;
    assert_eq!(bytes, 9);
    assert_eq!(
        crate::file_hash::PersistentFileVersion::capture(&new).await?,
        Some(version)
    );
    assert!(
        run.require_uncontested_output("p", base, "source")
            .await
            .is_err()
    );
    run.require_uncontested_output("p", base, "plugin").await?;
    assert!(!old.try_exists()?);
    assert_eq!(fs::read(&new)?, b"converted");
    assert_eq!(db.load_task_by_id("p").await?.unwrap().file_name, "plugin");
    assert!(db.pending_publications().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn plugin_replay_preserves_predecessor_on_equal_length_drift() -> anyhow::Result<()> {
    let (_root, db, dir) = Db::isolated_output().await;
    let old = dir.join("source");
    let new = dir.join("plugin");
    fs::write(&old, b"old")?;
    fs::write(&new, b"new")?;
    let base = dir.to_str().unwrap();
    db.insert_task(
        "p",
        "https://example.org",
        "source",
        base,
        1,
        3,
        "",
        "",
        "",
        1,
    )
    .await?;
    let run = db.claim_run("p", 1).await?;
    let stamp = crate::file_hash::PersistentFileVersion::capture(&old)
        .await?
        .unwrap();
    let plan = super::PluginOutput {
        original: old.clone(),
        replacement: new.clone(),
        directory: parents(&old, &new)?[0],
        before: stamp.clone(),
        after: crate::file_hash::PersistentFileVersion::capture(&new)
            .await?
            .unwrap(),
        original_object: Object::read(&old)?,
        replacement_object: Object::read(&new)?,
    };
    let op = super::PublicationId::new();
    run.prepare_publication(&op, "p", base, "source", &serde_json::to_string(&plan)?)
        .await?;
    run.decide_plugin_output(&op, "p", "plugin", 3).await?;
    run.release_run().await?;
    fs::write(&new, b"bad")?;
    assert!(super::recover(&db).await.is_err());
    assert_eq!(fs::read(&old)?, b"old");
    assert_eq!(fs::read(&new)?, b"bad");
    assert_eq!(db.pending_publications().await?.len(), 1);
    assert_eq!(db.load_task_by_id("p").await?.unwrap().file_name, "plugin");
    Ok(())
}

#[tokio::test]
async fn dash_replacement_restores_both_objects_on_checkpoint_rejection() -> anyhow::Result<()> {
    let (_root, db, dir) = Db::isolated_output().await;
    let raw = dir.join("raw.mp4");
    let src = dir.join("candidate");
    fs::write(&raw, b"old")?;
    fs::write(&src, b"new")?;
    let key = "hls_resume_p";
    db.insert_task(
        "p",
        "https://example.org",
        "raw.mp4",
        dir.to_str().unwrap(),
        1,
        3,
        "",
        "",
        "",
        1,
    )
    .await?;
    db.set_config(key, "partial").await?;
    let db = db.claim_run("p", 1).await?;
    let gate = ReusePublication::lock(&db).await;
    sqlx::query("CREATE TRIGGER reject_decision BEFORE UPDATE ON config WHEN NEW.key='hls_resume_p' BEGIN SELECT RAISE(IGNORE); END").execute(db.pool()).await?;
    assert!(
        replace_dash(&db, &gate, "p", key, &src, &raw, &raw)
            .await
            .is_err()
    );
    assert_eq!(fs::read(&src)?, b"new");
    assert_eq!(fs::read(&raw)?, b"old");
    assert_eq!(db.get_config(key).await?.as_deref(), Some("partial"));
    sqlx::query("DROP TRIGGER reject_decision")
        .execute(db.pool())
        .await?;
    replace_dash(&db, &gate, "p", key, &src, &raw, &raw).await?;
    assert_eq!(fs::read(&raw)?, b"new");
    assert!(!src.try_exists()?);
    assert_eq!(
        db.get_config(key).await?.as_deref(),
        Some(Db::DASH_FINALIZED_CHECKPOINT)
    );
    assert_eq!(fs::read_dir(dir)?.count(), 1);
    Ok(())
}

#[tokio::test]
async fn dash_replacement_replays_only_the_durable_direction() -> anyhow::Result<()> {
    for committed in [false, true] {
        let (_root, db, dir) = Db::isolated_output().await;
        let op = super::PublicationId::new();
        let scratch = dir.join("scratch");
        fs::create_dir(&scratch)?;
        let source = scratch.join("new");
        let target = dir.join("raw");
        let backup = dir.join(format!(".fluxdown-{}.backup", op.key()));
        fs::write(&source, b"new")?;
        fs::write(&target, b"old")?;
        let plan = Replacement {
            parents: parents(&source, &target)?,
            alternate: false,
            old: Object::read(&target)?,
            new: Object::read(&source)?,
            source,
            target,
            backup,
        };
        let base = dir.to_str().unwrap();
        db.insert_task("p", "https://example.org", "raw", base, 1, 3, "", "", "", 1)
            .await?;
        let run = db.claim_run("p", 1).await?;
        run.prepare_publication(&op, "p", base, "raw", &serde_json::to_string(&plan)?)
            .await?;
        plan.place()?;
        if committed {
            run.decide_dash_output("p", "raw", 3, "hls_resume_p", &op)
                .await?;
            fs::remove_dir(scratch)?;
        }
        run.release_run().await?;
        assert!(db.claim_run("p", 2).await.is_err());
        sqlx::query("UPDATE tasks SET result_revision=result_revision+1 WHERE id='p'")
            .execute(db.pool())
            .await?;
        assert!(super::recover(&db).await.is_err());
        assert_eq!(fs::read(&plan.backup)?, b"old");
        assert_eq!(fs::read(&plan.target)?, b"new");
        assert_eq!(db.pending_publications().await?.len(), 1);
        sqlx::query("UPDATE tasks SET result_revision=result_revision-1 WHERE id='p'")
            .execute(db.pool())
            .await?;
        {
            let gate = ReusePublication::lock(&db).await;
            for path in [&plan.source, &plan.target, &plan.backup] {
                assert!(gate.is_moving(path).await);
            }
            assert!(!gate.is_moving(&dir.join("outside")).await);
        }
        super::recover(&db).await?;
        super::recover(&db).await?;
        db.claim_run("p", 3).await?.release_run().await?;
        assert_eq!(
            fs::read(plan.target)?,
            if committed { b"new" } else { b"old" }
        );
        assert!(!plan.backup.try_exists()?);
        if !committed {
            assert_eq!(fs::read(plan.source)?, b"new");
        }
        assert!(db.pending_publications().await?.is_empty());
    }
    Ok(())
}
#[tokio::test]
async fn dash_replacement_alternate_conflict_preserves_all_objects() -> anyhow::Result<()> {
    for raw_only in [true, false] {
        let (_root, db, dir) = Db::isolated_output().await;
        let raw = dir.join("video");
        let dest = dir.join("video.mp4");
        let src = if raw_only {
            raw.clone()
        } else {
            dir.join("candidate")
        };
        fs::write(&raw, b"raw")?;
        fs::write(&src, b"new")?;
        fs::write(&dest, b"occupied")?;
        db.insert_task(
            "p",
            "https://example.org",
            "video",
            dir.to_str().unwrap(),
            1,
            3,
            "",
            "",
            "",
            1,
        )
        .await?;
        let run = db.claim_run("p", 1).await?;
        let gate = ReusePublication::lock(&run).await;
        let key = "hls_resume_p";
        assert!(
            replace_dash(&run, &gate, "p", key, &src, &raw, &dest)
                .await
                .is_err()
        );
        assert_eq!(fs::read(&dest)?, b"occupied");
        assert_eq!(fs::read(&src)?, b"new");
        assert_eq!(fs::read(&raw)?, if raw_only { b"new" } else { b"raw" });
        fs::remove_file(&dest)?;
        replace_dash(&run, &gate, "p", key, &src, &raw, &dest).await?;
        assert_eq!(fs::read(&dest)?, b"new");
        assert!(!raw.try_exists()?);
        assert_eq!(
            db.load_task_by_id("p").await?.unwrap().file_name,
            "video.mp4"
        );
    }
    Ok(())
}
#[tokio::test]
async fn dash_replacement_does_not_reverse_commit_on_retirement_failure() -> anyhow::Result<()> {
    let (_root, db, dir) = Db::isolated_output().await;
    let raw = dir.join("video");
    let src = dir.join("candidate");
    fs::write(&raw, b"raw")?;
    fs::write(&src, b"muxed")?;
    db.insert_task(
        "p",
        "https://example.org",
        "video",
        dir.to_str().unwrap(),
        1,
        3,
        "",
        "",
        "",
        1,
    )
    .await?;
    let run = db.claim_run("p", 1).await?;
    let gate = ReusePublication::lock(&run).await;
    sqlx::query("CREATE TRIGGER hold_receipt BEFORE DELETE ON output_publications BEGIN SELECT RAISE(IGNORE); END").execute(db.pool()).await?;
    replace_dash(&run, &gate, "p", "hls_resume_p", &src, &raw, &raw).await?;
    drop(gate);
    assert_eq!(db.load_task_by_id("p").await?.unwrap().total_bytes, 5);
    assert_eq!(fs::read(&raw)?, b"muxed");
    assert_eq!(db.pending_publications().await?.len(), 1);
    sqlx::query("DROP TRIGGER hold_receipt")
        .execute(db.pool())
        .await?;
    super::recover(&db).await?;
    assert!(db.pending_publications().await?.is_empty());
    assert_eq!(fs::read(&raw)?, b"muxed");
    Ok(())
}
#[tokio::test]
async fn recording_group_second_conflict_returns_first_without_touching_competitor()
-> anyhow::Result<()> {
    let (_root, db, dir) = Db::isolated_output().await;
    let video = dir.join("video.partial");
    let audio = dir.join("audio.partial");
    fs::write(&video, b"video")?;
    fs::write(&audio, b"audio")?;
    let plan = std::sync::Arc::new(super::Recording {
        video: super::Transfer::prepare(video, dir.join("video"))?,
        audio: Some(super::Transfer::prepare(audio, dir.join("audio"))?),
        merged: None,
        original: None,
        intent: None,
    });
    let gate = ReusePublication::lock(&db).await;
    let companion = plan.audio.as_ref().unwrap();
    fs::write(&companion.to, b"other")?;
    assert!(plan.execute(&db, &gate, None).await.is_err());
    assert_eq!(fs::read(&plan.video.to)?, b"video");
    plan.execute(&db, &gate, Some(false)).await?;
    assert_eq!(fs::read(&companion.to)?, b"other");
    assert_eq!(fs::read(&companion.from)?, b"audio");
    assert_eq!(fs::read(&plan.video.from)?, b"video");
    assert!(!plan.video.to.try_exists()?);
    Ok(())
}
#[test]
fn merged_recording_preserves_raw_video_when_audio_changed() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let dir = root.path();
    let raw = dir.join("raw");
    let audio = dir.join("audio");
    let merged = dir.join("merged");
    fs::write(&raw, b"video")?;
    fs::write(&audio, b"audio")?;
    fs::write(&merged, b"movie")?;
    let plan = super::Recording {
        video: super::Transfer::prepare(merged, dir.join("final"))?,
        original: Some((raw.clone(), Object::read(&raw)?)),
        merged: Some((audio.clone(), Object::read(&audio)?)),
        audio: None,
        intent: None,
    };
    fs::rename(&plan.video.from, &plan.video.to)?;
    fs::write(&audio, b"other")?;
    assert!(plan.apply(Some(true)).is_err());
    assert_eq!(fs::read(&raw)?, b"video");
    assert_eq!(fs::read(&audio)?, b"other");
    assert_eq!(fs::read(&plan.video.to)?, b"movie");
    fs::remove_file(&audio)?;
    plan.apply(Some(true))?;
    plan.apply(Some(true))?;
    assert!(!raw.try_exists()?);
    assert_eq!(fs::read(&plan.video.to)?, b"movie");
    Ok(())
}

#[test]
fn dash_replacement_retains_predecessor_on_equal_length_drift() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let source = root.path().join("candidate");
    let target = root.path().join("raw");
    let backup = root.path().join("backup");
    fs::write(&source, b"new")?;
    fs::write(&target, b"old")?;
    let plan = Replacement {
        parents: parents(&source, &target)?,
        alternate: false,
        old: Object::read(&target)?,
        new: Object::read(&source)?,
        source,
        target,
        backup,
    };
    plan.place()?;
    fs::write(&plan.target, b"???")?;
    assert!(plan.settle(true).is_err());
    assert!(plan.settle(false).is_err());
    assert_eq!(fs::read(&plan.backup)?, b"old");
    assert_eq!(fs::read(&plan.target)?, b"???");
    Ok(())
}
