use std::fs;
use std::pin::pin;

use super::*;

struct Tracks {
    root: PathBuf,
    temp: PathBuf,
    dest: PathBuf,
}

impl Tracks {
    fn new() -> io::Result<Self> {
        let root = std::env::temp_dir().join(format!("fluxdown-audio-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root)?;
        let tracks = Self {
            temp: root.join("track.audio.m4a.fdownloading"),
            dest: root.join("track.audio.m4a"),
            root,
        };
        fs::write(&tracks.temp, b"audio")?;
        Ok(tracks)
    }

    async fn register(&self) -> Result<(Db, TempFileGuard), DownloadError> {
        let db = Db::connect("sqlite::memory:").await?;
        db.insert_task(
            "task",
            "https://example.test/track.m3u8",
            "track.mp4",
            &self.root.to_string_lossy(),
            1,
            0,
            "",
            "",
            "",
            0,
        )
        .await?;
        let writer = super::super::reserve_audio_partial(&db, "task", &self.temp, true).await?;
        Ok((db, writer))
    }
}

impl Drop for Tracks {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.root) {
            eprintln!("clean audio test directory: {error}");
        }
    }
}

#[tokio::test]
async fn replaced_writer_object_is_not_adopted_as_audio() -> Result<(), DownloadError> {
    let tracks = Tracks::new()?;
    let db = Db::connect("sqlite::memory:").await?;
    let _writer = TempFileGuard::acquire(&tracks.temp, "task").await?;
    let saved = tracks.root.join("saved");
    fs::rename(&tracks.temp, &saved)?;
    fs::write(&tracks.temp, b"other")?;

    let gate = ReusePublication::lock(&db).await;
    let result = publish_audio(
        &db,
        &gate,
        "task",
        &tracks.temp,
        tracks.dest.as_path().into(),
        5,
    )
    .await;
    assert!(matches!(result, Err(DownloadError::Io(_))));
    assert_eq!(fs::read(saved)?, b"audio");
    assert_eq!(fs::read(&tracks.temp)?, b"other");
    assert!(!tracks.dest.try_exists()?);
    Ok(())
}

#[tokio::test]
async fn competing_destination_after_prepare_is_not_replaced() -> Result<(), DownloadError> {
    let tracks = Tracks::new()?;
    let (db, _writer) = tracks.register().await?;
    let gate = ReusePublication::lock(&db).await;
    fs::write(&tracks.dest, b"competing")?;
    assert!(
        matches!(publish_audio(&db, &gate, "task", &tracks.temp, tracks.dest.as_path().into(), 5).await,
        Err(DownloadError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists)
    );
    assert_eq!(fs::read(&tracks.temp)?, b"audio");
    assert_eq!(fs::read(&tracks.dest)?, b"competing");
    Ok(())
}

#[tokio::test]
async fn stale_delivery_restores_bytes_without_consuming_a_new_partial() -> Result<(), DownloadError>
{
    let tracks = Tracks::new()?;
    let db = Db::connect("sqlite::memory:").await?;
    db.insert_task(
        "changing",
        "https://example.test/a",
        "a.mp4",
        &tracks.root.to_string_lossy(),
        1,
        0,
        "",
        "",
        "",
        0,
    )
    .await?;
    db.record_audio_partial("changing", file_name(&tracks.temp)?)
        .await?;
    let gate = ReusePublication::lock(&db).await;
    db.record_audio_partial("changing", "new.audio.m4a.fdownloading")
        .await?;
    assert!(
        publish_audio(
            &db,
            &gate,
            "changing",
            &tracks.temp,
            tracks.dest.as_path().into(),
            5
        )
        .await
        .is_err()
    );
    assert_eq!(
        db.audio_partial_name("changing").await?,
        "new.audio.m4a.fdownloading"
    );
    assert_eq!(db.audio_output_name("changing").await?, "");
    assert_eq!(fs::read(&tracks.temp)?, b"audio");
    assert!(!tracks.dest.try_exists()?);
    Ok(())
}

#[tokio::test]
async fn sidecar_choice_excludes_other_reservations_without_publishing() -> Result<(), DownloadError>
{
    let tracks = Tracks::new()?;
    let (db, writer) = tracks.register().await?;
    let audio = AudioTrack::partial(&writer, &tracks.temp).await?;
    let occupied = tracks.root.join("track.audio (1).m4a");
    fs::write(&occupied, b"existing")?;
    let name = file_name(&tracks.dest)?;
    let published = choose_sidecar(
        &audio,
        &tracks.root,
        name,
        &HashSet::from([name.to_owned()]),
    )
    .await?;
    assert_eq!(published, tracks.root.join("track.audio (2).m4a"));
    assert_eq!(db.audio_output_name("task").await?, "");
    assert_eq!(
        db.audio_partial_name("task").await?,
        file_name(&tracks.temp)?
    );
    assert!(!published.try_exists()?);
    assert_eq!(fs::read(occupied)?, b"existing");
    assert!(!tracks.dest.try_exists()?);
    assert_eq!(fs::read(tracks.temp.as_path())?, b"audio");
    Ok(())
}

#[tokio::test]
async fn changed_mux_input_keeps_partial_and_checkpoint_instead_of_publishing_it()
-> Result<(), DownloadError> {
    for replace in [true, false] {
        let tracks = Tracks::new()?;
        let (db, writer) = tracks.register().await?;
        let audio = AudioTrack::partial(&writer, &tracks.temp).await?;
        db.set_config("hls_audio_resume_task", "5").await?;
        if replace {
            fs::rename(&tracks.temp, tracks.root.join("original"))?;
            fs::write(&tracks.temp, b"other")?;
        } else {
            fs::write(&tracks.temp, b"edited in place")?;
        }
        assert!(audio.verify().await.is_err());
        assert!(
            choose_sidecar(
                &audio,
                &tracks.root,
                file_name(&tracks.dest)?,
                &HashSet::new(),
            )
            .await
            .is_err()
        );
        assert!(
            audio
                .retire(&db, "task", Some("hls_audio_resume_task"))
                .await
                .is_err()
        );
        assert!(!tracks.dest.try_exists()?);
        if replace {
            assert_eq!(fs::read(&tracks.temp)?, b"other");
            assert_eq!(fs::read(tracks.root.join("original"))?, b"audio");
        } else {
            assert_eq!(fs::read(&tracks.temp)?, b"edited in place");
        }
        assert_eq!(
            db.audio_partial_name("task").await?,
            file_name(&tracks.temp)?
        );
        assert_eq!(
            db.get_config("hls_audio_resume_task").await?.as_deref(),
            Some("5")
        );
    }
    Ok(())
}

#[tokio::test]
async fn retirement_waiting_for_publication_rejects_replaced_dash_output()
-> Result<(), DownloadError> {
    let tracks = Tracks::new()?;
    let (db, _writer) = tracks.register().await?;
    let publication = ReusePublication::lock(&db).await;
    let path = publication.protect_intermediate(tracks.dest.clone());
    let audio = publish_audio(&db, &publication, "task", &tracks.temp, path, 5).await?;
    let mut retire = pin!(audio.retire(&db, "task", None));
    assert!(futures_util::poll!(&mut retire).is_pending());
    let saved = tracks.root.join("saved");
    fs::rename(&tracks.dest, &saved)?;
    fs::write(&tracks.dest, b"other")?;
    drop(publication);
    assert!(retire.await.is_err());
    assert_eq!(fs::read(saved)?, b"audio");
    assert_eq!(fs::read(&tracks.dest)?, b"other");
    assert_eq!(
        db.audio_output_name("task").await?,
        file_name(&tracks.dest)?
    );
    Ok(())
}

#[tokio::test]
async fn resumed_name_and_size_do_not_authorize_audio_retirement() -> Result<(), DownloadError> {
    let tracks = Tracks::new()?;
    let (db, _writer) = tracks.register().await?;
    let name = file_name(&tracks.dest)?;
    db.record_audio_output("task", name).await?;
    fs::write(&tracks.dest, b"other")?;
    let audio = AudioTrack::resumed(tracks.dest.as_path().into()).await?;
    assert!(audio.retire(&db, "task", None).await.is_err());
    assert_eq!(fs::read(&tracks.dest)?, b"other");
    assert_eq!(db.audio_output_name("task").await?, name);
    Ok(())
}

#[tokio::test]
async fn audio_retirement_rechecks_registration_and_only_clears_its_own_role()
-> Result<(), DownloadError> {
    let tracks = Tracks::new()?;
    let (db, writer) = tracks.register().await?;
    let audio = AudioTrack::partial(&writer, &tracks.temp).await?;
    db.set_config("hls_audio_resume_task", "5").await?;
    let newer = "new.audio.m4a.fdownloading";
    db.record_audio_partial("task", newer).await?;
    assert!(
        audio
            .retire(&db, "task", Some("hls_audio_resume_task"))
            .await
            .is_err()
    );
    assert_eq!(db.audio_partial_name("task").await?, newer);
    assert_eq!(
        db.get_config("hls_audio_resume_task").await?.as_deref(),
        Some("5")
    );
    assert_eq!(fs::read(&tracks.temp)?, b"audio");

    db.record_audio_partial("task", file_name(&tracks.temp)?)
        .await?;
    let publication = ReusePublication::lock(&db).await;
    let path = publication.protect_intermediate(tracks.dest.clone());
    let audio = publish_audio(&db, &publication, "task", &tracks.temp, path, 5).await?;
    drop(publication);
    db.record_audio_partial("task", newer).await?;
    audio.retire(&db, "task", None).await?;
    assert!(!tracks.dest.try_exists()?);
    assert_eq!(db.audio_output_name("task").await?, "");
    assert_eq!(db.audio_partial_name("task").await?, newer);
    assert_eq!(
        db.get_config("hls_audio_resume_task").await?.as_deref(),
        Some("5")
    );
    Ok(())
}

#[tokio::test]
async fn foreign_checkpoint_rejected_before_unlink() -> Result<(), DownloadError> {
    let tracks = Tracks::new()?;
    let (db, writer) = tracks.register().await?;
    let audio = AudioTrack::partial(&writer, &tracks.temp).await?;
    db.set_config("hls_audio_resume_other", "5").await?;
    assert!(
        audio
            .retire(&db, "task", Some("hls_audio_resume_other"))
            .await
            .is_err()
    );
    assert_eq!(fs::read(&tracks.temp)?, b"audio");
    assert_eq!(
        db.audio_partial_name("task").await?,
        file_name(&tracks.temp)?
    );
    assert_eq!(
        db.get_config("hls_audio_resume_other").await?.as_deref(),
        Some("5")
    );
    Ok(())
}

#[tokio::test]
async fn partial_retirement_clears_the_matching_hls_checkpoint() -> Result<(), DownloadError> {
    let tracks = Tracks::new()?;
    let (db, writer) = tracks.register().await?;
    let audio = AudioTrack::partial(&writer, &tracks.temp).await?;
    db.set_config("hls_audio_resume_task", "5").await?;
    audio
        .retire(&db, "task", Some("hls_audio_resume_task"))
        .await?;
    assert!(!tracks.temp.try_exists()?);
    assert_eq!(db.audio_partial_name("task").await?, "");
    assert_eq!(db.get_config("hls_audio_resume_task").await?, None);
    Ok(())
}

#[tokio::test]
async fn dash_reset_does_not_consume_a_replaced_partial_or_its_segment_rows()
-> Result<(), DownloadError> {
    for replace in [true, false] {
        let tracks = Tracks::new()?;
        let (db, writer) = tracks.register().await?;
        db.insert_segments("task", &[(0, 0, 9)]).await?;
        db.checkpoint_audio_partial("task", &tracks.temp).await?;
        drop(writer);
        let name = file_name(&tracks.temp)?;
        if replace {
            fs::rename(&tracks.temp, tracks.root.join("saved"))?;
            fs::write(&tracks.temp, b"other")?;
        }
        let result = discard_dash_audio(&db, "task", &tracks.temp, name).await;
        if replace {
            assert!(result.is_err());
            assert_eq!(fs::read(&tracks.temp)?, b"other");
            assert_eq!(fs::read(tracks.root.join("saved"))?, b"audio");
            assert_eq!(db.audio_partial_name("task").await?, name);
            assert!(db.has_segment_checkpoint("task").await?);
        } else {
            result?;
            assert!(!tracks.temp.try_exists()?);
            assert_eq!(db.audio_partial_name("task").await?, "");
            assert!(!db.has_segment_checkpoint("task").await?);
        }
    }
    Ok(())
}
