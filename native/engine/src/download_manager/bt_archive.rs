//! Single-selected-file BT classification, followed by the normal journaled storage move.
//! Recognition and copying never run in the owner actor. The persisted routing authorization
//! is consumed at first completion so reseeding or a later selection cannot move it again.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures_util::FutureExt;
use tokio::sync::{Mutex, mpsc};

use super::{BtMoveOutcome, BtMoveStart, DownloadManager, TaskDone, TaskDonePhase};
use crate::category_route::CategoryRoute;
use crate::file_hash::PersistentFileVersion;
use crate::model::TaskInfo;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub(super) struct Workers {
    jobs: tokio::task::JoinSet<()>,
    closing: CancellationToken,
}

impl Workers {
    fn spawn(&mut self, job: impl Future<Output = ()> + Send + 'static) {
        while let Some(result) = self.jobs.try_join_next() {
            if let Err(error) = result {
                tracing::error!(%error, "archive worker failed");
            }
        }
        self.jobs.spawn(job);
    }

    pub(super) async fn drain(&mut self) {
        self.closing.cancel();
        while let Some(result) = self.jobs.join_next().await {
            if let Err(error) = result {
                tracing::error!(%error, "archive worker failed during shutdown");
            }
        }
    }
}

// Completion timestamps have second precision. A restart can finish at the same
// path in the same second, so also pin the durable result, request and run.
#[derive(PartialEq, Eq)]
struct Completion {
    result: i64,
    request: i64,
    run: String,
}

impl Completion {
    async fn load(db: &crate::db::Db, id: &str) -> Result<Option<Self>, sqlx::Error> {
        let row: Option<(i64, i64, String)> = sqlx::query_as(
            "SELECT result_revision,request_revision,run_nonce FROM tasks
             WHERE id=$1 AND status=3 AND completed_at<>'' AND file_missing=0
             AND worker_nonce='' AND finalize_receipt=''
             AND NOT EXISTS (SELECT 1 FROM removal_plans WHERE task_id=$1)
             AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$1)",
        )
        .bind(id)
        .fetch_optional(db.pool())
        .await?;
        Ok(row.map(|(result, request, run)| Self {
            result,
            request,
            run,
        }))
    }
}

pub(super) struct ArchiveInput {
    from: String,
    name: String,
    edit: Option<[u8; 16]>,
    completed_at: String,
    completion: Completion,
    path: PathBuf,
    version: PersistentFileVersion,
}

pub(super) enum WorkResult {
    Pending,
    Failed(String),
    Plan {
        input: ArchiveInput,
        target: Result<Option<String>, String>,
    },
    Moved {
        input: ArchiveInput,
        directory: String,
        outcome: BtMoveOutcome,
    },
}

fn classified(
    task: TaskInfo,
    observed: Option<(Completion, PathBuf, PersistentFileVersion)>,
    target: Result<Option<String>, String>,
) -> (String, WorkResult) {
    let result = match observed {
        Some((completion, path, version)) => WorkResult::Plan {
            input: ArchiveInput {
                from: task.save_dir,
                name: task.file_name,
                edit: task.properties.edit_id,
                completed_at: task.completed_at,
                completion,
                path,
                version,
            },
            target,
        },
        None => WorkResult::Failed(
            target
                .err()
                .unwrap_or_else(|| "BT archive cancelled".to_owned()),
        ),
    };
    (task.task_id, result)
}

type Results = Arc<Mutex<HashMap<String, WorkResult>>>;

impl DownloadManager {
    pub(super) async fn schedule_bt_archive(&mut self, task: &TaskInfo) -> anyhow::Result<()> {
        if self
            .bt_archive_results
            .lock()
            .await
            .contains_key(&task.task_id)
        {
            return Ok(());
        }
        let column = self.db.load_task_category_route(&task.task_id).await?;
        let Some(route) = CategoryRoute::from_column(&task.task_id, &column)
            .filter(|route| !route.base_dir.is_empty())
        else {
            return Ok(());
        };
        let mut consumed = route.clone();
        consumed.base_dir.clear();
        self.db
            .set_task_category_route(&task.task_id, &consumed.to_column()?)
            .await?;
        let Some(bt) = self.bt_session.as_ref() else {
            return Ok(());
        };
        let Some(live) = bt.live_task_files(&task.task_id).await else {
            return Ok(());
        };
        let mut selected = live.files.iter().enumerate().filter(|(index, file)| {
            !file.padding && live.levels.get(*index).is_some_and(|level| *level > 0)
        });
        let Some((index, file)) = selected.next() else {
            return Ok(());
        };
        if selected.next().is_some() {
            return Ok(());
        }
        let size = file.size;
        let task = task.clone();
        let sidecar = crate::bt_partfile::sidecar_path(&self.app_data_dir, &task.task_id);
        let interceptor = self
            .task_interceptor(&task.task_id, &task.url, &task.url)
            .await;
        if !interceptor.has_archivers() {
            return Ok(());
        }
        let cancel = bt.closing_token();
        let results = self.bt_archive_results.clone();
        let sender = self.done_tx.clone();
        let db = self.db.clone();
        let completion = Completion::load(&db, &task.task_id).await;
        results
            .lock()
            .await
            .insert(task.task_id.clone(), WorkResult::Pending);
        let local_work = crate::transfer_activity::LocalWorkGuard::new(self.sink.clone());
        let closing = self.archive_workers.closing.clone();
        self.archive_workers.spawn(async move {
            let _local_work = local_work;
            let mut observed = None;
            let work = async {
                let completion = completion
                    .map_err(|error| format!("load BT archive completion: {error}"))?
                    .ok_or("BT archive completion no longer available")?;
                let root = PathBuf::from(&task.save_dir);
                let primary = root.join(&task.file_name);
                tokio::select! {
                    _ = closing.cancelled() => return Ok(None),
                    _ = db.completion_hook_outputs.wait_for(&primary) => {}
                }
                let top = task.file_name.clone();
                let path = tokio::task::spawn_blocking(move || {
                    selected_path(&sidecar, &root, &top, index, size)
                })
                .await
                .map_err(|error| format!("archive file lookup failed: {error:#}"))??;
                let version = PersistentFileVersion::capture(&path)
                    .await
                    .map_err(|error| format!("archive input: {error}"))?
                    .ok_or("archive input disappeared")?;
                // Keep the input even if the plugin declines, fails, or panics.
                observed = Some((completion, path.clone(), version));
                tokio::select! {
                    _ = closing.cancelled() => Ok(None),
                    result = crate::category_route::bt_archive_target(
                        &db, &task, &route, path, interceptor.as_ref(), cancel,
                    ) => result,
                }
            };
            let target = std::panic::AssertUnwindSafe(work)
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err("BT archive classification panicked".to_owned()));
            let (id, result) = classified(task, observed, target);
            publish(closing, results, sender, id, result).await;
        });
        Ok(())
    }

    async fn archive_input_current(
        &self,
        task_id: &str,
        input: &ArchiveInput,
        moved_to: Option<&str>,
        for_hash: bool,
    ) -> anyhow::Result<Option<(Completion, PersistentFileVersion)>> {
        if self.result_in_use(task_id)
            || self.bt_move_pending(task_id).await
            || crate::task_edit::storage::pending(&self.db, task_id).await?
        {
            return Ok(None);
        }
        let Some(task) = self.db.load_task_by_id(task_id).await? else {
            return Ok(None);
        };
        if task.status != 3
            || task.save_dir != moved_to.unwrap_or(&input.from)
            || task.file_name != input.name
            || task.properties.edit_id != input.edit
            || task.completed_at != input.completed_at
            || (for_hash && (!task.file_hash.is_empty() || task.is_directory))
        {
            return Ok(None);
        }
        let Some(primary) = super::task_target_path(&task.save_dir, &task.file_name) else {
            return Ok(None);
        };
        if self.db.completion_hook_outputs.contains(&primary).await
            || self.db.intermediate_outputs.contains(&primary).await
        {
            return Ok(None);
        }
        // A selected leaf may be inside a directory. Only the actual primary
        // can authorize hashing; a still-valid sidecar leaf is not enough.
        let path = if for_hash { &primary } else { &input.path };
        let Some(version) = PersistentFileVersion::capture(path).await? else {
            return Ok(None);
        };
        let Some(current) = Completion::load(&self.db, task_id).await? else {
            return Ok(None);
        };
        if moved_to.is_some() {
            // Relocation commits exactly one result revision. An additional
            // transition (even reseeding) cannot be attributed to this move.
            if current.run != input.completion.run
                || current.request != input.completion.request
                || input.completion.result.checked_add(1) != Some(current.result)
            {
                return Ok(None);
            }
            let fence = self.db.bt_move_fence(task_id).await?;
            if fence.run != current.run
                || fence.revision != current.result
                || fence.directory != task.save_dir
                || fence.name != task.file_name
            {
                return Ok(None);
            }
            // A cross-volume move installs a different object. Only the
            // relocated receipt can identify it, not the old file or its size.
            let files = fence.delivered_files()?;
            let [(_, relative, delivered)] = files.as_slice() else {
                return Ok(None);
            };
            if relative != Path::new(&task.file_name) || delivered != &version {
                return Ok(None);
            }
        } else if current != input.completion || version != input.version {
            return Ok(None);
        }
        Ok(Some((current, version)))
    }

    pub(super) async fn commit_bt_archive_work(&mut self, task_id: &str) {
        // The mailbox only wakes the owner. It neither grants work nor retires
        // the reservation protecting a classification or move still in flight.
        let result = {
            let mut results = self.bt_archive_results.lock().await;
            if matches!(results.get(task_id), Some(WorkResult::Pending)) {
                return;
            }
            results.remove(task_id)
        };
        let (input, moved_to) = match result {
            Some(WorkResult::Plan {
                input,
                target: Ok(Some(directory)),
            }) => {
                match self
                    .archive_input_current(task_id, &input, None, false)
                    .await
                {
                    Ok(Some(_)) => {}
                    Ok(None) => return,
                    Err(error) => {
                        crate::logger::report_warning(
                            "BT",
                            "recheck archive input",
                            error.as_ref(),
                        );
                        return;
                    }
                }
                match self.begin_bt_move(task_id, &directory, false).await {
                    Ok(BtMoveStart::Started(job)) => {
                        let results = self.bt_archive_results.clone();
                        let sender = self.done_tx.clone();
                        let id = task_id.to_owned();
                        results.lock().await.insert(id.clone(), WorkResult::Pending);
                        let local_work =
                            crate::transfer_activity::LocalWorkGuard::new(self.sink.clone());
                        let closing = self.archive_workers.closing.clone();
                        self.archive_workers.spawn(async move {
                            let _local_work = local_work;
                            let result = match std::panic::AssertUnwindSafe(job)
                                .catch_unwind()
                                .await
                            {
                                Ok(outcome) => WorkResult::Moved {
                                    input,
                                    directory: crate::bt_downloader::normalize_save_dir(&directory),
                                    outcome,
                                },
                                Err(_) => WorkResult::Failed(
                                    "BT archive move panicked; journal retained for recovery"
                                        .to_owned(),
                                ),
                            };
                            publish(closing, results, sender, id, result).await;
                        });
                        return;
                    }
                    Ok(BtMoveStart::Unchanged) => {}
                    Ok(BtMoveStart::Wait { .. }) => return,
                    Err(error) => {
                        crate::logger::report_warning("BT", "start archive storage move", &error)
                    }
                }
                (input, None)
            }
            Some(WorkResult::Moved {
                input,
                directory,
                outcome,
            }) => match self.finish_bt_move(outcome).await {
                Ok(()) => (input, Some(directory)),
                Err(error) => {
                    crate::logger::report_warning("BT", "finish archive storage move", &error);
                    (input, None)
                }
            },
            Some(WorkResult::Plan { input, target }) => {
                if let Err(error) = target {
                    tracing::warn!(task_id, error, "BT content archive skipped");
                }
                (input, None)
            }
            Some(WorkResult::Failed(error)) => {
                tracing::warn!(task_id, error, "BT content archive skipped");
                return;
            }
            Some(WorkResult::Pending) | None => return,
        };
        if let Some(algorithm) = self.hash_after_download {
            match self
                .archive_input_current(task_id, &input, moved_to.as_deref(), true)
                .await
            {
                Ok(Some((completion, version))) => {
                    let revision = crate::db::HashRevision {
                        result: completion.result,
                        request: completion.request,
                        run: completion.run,
                        previous: String::new(),
                    };
                    self.spawn_auto_file_hash(task_id, algorithm, Some((revision, version)))
                        .await;
                }
                Ok(None) => {}
                Err(error) => {
                    crate::logger::report_warning(
                        "BT",
                        "recheck archive hash input",
                        error.as_ref(),
                    );
                }
            }
        }
    }
}

fn selected_path(
    sidecar: &Path,
    root: &Path,
    top: &str,
    index: usize,
    size: u64,
) -> Result<PathBuf, String> {
    let path = match crate::bt_partfile::load_sidecar_layout(sidecar, root)? {
        Some(layout) => layout
            .selected_path(index)
            .map(Path::to_path_buf)
            .ok_or_else(|| "selected BT file is absent from the final storage map".to_owned())?,
        None => root.join(top),
    };
    let canonical = std::fs::canonicalize(&path)
        .map_err(|error| format!("resolve BT archive file: {error:#}"))?;
    let root = std::fs::canonicalize(root)
        .map_err(|error| format!("resolve BT archive root: {error:#}"))?;
    let metadata = std::fs::metadata(&canonical)
        .map_err(|error| format!("stat BT archive file: {error:#}"))?;
    if !canonical.starts_with(root) || !metadata.is_file() || metadata.len() != size {
        return Err("BT archive requires one complete file inside the task root".to_owned());
    }
    Ok(canonical)
}

async fn publish(
    closing: CancellationToken,
    results: Results,
    sender: mpsc::Sender<TaskDone>,
    id: String,
    result: WorkResult,
) {
    results.lock().await.insert(id.clone(), result);
    let ready = TaskDone {
        task_id: id.clone(),
        generation: 0,
        phase: TaskDonePhase::BtArchiveWorkReady,
    };
    // The actor no longer drains its mailbox during shutdown. An unfinished move
    // remains journaled; never block the writer lease on mailbox capacity.
    let delivered = tokio::select! {
        biased;
        _ = closing.cancelled() => false,
        sent = super::send_task_done(&sender, ready) => sent,
    };
    if !delivered {
        results.lock().await.remove(&id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Db;
    use crate::file_hash::{FileHashError, HashAlgorithm};

    const DIGEST: &str = "sha256=2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";
    const WINNER: &str = "md5=5d41402abc4b2a76b9719d911017c592";

    async fn insert_archive(db: &Db, dir: &Path) -> anyhow::Result<()> {
        std::fs::write(dir.join("file.bin"), b"hello")?;
        db.insert_task(
            "archive",
            "torrent-file://local",
            "file.bin",
            &dir.to_string_lossy(),
            1,
            5,
            "",
            "",
            "",
            0,
        )
        .await?;
        Ok(())
    }

    async fn fixture(dir: &Path) -> anyhow::Result<DownloadManager> {
        let db = Db::connect("sqlite::memory:").await?;
        insert_archive(&db, dir).await?;
        db.update_task_status("archive", 3, "").await?;
        let mut manager = super::super::tests::sched_manager(&db, 1);
        manager.set_hash_after_download(Some(HashAlgorithm::Sha256));
        Ok(manager)
    }

    async fn ready(
        manager: &mut DownloadManager,
        target: Result<Option<String>, String>,
    ) -> anyhow::Result<(TaskDone, mpsc::Receiver<TaskDone>)> {
        let task = manager.db.load_task_by_id("archive").await?.unwrap();
        let path = Path::new(&task.save_dir).join(&task.file_name);
        let completion = Completion::load(&manager.db, "archive").await?.unwrap();
        let version = PersistentFileVersion::capture(&path).await?.unwrap();
        let (id, result) = classified(task, Some((completion, path, version)), target);
        let mut receiver = manager.take_done_rx().unwrap();
        publish(
            manager.archive_workers.closing.clone(),
            manager.bt_archive_results.clone(),
            manager.done_tx.clone(),
            id,
            result,
        )
        .await;
        Ok((receiver.recv().await.unwrap(), receiver))
    }

    async fn moved_fixture()
    -> anyhow::Result<(tempfile::TempDir, DownloadManager, PathBuf, TaskDone)> {
        let (root, db, output) = Db::isolated_output().await;
        let from = output.join("from");
        let to = output.join("to");
        std::fs::create_dir(&from)?;
        insert_archive(&db, &from).await?;
        db.save_bt_selected_files("archive", &[], true).await?;
        let source = from.join("file.bin");
        let run = db.claim_run("archive", 1).await?;
        let version = PersistentFileVersion::capture(&source).await?.unwrap();
        let receipt = run
            .complete_torrent(
                "archive",
                crate::bt_downloader::TorrentCompletion {
                    directory: from.to_str().unwrap(),
                    name: "file.bin",
                    info_hash: "fixture".into(),
                    total: 5,
                    uploaded: 0,
                    revision: run.bt_priority_revision("archive").await?,
                    artifacts: vec![],
                    members: vec![(0, "file.bin".into(), version)],
                    batch: None,
                },
            )
            .await?;
        assert!(receipt.is_some());
        run.release_run().await?;
        drop(run);

        let mut manager = super::super::tests::sched_manager(&db, 1);
        manager.set_hash_after_download(Some(HashAlgorithm::Sha256));
        let target = Ok(Some(to.to_string_lossy().into_owned()));
        let (plan, mut rx) = ready(&mut manager, target).await?;
        manager.on_task_done(&plan).await;
        let moved = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await?
            .unwrap();
        let dst = to.join("file.bin");
        let fence = db.bt_move_fence("archive").await?;
        assert_eq!(Path::new(&fence.directory), to);
        assert_eq!(
            fence.delivered_files()?,
            vec![(
                0,
                "file.bin".into(),
                PersistentFileVersion::capture(&dst).await?.unwrap()
            )]
        );
        assert!(!source.try_exists()?);
        assert!(
            db.get_config(&crate::bt_move::journal_key("archive"))
                .await?
                .is_none()
        );
        assert!(matches!(
            manager.bt_archive_results.lock().await.get("archive"),
            Some(WorkResult::Moved { .. })
        ));
        Ok((root, manager, dst, moved))
    }

    async fn change_input(db: &Db, path: &Path, change: &str) -> anyhow::Result<()> {
        match change {
            "replaced" => {
                std::fs::rename(path, path.with_extension("original"))?;
                std::fs::write(path, b"world")?;
            }
            "hashed" => db.set_task_file_hash("archive", WINNER).await?,
            "generation" | "request" | "run" => {
                // Keep the timestamp, path, edit and bytes identical.
                let sql = match change {
                    "generation" => {
                        "UPDATE tasks SET result_revision=result_revision+1 WHERE id='archive'"
                    }
                    "request" => {
                        "UPDATE tasks SET request_revision=request_revision+1 WHERE id='archive'"
                    }
                    _ => "UPDATE tasks SET run_nonce='replacement' WHERE id='archive'",
                };
                assert_eq!(
                    sqlx::query(sql).execute(db.pool()).await?.rows_affected(),
                    1
                );
            }
            _ => unreachable!(),
        }
        Ok(())
    }

    #[tokio::test]
    async fn moved_archive_hashes_only_the_delivered_object() -> anyhow::Result<()> {
        for change in ["none", "replaced", "generation", "request", "run"] {
            let (root, mut manager, dst, moved) = moved_fixture().await?;
            let mut hashes = manager.take_file_hash_rx().unwrap();
            if change != "none" {
                change_input(&manager.db, &dst, change).await?;
            }
            manager.on_task_done(&moved).await;
            if change == "none" {
                let outcome =
                    tokio::time::timeout(std::time::Duration::from_secs(5), hashes.recv())
                        .await?
                        .unwrap();
                assert_eq!(manager.commit_file_hash(outcome).await?.file_hash, DIGEST);
            } else {
                assert!(!manager.file_hash_jobs.is_running("archive"), "{change}");
                assert!(hashes.is_empty(), "{change}");
            }
            let task = manager.db.load_task_by_id("archive").await?.unwrap();
            assert_eq!(task.file_hash, if change == "none" { DIGEST } else { "" });
            let expected = if change == "replaced" {
                b"world"
            } else {
                b"hello"
            };
            assert_eq!(std::fs::read(&dst)?, expected);
            manager.shutdown().await;
            manager.db.close().await;
            drop(manager);
            root.close()?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn queued_archive_hash_cannot_overwrite_a_successor() -> anyhow::Result<()> {
        for (moved, change) in [
            (false, "replaced"),
            (true, "replaced"),
            (true, "generation"),
            (true, "request"),
            (true, "run"),
            (true, "hashed"),
        ] {
            let (root, mut manager, dst, done) = if moved {
                moved_fixture().await?
            } else {
                let dir = tempfile::tempdir()?;
                let dst = dir.path().join("file.bin");
                let mut manager = fixture(dir.path()).await?;
                let (done, _rx) = ready(&mut manager, Ok(None)).await?;
                (dir, manager, dst, done)
            };
            let mut hashes = manager.take_file_hash_rx().unwrap();
            // Hold the only read permit until the registered job has gone stale.
            let held = manager.file_hash_gate.clone().acquire_owned().await?;
            manager.on_task_done(&done).await;
            assert!(manager.file_hash_jobs.is_running("archive"), "{change}");
            change_input(&manager.db, &dst, change).await?;
            drop(held);

            let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), hashes.recv())
                .await?
                .unwrap();
            // Inspect the worker's write before the actor can reject publication.
            let task = manager.db.load_task_by_id("archive").await?.unwrap();
            let expected = if change == "hashed" { WINNER } else { "" };
            assert_eq!(task.file_hash, expected, "moved={moved} {change}");
            assert_eq!(
                manager.commit_file_hash(outcome).await,
                Err(FileHashError::Stale),
                "moved={moved} {change}"
            );
            manager.shutdown().await;
            manager.db.close().await;
            drop(manager);
            root.close()?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn pending_and_replayed_wakes_never_authorize_another_hash() -> anyhow::Result<()> {
        for target in [Ok(None), Err("classification failed".to_owned())] {
            let dir = tempfile::tempdir()?;
            let mut manager = fixture(dir.path()).await?;
            let mut hashes = manager.take_file_hash_rx().unwrap();
            manager
                .bt_archive_results
                .lock()
                .await
                .insert("archive".into(), WorkResult::Pending);
            let wake = TaskDone {
                task_id: "archive".into(),
                generation: 0,
                phase: TaskDonePhase::BtArchiveWorkReady,
            };
            manager.on_task_done(&wake).await;
            assert!(matches!(
                manager.bt_archive_results.lock().await.get("archive"),
                Some(WorkResult::Pending)
            ));
            assert!(!manager.file_hash_jobs.is_running("archive"));

            let (done, _rx) = ready(&mut manager, target).await?;
            manager.on_task_done(&done).await;
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), hashes.recv())
                .await?
                .unwrap();
            let hash = manager.commit_file_hash(outcome).await?;
            assert_eq!(hash.file_hash, DIGEST);
            assert_eq!(
                manager
                    .db
                    .load_task_by_id("archive")
                    .await?
                    .unwrap()
                    .file_hash,
                hash.file_hash
            );

            // Neither a live job nor the saved digest can mask a replay bug.
            manager.db.set_task_file_hash("archive", "").await?;
            manager.on_task_done(&done).await;
            assert!(!manager.file_hash_jobs.is_running("archive"));
            assert!(hashes.is_empty());
            manager.shutdown().await;
            manager.db.close().await;
            dir.close()?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn stale_or_unsettled_archive_cannot_hash_the_current_row() -> anyhow::Result<()> {
        for change in [
            "generation",
            "request",
            "run",
            "replaced",
            "moving",
            "finalizing",
            "published",
            "hashed",
        ] {
            let dir = tempfile::tempdir()?;
            let mut manager = fixture(dir.path()).await?;
            let target = match change {
                "generation" | "replaced" => Err("classification failed".to_owned()),
                _ => Ok(None),
            };
            let (done, _rx) = ready(&mut manager, target).await?;
            let db = &manager.db;
            match change {
                "moving" => {
                    db.set_config(&crate::bt_move::journal_key("archive"), "pending")
                        .await?;
                }
                "finalizing" => {
                    sqlx::query("UPDATE tasks SET finalize_receipt='unsettled'")
                        .execute(db.pool())
                        .await?;
                }
                "published" => {
                    sqlx::query(
                        "INSERT INTO output_publications(operation,task_id,worker_nonce,old_dir,
                         old_name,old_revision,old_request,manifest,committed)
                         SELECT 'op',id,worker_nonce,save_dir,file_name,result_revision,
                         request_revision,'{}',1 FROM tasks",
                    )
                    .execute(db.pool())
                    .await?;
                }
                _ => change_input(db, &dir.path().join("file.bin"), change).await?,
            }
            manager.on_task_done(&done).await;
            assert!(!manager.file_hash_jobs.is_running("archive"), "{change}");
            assert!(manager.bt_archive_results.lock().await.is_empty());
            manager.shutdown().await;
            manager.db.close().await;
            dir.close()?;
        }
        Ok(())
    }
}
