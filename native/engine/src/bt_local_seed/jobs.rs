use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use tokio::sync::{OwnedRwLockReadGuard, RwLock};
use tokio_util::sync::CancellationToken;

use super::inputs::Inputs;
use super::job_exit::{JobError, JobId, JobRegistry};
use super::output::Output;
use super::{
    LocalSeedError, LocalSeedPlan, TorrentBuildOptions, check_cancelled, generate, invalid,
};

/// The existing-torrent path never receives generation options.
pub enum TorrentSource<'a> {
    /// Hash the selected content and encode a new torrent.
    Build(&'a TorrentBuildOptions),
    /// Read a bounded torrent from the execution host.
    Existing(&'a Path),
}

enum JobSource {
    Build(TorrentBuildOptions),
    Existing(PathBuf),
}

fn job_error(error: JobError) -> LocalSeedError {
    LocalSeedError::Operation(match error {
        JobError::Closed => "local seed job cancelled".to_owned(),
        other => format!("local seed job failed: {other:?}"),
    })
}

/// One registry per host. A blocking worker owns the read lease, not the RPC
/// future or its join handle. Shutdown takes the exclusive side after cancelling.
#[derive(Clone, Default)]
pub struct LocalSeedJobs {
    jobs: Arc<Mutex<JobRegistry>>,
    active: Arc<RwLock<()>>,
}

impl fmt::Debug for LocalSeedJobs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalSeedJobs").finish_non_exhaustive()
    }
}

struct Waiter<'a> {
    jobs: &'a LocalSeedJobs,
    id: JobId,
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.jobs.registry().revoke(self.id);
    }
}

struct Worker {
    jobs: LocalSeedJobs,
    id: JobId,
    exited: bool,
    _active: OwnedRwLockReadGuard<()>,
}

impl Worker {
    fn finish<T>(
        mut self,
        cancel: &CancellationToken,
        result: Result<T, LocalSeedError>,
    ) -> Result<T, LocalSeedError> {
        let exit = self.jobs.registry().retire(self.id);
        self.exited = true;
        exit.map_err(job_error)?;
        // A revoked worker must release its artifact under the read lease, not
        // leave open input handles in an unpolled JoinHandle after shutdown.
        // Preserve the original failure, in particular OutputUnconfirmed.
        let value = result?;
        check_cancelled(cancel)?;
        Ok(value)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // Also retire work discarded before dispatch or unwound by a panic.
        if !self.exited
            && let Err(error) = self.jobs.registry().retire(self.id)
        {
            eprintln!("failed to retire local seed worker: {error:?}");
        }
    }
}

/// A one-use handoff. Neither torrent contents nor local paths belong in logs.
pub struct PreparedLocalSeed {
    jobs: LocalSeedJobs,
    inputs: Inputs,
    plan: LocalSeedPlan,
}

impl fmt::Debug for PreparedLocalSeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedLocalSeed").finish_non_exhaustive()
    }
}

impl PreparedLocalSeed {
    pub(super) fn into_bytes(self) -> Vec<u8> {
        self.plan.torrent_bytes
    }

    /// Recheck the frozen objects on a blocking worker just before registration.
    ///
    /// # Errors
    /// The host stopped, an input was changed or the worker failed.
    pub async fn into_plan(self) -> Result<LocalSeedRegistration, LocalSeedError> {
        let Self { jobs, inputs, plan } = self;
        let registry = jobs.clone();
        jobs.run(move |cancel| {
            inputs.recheck(&plan.torrent_bytes, cancel)?;
            Ok(LocalSeedRegistration::new(inputs, plan, registry))
        })
        .await
    }
}

/// Immutable registration material. Only the initial mount receives its input proof.
#[derive(Debug)]
pub struct LocalSeedRegistration(PreparedLocalSeed);

impl std::ops::Deref for LocalSeedRegistration {
    type Target = LocalSeedPlan;

    fn deref(&self) -> &Self::Target {
        &self.0.plan
    }
}

use crate::bt_downloader::SharedBtSession;

struct Mount {
    session: Arc<SharedBtSession>,
    id: String,
    registration: LocalSeedRegistration,
    proof: MountProof,
    skip: bool,
}

tokio::task_local! {
    static FIRST_MOUNT: std::cell::RefCell<Option<Mount>>;
}

// The factory is constructed before authorize_mount, but init may run on a
// different thread. Only the add future owns the strong end of this handoff.
struct Admission {
    inputs: Inputs,
    jobs: LocalSeedJobs,
    closing: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct MountProof(Weak<Mutex<Option<Admission>>>);

pub(crate) fn mount_proof() -> Option<MountProof> {
    FIRST_MOUNT
        .try_with(|slot| slot.borrow().as_ref().map(|mount| mount.proof.clone()))
        .ok()
        .flatten()
}

impl MountProof {
    pub(crate) fn claim(&self) -> anyhow::Result<OpenedMount> {
        let owner = self
            .0
            .upgrade()
            .ok_or_else(|| invalid("expired seed mount"))?;
        let admission = owner
            .lock()
            .map_err(|_| invalid("seed mount lock poisoned"))?
            .take()
            .ok_or_else(|| invalid("missing or consumed seed mount"))?;
        let active = admission.jobs.active.clone().try_read_owned()?;
        let opened = OpenedMount {
            admission,
            proof: self.clone(),
            _active: active,
        };
        opened.ensure_live()?;
        Ok(opened)
    }
}

pub(crate) struct OpenedMount {
    admission: Admission,
    proof: MountProof,
    _active: OwnedRwLockReadGuard<()>,
}

impl OpenedMount {
    fn ensure_live(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.proof.0.strong_count() != 0, "expired seed mount");
        check_cancelled(&self.admission.closing)?;
        self.admission
            .jobs
            .registry()
            .ensure_open()
            .map_err(job_error)?;
        Ok(())
    }

    pub(crate) fn verify_opened(
        &mut self,
        path: &Path,
        file: &std::fs::File,
    ) -> anyhow::Result<()> {
        self.ensure_live()?;
        self.admission.inputs.verify_opened(path, file)?;
        Ok(())
    }

    pub(crate) fn finish(self) -> anyhow::Result<()> {
        self.ensure_live()?;
        anyhow::ensure!(self.admission.inputs.all_opened(), "incomplete seed mount");
        Ok(())
    }
}

impl LocalSeedRegistration {
    pub(super) fn new(inputs: Inputs, plan: LocalSeedPlan, jobs: LocalSeedJobs) -> Self {
        Self(PreparedLocalSeed { inputs, plan, jobs })
    }

    pub(crate) async fn mount<T>(
        self,
        session: &Arc<SharedBtSession>,
        task: &str,
        skip: bool,
        add: impl Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        let jobs = self.0.jobs.clone();
        let registration = jobs
            .run(move |cancel| {
                self.0.inputs.recheck(&self.torrent_bytes, cancel)?;
                Ok(self)
            })
            .await
            .map_err(|error| error.to_string())?;
        let owner = Arc::new(Mutex::new(None));
        let mount = Mount {
            session: session.clone(),
            id: task.to_owned(),
            registration,
            proof: MountProof(Arc::downgrade(&owner)),
            skip: false,
        };
        FIRST_MOUNT
            .scope(std::cell::RefCell::new(Some(mount)), async {
                if skip {
                    session.skip_next_check(task).await;
                }
                add.await
            })
            .await
    }
}

pub(crate) fn request_skip(session: &SharedBtSession, task: &str) {
    if FIRST_MOUNT
        .try_with(|slot| {
            if let Some(mount) = slot.borrow_mut().as_mut()
                && mount.id == task
                && std::ptr::eq(session, Arc::as_ptr(&mount.session))
            {
                mount.skip = true;
            }
        })
        .is_err()
    {
        tracing::warn!("refused unscoped local seed check exemption");
    }
}

pub(crate) fn authorize_mount(
    session: &SharedBtSession,
    task: &str,
    source: &crate::bt_downloader::TorrentSource,
    opts: &librqbit::AddTorrentOptions,
) -> Result<bool, String> {
    let Ok(mount) = FIRST_MOUNT.try_with(|slot| slot.borrow_mut().take()) else {
        return Ok(false);
    };
    let mount = mount.ok_or_else(|| "local seed mount already consumed".to_owned())?;
    let plan = mount.registration;
    let crate::bt_downloader::TorrentSource::TorrentFileBytes(bytes) = source else {
        return Err("local seed source changed".into());
    };
    let folder = if plan.is_directory {
        Path::new(&plan.save_dir).join(&plan.file_name)
    } else {
        PathBuf::from(&plan.save_dir)
    };
    plan.0
        .jobs
        .registry()
        .ensure_open()
        .map_err(|error| job_error(error).to_string())?;
    if mount.id != task
        || !std::ptr::eq(session, Arc::as_ptr(&mount.session))
        || bytes != &plan.torrent_bytes
        || opts.output_folder.as_deref().map(Path::new) != Some(folder.as_path())
        || opts.only_files.is_some()
        || !opts.renamed_files.is_empty()
    {
        return Err("local seed layout changed".into());
    }
    let owner = mount.proof.0.upgrade().ok_or("expired seed mount")?;
    *owner.lock().map_err(|_| "seed mount lock poisoned")? = Some(Admission {
        inputs: plan.0.inputs,
        jobs: plan.0.jobs,
        closing: session.closing_token(),
    });
    Ok(mount.skip)
}

impl LocalSeedJobs {
    fn registry(&self) -> MutexGuard<'_, JobRegistry> {
        self.jobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&CancellationToken) -> Result<T, LocalSeedError> + Send + 'static,
    ) -> Result<T, LocalSeedError> {
        let active = Arc::clone(&self.active)
            .try_read_owned()
            .map_err(|_| LocalSeedError::Operation("local seed jobs are closing".to_owned()))?;
        let (id, cancel) = self.registry().register().map_err(job_error)?;
        let _waiter = Waiter { jobs: self, id };
        let worker = Worker {
            jobs: self.clone(),
            id,
            exited: false,
            _active: active,
        };
        let result = tokio::task::spawn_blocking(move || {
            let result = check_cancelled(&cancel).and_then(|()| work(&cancel));
            worker.finish(&cancel, result)
        })
        .await
        .map_err(|error| {
            if error.is_cancelled() {
                LocalSeedError::Operation("local seed worker cancelled".to_owned())
            } else {
                LocalSeedError::Operation(format!("local seed worker failed: {error}"))
            }
        })??;
        // Shutdown can also win after worker exit, before this waiter is polled.
        // Bar a late handoff, but never mask an unconfirmed publication error.
        self.registry().ensure_open().map_err(job_error)?;
        Ok(result)
    }

    /// Prepare, validate and optionally publish a new file. Dropping the waiter
    /// requests cancellation but never rolls back an already published output.
    ///
    /// # Errors
    /// Invalid options, missing or changed inputs, output conflicts, cancellation
    /// and worker or storage failures prevent handing a plan to the caller.
    pub async fn prepare_local_seed(
        &self,
        path: &Path,
        source: TorrentSource<'_>,
        output: Option<&Path>,
    ) -> Result<PreparedLocalSeed, LocalSeedError> {
        let path = path.to_owned();
        let output = output.map(Path::to_owned);
        let source = match source {
            TorrentSource::Build(options) => {
                options.validate().map_err(invalid)?;
                JobSource::Build(options.clone())
            }
            TorrentSource::Existing(path) => JobSource::Existing(path.to_owned()),
        };
        let (inputs, plan) = self
            .run(move |cancel| {
                let mut inputs = Inputs::capture(&path)?;
                let output = output
                    .as_deref()
                    .map(|path| Output::reserve(path, &inputs))
                    .transpose()?;
                let bytes = match source {
                    JobSource::Build(options) => {
                        inputs.enumerate(cancel)?;
                        // rqbit hashes inline on current-thread runtimes. Drive it
                        // inside this worker so the caller can always cancel it.
                        tokio::runtime::Handle::current().block_on(generate(
                            inputs.path(),
                            &options,
                            cancel,
                        ))?
                    }
                    JobSource::Existing(path) => inputs.import(&path, cancel)?,
                };
                check_cancelled(cancel)?;
                let plan = inputs.plan(bytes, cancel)?;
                match output {
                    Some(output) => output.publish(&plan.torrent_bytes, &inputs, cancel)?,
                    None => inputs.recheck(&plan.torrent_bytes, cancel)?,
                }
                Ok((inputs, plan))
            })
            .await?;
        Ok(PreparedLocalSeed {
            jobs: self.clone(),
            inputs,
            plan,
        })
    }

    /// Stop admission and wait for real worker exit, including detached callers.
    pub async fn shutdown(&self) {
        self.registry().close();
        drop(self.active.write().await);
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::mpsc;

    use tokio::sync::oneshot;

    use super::{LocalSeedJobs, TorrentBuildOptions, TorrentSource};

    #[tokio::test]
    async fn abandoned_waiter_cancels_but_worker_still_blocks_shutdown() {
        let jobs = LocalSeedJobs::default();
        let (entered, started) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let worker = jobs.clone();
        let waiter = tokio::spawn(async move {
            worker
                .run(move |cancel| {
                    entered.send(cancel.clone()).unwrap();
                    wait.recv().unwrap();
                    super::check_cancelled(cancel)
                })
                .await
        });
        let token = started.await.unwrap();
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        assert!(token.is_cancelled());
        assert!(!jobs.registry().is_empty());

        let shutdown = jobs.shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        release.send(()).unwrap();
        shutdown.await;
        assert!(jobs.registry().is_empty());
        assert!(jobs.run(|_| Ok(())).await.is_err());
        assert!(LocalSeedJobs::default().run(|_| Ok(())).await.is_ok());
    }

    #[tokio::test]
    async fn shutdown_revokes_late_success_and_rejects_new_work() {
        let jobs = LocalSeedJobs::default();
        let (entered, started) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let worker = jobs.clone();
        let waiter = tokio::spawn(async move {
            worker
                .run(move |cancel| {
                    entered.send(cancel.clone()).unwrap();
                    wait.recv().unwrap();
                    Ok(42)
                })
                .await
        });
        let token = started.await.unwrap();
        {
            // A timed-out drain must not reopen admission or retire the worker.
            let first = jobs.shutdown();
            tokio::pin!(first);
            assert!(futures_util::poll!(&mut first).is_pending());
        }
        assert!(token.is_cancelled());
        assert!(jobs.run(|_| Ok(())).await.is_err());
        let shutdown = jobs.shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        assert!(!jobs.registry().is_empty());
        assert!(jobs.run(|_| Ok(())).await.is_err());
        release.send(()).unwrap();
        assert!(waiter.await.unwrap().is_err());
        shutdown.await;
        assert!(jobs.registry().is_empty());
        assert!(jobs.run(|_| Ok(())).await.is_err());
    }

    #[tokio::test]
    async fn revoked_worker_releases_its_result_before_drain_without_polling_the_waiter() {
        let jobs = LocalSeedJobs::default();
        let (entered, started) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let (resource, released) = mpsc::channel::<()>();
        let waiter = jobs.run(move |_| {
            entered.send(()).unwrap();
            wait.recv().unwrap();
            Ok(resource)
        });
        tokio::pin!(waiter);
        assert!(futures_util::poll!(&mut waiter).is_pending());
        started.await.unwrap();
        let shutdown = jobs.shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        release.send(()).unwrap();
        shutdown.await;
        assert_eq!(released.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        assert!(waiter.await.is_err());
    }

    #[tokio::test]
    async fn shutdown_between_worker_exit_and_delivery_blocks_handoff() {
        let jobs = LocalSeedJobs::default();
        let (release, wait) = mpsc::channel();
        let prepared = jobs.run(move |_| {
            wait.recv().unwrap();
            Ok(42)
        });
        tokio::pin!(prepared);
        assert!(futures_util::poll!(&mut prepared).is_pending());
        // No further poll of the waiter until the worker has released its lease.
        release.send(()).unwrap();
        drop(jobs.active.write().await);
        jobs.shutdown().await;
        assert!(prepared.await.is_err());
    }

    #[tokio::test]
    async fn shutdown_does_not_hide_an_unconfirmed_publication() {
        let jobs = LocalSeedJobs::default();
        let (entered, started) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        let worker = jobs.clone();
        let waiter = tokio::spawn(async move {
            worker
                .run::<()>(move |_| {
                    entered.send(()).unwrap();
                    wait.recv().unwrap();
                    Err(super::LocalSeedError::OutputUnconfirmed(
                        "sync failed".into(),
                    ))
                })
                .await
        });
        started.await.unwrap();
        let shutdown = jobs.shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        release.send(()).unwrap();
        shutdown.await;
        assert!(matches!(
            waiter.await.unwrap(),
            Err(super::LocalSeedError::OutputUnconfirmed(_))
        ));
    }

    #[tokio::test]
    async fn worker_panic_retires_the_request_and_allows_new_work() {
        let jobs = LocalSeedJobs::default();
        let error = jobs
            .run::<()>(|_| panic!("worker failed"))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("local seed worker failed"));
        assert!(jobs.registry().is_empty());
        assert_eq!(jobs.run(|_| Ok(7)).await.unwrap(), 7);
        assert!(jobs.registry().is_empty());
        jobs.shutdown().await;
    }

    #[tokio::test]
    async fn published_output_survives_rejected_handoff_after_equal_length_replacement() {
        let root = tempfile::tempdir().unwrap();
        let pack = root.path().join("pack");
        fs::create_dir(&pack).unwrap();
        let member = pack.join("file");
        fs::write(&member, b"old").unwrap();
        let output = root.path().join("out.torrent");
        let jobs = LocalSeedJobs::default();
        let prepared = jobs
            .prepare_local_seed(
                &pack,
                TorrentSource::Build(&TorrentBuildOptions::default()),
                Some(&output),
            )
            .await
            .unwrap();
        let bytes = fs::read(&output).unwrap();
        assert!(crate::bt_downloader::valid_torrent_metainfo(&bytes));
        fs::rename(&member, root.path().join("old")).unwrap();
        fs::write(&member, b"new").unwrap();
        assert!(prepared.into_plan().await.is_err());
        assert_eq!(fs::read(&output).unwrap(), bytes);
        assert_eq!(fs::read(&member).unwrap(), b"new");
    }

    #[tokio::test]
    async fn generation_freezes_the_tree_but_import_uses_only_listed_members() {
        let root = tempfile::tempdir().unwrap();
        let pack = root.path().join("pack");
        let nested = pack.join("nested");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("member"), b"data").unwrap();
        let torrent = root.path().join("pack.torrent");
        let jobs = LocalSeedJobs::default();
        let generated = jobs
            .prepare_local_seed(
                &pack,
                TorrentSource::Build(&TorrentBuildOptions::default()),
                Some(&torrent),
            )
            .await
            .unwrap();
        let sibling = nested.join("new");
        fs::write(&sibling, b"extra").unwrap();
        assert!(generated.into_plan().await.is_err());

        let imported = jobs
            .prepare_local_seed(&pack, TorrentSource::Existing(&torrent), None)
            .await
            .unwrap();
        fs::write(&sibling, b"unrelated").unwrap();
        let plan = imported.into_plan().await.unwrap();
        assert_eq!(plan.total_bytes, 4);
        assert_eq!(plan.torrent_bytes, fs::read(torrent).unwrap());
    }

    #[tokio::test]
    async fn existing_torrent_is_bound_through_handoff_and_validated_before_export() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("content.bin");
        let torrent = root.path().join("input.torrent");
        let output = root.path().join("save.torrent");
        fs::write(&file, b"data").unwrap();
        let jobs = LocalSeedJobs::default();
        let prepared = jobs
            .prepare_local_seed(
                &file,
                TorrentSource::Build(&TorrentBuildOptions::default()),
                Some(&torrent),
            )
            .await
            .unwrap();
        let plan = prepared.into_plan().await.unwrap();
        let imported = jobs
            .prepare_local_seed(&file, TorrentSource::Existing(&torrent), Some(&output))
            .await
            .unwrap();
        assert_eq!(fs::read(&output).unwrap(), plan.torrent_bytes);
        fs::rename(&torrent, root.path().join("old.torrent")).unwrap();
        fs::write(&torrent, &plan.torrent_bytes).unwrap();
        assert!(imported.into_plan().await.is_err());

        let rejected = root.path().join("rejected.torrent");
        fs::write(&file, b"wrong length").unwrap();
        assert!(
            jobs.prepare_local_seed(&file, TorrentSource::Existing(&torrent), Some(&rejected))
                .await
                .is_err()
        );
        assert!(!rejected.try_exists().unwrap());
    }

    #[tokio::test]
    async fn mount_factory_clones_share_one_claim_and_revoke_before_handoff() {
        use super::{Admission, Arc, CancellationToken, Inputs, MountProof, Mutex};

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("member");
        fs::write(&path, b"data").unwrap();
        let file = fs::File::open(&path).unwrap();
        let jobs = LocalSeedJobs::default();
        let closing = CancellationToken::new();
        let issue = || {
            let owner = Arc::new(Mutex::new(Some(Admission {
                inputs: Inputs::capture(&path).unwrap(),
                jobs: jobs.clone(),
                closing: closing.clone(),
            })));
            let proof = MountProof(Arc::downgrade(&owner));
            (owner, proof)
        };
        let (_owner, proof) = issue();
        let mut claim = proof.clone().claim().unwrap();
        assert!(proof.claim().is_err());
        claim.verify_opened(&path, &file).unwrap();
        claim.finish().unwrap();

        let (owner, proof) = issue();
        let mut claim = proof.claim().unwrap();
        claim.verify_opened(&path, &file).unwrap();
        drop(owner);
        assert!(claim.finish().is_err());

        let (_owner, proof) = issue();
        assert!(proof.claim().unwrap().finish().is_err());
        let (_owner, proof) = issue();
        let mut claim = proof.claim().unwrap();
        claim.verify_opened(&path, &file).unwrap();
        closing.cancel();
        assert!(claim.finish().is_err());
    }

    #[tokio::test]
    async fn shutdown_waits_for_claimed_storage_and_denies_late_handoff() {
        use super::{Admission, Arc, CancellationToken, Inputs, MountProof, Mutex};

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("member");
        fs::write(&path, b"data").unwrap();
        let jobs = LocalSeedJobs::default();
        let owner = Arc::new(Mutex::new(Some(Admission {
            inputs: Inputs::capture(&path).unwrap(),
            jobs: jobs.clone(),
            closing: CancellationToken::new(),
        })));
        let mut claim = MountProof(Arc::downgrade(&owner)).claim().unwrap();
        claim
            .verify_opened(&path, &fs::File::open(&path).unwrap())
            .unwrap();
        let shutdown = jobs.shutdown();
        tokio::pin!(shutdown);
        assert!(futures_util::poll!(&mut shutdown).is_pending());
        assert!(claim.finish().is_err());
        shutdown.await;
    }

    #[tokio::test]
    async fn shutdown_invalidates_prepared_seed_but_preserves_export() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("data");
        let output = root.path().join("data.torrent");
        fs::write(&file, b"hi").unwrap();
        let jobs = LocalSeedJobs::default();
        let prepared = jobs
            .prepare_local_seed(
                &file,
                TorrentSource::Build(&TorrentBuildOptions::default()),
                Some(&output),
            )
            .await
            .unwrap();
        jobs.shutdown().await;
        assert!(prepared.into_plan().await.is_err());
        assert!(crate::bt_downloader::valid_torrent_metainfo(
            &fs::read(output).unwrap()
        ));
    }
}
