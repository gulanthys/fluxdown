//! Isolated deployment for integration tests that delete managed products.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use fluxdown_engine::db::{Db, DbError, EngineWriteGuard};
use fluxdown_engine::{Engine, EngineConfig, NoopSelection, NoopSink};
use fluxdown_storage_guard::{Registry, Role};

use crate::storage_fixture as storage;

pub(super) struct Work(pub(super) PathBuf, tempfile::TempDir);

impl Work {
    pub(super) fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let base = temp.path().canonicalize().unwrap();
        // The engine accepts ordinary drive paths, not verbatim Windows prefixes.
        #[cfg(windows)]
        let base = PathBuf::from(base.to_str().unwrap().trim_start_matches(r"\\?\"));
        Self(base, temp)
    }

    pub(super) fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    async fn product_registry<const N: usize>(
        &self,
        outputs: [&str; N],
        other_workspace: Option<&Path>,
    ) -> Arc<Registry> {
        let control = self.0.join("control");
        let data = self.data();
        fs::create_dir(&data).unwrap();
        let roots = outputs.map(|name| {
            let root = self.0.join(name);
            fs::create_dir(&root).unwrap();
            root
        });
        let index = match other_workspace {
            Some(other) => {
                storage::provision(&control, &[(&data, &["engine"]), (other, &["engine"])])
            }
            None => storage::provision(&control, &[(&data, &["engine"])]),
        }
        .unwrap();
        let (db, owner) =
            Db::open_registered(&data, None, index.acquire(&data, Role::Engine).unwrap())
                .await
                .unwrap();
        db.close().await;
        drop((db, owner));

        // Resolve the existing library assignment before publishing product grants.
        let library = index
            .acquire(&data, Role::Engine)
            .unwrap()
            .reserve_library(&data.join("flux_down.db"), *uuid::Uuid::new_v4().as_bytes())
            .unwrap()
            .library();
        drop(index);
        let document =
            serde_json::from_slice(&fs::read(control.join("scopes.json")).unwrap()).unwrap();
        let products = roots.each_ref().map(|root| (root.as_path(), library));
        storage::publish(&control, document, &products).unwrap()
    }

    pub(super) async fn open<const N: usize>(&self, outputs: [&str; N]) -> (Db, EngineWriteGuard) {
        let index = self.product_registry(outputs, None).await;
        let data = self.data();
        Db::open_registered(&data, None, index.acquire(&data, Role::Engine).unwrap())
            .await
            .unwrap()
    }

    /// The first registered product root is also the default destination.
    pub(super) async fn engine<const N: usize>(
        &self,
        outputs: [&str; N],
        max_concurrent: usize,
    ) -> Engine {
        let (db, guard) = self.open(outputs).await;
        let data = self.data();
        let config = EngineConfig {
            max_concurrent,
            speed_limit_bps: 0,
            upload_limit_bps: 0,
            default_save_dir: self.0.join(outputs[0]).to_str().unwrap().to_owned(),
            app_data_dir: data.to_str().unwrap().to_owned(),
            bt_config: Default::default(),
            proxy_config: Default::default(),
            user_agent: String::new(),
            data_dir_override: Some(data),
            database_url: None,
        };
        Engine::from_db(
            config,
            db,
            guard,
            Arc::new(NoopSink),
            Arc::new(NoopSelection),
        )
        .await
        .expect("managed engine")
    }

    pub(super) async fn finish(self, engine: Engine) {
        engine.shutdown().await.expect("retire engine writers");
        self.remove().await;
    }

    pub(super) async fn remove(self) {
        // SQLite may still be releasing file handles asynchronously on Windows.
        let path = self.1.keep();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            match tokio::fs::remove_dir_all(&path).await {
                Ok(()) => return,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
                Err(error) => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "cleanup fixture: {error}"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }
}

#[tokio::test]
async fn product_grant_blocks_late_workspace_and_explicit_sqlite_writes() {
    let work = Work::new();
    let private = work.0.join("downloads-private");
    fs::create_dir(&private).unwrap();
    let index = work.product_registry(["downloads"], Some(&private)).await;
    let product = work.0.join("downloads");
    let nested = product.join("incoming");
    fs::create_dir(&nested).unwrap();
    let member = nested.join("flux_down.db");
    let sqlite_url = |path: &Path| {
        format!(
            "sqlite:{}?mode=rwc",
            path.to_str().unwrap().replace('\\', "/")
        )
    };

    // A product grant is not an engine workspace, even below the granted root.
    for path in [&product, &nested] {
        assert!(index.acquire(path, Role::Engine).is_err());
    }
    assert!(fs::read_dir(&nested).unwrap().next().is_none());

    // An authorized workspace must not redirect its first SQLite write to a
    // missing product or open an existing download as its own database.
    let url = sqlite_url(&member);
    for contents in [None, Some(b"downloaded bytes")] {
        if let Some(bytes) = contents {
            fs::write(&member, bytes).unwrap();
        }
        let scope = index.acquire(&private, Role::Engine).unwrap();
        let result = Db::open_registered(&private, Some(&url), scope).await;
        assert!(matches!(
            result,
            Err(DbError::Io(_) | DbError::InvalidConfig(_))
        ));
        let mut entries = fs::read_dir(&nested).unwrap();
        if let Some(bytes) = contents {
            assert_eq!(entries.next().unwrap().unwrap().path(), member);
            assert_eq!(fs::read(&member).unwrap(), bytes);
        }
        assert!(entries.next().is_none());
        assert!(!private.join("flux_down.db").try_exists().unwrap());
    }

    // A similarly named sibling remains usable with the same explicit URL form.
    let db_path = private.join("flux_down.db");
    let scope = index.acquire(&private, Role::Engine).unwrap();
    let (db, owner) = Db::open_registered(&private, Some(&sqlite_url(&db_path)), scope)
        .await
        .unwrap();
    owner.verify_lease().await.unwrap();
    assert!(db_path.is_file());
    db.close().await;
    drop((db, owner, index));
    work.remove().await;
}
