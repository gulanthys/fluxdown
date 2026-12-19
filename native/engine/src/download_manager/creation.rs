use std::collections::{BTreeMap, HashMap};

use sqlx::Row;

use super::{BatchItemOutcome, PreparedTask, normalize_url_for_dedup};
use crate::db::CreationEffect;

// Transient only: never log or persist expanded request material.
#[derive(Hash, PartialEq, Eq)]
struct Intent {
    url: String,
    audio: String,
    cookies: String,
    referrer: String,
    headers: BTreeMap<String, String>,
    proxy: String,
    insecure: bool,
    checksum: String,
    hls: bool,
    unattended: bool,
    hint: i64,
}

fn checksum(value: &str) -> Option<String> {
    if value.is_empty() {
        Some(String::new())
    } else {
        crate::downloader::normalize_checksum_spec(value).ok()
    }
}

pub(crate) struct Candidates {
    active: HashMap<Intent, String>,
    references: BTreeMap<String, Intent>,
}

const CANDIDATES: &str = "SELECT id, url, audio_url, cookies, referrer, extra_headers, proxy_url,
     ignore_tls_errors, checksum, hls_hint, unattended, initial_http_hint, edit_properties
     FROM tasks WHERE status IN (0, 1, 2, 5) AND html_only = 0
     AND request_method = '' AND group_id = '' AND manifest_singleton = 0
     AND resolver_choice_pending = 0 AND resolver_plugin_id = '' AND resolver_item = ''
     AND (probe_restricted = 0 OR initial_http_hint > 0) AND offline_delivery = ''
     AND request_revision = 0 AND source_changed = 0 AND bt_selected_files = ''";

impl Candidates {
    pub(super) async fn load(db: &crate::db::Db) -> Result<Self, crate::db::DbError> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{CANDIDATES} ORDER BY created_at, queue_order, id"
        )))
        .fetch_all(db.pool())
        .await?;
        let mut active = HashMap::with_capacity(rows.len());
        for row in rows {
            if let Some(key) = Self::intent(&row)? {
                active.entry(key).or_insert(row.try_get("id")?);
            }
        }
        Ok(Self {
            active,
            references: BTreeMap::new(),
        })
    }

    fn intent(row: &sqlx::any::AnyRow) -> Result<Option<Intent>, sqlx::Error> {
        let Ok(props) = serde_json::from_str::<crate::task_edit::TaskProperties>(
            row.try_get("edit_properties")?,
        ) else {
            return Ok(None);
        };
        if props.fresh_download
            || !props.credential_ref.is_empty()
            || !props.auth_ref.is_empty()
            || !props.user_agent.is_empty()
        {
            return Ok(None);
        }
        let raw: &str = row.try_get("extra_headers")?;
        let headers = if raw.is_empty() {
            BTreeMap::new()
        } else if let Ok(headers) = serde_json::from_str(raw) {
            headers
        } else {
            return Ok(None);
        };
        let Some(checksum) = checksum(row.try_get("checksum")?) else {
            return Ok(None);
        };
        let key = Intent {
            url: normalize_url_for_dedup(row.try_get("url")?).to_owned(),
            audio: row.try_get("audio_url")?,
            cookies: row.try_get("cookies")?,
            referrer: row.try_get("referrer")?,
            headers,
            proxy: row.try_get("proxy_url")?,
            insecure: row.try_get::<i32, _>("ignore_tls_errors")? != 0,
            checksum,
            hls: row.try_get::<i32, _>("hls_hint")? != 0,
            unattended: row.try_get::<i32, _>("unattended")? != 0,
            hint: row.try_get("initial_http_hint")?,
        };
        Ok(Some(key))
    }

    pub(super) fn has_references(&self) -> bool {
        !self.references.is_empty()
    }

    pub(crate) async fn verify(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        postgres: bool,
    ) -> Result<(), crate::db::DbError> {
        let lock = if postgres { " FOR UPDATE" } else { "" };
        let sql = format!("{CANDIDATES} AND id=$1{lock}");
        for (id, intent) in &self.references {
            let row = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(id)
                .fetch_one(&mut **tx)
                .await?;
            if Self::intent(&row)?.as_ref() != Some(intent) {
                return Err(crate::db::DbError::InvalidConfig(
                    "creation reference changed".into(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn reference_or_insert(&mut self, task: &PreparedTask) -> Option<String> {
        let row = task.row();
        if row.fresh_download
            || row.url.is_empty()
            || !row.torrent_file_bytes.is_empty()
            || !row.request_method.is_empty()
            || task.body.is_some()
            || row.manifest_singleton
            || !row.group_id.is_empty()
            || task.resolver_unavailable()
            || row.resolver_choice_pending
            || !row.resolver_plugin_id.is_empty()
            || !row.resolver_item.is_empty()
            || (row.probe_restricted && row.initial_http_hint <= 0)
            || !row.bt_selected_files.is_empty()
            || !task.selected_file_indices.is_empty()
        {
            return None;
        }
        let key = Intent {
            url: normalize_url_for_dedup(row.url).to_owned(),
            audio: row.audio_url.to_owned(),
            cookies: row.cookies.to_owned(),
            referrer: row.referrer.to_owned(),
            headers: task
                .extra_headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            proxy: row.proxy_url.to_owned(),
            insecure: row.ignore_tls_errors,
            checksum: checksum(row.checksum)?,
            hls: row.hls_hint,
            unattended: row.unattended,
            hint: row.initial_http_hint,
        };
        if let Some(id) = self.active.get(&key) {
            self.references.entry(id.clone()).or_insert(key);
            return Some(id.clone());
        }
        self.active.insert(key, task.task_id.clone());
        None
    }
}

pub(super) fn rss_effect<'a>(
    plan: Option<&'a crate::rss::RssDownloadPlan>,
    outcomes: &'a [BatchItemOutcome],
) -> Option<CreationEffect<'a>> {
    let plan = plan?;
    let [BatchItemOutcome::Created(task) | BatchItemOutcome::Existing(task)] = outcomes else {
        return None;
    };
    Some(CreationEffect::Rss {
        source: &plan.source_id,
        guid: &plan.guid,
        task,
        claim: &plan.download_claim,
    })
}

#[cfg(feature = "bt")]
pub(super) async fn insert_seed(
    db: &crate::db::Db,
    id: &str,
    plan: &crate::bt_local_seed::LocalSeedPlan,
    queue_id: &str,
    options: crate::bt_local_seed::LocalSeedOptions,
) -> Result<super::TaskInfo, crate::db::DbError> {
    let row = crate::db::NewTaskRow {
        id,
        url: "torrent-file://local",
        file_name: &plan.file_name,
        save_dir: &plan.save_dir,
        segments: 1,
        status: 2,
        queue_id,
        torrent_file_bytes: &plan.torrent_bytes,
        ..Default::default()
    };
    db.commit_creation(&[row], None, Some(CreationEffect::Seed { plan, options }))
        .await?
        .pop()
        .ok_or_else(|| sqlx::Error::RowNotFound.into())
}

#[cfg(test)]
mod tests {
    use super::super::{BatchItemOutcome, CreateRejection, NewTaskSpec, tests::sched_manager};
    use crate::db::{CreationEffect, Db, NewTaskRow};

    #[tokio::test]
    async fn ordered_references_preserve_track_pair_and_request_scope() -> anyhow::Result<()> {
        ordered_references(Db::connect("sqlite::memory:").await?).await
    }

    #[tokio::test]
    #[ignore = "requires an isolated PostgreSQL database"]
    async fn creation_receipts_postgres() -> anyhow::Result<()> {
        let db = Db::postgres_fixture(&std::env::var("PG_TEST_URL")?).await?;
        let result = async {
            ordered_references(db.clone()).await?;
            rss_reference(&db).await?;
            contend_for_rss_claim(&db).await?;
            let original = contend_for_batch(&db).await?;
            replay_after_lost_reply(&db, &original).await?;
            html_copy_receipts(&db).await
        }
        .await;
        db.close().await;
        result
    }

    #[tokio::test]
    async fn same_key_batch_replays_in_original_order_after_two_reopens() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let db = Db::open(root.path()).await?;
        let original = contend_for_batch(&db).await;
        db.close().await;
        drop(db);
        let original = original?;
        for _ in 0..2 {
            let reopened = Db::open(root.path()).await?;
            let result = replay_after_lost_reply(&reopened, &original).await;
            reopened.close().await;
            result?;
        }
        Ok(())
    }

    const CONTESTED_BATCH: &str = "contested-creation";

    fn contested_task(side: &str, name: &str) -> NewTaskSpec {
        NewTaskSpec {
            url: format!("https://batch-race.test/{side}/{name}"),
            start_paused: true,
            ..Default::default()
        }
    }

    async fn contend_for_batch(db: &Db) -> anyhow::Result<Vec<BatchItemOutcome>> {
        db.set_config("dedup_same_url", "true").await?;
        let batch = |side: &str| {
            vec![
                contested_task(side, "z"),
                NewTaskSpec {
                    checksum: "invalid".into(),
                    ..contested_task(side, "bad")
                },
                contested_task(side, "z"),
                contested_task(side, "a"),
            ]
        };
        let mut left = sched_manager(db, 1);
        let mut right = sched_manager(db, 1);
        let (left_reply, right_reply) = tokio::join!(
            left.create_tasks_batch(CONTESTED_BATCH, batch("left")),
            right.create_tasks_batch(CONTESTED_BATCH, batch("right")),
        );
        left.shutdown().await;
        right.shutdown().await;
        let original = left_reply?;
        assert_eq!(right_reply?, original);
        let [
            BatchItemOutcome::Created(first),
            BatchItemOutcome::Rejected(CreateRejection::InvalidChecksum(_)),
            BatchItemOutcome::Existing(reference),
            BatchItemOutcome::Created(last),
        ] = original.as_slice()
        else {
            anyhow::bail!("wrong winning batch: {original:?}");
        };
        assert_eq!(first, reference);
        assert_ne!(first, last);
        check_contested_batch(db, &original).await?;
        Ok(original)
    }

    async fn replay_after_lost_reply(db: &Db, original: &[BatchItemOutcome]) -> anyhow::Result<()> {
        // The retrying caller knows only the old key, not the winning payload or IDs.
        let mut manager = sched_manager(db, 1);
        let replay = manager
            .create_tasks_batch(CONTESTED_BATCH, vec![contested_task("retry", "other")])
            .await;
        manager.shutdown().await;
        assert_eq!(replay?, original);
        check_contested_batch(db, original).await
    }

    async fn check_contested_batch(db: &Db, original: &[BatchItemOutcome]) -> anyhow::Result<()> {
        let receipt = db
            .load_create_batch_results(CONTESTED_BATCH)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing winning batch receipt"))?;
        assert_eq!(
            serde_json::from_str::<Vec<BatchItemOutcome>>(&receipt)?,
            original
        );
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT id, url FROM tasks WHERE url LIKE 'https://batch-race.test/%' ORDER BY url",
        )
        .fetch_all(db.pool())
        .await?;
        let [(last, a), (first, z)] = rows.as_slice() else {
            anyhow::bail!("expected exactly the winning pair: {rows:?}");
        };
        assert!(matches!(
            (a.as_str(), z.as_str()),
            (
                "https://batch-race.test/left/a",
                "https://batch-race.test/left/z"
            ) | (
                "https://batch-race.test/right/a",
                "https://batch-race.test/right/z"
            )
        ));
        assert!(matches!(&original[0], BatchItemOutcome::Created(id) if id == first));
        assert!(matches!(&original[3], BatchItemOutcome::Created(id) if id == last));
        Ok(())
    }

    async fn ordered_references(db: Db) -> anyhow::Result<()> {
        db.set_config("dedup_same_url", "true").await?;
        let mut manager = sched_manager(&db, 1);
        let spec = |audio: Option<&str>, cookie: &str| NewTaskSpec {
            url: "https://example.test/video".into(),
            audio_url: audio.map(str::to_owned),
            cookies: cookie.into(),
            start_paused: true,
            ..Default::default()
        };
        let a = Some("https://example.test/a");
        let b = Some("https://example.test/b");
        let results = manager
            .create_tasks_batch(
                "original",
                vec![
                    spec(None, ""),
                    spec(a, ""),
                    spec(b, ""),
                    spec(a, ""),
                    spec(a, "x=y"),
                    NewTaskSpec {
                        checksum: "not-a-digest".into(),
                        ..spec(None, "")
                    },
                    NewTaskSpec {
                        method: Some("POST".into()),
                        ..spec(None, "")
                    },
                ],
            )
            .await?;
        let [
            BatchItemOutcome::Created(_),
            BatchItemOutcome::Created(first),
            BatchItemOutcome::Created(_),
            BatchItemOutcome::Existing(reference),
            BatchItemOutcome::Created(_),
            BatchItemOutcome::Rejected(CreateRejection::InvalidChecksum(_)),
            BatchItemOutcome::Created(_),
        ] = results.as_slice()
        else {
            anyhow::bail!("wrong creation outcomes: {results:?}");
        };
        assert_eq!(first, reference);
        assert_eq!(
            manager.create_task_with_receipt(spec(a, "")).await,
            Some((first.clone(), false))
        );
        assert_eq!(
            manager
                .create_tasks_batch("original", vec![spec(None, "new")])
                .await?,
            results
        );
        assert_eq!(db.load_all_tasks().await?.len(), 5);
        let mut candidates = super::Candidates::load(&db).await?;
        let (intent, id) = candidates
            .active
            .into_iter()
            .find(|(_, id)| id == first)
            .ok_or_else(|| anyhow::anyhow!("missing reference candidate"))?;
        candidates.active = Default::default();
        candidates.references.insert(id, intent);
        sqlx::query("UPDATE tasks SET cookies='different' WHERE id=$1")
            .bind(first)
            .execute(db.pool())
            .await?;
        let record = crate::db::CreateBatchRecord {
            batch_id: "changed",
            results: "[]",
        };
        assert!(
            db.commit_creation_at(&[], Some(record), None, None, Some(&candidates))
                .await
                .is_err()
        );
        assert!(db.load_create_batch_results("changed").await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn same_rss_claim_replays_winner_after_both_preflights() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let db = Db::open(root.path()).await?;
        let result = contend_for_rss_claim(&db).await;
        db.close().await;
        result
    }

    async fn contend_for_rss_claim(db: &Db) -> anyhow::Result<()> {
        use crate::db::DbError;

        let source = "rss-race-source";
        let guid = "rss-race-item";
        sqlx::query("INSERT INTO rss_sources (id, url) VALUES ($1, 'https://rss-race.test/feed')")
            .bind(source)
            .execute(db.pool())
            .await?;
        sqlx::query("INSERT INTO rss_items (source_id, guid) VALUES ($1, $2)")
            .bind(source)
            .bind(guid)
            .execute(db.pool())
            .await?;
        let other = db
            .claim_rss_download(source, guid, "session", false, "race-auto")
            .await?
            .unwrap();
        let claim = db
            .claim_rss_download(source, guid, "session", true, "race-manual")
            .await?
            .unwrap();

        // Neither caller has seen a receipt when it prepares its own provisional ID.
        for _ in 0..2 {
            assert_eq!(db.rss_creation_decision(source, guid, &claim).await?, None);
        }
        let commit = async |task: &str| {
            let row = NewTaskRow {
                id: task,
                url: "https://rss-race.test/file",
                save_dir: "/tmp",
                ..Default::default()
            };
            let effect = CreationEffect::Rss {
                source,
                guid,
                task,
                claim: &claim,
            };
            db.commit_creation(&[row], None, Some(effect)).await
        };
        let (left, right) = ("rss-race-left", "rss-race-right");
        let (winner, loser, replay) = match tokio::join!(commit(left), commit(right)) {
            (Ok(_), Err(error)) => (left, right, error),
            (Err(error), Ok(_)) => (right, left, error),
            results => anyhow::bail!("expected exactly one RSS commit: {results:?}"),
        };
        let DbError::RssReplay { task, created } = replay else {
            return Err(replay.into());
        };
        assert_eq!(task, winner);
        assert!(created);
        assert_eq!(db.rss_item(source, guid).await?.unwrap().task_id, winner);
        assert!(db.load_task_by_id(winner).await?.is_some());
        assert!(db.load_task_by_id(loser).await?.is_none());
        assert_eq!(
            db.rss_creation_decision(source, guid, &claim).await?,
            Some((task, true))
        );
        assert!(matches!(
            db.rss_creation_decision(source, guid, &other).await,
            Err(DbError::InvalidConfig(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn rss_manual_claim_supersedes_auto_and_reference_keeps_its_owner() -> anyhow::Result<()>
    {
        rss_reference(&Db::connect("sqlite::memory:").await?).await
    }

    async fn rss_reference(db: &Db) -> anyhow::Result<()> {
        sqlx::query("INSERT INTO rss_sources (id, url) VALUES ('s', 'https://example.test/rss')")
            .execute(db.pool())
            .await?;
        sqlx::query("INSERT INTO rss_items (source_id, guid) VALUES ('s', 'g')")
            .execute(db.pool())
            .await?;
        let auto = db
            .claim_rss_download("s", "g", "session", false, "auto-op")
            .await?
            .unwrap();
        assert!(
            db.claim_rss_download("s", "g", "session", false, "auto-op")
                .await?
                .is_none()
        );
        let manual = db
            .claim_rss_download("s", "g", "session", true, "manual-op")
            .await?
            .unwrap();
        assert_eq!(
            db.record_claim_failure("s", "g", &auto, "late", 1, |_| 1)
                .await?,
            0
        );
        let row = NewTaskRow {
            id: "old",
            save_dir: "/tmp",
            url: "https://example.test",
            ..Default::default()
        };
        db.insert_new_tasks(&[row], None).await?;
        let effect = |claim| CreationEffect::Rss {
            source: "s",
            guid: "g",
            task: "old",
            claim,
        };
        assert!(
            db.commit_creation(&[], None, Some(effect(&auto)))
                .await
                .is_err()
        );
        assert!(
            db.claim_rss_download("s", "g", "session", true, "manual-op")
                .await?
                .is_none()
        );
        db.mark_all_rss_items_read("s").await?;
        db.commit_creation(&[], None, Some(effect(&manual))).await?;
        let stored: String = sqlx::query_scalar(
            "SELECT download_receipt FROM rss_items WHERE source_id = 's' AND guid = 'g'",
        )
        .fetch_one(db.pool())
        .await?;
        let receipt = crate::download_manager::creation_receipt::ItemReceipt {
            operation: &manual,
            task: "old",
            created: false,
        };
        assert!(receipt.confirms(&stored));
        assert!(!receipt.confirms(&format!("{stored}00")));
        assert!(
            !crate::download_manager::creation_receipt::ItemReceipt {
                operation: &auto,
                ..receipt
            }
            .confirms(&stored)
        );
        assert!(
            !crate::download_manager::creation_receipt::ItemReceipt {
                created: true,
                ..receipt
            }
            .confirms(&stored)
        );
        assert!(
            db.commit_creation(&[], None, Some(effect(&manual)))
                .await
                .is_err()
        );
        assert_eq!(db.rss_item("s", "g").await?.unwrap().task_id, "old");
        assert!(
            db.load_task_by_id("old")
                .await?
                .unwrap()
                .rss_source_id
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn read_all_fences_auto_and_manual_failure_keeps_disposition() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        sqlx::query("INSERT INTO rss_sources (id, url) VALUES ('s', 'https://example.test')")
            .execute(db.pool())
            .await?;
        sqlx::query("INSERT INTO rss_items (source_id, guid) VALUES ('s', 'g')")
            .execute(db.pool())
            .await?;
        let auto = db
            .claim_rss_download("s", "g", "session", false, "auto-op")
            .await?
            .unwrap();
        db.mark_all_rss_items_read("s").await?;
        assert!(!db.release_rss_download("s", "g", &auto).await?);
        let manual = db
            .claim_rss_download("s", "g", "session", true, "manual-op")
            .await?
            .unwrap();
        assert_eq!(
            db.record_claim_failure("s", "g", &manual, "failed", 2, |_| 10)
                .await?,
            0
        );
        assert_eq!(
            db.rss_item("s", "g").await?.unwrap().status,
            crate::rss::model::RssItemStatus::Ignored
        );
        assert!(
            db.claim_rss_download("s", "g", "session", false, "auto-op")
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn rejected_batch_and_replay_never_replace_saved_credentials() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        let mut manager = sched_manager(&db, 1);
        let submit = |password: &str| {
            vec![NewTaskSpec {
                url: "https://example.test/file".into(),
                start_paused: true,
                http_user: "test".into(),
                http_password: password.into(),
                save_site_auth: true,
                ..Default::default()
            }]
        };
        let key = crate::site_auth::SITE_AUTH_CONFIG_KEY;
        sqlx::query(
            "CREATE TRIGGER refuse_batch BEFORE INSERT ON task_create_batches
            BEGIN SELECT RAISE(ABORT, 'refused'); END",
        )
        .execute(db.pool())
        .await?;
        assert!(
            manager
                .create_tasks_batch("same", submit("first"))
                .await
                .is_err()
        );
        assert!(db.get_config(key).await?.is_none());
        sqlx::query("DROP TRIGGER refuse_batch")
            .execute(db.pool())
            .await?;
        let original = manager
            .create_tasks_batch("same", submit("accepted"))
            .await?;
        let saved = db
            .get_config(key)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing credentials"))?;
        assert!(saved.contains("accepted"));
        assert_eq!(
            manager.create_tasks_batch("same", submit("replay")).await?,
            original
        );
        assert_eq!(db.get_config(key).await?, Some(saved));
        assert_eq!(db.load_all_tasks().await?.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn group_receipt_preserves_rejected_middle_slot() -> anyhow::Result<()> {
        use super::super::{CreateGroupSpec, GroupItemSpec};
        let db = Db::connect("sqlite::memory:").await?;
        let mut manager = sched_manager(&db, 1);
        let root = tempfile::tempdir()?;
        let group = manager
            .admit_task_group(CreateGroupSpec {
                base_save_dir: root.path().to_string_lossy().into_owned(),
                start_paused: true,
                items: [
                    "https://example.test/a",
                    "thunder://!",
                    "https://example.test/b",
                ]
                .into_iter()
                .map(|url| GroupItemSpec {
                    url: url.into(),
                    ..Default::default()
                })
                .collect(),
                ..Default::default()
            })
            .await?;
        let receipt: String =
            sqlx::query_scalar("SELECT creation_receipt FROM task_groups WHERE id=$1")
                .bind(group.group_id().unwrap())
                .fetch_one(db.pool())
                .await?;
        let outcomes: Vec<BatchItemOutcome> = serde_json::from_str(&receipt)?;
        assert!(matches!(outcomes.as_slice(), [BatchItemOutcome::Created(a),
            BatchItemOutcome::Rejected(CreateRejection::InvalidThunderLink(_)),
            BatchItemOutcome::Created(b)] if a != b));
        assert_eq!(db.load_all_tasks().await?.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn later_category_selection_rejects_replaced_directory() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let category = root.path().join("video");
        std::fs::create_dir(&category)?;
        let db = Db::connect("sqlite::memory:").await?;
        let route = crate::category_route::CategoryRoute {
            base_dir: root.path().to_string_lossy().into_owned(),
            other_dir: category.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let column = route.to_column()?;
        db.insert_new_tasks(
            &[NewTaskRow {
                id: "late-route",
                save_dir: &route.base_dir,
                category_route: &column,
                ..Default::default()
            }],
            None,
        )
        .await?;
        assert_eq!(db.load_task_category_route("late-route").await?, column);
        std::fs::rename(&category, root.path().join("old"))?;
        std::fs::create_dir(&category)?;
        assert!(db.load_task_category_route("late-route").await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn fission_rejects_replaced_mother_and_sibling_directories() -> anyhow::Result<()> {
        use crate::db::{FissionSpec, GroupSiblingSpec};

        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let group = root.join("album");
        let mother = group.join("mother");
        let sibling = group.join("sibling");
        std::fs::create_dir_all(&mother)?;
        std::fs::create_dir(&sibling)?;

        let db = Db::connect("sqlite::memory:").await?;
        let url = "https://example.test/album";
        db.insert_new_tasks(
            &[NewTaskRow {
                id: "mother",
                url,
                save_dir: root.to_str().unwrap(),
                ..Default::default()
            }],
            None,
        )
        .await?;
        db.fission_into_group(&FissionSpec {
            group_id: "group".into(),
            group_name: "album".into(),
            group_base_dir: root.to_str().unwrap().into(),
            group_save_dir: group.to_str().unwrap().into(),
            group_source_url: url.into(),
            mother_task_id: "mother".into(),
            mother_resolver_item: "a".into(),
            mother_file_name: "a.bin".into(),
            mother_save_dir: mother.to_str().unwrap().into(),
            mother_total_bytes: 1,
            mother_status: 2,
            siblings: vec![GroupSiblingSpec {
                id: "sibling".into(),
                file_name: "b.bin".into(),
                save_dir: sibling.to_str().unwrap().into(),
                resolver_item: "b".into(),
                total_bytes: 1,
                status: 2,
            }],
        })
        .await?;

        for (id, path) in [("mother", mother), ("sibling", sibling)] {
            // Replace before the first hold: fission itself must bind the directory.
            let original = root.join(id);
            std::fs::rename(&path, &original)?;
            std::fs::create_dir(&path)?;
            let directory = path.to_str().unwrap();
            assert!(
                db.hold_task_destination(id, directory).await.is_err(),
                "{id} accepted a replacement directory"
            );
            std::fs::remove_dir(&path)?;
            std::fs::rename(original, &path)?;
            db.hold_task_destination(id, directory).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn group_insert_rollback_includes_earlier_members() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        let member = || NewTaskRow {
            id: "duplicate",
            group_id: "group",
            save_dir: "/tmp",
            ..Default::default()
        };
        let group = CreationEffect::Group {
            id: "group",
            receipt: String::from("[]"),
            name: "album",
            source: "https://example.test",
            directory: "/tmp",
            base: "/tmp",
        };
        assert!(
            db.commit_creation(&[member(), member()], None, Some(group))
                .await
                .is_err()
        );
        assert!(db.load_group_dir_facts().await?.is_empty());
        assert!(db.load_all_tasks().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn html_copy_distinguishes_new_intent_from_lost_reply() -> anyhow::Result<()> {
        html_copy_receipts(&Db::connect("sqlite::memory:").await?).await
    }

    async fn html_copy_receipts(db: &Db) -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().canonicalize()?;
        let save_dir = root.to_str().unwrap();
        let url = "https://html-copy.test/file";
        let original = "html-copy-failed";
        db.insert_task(original, url, "file", save_dir, 1, 0, "", "", "", 4)
            .await?;
        let revision = db.redownload_revision(original).await?.unwrap();
        let new_copy = async |id: &str| -> anyhow::Result<String> {
            let row = NewTaskRow {
                id,
                url,
                save_dir,
                html_only: true,
                ..Default::default()
            };
            let effect = CreationEffect::Html { original, revision };
            db.commit_creation(&[row], None, Some(effect)).await?;
            let operation: String = sqlx::query_scalar(
                "SELECT creation_operation FROM task_creation_roots WHERE task_id=$1",
            )
            .bind(id)
            .fetch_one(db.pool())
            .await?;
            assert!(!operation.is_empty());
            Ok(operation)
        };

        let (first, second) = ("html-copy-a", "html-copy-b");
        let first_operation = new_copy(first).await?;
        let second_operation = new_copy(second).await?;
        assert_ne!(first_operation, second_operation);

        // A late confirmation of the first intent must not submit another copy.
        assert!(db.creation_committed(first, &first_operation).await?);
        assert!(db.creation_committed(second, &second_operation).await?);
        assert!(!db.creation_committed(first, &second_operation).await?);
        assert_eq!(db.redownload_revision(original).await?, Some(revision));
        assert_eq!(db.load_task_by_id(original).await?.unwrap().status, 4);
        let copies: Vec<String> =
            sqlx::query_scalar("SELECT id FROM tasks WHERE url=$1 AND id<>$2 ORDER BY id")
                .bind(url)
                .bind(original)
                .fetch_all(db.pool())
                .await?;
        assert_eq!(copies, [first, second]);
        Ok(())
    }

    #[tokio::test]
    async fn html_copy_rejects_a_source_changed_back_before_commit() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        db.insert_task(
            "failed",
            "https://example.test/file",
            "file",
            "/tmp",
            1,
            0,
            "",
            "",
            "",
            4,
        )
        .await?;
        let revision = db.redownload_revision("failed").await?.unwrap();
        sqlx::query("UPDATE tasks SET url='https://example.test/other'")
            .execute(db.pool())
            .await?;
        sqlx::query("UPDATE tasks SET url='https://example.test/file'")
            .execute(db.pool())
            .await?;
        let row = NewTaskRow {
            id: "copy",
            url: "https://example.test/file",
            save_dir: "/tmp",
            html_only: true,
            ..Default::default()
        };
        let effect = CreationEffect::Html {
            original: "failed",
            revision,
        };
        assert!(
            db.commit_creation(&[row], None, Some(effect))
                .await
                .is_err()
        );
        assert!(db.load_task_by_id("copy").await?.is_none());
        assert_eq!(db.load_task_by_id("failed").await?.unwrap().status, 4);
        Ok(())
    }

    #[tokio::test]
    async fn torrent_source_is_checked_at_commit_and_not_owned_by_the_child() -> anyhow::Result<()>
    {
        use crate::db::TorrentSourceFence;
        let db = Db::connect("sqlite::memory:").await?;
        let root = tempfile::tempdir()?;
        let dir = root.path().to_str().unwrap();
        let path = root.path().join("source.TORRENT");
        std::fs::write(&path, b"original")?;
        db.insert_task(
            "source",
            "https://example.test/source",
            "source.TORRENT",
            dir,
            1,
            8,
            "",
            "q",
            "",
            3,
        )
        .await?;
        let acquire = || TorrentSourceFence::acquire(&db, "source", dir, "source.TORRENT", "q");
        let row = |id| NewTaskRow {
            id,
            url: "torrent-file://source.TORRENT",
            save_dir: dir,
            queue_id: "q",
            torrent_file_bytes: b"original",
            ..Default::default()
        };
        let old = acquire().await?;
        std::fs::rename(&path, root.path().join("old"))?;
        std::fs::write(&path, b"replaced")?;
        assert!(
            db.commit_creation(&[row("child")], None, Some(CreationEffect::Torrent(&old)))
                .await
                .is_err()
        );
        assert!(db.load_task_by_id("child").await?.is_none());
        assert!(db.load_torrent_file_bytes("child").await?.is_none());
        std::fs::write(&path, b"original")?;
        let stale = acquire().await?;
        sqlx::query("UPDATE tasks SET result_revision=result_revision+1 WHERE id='source'")
            .execute(db.pool())
            .await?;
        assert!(
            db.commit_creation(&[row("child")], None, Some(CreationEffect::Torrent(&stale)))
                .await
                .is_err()
        );
        let queued = acquire().await?;
        sqlx::query("UPDATE tasks SET queue_id='other' WHERE id='source'")
            .execute(db.pool())
            .await?;
        sqlx::query("UPDATE tasks SET queue_id='q' WHERE id='source'")
            .execute(db.pool())
            .await?;
        assert!(
            db.commit_creation(
                &[row("child")],
                None,
                Some(CreationEffect::Torrent(&queued))
            )
            .await
            .is_err()
        );
        let current = acquire().await?;
        db.commit_creation(
            &[row("child")],
            None,
            Some(CreationEffect::Torrent(&current)),
        )
        .await?;
        assert_eq!(std::fs::read(&path)?, b"original");
        sqlx::query("DELETE FROM tasks WHERE id='source'")
            .execute(db.pool())
            .await?;
        assert!(
            db.commit_creation(
                &[row("late")],
                None,
                Some(CreationEffect::Torrent(&current))
            )
            .await
            .is_err()
        );
        assert!(db.load_task_by_id("late").await?.is_none());
        assert_eq!(
            db.load_torrent_file_bytes("child").await?.unwrap(),
            b"original"
        );
        Ok(())
    }

    #[tokio::test]
    async fn removed_rss_item_rolls_back_task_and_torrent() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        let row = NewTaskRow {
            id: "late",
            url: "torrent-file://local",
            save_dir: "/tmp",
            torrent_file_bytes: b"torrent",
            ..Default::default()
        };
        let effect = CreationEffect::Rss {
            source: "removed",
            guid: "stale",
            task: "late",
            claim: "expired",
        };
        assert!(
            db.commit_creation(&[row], None, Some(effect))
                .await
                .is_err()
        );
        assert!(db.load_task_by_id("late").await?.is_none());
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrent_files")
            .fetch_one(db.pool())
            .await?;
        assert_eq!(count, 0);
        Ok(())
    }

    #[cfg(feature = "bt")]
    #[tokio::test]
    async fn local_seed_torrent_failure_leaves_no_shell() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        let plan = crate::bt_local_seed::LocalSeedPlan {
            torrent_bytes: vec![1, 2, 3],
            save_dir: "/tmp".into(),
            file_name: "seed".into(),
            total_bytes: 1024,
            is_directory: true,
        };
        sqlx::query("CREATE TRIGGER reject_seed BEFORE INSERT ON torrent_files BEGIN SELECT RAISE(ABORT, 'rejected'); END")
            .execute(db.pool()).await?;
        assert!(
            super::insert_seed(&db, "seed", &plan, "main", Default::default())
                .await
                .is_err()
        );
        assert!(db.load_task_by_id("seed").await?.is_none());
        sqlx::query("DROP TRIGGER reject_seed")
            .execute(db.pool())
            .await?;
        let task = super::insert_seed(&db, "seed", &plan, "main", Default::default()).await?;
        assert_eq!(
            (task.status, task.downloaded_bytes, task.is_directory),
            (3, 1024, true)
        );
        assert_eq!(
            db.load_torrent_file_bytes("seed").await?,
            Some(plan.torrent_bytes)
        );
        Ok(())
    }
}
