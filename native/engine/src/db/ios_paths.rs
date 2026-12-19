//! Run under the SQLite writer lease, before recovery, snapshots and file scans.

use std::collections::BTreeMap;
use std::path::Path;

use futures_util::TryStreamExt;
use serde_json::Value;
use sqlx::{Any, Row, Transaction};

use super::{CONFIG_UPSERT, Db, DbError};
#[path = "../../../ios_documents.rs"]
mod ios_documents;
use ios_documents::Documents;

// The first migration could leave creation grants and journals on the old path
// even when its marker and tasks already name the current container.
const MARKER: &str = "migration_ios_documents_v2";

pub(super) async fn migrate(db: &Db, dir: &Path) -> Result<(), DbError> {
    let Some(documents) = Documents::from_data_dir(dir) else {
        return Ok(());
    };
    if db.get_config(MARKER).await?.as_deref() == Some(&documents.root) {
        return Ok(());
    }

    let mut tx = db.pool.begin().await?;
    check_pending(&mut tx, &documents).await?;
    migrate_roots(db, &mut tx, &documents).await?;
    migrate_tasks(&mut tx, &documents).await?;
    for (select, update) in [
        (
            "SELECT rowid, default_save_dir FROM queues",
            "UPDATE queues SET default_save_dir = $1 WHERE rowid = $2",
        ),
        (
            "SELECT rowid, save_dir FROM task_groups",
            "UPDATE task_groups SET save_dir = $1 WHERE rowid = $2",
        ),
        (
            "SELECT rowid, base_dir FROM task_groups",
            "UPDATE task_groups SET base_dir = $1 WHERE rowid = $2",
        ),
        (
            "SELECT rowid, save_dir FROM rss_sources",
            "UPDATE rss_sources SET save_dir = $1 WHERE rowid = $2",
        ),
    ] {
        let rows: Vec<(i64, String)> = sqlx::query_as(select).fetch_all(&mut *tx).await?;
        for (id, dir) in rows {
            if let Some(new) = documents.rebase(&dir) {
                sqlx::query(update)
                    .bind(new)
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
            }
        }
    }
    let saved: Option<String> =
        sqlx::query_scalar("SELECT value FROM config WHERE key = 'default_save_dir'")
            .fetch_optional(&mut *tx)
            .await?;
    if let Some(new) = saved.and_then(|dir| documents.rebase(&dir)) {
        sqlx::query("UPDATE config SET value = $1 WHERE key = 'default_save_dir'")
            .bind(new)
            .execute(&mut *tx)
            .await?;
        let revision = Db::stored_config_revision(&mut tx)
            .await
            .map_err(|e| DbError::InvalidConfig(e.to_string()))?
            .checked_add(1)
            .ok_or_else(|| DbError::InvalidConfig("config revision overflow".into()))?;
        Db::store_config_revision(&mut tx, revision)
            .await
            .map_err(|e| DbError::InvalidConfig(e.to_string()))?;
    }
    sqlx::query(CONFIG_UPSERT)
        .bind(MARKER)
        .bind(documents.root)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

fn conflict() -> DbError {
    DbError::InvalidConfig("cannot prove iOS destination migration".into())
}

// Inspect both public and private paths in opaque recovery records, never
// rewrite them. JSON keys can also be paths (for example edit move pairs).
fn stale_path(documents: &Documents<'_>, path: &str) -> bool {
    documents.rebase(path).is_some()
        || path
            .split_once("/Library/")
            .is_some_and(|(home, _)| documents.rebase(&format!("{home}/Documents")).is_some())
}

fn stale_evidence(documents: &Documents<'_>, value: &Value) -> bool {
    match value {
        Value::String(path) => stale_path(documents, path),
        Value::Array(items) => items.iter().any(|item| stale_evidence(documents, item)),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, item)| stale_path(documents, key) || stale_evidence(documents, item)),
        _ => false,
    }
}

// Before any write, fence both sides of outstanding operations, including
// committed publications still awaiting retirement and taskless shared cleanup.
// Historical decisions are not replayable intents and must not be re-signed.
async fn check_pending(
    tx: &mut Transaction<'_, Any>,
    documents: &Documents<'_>,
) -> Result<(), DbError> {
    let mut rows = sqlx::query(
        "WITH pending(task, dir, evidence) AS (
            SELECT task_id, old_dir, manifest FROM output_publications
            UNION ALL SELECT task_id, save_dir, '' FROM removal_plans
            UNION ALL SELECT task_id, save_dir, evidence FROM removal_deferred
            UNION ALL SELECT task_id, '', evidence FROM removal_steps WHERE phase <> 'removed'
            UNION ALL SELECT NULL, save_dir, evidence FROM shared_cleanup_members m
                      WHERE phase IN ('pending','in_flight','retained','stopped_unknown')
                      AND NOT EXISTS (SELECT 1 FROM removal_observations o WHERE o.member_id=m.member_id)
            UNION ALL SELECT task_id, '', prior FROM source_mark_intents
            UNION ALL SELECT id, '', finalize_receipt FROM tasks WHERE finalize_receipt <> ''
            UNION ALL SELECT id, '', source_mark_receipt FROM tasks WHERE source_mark_receipt <> ''
            UNION ALL SELECT id, '', offline_audio_cleanup FROM tasks WHERE offline_audio_cleanup <> ''
            UNION ALL SELECT id, '', file_clear_receipt FROM tasks
                      WHERE file_missing=3 OR file_clear_receipt <> ''
            UNION ALL SELECT id, '', '' FROM tasks
                      WHERE status IN (3,4) AND result_revision=9223372036854775807
            UNION ALL SELECT substr(key,length('task_edit_move_')+1), '', value
                      FROM config WHERE key GLOB 'task_edit_move_*'
            UNION ALL SELECT substr(key,length('bt_move_')+1), '', value
                      FROM config WHERE key GLOB 'bt_move_*'
            UNION ALL SELECT NULL, '', value FROM config WHERE key GLOB 'bt_flat_move_cleanup_*'
        )
        SELECT p.dir, p.evidence, coalesce(t.save_dir,''), coalesce(t.category_route,''),
               coalesce(r.directory,''), coalesce(r.reuse_dir,''), coalesce(r.route_stamps,'')
        FROM pending p LEFT JOIN tasks t ON t.id=p.task
        LEFT JOIN task_creation_roots r ON r.task_id=p.task",
    )
    .fetch(&mut **tx);
    while let Some(row) = rows.try_next().await? {
        for index in [0, 2, 4, 5] {
            if stale_path(documents, row.try_get(index)?) {
                return Err(conflict());
            }
        }
        if rebase_route(documents, row.try_get(3)?).is_some() {
            return Err(conflict());
        }
        for index in [1, 6] {
            let raw: &str = row.try_get(index)?;
            if raw.is_empty() {
                continue;
            }
            let json = ["ready:", "installed:", "routing:", "restart:", "torrent:"]
                .into_iter()
                .find_map(|prefix| raw.strip_prefix(prefix))
                .unwrap_or(raw);
            let value: Value = serde_json::from_str(json).map_err(|_| conflict())?;
            if stale_evidence(documents, &value) {
                return Err(conflict());
            }
        }
    }
    Ok(())
}

fn relocate(
    documents: &Documents<'_>,
    directory: &mut String,
    stamp: &mut String,
) -> Result<bool, DbError> {
    let Some(new) = documents.rebase(directory) else {
        return Ok(false);
    };
    *stamp = fluxdown_storage_guard::destination::relocate_documents(
        Path::new(directory),
        Path::new(&new),
        Path::new(&documents.root),
        stamp,
    )?;
    *directory = new;
    Ok(true)
}

async fn migrate_roots(
    db: &Db,
    tx: &mut Transaction<'_, Any>,
    documents: &Documents<'_>,
) -> Result<(), DbError> {
    let mut cursor = i64::MIN;
    loop {
        let rows = sqlx::query(
            "SELECT r.rowid, r.directory, r.stamp, r.reuse_dir, r.reuse_stamp, r.route_stamps,
                    t.category_route, t.save_dir FROM task_creation_roots r JOIN tasks t ON t.id=r.task_id
             WHERE r.rowid > $1 ORDER BY r.rowid LIMIT 256",
        )
        .bind(cursor)
        .fetch_all(&mut **tx)
        .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            cursor = row.try_get(0)?;
            let mut directory = row.try_get(1)?;
            let mut stamp = row.try_get(2)?;
            let mut reuse = row.try_get(3)?;
            let mut reuse_stamp = row.try_get(4)?;
            let mut routes: String = row.try_get(5)?;
            let relocated = relocate(documents, &mut directory, &mut stamp)?;
            let mut changed = relocated | relocate(documents, &mut reuse, &mut reuse_stamp)?;
            let saved: &str = row.try_get(7)?;
            let moved = documents.rebase(saved);
            let destination = moved.as_deref().unwrap_or(saved);
            let mut anchored = destination == directory;
            if moved.is_some() && anchored && !relocated {
                fluxdown_storage_guard::destination::verify(Path::new(destination), &stamp)?;
            }
            let route: &str = row.try_get(6)?;
            let updated = rebase_route(documents, route);
            if !routes.is_empty() {
                let original: BTreeMap<String, String> =
                    serde_json::from_str(&routes).map_err(|_| conflict())?;
                let mut mapped = BTreeMap::new();
                for (mut path, mut evidence) in original {
                    changed |= relocate(documents, &mut path, &mut evidence)?;
                    if mapped.insert(path, evidence).is_some() {
                        return Err(conflict());
                    }
                }
                if changed || updated.is_some() || moved.is_some() {
                    if !anchored && let Some(evidence) = mapped.get(destination) {
                        fluxdown_storage_guard::destination::verify(
                            Path::new(destination),
                            evidence,
                        )?;
                        anchored = true;
                    }
                    routes = serde_json::to_string(&mapped).map_err(std::io::Error::other)?;
                    db.verify_route_anchors(updated.as_deref().unwrap_or(route), &routes)
                        .await?;
                }
            }
            if (changed || moved.is_some()) && !anchored {
                return Err(conflict());
            }
            if changed {
                sqlx::query(
                    "UPDATE task_creation_roots SET directory=$1, stamp=$2, reuse_dir=$3,
                     reuse_stamp=$4, route_stamps=$5 WHERE rowid=$6 RETURNING rowid",
                )
                .bind(directory)
                .bind(stamp)
                .bind(reuse)
                .bind(reuse_stamp)
                .bind(routes)
                .bind(cursor)
                .fetch_one(&mut **tx)
                .await?;
            }
        }
    }
}

// Bound memory for large histories. Only the ordinary startup scan may reconcile
// missing flags, since it also protects active downloads and explicit clears.
async fn migrate_tasks(
    tx: &mut Transaction<'_, Any>,
    documents: &Documents<'_>,
) -> Result<(), DbError> {
    let mut cursor = i64::MIN;
    loop {
        let rows = sqlx::query(
            "SELECT t.rowid, t.save_dir, t.category_route, t.status, t.result_revision,
                    m.save_dir, o.evidence, t.id
             FROM tasks t LEFT JOIN missing_candidates m ON m.task_id=t.id
             LEFT JOIN delivery_observations o ON o.task_id=t.id
             WHERE t.rowid > $1 ORDER BY t.rowid LIMIT 256",
        )
        .bind(cursor)
        .fetch_all(&mut **tx)
        .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            cursor = row.try_get(0)?;
            let route: &str = row.try_get(2)?;
            let new_route = rebase_route(documents, route);
            let new_dir = documents.rebase(row.try_get(1)?);
            let candidate: Option<&str> = row.try_get(5)?;
            let observation: Option<&str> = row.try_get(6)?;
            // These are scanner caches, not operation receipts. A v1 migration
            // may already have moved the task without invalidating its caches.
            if (candidate.is_some() || observation.is_some())
                && (new_dir.is_some()
                    || candidate.is_some_and(|path| stale_path(documents, path))
                    || observation.is_some_and(|raw| {
                        serde_json::from_str(raw)
                            .map_or(true, |value| stale_evidence(documents, &value))
                    }))
            {
                for sql in [
                    "DELETE FROM missing_candidates WHERE task_id=$1",
                    "DELETE FROM delivery_observations WHERE task_id=$1",
                ] {
                    sqlx::query(sql)
                        .bind(row.try_get::<&str, _>(7)?)
                        .execute(&mut **tx)
                        .await?;
                }
            }
            if let Some(new_dir) = new_dir {
                let status: i32 = row.try_get(3)?;
                let revision: i64 = row.try_get(4)?;
                sqlx::query(
                    "UPDATE tasks SET save_dir=$1, category_route=$2 WHERE rowid=$3 RETURNING id",
                )
                .bind(&new_dir)
                .bind(new_route.as_deref().unwrap_or(route))
                .bind(cursor)
                .fetch_one(&mut **tx)
                .await?;
                if matches!(status, 3 | 4) {
                    // A container rename is not a new result. Undo only the one
                    // expected trigger increment under the same writer transaction.
                    sqlx::query(
                        "UPDATE tasks SET result_revision=$1 WHERE rowid=$2 AND save_dir=$3
                         AND status=$4 AND result_revision=$5 RETURNING id",
                    )
                    .bind(revision)
                    .bind(cursor)
                    .bind(new_dir)
                    .bind(status)
                    .bind(revision.checked_add(1).ok_or_else(conflict)?)
                    .fetch_one(&mut **tx)
                    .await?;
                }
            } else if let Some(route) = new_route {
                sqlx::query("UPDATE tasks SET category_route=$1 WHERE rowid=$2 RETURNING id")
                    .bind(route)
                    .bind(cursor)
                    .fetch_one(&mut **tx)
                    .await?;
            }
        }
    }
}

fn rebase_route(documents: &Documents<'_>, raw: &str) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    let mut route = match serde_json::from_str::<Value>(raw) {
        Ok(route) => route,
        Err(error) => {
            tracing::warn!(%error, "preserving invalid category route during iOS migration");
            return None;
        }
    };
    let mut changed = false;
    for key in [
        "/baseDir",
        "/otherDir",
        "/archive/categoryDir",
        "/archive/baseDir",
    ] {
        if let Some(path) = route.pointer_mut(key) {
            changed |= documents.rebase_value(path);
        }
    }
    if let Some(rules) = route.get_mut("rules") {
        changed |= documents.rebase_categories(rules);
    }
    if let Some(Value::Object(categories)) = route.get_mut("archiveCategories") {
        for path in categories.values_mut() {
            changed |= documents.rebase_value(path);
        }
    }
    changed.then(|| route.to_string())
}

#[cfg(test)]
mod tests {
    use super::{Db, Documents, MARKER, Path, Value, migrate};
    use serde_json::json;

    const OLD: &str = "/private/var/mobile/Containers/Data/Application/11111111-1111-1111-1111-111111111111/Documents";
    const HOME: &str =
        "/var/mobile/Containers/Data/Application/22222222-2222-2222-2222-222222222222";

    #[test]
    fn accepts_only_sandbox_documents_and_preserves_the_relative_path() {
        let data = format!("{HOME}/Library/Application Support/fluxdown");
        let docs = Documents::from_data_dir(Path::new(&data)).expect("sandbox");
        assert_eq!(docs.rebase(OLD), Some(format!("{HOME}/Documents")));
        for path in [
            format!("{OLD}Backup/test"),
            format!("{OLD}/../Library"),
            format!("{HOME}/Documents/目录"),
            format!("{HOME}/Library/Documents"),
            "/var/mobile/Containers/Data/Application/other/Documents".into(),
            "/mnt/share/Documents/video".into(),
            "Documents/video".into(),
        ] {
            assert_eq!(docs.rebase(&path), None);
        }
    }

    #[tokio::test]
    async fn repairs_legacy_marker_and_rejects_foreign_category_objects() -> anyhow::Result<()> {
        use fluxdown_storage_guard::destination::{capture, verify};
        use std::fs;

        let tmp = tempfile::tempdir()?;
        let apps = tmp.path().join("Containers/Data/Application");
        let old = apps.join(uuid::Uuid::new_v4().to_string());
        let new = apps.join(uuid::Uuid::new_v4().to_string());
        let docs = old.join("Documents");
        let category = docs.join("video");
        let data = new.join("Library/Application Support/fluxdown");
        fs::create_dir_all(&category)?;
        fs::create_dir_all(old.join("Library/Application Support/fluxdown"))?;
        let db = Db::connect("sqlite::memory:").await?;
        let current = new.join("Documents");
        let target = current.join("video");
        db.set_config("migration_ios_documents", current.to_str().unwrap())
            .await?;
        let route = json!({"baseDir": current, "otherDir": target});
        sqlx::query(
            "INSERT INTO tasks(id,url,file_name,save_dir,category_route,created_at,status,result_revision)
             VALUES('t','url','file',$1,$2,'',3,17)",
        )
        .bind(target.to_str().unwrap())
        .bind(route.to_string())
        .execute(&db.pool)
        .await?;
        let routes = json!({
            (docs.to_str().unwrap()): capture(&docs)?,
            (category.to_str().unwrap()): capture(&category)?,
        });
        sqlx::query(
            "INSERT INTO task_creation_roots(task_id,directory,stamp,reuse_dir,reuse_stamp,
             route_stamps,creation_operation) VALUES('t',$1,$2,$3,$4,$5,'original')",
        )
        .bind(category.to_str().unwrap())
        .bind(capture(&category)?)
        .bind(docs.to_str().unwrap())
        .bind(capture(&docs)?)
        .bind(routes.to_string())
        .execute(&db.pool)
        .await?;
        fs::rename(&old, &new)?;
        let mut collision = routes.clone();
        collision[target.to_str().unwrap()] = json!(capture(&target)?);
        let update = "UPDATE task_creation_roots SET route_stamps=$1 WHERE task_id='t'";
        sqlx::query(update)
            .bind(collision.to_string())
            .execute(&db.pool)
            .await?;
        assert!(migrate(&db, &data).await.is_err());
        sqlx::query(update)
            .bind(routes.to_string())
            .execute(&db.pool)
            .await?;
        fs::rename(&target, current.join("original"))?;
        fs::create_dir(&target)?;
        assert!(migrate(&db, &data).await.is_err());
        assert_eq!(db.get_config(MARKER).await?, None);
        fs::remove_dir(&target)?;
        fs::rename(current.join("original"), &target)?;
        migrate(&db, &data).await?;
        let (dir, stamp, reuse, reuse_stamp, operation): (String, String, String, String, String) =
            sqlx::query_as(
                "SELECT directory,stamp,reuse_dir,reuse_stamp,creation_operation
                 FROM task_creation_roots WHERE task_id='t'",
            )
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(Path::new(&dir), target);
        assert_eq!(Path::new(&reuse), current);
        assert_eq!(operation, "original");
        verify(&target, &stamp)?;
        verify(&current, &reuse_stamp)?;
        assert_eq!(
            serde_json::from_str::<Value>(&db.load_task_category_route("t").await?)?,
            route
        );
        Ok(())
    }

    #[tokio::test]
    async fn pending_evidence_blocks_rebase_before_terminal_revision_changes() -> anyhow::Result<()>
    {
        let db = Db::connect("sqlite::memory:").await?;
        let data = format!("{HOME}/Library/Application Support/fluxdown");
        let data = Path::new(&data);
        sqlx::query(
            "INSERT INTO tasks(id,url,file_name,save_dir,created_at,status,result_revision)
             VALUES('t','url','file',$1,'',3,17)",
        )
        .bind(OLD)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "INSERT INTO output_publications(operation,task_id,worker_nonce,old_dir,old_name,
             old_revision,old_request,manifest,committed) VALUES('op','t','run',$1,'file',17,0,'{}',1)",
        )
        .bind(OLD)
        .execute(&db.pool)
        .await?;
        assert!(migrate(&db, data).await.is_err());
        sqlx::query("DELETE FROM output_publications")
            .execute(&db.pool)
            .await?;
        for set in [
            "UPDATE tasks SET finalize_receipt=$1 WHERE id='t'",
            "UPDATE tasks SET source_mark_receipt=$1 WHERE id='t'",
            "UPDATE tasks SET offline_audio_cleanup=$1 WHERE id='t'",
            "UPDATE tasks SET file_clear_receipt=$1 WHERE id='t'",
        ] {
            sqlx::query(set).bind("unknown").execute(&db.pool).await?;
            assert!(migrate(&db, data).await.is_err());
            assert_eq!(db.get_config(MARKER).await?, None);
            sqlx::query(set).bind("").execute(&db.pool).await?;
        }
        let before: (String, i64) =
            sqlx::query_as("SELECT save_dir,result_revision FROM tasks WHERE id='t'")
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(before, (OLD.to_owned(), 17));
        migrate(&db, data).await?;
        let after: (String, i64) =
            sqlx::query_as("SELECT save_dir,result_revision FROM tasks WHERE id='t'")
                .fetch_one(&db.pool)
                .await?;
        assert_eq!(after, (format!("{HOME}/Documents"), 17));
        Ok(())
    }

    #[tokio::test]
    async fn journal_with_only_an_old_private_member_blocks_marker_upgrade() -> anyhow::Result<()> {
        let db = Db::connect("sqlite::memory:").await?;
        let data = format!("{HOME}/Library/Application Support/fluxdown");
        let current = format!("{HOME}/Documents");
        db.set_config("migration_ios_documents", &current).await?;
        let old_home = OLD.strip_suffix("/Documents").unwrap();
        let path = format!("{old_home}/Library/Application Support/fluxdown/transfer-work/x/part");
        let manifest = json!({"partial": path, "destination": current}).to_string();
        sqlx::query(
            "INSERT INTO output_publications(operation,task_id,worker_nonce,old_dir,old_name,
             old_revision,old_request,manifest) VALUES('op','t','run',$1,'file',17,0,$2)",
        )
        .bind(&current)
        .bind(&manifest)
        .execute(&db.pool)
        .await?;
        assert!(migrate(&db, Path::new(&data)).await.is_err());
        assert_eq!(db.get_config(MARKER).await?, None);
        let saved: String = sqlx::query_scalar("SELECT manifest FROM output_publications")
            .fetch_one(&db.pool)
            .await?;
        assert_eq!(saved, manifest);
        Ok(())
    }

    #[tokio::test]
    async fn migration_rolls_back_and_retries_all_destinations()
    -> Result<(), Box<dyn std::error::Error>> {
        let db = Db::connect("sqlite::memory:").await?;
        let data = format!("{HOME}/Library/Application Support/fluxdown");
        let current = format!("{HOME}/Documents");
        db.set_config("default_save_dir", OLD).await?;
        let route = json!({
            "baseDir": OLD, "otherDir": OLD, "rules": [{"saveDir": OLD, "urlPattern": OLD}],
            "archive": {"categoryDir": OLD, "baseDir": OLD}, "archiveCategories": {"video": OLD},
            "future": OLD
        });
        sqlx::query(
            "INSERT INTO tasks (id, url, file_name, save_dir, created_at, category_route)
                     VALUES ('t', 'url', 'test', $1, '', $2)",
        )
        .bind(OLD)
        .bind(route.to_string())
        .execute(&db.pool)
        .await?;
        for sql in [
            "INSERT INTO queues (id, name, default_save_dir) VALUES ('q', 'queue', $1)",
            "INSERT INTO task_groups (id, name, save_dir, base_dir, created_at) VALUES ('g', 'group', $1, $1, '')",
            "INSERT INTO rss_sources (id, url, save_dir) VALUES ('s', 'url', $1)",
        ] {
            sqlx::query(sql).bind(OLD).execute(&db.pool).await?;
        }
        sqlx::query("CREATE TRIGGER fail BEFORE UPDATE ON rss_sources BEGIN SELECT RAISE(ABORT, 'fail'); END")
            .execute(&db.pool).await?;
        assert!(migrate(&db, Path::new(&data)).await.is_err());
        assert_eq!(db.get_config(MARKER).await?, None);
        assert_eq!(db.load_task_by_id("t").await?.ok_or("task")?.save_dir, OLD);
        sqlx::query("DROP TRIGGER fail").execute(&db.pool).await?;
        migrate(&db, Path::new(&data)).await?;
        migrate(&db, Path::new(&data)).await?;
        assert_eq!(
            db.get_config("daemon_config_revision").await?.as_deref(),
            Some("1")
        );
        let paths: Vec<String> = sqlx::query_scalar(
            "SELECT default_save_dir FROM queues WHERE id = 'q' UNION ALL
             SELECT save_dir FROM task_groups UNION ALL SELECT base_dir FROM task_groups UNION ALL
             SELECT save_dir FROM rss_sources UNION ALL SELECT save_dir FROM tasks UNION ALL
             SELECT value FROM config WHERE key = 'default_save_dir'",
        )
        .fetch_all(&db.pool)
        .await?;
        assert_eq!(paths, vec![current.clone(); 6]);
        let saved: Value = serde_json::from_str(&db.load_task_category_route("t").await?)?;
        assert_eq!(
            saved,
            json!({
                "baseDir": current, "otherDir": current, "rules": [{"saveDir": current, "urlPattern": OLD}],
                "archive": {"categoryDir": current, "baseDir": current}, "archiveCategories": {"video": current},
                "future": OLD
            })
        );
        Ok(())
    }
}
