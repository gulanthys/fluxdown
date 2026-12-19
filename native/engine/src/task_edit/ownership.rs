//! The editor's source and its post-stop layout have different lifetimes. A writer
//! may legitimately finish a member before stopping, but must not rebase the patch.
use super::{Db, DbError, PreparedEdit, TaskEditCommitError, TaskInfo, TaskProperties};
use sha2::{Digest as _, Sha256};
use sqlx::{AnyConnection, Row};

#[derive(PartialEq, Eq)]
pub(crate) struct EditFence {
    pub(super) request: [u8; 32],
    pub(super) request_revision: i64,
    status: i32,
    members: Option<[u8; 32]>,
}

fn field(hash: &mut Sha256, value: &str) {
    hash.update((value.len() as u64).to_le_bytes());
    hash.update(value.as_bytes());
}

impl EditFence {
    pub(super) async fn load(db: &Db, task: &TaskInfo, members: bool) -> Result<Self, String> {
        let mut conn = db
            .pool()
            .acquire()
            .await
            .map_err(|e| format!("db: {e:#}"))?;
        Self::read(&mut conn, task, members, false)
            .await
            .map_err(|e| e.message())
    }

    // SQLite can only promote the same snapshot to a write transaction. PostgreSQL
    // needs explicit row locks to keep a check valid until the following update.
    pub(super) async fn read(
        conn: &mut AnyConnection,
        task: &TaskInfo,
        members: bool,
        writing: bool,
    ) -> Result<Self, TaskEditCommitError> {
        let lock = writing && conn.backend_name() != "SQLite";
        const SELECT: &str = "SELECT id, created_at, url, file_name, save_dir, proxy_url, queue_id,
            segments, bt_download_limit_bps, edit_properties, cookies, referrer, extra_headers,
            origin_url, request_revision, request_automatic,
            audio_url, request_method, resolver_plugin_id, resolver_item, checksum, ignore_tls_errors,
            status, file_missing, completed_at, offline_failure_revision, seeding_status,
            http_partial_name, audio_partial_name, audio_output_name, audio_partial_version,
            http_resume_identity, http_single_resume_bytes, http_checksum_discard, exists_decision,
            bt_selected_files, bt_custom_name, bt_file_renames, bt_file_priorities, category_route
            FROM tasks WHERE id = $1";
        let locked;
        let sql = if lock {
            locked = format!("{SELECT} FOR UPDATE");
            locked.as_str()
        } else {
            SELECT
        };
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(&task.task_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(DbError::from)?
            .ok_or(TaskEditCommitError::Conflict)?;
        let text = |name: &str| row.try_get::<&str, _>(name).map_err(DbError::from);
        let int = |name: &str| row.try_get::<i32, _>(name).map_err(DbError::from);
        let long = |name: &str| row.try_get::<i64, _>(name).map_err(DbError::from);
        let properties: TaskProperties = serde_json::from_str(text("edit_properties")?)
            .map_err(|_| DbError::InvalidConfig("invalid stored task properties".into()))?;
        let status = int("status")?;
        if properties != task.properties
            || text("created_at")? != task.created_at
            || text("url")? != task.url
            || text("file_name")? != task.file_name
            || text("save_dir")? != task.save_dir
            || text("proxy_url")? != task.proxy_url
            || text("queue_id")? != task.queue_id
            || int("segments")? != task.segments
            || long("bt_download_limit_bps")? != task.bt_download_limit_bps
            || status != task.status
            || text("completed_at")? != task.completed_at
            || long("offline_failure_revision")? != task.offline_failure_revision
        {
            return Err(TaskEditCommitError::Conflict);
        }
        let mut request = Sha256::new();
        for name in [
            "id",
            "created_at",
            "url",
            "origin_url",
            "file_name",
            "save_dir",
            "proxy_url",
            "queue_id",
            "edit_properties",
            "cookies",
            "referrer",
            "extra_headers",
            "audio_url",
            "request_method",
            "resolver_plugin_id",
            "resolver_item",
            "checksum",
        ] {
            field(&mut request, text(name)?);
        }
        request.update(int("request_automatic")?.to_le_bytes());
        request.update(int("segments")?.to_le_bytes());
        request.update(long("bt_download_limit_bps")?.to_le_bytes());
        request.update(int("ignore_tls_errors")?.to_le_bytes());
        request.update(int("file_missing")?.to_le_bytes());
        request.update(long("offline_failure_revision")?.to_le_bytes());
        if let Some((plugin, site)) = properties.credential_ref.split_once("::") {
            let query = if lock {
                "SELECT value FROM config WHERE key = $1 FOR UPDATE"
            } else {
                "SELECT value FROM config WHERE key = $1"
            };
            let profile: Option<String> = sqlx::query_scalar(query)
                .bind(format!("plugin.{plugin}.auth.{site}"))
                .fetch_optional(&mut *conn)
                .await
                .map_err(DbError::from)?;
            if let Some(profile) = profile {
                field(&mut request, &profile);
            } else {
                // auth::load also accepts the pre-migration table. Its version must
                // remain fixed for as long as the edit depends on a legacy record.
                let legacy: String = sqlx::query_scalar(query)
                    .bind(crate::auth::AUTH_PROFILES_CONFIG_KEY)
                    .fetch_optional(&mut *conn)
                    .await
                    .map_err(DbError::from)?
                    .ok_or(TaskEditCommitError::Conflict)?;
                field(&mut request, &legacy);
            }
        }
        let members = if members {
            let mut layout = Sha256::new();
            for name in [
                "completed_at",
                "http_partial_name",
                "audio_partial_name",
                "audio_output_name",
                "audio_partial_version",
                "http_resume_identity",
                "http_checksum_discard",
                "exists_decision",
                "bt_selected_files",
                "bt_custom_name",
                "bt_file_renames",
                "bt_file_priorities",
                "category_route",
            ] {
                field(&mut layout, text(name)?);
            }
            layout.update(long("http_single_resume_bytes")?.to_le_bytes());
            layout.update(int("seeding_status")?.to_le_bytes());
            let names = sqlx::query_scalar::<_, String>(if lock {
                "SELECT file_name FROM task_artifacts WHERE task_id = $1 ORDER BY file_name FOR UPDATE"
            } else {
                "SELECT file_name FROM task_artifacts WHERE task_id = $1 ORDER BY file_name"
            })
            .bind(&task.task_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(DbError::from)?;
            for name in names {
                field(&mut layout, &name);
            }
            Some(layout.finalize().into())
        } else {
            None
        };
        Ok(Self {
            request: request.finalize().into(),
            request_revision: long("request_revision")?,
            status,
            members,
        })
    }

    // The retirement trigger advances the revision once on pause or delivery.
    // No other advance, even a round trip to identical headers, belongs to the stop.
    fn same_source(&self, next: &Self) -> bool {
        let retired = self.status != next.status && matches!(next.status, 2 | 3);
        self.request == next.request
            && self.request_revision.checked_add(i64::from(retired)) == Some(next.request_revision)
    }

    pub(crate) async fn matches(&self, db: &Db, task: &TaskInfo) -> Result<bool, String> {
        Ok(Self::load(db, task, self.members.is_some()).await? == *self)
    }
}

impl PreparedEdit {
    pub(crate) async fn freeze_layout(
        &mut self,
        db: &Db,
        current: TaskInfo,
        stopped_writer: bool,
    ) -> Result<(), String> {
        let next = EditFence::load(db, &current, self.relocate).await?;
        if !self.fence.same_source(&next) || (!stopped_writer && next != self.fence) {
            return Err("edit-conflict".into());
        }
        self.updated.status = current.status;
        self.updated.completed_at.clone_from(&current.completed_at);
        self.updated.seeding_status = current.seeding_status;
        self.original = current;
        self.fence = next;
        Ok(())
    }

    pub(crate) async fn refresh_discarded_layout(&mut self, db: &Db) -> Result<(), String> {
        let next = EditFence::load(db, &self.original, true).await?;
        if !self.fence.same_source(&next) {
            return Err("edit-conflict".into());
        }
        self.fence = next;
        Ok(())
    }

    pub(crate) async fn can_restore(&self, db: &Db, interrupted: bool) -> Result<bool, String> {
        let Some(current) = db
            .load_task_by_id(&self.original.task_id)
            .await
            .map_err(|error| format!("db: {error:#}"))?
        else {
            return Ok(false);
        };
        if current.status != self.original.status && !(interrupted && current.status == 2) {
            return Ok(false);
        }
        let now = EditFence::load(db, &current, self.fence.members.is_some()).await?;
        Ok(self.fence.same_source(&now)
            && (interrupted && current.status == 2 && self.fence.status != 2
                || now.members == self.fence.members))
    }

    pub(crate) fn move_intent(&self, journal: &str) -> Result<String, TaskEditCommitError> {
        let members = self.fence.members.ok_or(TaskEditCommitError::Conflict)?;
        let mut hash = Sha256::new();
        hash.update(self.fence.request);
        hash.update(self.fence.request_revision.to_le_bytes());
        hash.update(self.fence.status.to_le_bytes());
        hash.update(members);
        hash.update(journal.as_bytes());
        Ok(format!("{:x}", hash.finalize()))
    }

    pub(crate) async fn check_transaction(
        &self,
        conn: &mut AnyConnection,
    ) -> Result<(), TaskEditCommitError> {
        let now = EditFence::read(conn, &self.original, self.relocate, true).await?;
        if now != self.fence {
            return Err(TaskEditCommitError::Conflict);
        }
        Ok(())
    }
}
