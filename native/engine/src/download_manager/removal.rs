//! Local library management. The host supplies a live authority, never a wire credential.
use super::{Db, DbError, DeleteTarget, DownloadManager};
use sqlx::{AnyConnection, Row};
use std::path::PathBuf;
use std::sync::Arc;
use uuid::Uuid;

/// Identity from the trusted local management channel. Rotate the session on revocation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Session {
    pub host: Uuid,
    pub library: Uuid,
    pub principal: Uuid,
    pub session: Uuid,
}

/// Host checks must include local library administration and path disclosure rights.
/// A confirmation is specific to the displayed member and child operation.
pub trait LocalAuthority: Sync {
    fn current(&self) -> Option<Session>;
    fn confirmed(&self, action: Uuid, member: &Member, decision: Decision) -> bool;
    /// Independent, one-shot approval of the entire ordered set; not a deletion grant.
    fn confirmed_return(&self, action: Uuid, members: &[Member]) -> bool;
}

/// A separate local grant for exactly the remaining originals in a pending clear.
pub trait ClearAuthority: LocalAuthority + Send {
    fn confirmed_clear(&self, action: Uuid, plan: &ClearPlan) -> bool;
    /// Independently approve handback, never an unlink.
    fn confirmed_abandon(&self, action: Uuid, plan: &ClearPlan) -> bool;
}

/// Immutable snapshot for a single confirmation. Missing entries grant no unlink right.
pub struct ClearPlan {
    pub(super) scope: Session,
    pub(super) task: String,
    pub(super) operation: Uuid,
    pub(super) revision: i64,
    pub(super) members: Vec<(PathBuf, bool)>,
}

impl ClearPlan {
    /// Task, original operation and phase revision.
    pub fn key(&self) -> (&str, Uuid, i64) {
        (&self.task, self.operation, self.revision)
    }

    /// Ordered paths with true only for verified surviving originals.
    pub fn members(&self) -> &[(PathBuf, bool)] {
        &self.members
    }
}
/// Explicit actions, independent of the original deletion request.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Keep,
    Retry,
    /// Requires current control of the original task, not just residual management.
    RetryTaskMember,
    /// Retire the original task record only, after all immediate effects were confirmed.
    RetireTask,
    /// Stop this task's entire deletion plan, without restoring already removed files.
    KeepTask,
    /// Observe only the selected member; never grants authority to unlink.
    VerifyAbsence,
}

/// A missing effect receipt is not evidence of a successful deletion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Pending,
    Unknown,
    Removed,
    Retained,
    StoppedUnknown,
    /// Original directory synced with the name absent; no attribution to a delete attempt.
    Absent,
    /// All bindings have been handed back without modifying the files.
    Returned,
    /// The SQL decision was durably refused. This grants no filesystem permission.
    Rejected,
}

fn phase(value: &str) -> Result<Phase, DbError> {
    match value {
        "pending" => Ok(Phase::Pending),
        "in_flight" => Ok(Phase::Unknown),
        "removed" => Ok(Phase::Removed),
        "retained" => Ok(Phase::Retained),
        "stopped_unknown" => Ok(Phase::StoppedUnknown),
        "absent" => Ok(Phase::Absent),
        "returned" => Ok(Phase::Returned),
        _ => Err(invalid()),
    }
}

/// Opaque selection. Only the engine can construct it from a protected view.
pub struct Member {
    session: Session,
    view: i64,
    operation: String,
    id: String,
    revision: i64,
    task: Option<String>,
    path: PathBuf,
    state: Phase,
    keep_reason: String,
}

impl Member {
    /// Original batch and immutable member identifiers.
    pub fn key(&self) -> (&str, &str) {
        (&self.operation, &self.id)
    }
    /// Task still awaiting retirement, if any.
    pub fn task(&self) -> Option<&str> {
        self.task.as_deref()
    }
    /// For the local confirmation surface only, not diagnostics or events.
    pub fn path(&self) -> &std::path::Path {
        &self.path
    }
    /// A stopped task remains protected until its layout can be handed back.
    pub fn keep_reason(&self) -> Option<&str> {
        (!self.keep_reason.is_empty()).then_some(&self.keep_reason)
    }
    /// Observed state and revision, not permission to act.
    pub fn state(&self) -> (Phase, i64) {
        (self.state, self.revision)
    }
}

/// Keyset position bound to the writer's library, caller and full removal view.
pub struct Cursor {
    session: Session,
    view: i64,
    after: String,
}

fn keep_intent(
    scope: Session,
    operation: &str,
    id: &str,
    revision: i64,
) -> Result<String, DbError> {
    if operation.is_empty() || Uuid::parse_str(id).is_err() || revision < 0 {
        return Err(invalid());
    }
    Ok(format!(
        "keep:{}:{}:{}:{operation}:{id}:{revision}",
        scope.host, scope.library, scope.principal
    ))
}

fn retry_intent(scope: Session, operation: &str, id: &str) -> Result<String, DbError> {
    let member = Uuid::parse_str(id).map_err(|_| invalid())?;
    if operation.is_empty() || member.to_string() != id {
        return Err(invalid());
    }
    Ok(format!(
        "retry:{}:{}:{}:{operation}:{member}:0",
        scope.host, scope.library, scope.principal
    ))
}

fn return_intent<'a>(
    scope: Session,
    operation: &str,
    members: impl Iterator<Item = (&'a str, i64)>,
) -> Result<String, DbError> {
    use std::fmt::Write as _;
    let mut intent = format!(
        "return:{}:{}:{}:{}:{}",
        scope.host,
        scope.library,
        scope.principal,
        operation.len(),
        operation
    );
    for (id, revision) in members {
        write!(intent, ":{id}:{revision}").map_err(|_| invalid())?;
    }
    Ok(intent)
}

fn invalid() -> DbError {
    DbError::InvalidConfig("unavailable removal selection".into())
}

#[derive(Clone, Copy)]
enum Step<'a> {
    Keep,
    Stop,
    Return(Session, &'a str),
    Claim,
    Receipt,
}

impl Step<'_> {
    fn success(self) -> &'static str {
        match self {
            Self::Keep => "retained",
            Self::Stop => "stopped_unknown",
            Self::Return(..) => "returned_v2",
            Self::Claim => "in_flight",
            Self::Receipt => "removed",
        }
    }

    fn rejection(self) -> &'static str {
        match self {
            Self::Receipt => "receipt_rejected",
            _ => "rejected",
        }
    }

    fn outcome(self, value: &str) -> Result<Phase, DbError> {
        match (self, value) {
            (Self::Receipt | Self::Claim, "receipt_rejected") => Ok(Phase::Unknown),
            (Self::Receipt, "rejected") => Err(invalid()),
            (_, "rejected") => Ok(Phase::Rejected),
            (Self::Claim | Self::Receipt, "removed") => Ok(Phase::Removed),
            (Self::Claim, "in_flight") => Ok(Phase::Unknown),
            (Self::Keep, "retained") => Ok(Phase::Retained),
            (Self::Stop, "stopped_unknown") => Ok(Phase::StoppedUnknown),
            (Self::Return(..), "returned" | "returned_v2") => Ok(Phase::Returned),
            _ => Err(invalid()),
        }
    }
}

struct Action<'a> {
    key: String,
    intent: String,
    step: Step<'a>,
}

// The original claim remains durable even when recording its effect fails.
// Only the fresh winner of the claim may dispatch; a replay never gets a permit.
enum Applied {
    Fresh,
    Recorded(Phase),
}

#[cfg(test)]
tokio::task_local! {
    static LOST_REPLY: (&'static str, bool);
}

impl Action<'_> {
    async fn reserve(&self, conn: &mut AnyConnection, value: &str) -> Result<bool, DbError> {
        let query = if matches!(self.step, Step::Receipt) {
            // The claim is also the unique key for the second, independent CAS.
            "UPDATE removal_actions SET result=$3
             WHERE action_id=$1 AND intent=$2 AND result='in_flight' RETURNING action_id"
        } else {
            "INSERT INTO removal_actions(action_id,intent,result) VALUES($1,$2,$3)
             ON CONFLICT(action_id) DO NOTHING RETURNING action_id"
        };
        let changed: Option<String> = sqlx::query_scalar(query)
            .bind(&self.key)
            .bind(&self.intent)
            .bind(value)
            .fetch_optional(conn)
            .await?;
        match changed {
            Some(key) if key != self.key => Err(invalid()),
            _ => Ok(changed.is_some()),
        }
    }

    async fn read(
        &self,
        conn: &mut AnyConnection,
        expected: Option<&str>,
    ) -> Result<Phase, DbError> {
        let result: String = sqlx::query_scalar(
            "SELECT result FROM removal_actions WHERE action_id=$1 AND intent=$2",
        )
        .bind(&self.key)
        .bind(&self.intent)
        .fetch_one(&mut *conn)
        .await?;
        if expected.is_some_and(|value| value != result) {
            return Err(invalid());
        }
        self.validate(conn, &result).await
    }

    async fn validate(&self, conn: &mut AnyConnection, result: &str) -> Result<Phase, DbError> {
        let outcome = self.step.outcome(result)?;
        if let Step::Return(scope, operation) = self.step
            && outcome == Phase::Returned
        {
            returned_rows(conn, scope, operation, &self.key, &self.intent, result).await?;
        } else if matches!(self.step, Step::Return(..))
            && sqlx::query("SELECT 1 FROM removal_observations WHERE action_id=$1 LIMIT 1")
                .bind(&self.key)
                .fetch_optional(conn)
                .await?
                .is_some()
        {
            return Err(invalid());
        }
        Ok(outcome)
    }

    async fn commit(&self, tx: sqlx::Transaction<'_, sqlx::Any>) -> Result<(), sqlx::Error> {
        #[cfg(test)]
        if let Ok((stage, committed)) = LOST_REPLY.try_with(|fault| *fault)
            && stage == self.step.success()
        {
            if committed {
                tx.commit().await?;
            } else {
                tx.rollback().await?;
            }
            return Err(sqlx::Error::Protocol("lost removal reply".into()));
        }
        tx.commit().await
    }

    async fn apply(
        &self,
        db: &Db,
        change: impl AsyncFnOnce(&mut AnyConnection) -> Result<(), DbError>,
        confirm: impl FnOnce() -> Result<(), DbError>,
    ) -> Result<Applied, DbError> {
        let mut write = db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        if !self.reserve(&mut tx, self.step.success()).await? {
            let winner = self.read(&mut tx, None).await?;
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            return Ok(Applied::Recorded(winner));
        }
        change(&mut tx).await?;
        self.read(&mut tx, Some(self.step.success())).await?;
        confirm()?;
        match self.commit(tx).await {
            Ok(()) => write.finish(Ok(Applied::Fresh)).await,
            Err(source) => {
                drop(write);
                match self.reconcile(db).await {
                    Ok(winner) => Ok(Applied::Recorded(winner)),
                    Err(error) => {
                        tracing::warn!(%error, action = %self.key, "removal decision unconfirmed");
                        Err(DbError::RemovalActionUnknown {
                            operation: self.key.clone(),
                            source,
                        })
                    }
                }
            }
        }
    }

    async fn reconcile(&self, db: &Db) -> Result<Phase, DbError> {
        let guard = db.replacement_guard().await?;
        let mut write = db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        barrier(&mut tx).await?;
        let sealed = self.reserve(&mut tx, self.step.rejection()).await?;
        let winner = self
            .read(&mut tx, sealed.then(|| self.step.rejection()))
            .await?;
        let committed = tx.commit().await;
        #[cfg(test)]
        let committed = if sealed && LOST_REPLY.try_with(|fault| !fault.1).unwrap_or(false) {
            committed.and(Err(sqlx::Error::Protocol("lost rejection reply".into())))
        } else {
            committed
        };
        if let Err(error) = committed {
            // Even the rejection may have lost its reply. Only read the original
            // key beyond a second barrier; never re-issue the business change.
            tracing::warn!(%error, action = %self.key, "rechecking removal decision");
            drop(write);
            let mut write = db.durable_storage_write().await?;
            let mut tx = write.begin().await?;
            barrier(&mut tx).await?;
            let recorded = self.read(&mut tx, None).await?;
            let rollback = tx.rollback().await;
            write.finish(rollback).await?;
            guard.verify_lease().await?;
            return Ok(recorded);
        }
        write.finish(Ok(())).await?;
        guard.verify_lease().await?;
        Ok(winner)
    }
}

async fn advance_view(conn: &mut AnyConnection, view: i64) -> Result<(), DbError> {
    let next = view.checked_add(1).ok_or_else(invalid)?;
    sqlx::query(
        "UPDATE removal_view SET revision=$1 WHERE slot=1 AND revision=$2 RETURNING revision",
    )
    .bind(next)
    .bind(view)
    .fetch_one(&mut *conn)
    .await?;
    sqlx::query("SELECT 1 FROM removal_view WHERE slot=1 AND revision=$1")
        .bind(next)
        .fetch_one(conn)
        .await?;
    Ok(())
}

async fn check_retry(
    conn: &mut AnyConnection,
    member: &Member,
    evidence: &str,
    expected: &str,
    revision: i64,
) -> Result<(), DbError> {
    if let Some(task) = member.task() {
        sqlx::query(
            "SELECT 1 FROM removal_steps WHERE operation_id=$1 AND member_id=$2 AND task_id=$3
             AND phase=$4 AND evidence=$5 AND NOT EXISTS
             (SELECT 1 FROM removal_observations WHERE member_id=$2)",
        )
        .bind(&member.operation)
        .bind(&member.id)
        .bind(task)
        .bind(expected)
        .bind(evidence)
        .fetch_one(conn)
        .await?;
    } else {
        sqlx::query(
            "SELECT 1 FROM shared_cleanup_members WHERE operation_id=$1 AND member_id=$2
             AND revision=$3 AND phase=$4 AND evidence=$5 AND NOT EXISTS
             (SELECT 1 FROM removal_observations WHERE member_id=$2)",
        )
        .bind(&member.operation)
        .bind(&member.id)
        .bind(revision)
        .bind(expected)
        .bind(evidence)
        .fetch_one(conn)
        .await?;
    }
    Ok(())
}

async fn barrier(conn: &mut AnyConnection) -> Result<(), DbError> {
    // SQLite already holds BEGIN IMMEDIATE. PG must take its snapshot after waiting.
    if conn.backend_name() != "SQLite" {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *conn)
            .await?;
        sqlx::query("LOCK TABLE removal_actions IN SHARE ROW EXCLUSIVE MODE")
            .execute(conn)
            .await?;
    }
    Ok(())
}

async fn returned_rows(
    conn: &mut AnyConnection,
    scope: Session,
    operation: &str,
    key: &str,
    intent: &str,
    result: &str,
) -> Result<Vec<(String, i64)>, DbError> {
    // Original receipts predating revision advancement stored the unchanged
    // revision. New receipts commit the successor and bind the entire old set.
    let advanced = match result {
        "returned" => 0,
        "returned_v2" => 1,
        _ => return Err(invalid()),
    };
    let mut rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT o.member_id,m.revision FROM removal_observations o
         LEFT JOIN shared_cleanup_members m ON m.member_id=o.member_id AND m.operation_id=o.operation_id
            AND m.operation_id=$2 AND m.phase='retained' AND o.result='returned'
         WHERE o.action_id=$1 ORDER BY o.member_id",
    )
    .bind(key)
    .bind(operation)
    .fetch_all(&mut *conn)
    .await?;
    for (_, revision) in &mut rows {
        *revision = revision
            .checked_sub(advanced)
            .filter(|n| *n >= 0)
            .ok_or_else(invalid)?;
    }
    if rows.is_empty()
        || return_intent(
            scope,
            operation,
            rows.iter().map(|(id, rev)| (id.as_str(), *rev)),
        )? != intent
        || sqlx::query(
            "SELECT 1 FROM shared_cleanup_batches b WHERE operation_id=$1
             AND member_count=(SELECT COUNT(*) FROM shared_cleanup_members WHERE operation_id=$1)
             AND NOT EXISTS (SELECT 1 FROM shared_cleanup_members m WHERE m.operation_id=$1
                 AND m.phase NOT IN ('removed','transferred')
                 AND NOT EXISTS (SELECT 1 FROM removal_observations o
                     WHERE o.operation_id=$1 AND o.member_id=m.member_id
                     AND (o.result='absent' OR (o.action_id=$2 AND o.result='returned'))))",
        )
        .bind(operation)
        .bind(key)
        .fetch_optional(conn)
        .await?
        .is_none()
    {
        return Err(invalid());
    }
    Ok(rows)
}

pub(super) async fn session(db: &Db, authority: &dyn LocalAuthority) -> Result<Session, DbError> {
    let scope = authority.current().ok_or_else(invalid)?;
    if [scope.host, scope.library, scope.principal, scope.session]
        .iter()
        .any(Uuid::is_nil)
    {
        return Err(invalid());
    }
    db.replacement_guard().await?;
    sqlx::query("SELECT 1 FROM fluxdown_writer WHERE slot=1 AND library_id=$1")
        .bind(scope.library.to_string())
        .fetch_one(db.pool())
        .await?;
    Ok(scope)
}

async fn revision(db: &Db) -> Result<i64, DbError> {
    Ok(
        sqlx::query_scalar("SELECT revision FROM removal_view WHERE slot=1")
            .fetch_optional(db.pool())
            .await?
            .unwrap_or(0),
    )
}

type HeldFile = (crate::temp_file_guard::TempFileGuard, std::fs::File);

fn vod_watermark(raw: &str) -> Result<u64, DbError> {
    let mut parts = raw.splitn(4, ':');
    let index = parts
        .next()
        .and_then(|s| s.parse::<usize>().ok())
        .ok_or_else(invalid)?;
    let bytes = parts
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(invalid)?;
    if index == 0 || bytes == 0 || parts.next().is_some_and(|s| s.parse::<u64>().is_err()) {
        return Err(invalid());
    }
    Ok(bytes)
}

impl DownloadManager {
    pub(super) async fn history_retention(
        &self,
        task: &str,
        status: i32,
        window: &super::DeleteWindow,
    ) -> Result<(Option<crate::db::HistoryRetention>, Vec<HeldFile>), DbError> {
        if status != 4 {
            return Ok((None, Vec::new()));
        }
        let checkpoints = self.db.history_tracks(task).await?;
        if checkpoints.is_empty() {
            return Ok((None, Vec::new()));
        }
        let layout = self.db.load_cleanup_task(task).await?.ok_or_else(invalid)?;
        if layout.status != status
            || layout.unowned_path
            || !super::is_safe_file_name(&layout.file_name)
            || self.db.staging().is_some()
            || super::is_bt_url(&layout.url)
        {
            return Err(invalid());
        }
        let mut tracks = Vec::with_capacity(2);
        let mut held = Vec::with_capacity(2);
        let primary = format!("{}{}", layout.file_name, crate::downloader::TEMP_EXT);
        for (prefix, name) in [
            ("hls_resume_", &primary),
            ("hls_audio_resume_", &layout.audio_partial_name),
        ] {
            let key = format!("{prefix}{task}");
            let raw = checkpoints.iter().find(|(k, _)| k == &key);
            if name.is_empty()
                && raw.is_none()
                && !checkpoints
                    .iter()
                    .any(|(k, _)| k.starts_with("hls_audio_filter_"))
            {
                continue;
            }
            if !super::is_safe_file_name(name) || !name.ends_with(crate::downloader::TEMP_EXT) {
                return Err(invalid());
            }
            let bytes = vod_watermark(&raw.ok_or_else(invalid)?.1)?;
            let path = PathBuf::from(&layout.save_dir).join(name);
            if self
                .output_name_reserved(&layout.save_dir, super::cleanup_base_name(name))
                .await
                || self.db.intermediate_outputs.overlaps(&path).await
                || self.db.is_bt_move_path(&path).await
            {
                return Err(invalid());
            }
            let target = DeleteTarget::capture(path, window)
                .await?
                .ok_or_else(invalid)?;
            let evidence =
                serde_json::to_string(&(&target, true, super::ClaimEvidence::Legacy(false)))
                    .map_err(std::io::Error::other)?;
            let guard = target.hold_for_return(&self.db, window).await?;
            if guard.1.metadata()?.len() < bytes {
                return Err(invalid());
            }
            held.push(guard);
            tracks.push((name.clone(), evidence));
        }
        Ok((
            Some(crate::db::HistoryRetention {
                dir: layout.save_dir,
                main: layout.file_name,
                audio: layout.audio_partial_name,
                checkpoints,
                tracks,
            }),
            held,
        ))
    }

    /// Enumerate outstanding cleanup independently of task rows. A changed view requires a restart.
    pub async fn removal_page(
        &self,
        authority: &dyn LocalAuthority,
        cursor: Option<&Cursor>,
        limit: u16,
    ) -> Result<(Vec<Member>, Option<Cursor>), DbError> {
        let scope = session(&self.db, authority).await?;
        let view = revision(&self.db).await?;
        if !(1..=100).contains(&limit)
            || cursor.is_some_and(|c| c.session != scope || c.view != view)
        {
            return Err(invalid());
        }
        let rows = sqlx::query("SELECT operation_id,member_id,revision,phase,task,evidence,save_dir,name,keep_reason FROM (
            SELECT operation_id,member_id,revision,phase,'' AS task,'' AS evidence,save_dir,name,'' AS keep_reason
            FROM shared_cleanup_members m WHERE phase NOT IN ('removed','transferred')
            AND NOT EXISTS (SELECT 1 FROM removal_observations o WHERE o.member_id=m.member_id)
            UNION ALL SELECT s.operation_id,s.member_id,CAST(CASE COALESCE(o.result,s.phase) WHEN 'pending' THEN 0 WHEN 'in_flight' THEN 1 ELSE 2 END AS BIGINT),
            COALESCE(o.result,s.phase),s.task_id,s.evidence,'','',p.keep_reason FROM removal_steps s JOIN removal_plans p
            ON p.task_id=s.task_id AND p.operation_id=s.operation_id
            LEFT JOIN removal_observations o ON o.member_id=s.member_id
        ) AS active WHERE member_id > $1 ORDER BY member_id LIMIT $2")
            .bind(cursor.map_or("", |c| c.after.as_str())).bind(i64::from(limit)+1)
            .fetch_all(self.db.pool()).await?;
        let more = rows.len() > usize::from(limit);
        let mut members = Vec::with_capacity(rows.len().min(usize::from(limit)));
        for row in rows.into_iter().take(limit.into()) {
            let task: String = row.try_get(4)?;
            let path = if task.is_empty() {
                super::protected_reference(
                    &row.try_get::<String, _>(6)?,
                    &row.try_get::<String, _>(7)?,
                )
                .ok_or_else(invalid)?
            } else {
                let target: DeleteTarget =
                    serde_json::from_str(&row.try_get::<String, _>(5)?).map_err(|_| invalid())?;
                target.path().to_owned()
            };
            members.push(Member {
                session: scope,
                view,
                operation: row.try_get(0)?,
                id: row.try_get(1)?,
                revision: row.try_get(2)?,
                state: phase(&row.try_get::<String, _>(3)?)?,
                keep_reason: row.try_get(8)?,
                task: (!task.is_empty()).then_some(task),
                path,
            });
        }
        if revision(&self.db).await? != view || authority.current() != Some(scope) {
            return Err(invalid());
        }
        let next = if more {
            Some(Cursor {
                session: scope,
                view,
                after: members.last().ok_or_else(invalid)?.id.clone(),
            })
        } else {
            None
        };
        Ok((members, next))
    }

    /// Query by the original member key even after a handback or a session rotation.
    /// The revision here is the one displayed before the keep decision.
    pub async fn retained_member_result(
        &self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        operation: &str,
        id: &str,
        revision: i64,
    ) -> Result<Option<Phase>, DbError> {
        let scope = session(&self.db, authority).await?;
        let intent = keep_intent(scope, operation, id, revision)?;
        let result = self
            .action_result(authority, scope, action, &intent)
            .await?;
        match result.as_deref() {
            None => Ok(None),
            Some("rejected") => Ok(Some(Phase::Rejected)),
            Some("retained") => Ok(Some(Phase::Retained)),
            Some("stopped_unknown") => Ok(Some(Phase::StoppedUnknown)),
            _ => Err(invalid()),
        }
    }

    /// Recover a keep decision after a lost reply. Absence is not rejection.
    pub async fn retained_result(
        &self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        member: &Member,
    ) -> Result<Option<Phase>, DbError> {
        let scope = session(&self.db, authority).await?;
        if scope != member.session || member.task.is_some() || action.is_nil() {
            return Err(invalid());
        }
        let step = match member.state {
            Phase::Pending | Phase::Retained => Step::Keep,
            Phase::Unknown | Phase::StoppedUnknown => Step::Stop,
            _ => return Err(invalid()),
        };
        let revision = if matches!(member.state, Phase::Retained | Phase::StoppedUnknown) {
            member.revision.checked_sub(1).ok_or_else(invalid)?
        } else {
            member.revision
        };
        let intent = keep_intent(scope, &member.operation, &member.id, revision)?;
        self.action_result(authority, scope, action, &intent)
            .await?
            .as_deref()
            .map(|value| step.outcome(value))
            .transpose()
    }

    /// Look up a retry even after the member has left the outstanding list.
    pub async fn retry_result(
        &self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        operation: &str,
        id: &str,
    ) -> Result<Option<Phase>, DbError> {
        let scope = session(&self.db, authority).await?;
        let intent = retry_intent(scope, operation, id)?;
        self.action_result(authority, scope, action, &intent)
            .await?
            .as_deref()
            .map(|value| Step::Claim.outcome(value))
            .transpose()
    }

    async fn action_result(
        &self,
        authority: &dyn LocalAuthority,
        scope: Session,
        action: Uuid,
        intent: &str,
    ) -> Result<Option<String>, DbError> {
        let row: Option<(String, String)> =
            sqlx::query_as("SELECT intent,result FROM removal_actions WHERE action_id=$1")
                .bind(action.to_string())
                .fetch_optional(self.db.pool())
                .await?;
        if authority.current() != Some(scope) || action.is_nil() {
            return Err(invalid());
        }
        match row {
            Some((saved, result)) if saved == intent => Ok(Some(result)),
            Some(_) => Err(invalid()),
            None => Ok(None),
        }
    }

    /// Resolve an unknown effect only by proving and syncing absence in the original parent.
    pub async fn verify_removal_absence(
        &mut self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        member: &Member,
    ) -> Result<Phase, DbError> {
        let scope = session(&self.db, authority).await?;
        if scope != member.session
            || !matches!(member.state, Phase::Unknown | Phase::StoppedUnknown)
        {
            return Err(invalid());
        }
        let intent = format!(
            "observe:{}:{}",
            retry_intent(scope, &member.operation, &member.id)?,
            member.revision
        );
        if let Some(result) = self
            .action_result(authority, scope, action, &intent)
            .await?
        {
            return phase(&result);
        }
        let gate = self.db.try_lock_reuse_publication().ok_or_else(invalid)?;
        let caller = Arc::new(());
        let window = super::DeleteWindow::new(
            tokio::time::Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT,
            &caller,
            gate,
        );
        let target: DeleteTarget = if let Some(task) = member.task() {
            if self.result_in_use(task) || self.in_flight_bt_archive_ids().await.contains(task) {
                return Err(invalid());
            }
            let evidence: String = sqlx::query_scalar("SELECT s.evidence FROM removal_steps s
                JOIN removal_plans p ON p.operation_id=s.operation_id AND p.task_id=s.task_id
                WHERE s.operation_id=$1 AND s.task_id=$2 AND s.member_id=$3 AND s.phase='in_flight'")
                .bind(&member.operation).bind(task).bind(&member.id).fetch_one(self.db.pool()).await?;
            serde_json::from_str(&evidence).map_err(|_| invalid())?
        } else {
            let evidence: String = sqlx::query_scalar("SELECT evidence FROM shared_cleanup_members
                WHERE operation_id=$1 AND member_id=$2 AND revision=$3 AND phase IN ('in_flight','stopped_unknown')")
                .bind(&member.operation).bind(&member.id).bind(member.revision).fetch_one(self.db.pool()).await?;
            serde_json::from_str::<(DeleteTarget, bool, super::ClaimEvidence)>(&evidence)
                .map_err(|_| invalid())?
                .0
        };
        if target.path() != member.path
            || revision(&self.db).await? != member.view
            || authority.current() != Some(scope)
            || !authority.confirmed(action, member, Decision::VerifyAbsence)
            || authority.current() != Some(scope)
        {
            return Err(invalid());
        }
        let absent = window
            .until(target.absent_under_original_parent(&self.db, &window))
            .await??;
        let mut write = self.db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        sqlx::query("UPDATE removal_view SET revision=revision+1 WHERE slot=1 AND revision=$1 RETURNING revision")
            .bind(member.view).fetch_one(&mut *tx).await?;
        let key = action.to_string();
        let result = if absent {
            sqlx::query(
                "INSERT INTO removal_observations(operation_id,member_id,action_id,result)
                VALUES($1,$2,$3,'absent') RETURNING member_id",
            )
            .bind(&member.operation)
            .bind(&member.id)
            .bind(&key)
            .fetch_one(&mut *tx)
            .await?;
            "absent"
        } else if member.state == Phase::StoppedUnknown {
            "stopped_unknown"
        } else {
            "in_flight"
        };
        sqlx::query("INSERT INTO removal_actions(action_id,intent,result) VALUES($1,$2,$3) RETURNING action_id")
            .bind(key).bind(intent).bind(result).fetch_one(&mut *tx).await?;
        window.check()?;
        if authority.current() != Some(scope) {
            return Err(invalid());
        }
        let committed = tx.commit().await;
        write.finish(committed).await?;
        phase(result)
    }

    /// Recover a keep decision after reconnecting, including a completed handback.
    pub async fn kept_task_result(
        &self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        operation: &str,
        id: &str,
    ) -> Result<Option<Phase>, DbError> {
        let scope = session(&self.db, authority).await?;
        let intent = format!("keep-task:{}", retry_intent(scope, operation, id)?);
        self.action_result(authority, scope, action, &intent)
            .await?
            .as_deref()
            .map(phase)
            .transpose()
    }

    /// Stop further removal. A blocked handback preserves the plan and all its protections.
    pub async fn keep_removal_task(
        &mut self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        member: &Member,
    ) -> Result<Phase, DbError> {
        let task = member.task().ok_or_else(invalid)?;
        let scope = session(&self.db, authority).await?;
        if scope != member.session || action.is_nil() {
            return Err(invalid());
        }
        let intent = format!(
            "keep-task:{}",
            retry_intent(scope, &member.operation, &member.id)?
        );
        let key = action.to_string();
        if let Some(result) = self
            .action_result(authority, scope, action, &intent)
            .await?
        {
            return phase(&result);
        }
        if self.result_in_use(task) || self.in_flight_bt_archive_ids().await.contains(task) {
            return Err(invalid());
        }
        let gate = self.db.try_lock_reuse_publication().ok_or_else(invalid)?;
        let caller = Arc::new(());
        let window = super::DeleteWindow::new(
            tokio::time::Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT,
            &caller,
            gate,
        );
        let handback = window
            .until(self.check_handback(task, member, &window))
            .await??;
        let mut write = self.db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        sqlx::query("UPDATE removal_view SET revision=revision+1 WHERE slot=1 AND revision=$1 RETURNING revision")
            .bind(member.view).fetch_one(&mut *tx).await?;
        let reason = handback.as_ref().err().copied().unwrap_or("");
        sqlx::query("UPDATE removal_plans SET keep_reason=$1 WHERE task_id=$2 AND operation_id=$3
            AND EXISTS (SELECT 1 FROM tasks t WHERE t.id=$2 AND t.worker_nonce='' AND t.run_nonce=removal_plans.run_nonce
            AND t.status=removal_plans.prior_status AND t.result_revision=removal_plans.task_revision
            AND t.file_name=removal_plans.file_name AND t.save_dir=removal_plans.save_dir
            AND t.file_missing IN (0,1)) AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$2)
            RETURNING task_id").bind(reason).bind(task).bind(&member.operation).fetch_one(&mut *tx).await?;
        let result = if let Ok((artifacts, missing)) = handback {
            for name in artifacts {
                sqlx::query("DELETE FROM task_artifacts WHERE task_id=$1 AND file_name=$2 RETURNING file_name")
                    .bind(task).bind(name).fetch_one(&mut *tx).await?;
            }
            sqlx::query(
                "UPDATE tasks SET result_revision=result_revision+1,
                 file_missing=CASE WHEN status=3 THEN $2 ELSE file_missing END WHERE id=$1 RETURNING id",
            )
            .bind(task)
            .bind(i32::from(missing))
            .fetch_one(&mut *tx)
            .await?;
            sqlx::query(
                "DELETE FROM removal_plans WHERE task_id=$1 AND operation_id=$2 RETURNING task_id",
            )
            .bind(task)
            .bind(&member.operation)
            .fetch_one(&mut *tx)
            .await?;
            "retained"
        } else {
            "stopped_unknown"
        };
        sqlx::query("INSERT INTO removal_actions(action_id,intent,result) VALUES($1,$2,$3) RETURNING action_id")
            .bind(key).bind(intent).bind(result).fetch_one(&mut *tx).await?;
        window.check()?;
        if authority.current() != Some(scope)
            || !authority.confirmed(action, member, Decision::KeepTask)
            || authority.current() != Some(scope)
        {
            return Err(invalid());
        }
        window.check()?;
        let committed = tx.commit().await;
        write.finish(committed).await?;
        drop(window);
        if result == "retained"
            && let Some(info) = self.db.load_task_by_id(task).await?
        {
            self.emit_retained_stops(vec![info]).await;
        }
        phase(result)
    }

    async fn check_handback(
        &self,
        task: &str,
        member: &Member,
        window: &super::DeleteWindow,
    ) -> Result<Result<(Vec<String>, bool), &'static str>, DbError> {
        let row = sqlx::query("SELECT p.save_dir,p.file_name,p.members,p.deferred_count,t.url,t.status,t.audio_output_name,
            t.http_single_resume_bytes,t.downloaded_bytes,t.audio_url
            FROM removal_plans p JOIN tasks t ON t.id=p.task_id WHERE p.operation_id=$1 AND p.task_id=$2")
            .bind(&member.operation).bind(task).fetch_one(self.db.pool()).await?;
        let dir = PathBuf::from(row.try_get::<String, _>(0)?);
        let name = row.try_get::<String, _>(1)?;
        let main = dir.join(&name);
        let status: i32 = row.try_get(5)?;
        if !matches!(status, 2..=4)
            || super::is_bt_url(&row.try_get::<String, _>(4)?)
            || row.try_get::<i64, _>(3)? != 0
        {
            return Ok(Err("layout-unverified"));
        }
        let steps: Vec<(String, String)> = sqlx::query_as(
            "SELECT s.evidence,COALESCE(o.result,s.phase) FROM removal_steps s
             LEFT JOIN removal_observations o ON o.member_id=s.member_id WHERE s.task_id=$1 AND s.operation_id=$2",
        )
        .bind(task)
        .bind(&member.operation)
        .fetch_all(self.db.pool())
        .await?;
        if steps.len() as i64 != row.try_get::<i64, _>(2)? {
            return Ok(Err("incomplete-plan"));
        }
        let mut removed = Vec::new();
        let mut main_bound = false;
        let mut missing = false;
        let checkpoint = if status != 3
            && (row.try_get::<i64, _>(8)? > 0 || self.db.has_resume_checkpoint(task).await?)
        {
            let path = self.db.stage_path(
                task,
                super::download_temp_path(&row.try_get::<String, _>(0)?, &name),
            )?;
            Some(path)
        } else {
            None
        };
        let mut checkpoint_bound = checkpoint.is_none();
        for (evidence, state) in steps {
            let target: DeleteTarget = serde_json::from_str(&evidence).map_err(|_| invalid())?;
            let path = target.path();
            if state == "in_flight" {
                return Ok(Err("effect-unknown"));
            }
            if state == "pending" {
                if DeleteTarget::capture(path.to_owned(), window)
                    .await?
                    .as_ref()
                    != Some(&target)
                {
                    return Ok(Err("binding-changed"));
                }
                main_bound |= path == main;
                if checkpoint.as_deref() == Some(path) {
                    let watermark: i64 = row.try_get(7)?;
                    let size = tokio::fs::metadata(path).await?.len();
                    checkpoint_bound = u64::try_from(watermark).is_ok_and(|n| n <= size);
                }
                continue;
            }
            if path == main && status == 3 {
                if !target
                    .absent_under_original_parent(&self.db, window)
                    .await?
                {
                    return Ok(Err("binding-changed"));
                }
                missing = true;
                continue;
            }
            let Some(name) = path
                .strip_prefix(&dir)
                .ok()
                .and_then(std::path::Path::to_str)
            else {
                return Ok(Err("checkpoint-unverified"));
            };
            if path == main
                || name == row.try_get::<String, _>(6)?
                || super::cleanup_base_name(name) != name
                || !super::is_safe_file_name(name)
            {
                return Ok(Err("layout-unverified"));
            }
            let artifact =
                sqlx::query("SELECT 1 FROM task_artifacts WHERE task_id=$1 AND file_name=$2")
                    .bind(task)
                    .bind(name)
                    .fetch_optional(self.db.pool())
                    .await?;
            if artifact.is_none() {
                return Ok(Err("checkpoint-unverified"));
            }
            removed.push(name.to_owned());
        }
        if status == 3 && !main_bound && !missing {
            return Ok(Err("main-unverified"));
        }
        if !checkpoint_bound || (status != 3 && !row.try_get::<String, _>(9)?.is_empty()) {
            return Ok(Err("checkpoint-unverified"));
        }
        Ok(Ok((removed, missing)))
    }

    /// Check the durable receipt without requiring the deleted task to still exist.
    pub async fn retirement_result(
        &self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        operation: &str,
        id: &str,
    ) -> Result<bool, DbError> {
        let scope = session(&self.db, authority).await?;
        let intent = format!("retire:{}", retry_intent(scope, operation, id)?);
        match self
            .action_result(authority, scope, action, &intent)
            .await?
            .as_deref()
        {
            Some("retired") => Ok(true),
            Some(_) => Err(invalid()),
            None => Ok(false),
        }
    }

    /// Commit only the original record and hand off shared outputs without unlinking them.
    pub async fn retire_removal(
        &mut self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        member: &Member,
    ) -> Result<(), DbError> {
        let task = member.task().ok_or_else(invalid)?;
        let scope = member.session;
        if authority.current() != Some(scope)
            || !matches!(member.state, Phase::Removed | Phase::Absent)
        {
            return Err(invalid());
        }
        if self
            .retirement_result(authority, action, &member.operation, &member.id)
            .await?
        {
            return Ok(());
        }
        if self.result_in_use(task) || self.in_flight_bt_archive_ids().await.contains(task) {
            return Err(invalid());
        }
        let gate = self.db.try_lock_reuse_publication().ok_or_else(invalid)?;
        let child = action.to_string();
        let intent = format!(
            "retire:{}",
            retry_intent(scope, &member.operation, &member.id)?
        );
        let mut write = self.db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        sqlx::query("UPDATE removal_view SET revision=revision+1 WHERE slot=1 AND revision=$1 RETURNING revision")
            .bind(member.view).fetch_one(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO removal_actions(action_id,intent,result)
            SELECT $1,$2,'retired' FROM removal_steps WHERE operation_id=$3 AND task_id=$4
            AND member_id=$5 AND (phase='removed' OR EXISTS (SELECT 1 FROM removal_observations
                WHERE member_id=$5 AND operation_id=$3 AND result='absent')) RETURNING action_id",
        )
        .bind(&child)
        .bind(intent)
        .bind(&member.operation)
        .bind(task)
        .bind(&member.id)
        .fetch_one(&mut *tx)
        .await?;
        let sources = Db::retire_completed_plan(&mut tx, task, &member.operation, &child).await?;
        if authority.current() != Some(scope)
            || !authority.confirmed(action, member, Decision::RetireTask)
            || authority.current() != Some(scope)
        {
            return Err(invalid());
        }
        let result = tx.commit().await;
        write.finish(result).await?;
        drop(gate);
        self.runs.retire_deleted(task);
        self.retries.cancel(task);
        self.broadcast_deleted_rss_sources(sources).await;
        self.finish_retired_task(task).await;
        Ok(())
    }

    /// Retry one never-dispatched member. This never authorizes deleting a task row.
    pub async fn retry_removal(
        &mut self,
        authority: Arc<dyn LocalAuthority + Send>,
        action: Uuid,
        member: &Member,
        deadline: tokio::time::Instant,
    ) -> Result<Phase, DbError> {
        let scope = member.session;
        if member.state != Phase::Pending
            || member.revision != 0
            || authority.current() != Some(scope)
        {
            return Err(invalid());
        }
        let caller = Arc::new(());
        let gate = self.db.try_lock_reuse_publication().ok_or_else(invalid)?;
        let mut window = super::DeleteWindow::new(
            deadline.min(tokio::time::Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT),
            &caller,
            gate,
        );
        let live = authority.clone();
        window.authorized = Some(Arc::new(move || live.current() == Some(scope)));
        if let Some(result) = window
            .until(self.retry_result(authority.as_ref(), action, &member.operation, &member.id))
            .await??
        {
            return Ok(result);
        }
        let intent = retry_intent(scope, &member.operation, &member.id)?;
        let (target, residuals, evidence) =
            window.until(self.retry_target(member, &window)).await??;
        let lease = window
            .until(crate::temp_file_guard::TempFileGuard::acquire(
                target.path(),
                "delete",
            ))
            .await?
            .map_err(std::io::Error::other)?;
        let mut request = Action {
            key: action.to_string(),
            intent,
            step: Step::Claim,
        };
        let claimed = request
            .apply(
                &self.db,
                async |conn| {
                    advance_view(conn, member.view).await?;
                    if let Some(task) = member.task() {
                        sqlx::query("UPDATE removal_steps SET phase='in_flight' WHERE operation_id=$1 AND member_id=$2 AND task_id=$3 AND phase='pending' AND evidence=$4
                            AND EXISTS (SELECT 1 FROM removal_plans p JOIN tasks t ON t.id=p.task_id
                                WHERE p.operation_id=$1 AND p.task_id=$3 AND p.keep_reason='' AND t.result_revision=p.task_revision
                                AND t.run_nonce=p.run_nonce AND t.worker_nonce='' AND t.status=p.prior_status
                                AND t.file_name=p.file_name AND t.save_dir=p.save_dir AND t.file_missing NOT IN (2,3,4)
                                AND NOT EXISTS (SELECT 1 FROM output_publications WHERE task_id=$3))
                            RETURNING member_id")
                            .bind(&member.operation).bind(&member.id).bind(task).bind(&evidence)
                            .fetch_one(&mut *conn).await?;
                    } else {
                        sqlx::query("UPDATE shared_cleanup_members SET phase='in_flight',revision=1
                            WHERE operation_id=$1 AND member_id=$2 AND revision=0 AND phase='pending' AND evidence=$3
                            RETURNING member_id")
                            .bind(&member.operation).bind(&member.id).bind(&evidence).fetch_one(&mut *conn).await?;
                    }
                    check_retry(conn, member, &evidence, "in_flight", 1).await
                },
                || {
                    let decision = if member.task.is_some() {
                        Decision::RetryTaskMember
                    } else {
                        Decision::Retry
                    };
                    window.check()?;
                    if !authority.confirmed(action, member, decision) {
                        return Err(invalid());
                    }
                    window.check()?;
                    Ok(())
                },
            )
            .await?;
        if let Applied::Recorded(result) = claimed {
            return Ok(result);
        }
        let outcome = window
            .until(target.remove_planned(
                &self.db,
                &window,
                None,
                &residuals,
                &member.operation,
                (Some(lease), None),
            ))
            .await;
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(_)) | Err(_) => return Ok(Phase::Unknown),
        }
        request.step = Step::Receipt;
        let receipt = request
            .apply(
                &self.db,
                async |conn| {
                    sqlx::query("UPDATE removal_view SET revision=revision+1
                        WHERE slot=1 AND revision<9223372036854775807 RETURNING revision")
                        .fetch_one(&mut *conn)
                        .await?;
                    if let Some(task) = member.task() {
                        sqlx::query("UPDATE removal_steps SET phase='removed'
                            WHERE operation_id=$1 AND member_id=$2 AND task_id=$3 AND phase='in_flight' AND evidence=$4
                            RETURNING member_id")
                            .bind(&member.operation).bind(&member.id).bind(task).bind(&evidence)
                            .fetch_one(&mut *conn).await?;
                    } else {
                        sqlx::query("UPDATE shared_cleanup_members SET phase='removed',revision=2
                            WHERE operation_id=$1 AND member_id=$2 AND revision=1 AND phase='in_flight' AND evidence=$3
                            RETURNING member_id")
                            .bind(&member.operation).bind(&member.id).bind(&evidence).fetch_one(&mut *conn).await?;
                    }
                    check_retry(conn, member, &evidence, "removed", 2).await
                },
                || Ok(()),
            )
            .await?;
        Ok(match receipt {
            Applied::Fresh => Phase::Removed,
            Applied::Recorded(result) => result,
        })
    }

    async fn retry_target(
        &self,
        member: &Member,
        window: &super::DeleteWindow,
    ) -> Result<(DeleteTarget, super::cleanup_permit::Residuals, String), DbError> {
        if let Some(task) = member.task() {
            if self.result_in_use(task) || self.in_flight_bt_archive_ids().await.contains(task) {
                return Err(invalid());
            }
            let (dir, evidence): (String,String) = sqlx::query_as(
                "SELECT p.save_dir,s.evidence FROM removal_steps s JOIN removal_plans p ON p.task_id=s.task_id AND p.operation_id=s.operation_id
                 WHERE s.operation_id=$1 AND s.member_id=$2 AND s.task_id=$3 AND s.phase='pending'"
            ).bind(&member.operation).bind(&member.id).bind(task).fetch_one(self.db.pool()).await?;
            let target: DeleteTarget = serde_json::from_str(&evidence).map_err(|_| invalid())?;
            let path = target.path();
            let name = if let Ok(relative) = path.strip_prefix(&dir) {
                relative.to_str().ok_or_else(invalid)?
            } else {
                let leaf = path
                    .file_name()
                    .and_then(|s| s.to_str())
                    .ok_or_else(invalid)?;
                let workspace = self.db.staging().ok_or_else(invalid)?;
                if !workspace.contains(path)?
                    || self.db.stage_path(task, PathBuf::from(leaf))? != path
                {
                    return Err(invalid());
                }
                leaf
            };
            let base = super::cleanup_base_name(name);
            let survivors = super::DeletionScopes::load(&self.db, false).await?;
            let residuals = super::cleanup_permit::Residuals::load(&self.db).await?;
            if path != member.path
                || self.output_name_reserved(&dir, base).await
                || survivors.overlaps(path, Some(task)).await?
                || (base != name
                    && survivors
                        .overlaps(&std::path::Path::new(&dir).join(base), Some(task))
                        .await?)
                || residuals
                    .conflicts(path, Some((&member.operation, &target)))
                    .await?
                || DeleteTarget::capture(path.to_owned(), window)
                    .await?
                    .as_ref()
                    != Some(&target)
            {
                return Err(invalid());
            }
            return Ok((target, residuals, evidence));
        }
        let (dir,name,evidence): (String,String,String) = sqlx::query_as(
            "SELECT save_dir,name,evidence FROM shared_cleanup_members WHERE operation_id=$1 AND member_id=$2 AND phase='pending' AND revision=0"
        ).bind(&member.operation).bind(&member.id).fetch_one(self.db.pool()).await?;
        let (target, partial, checksum): (DeleteTarget, bool, super::ClaimEvidence) =
            serde_json::from_str(&evidence).map_err(|_| invalid())?;
        let base = super::cleanup_base_name(&name);
        let path = target.path();
        if !matches!(
            (checksum, partial),
            (super::ClaimEvidence::Legacy(false), _) | (super::ClaimEvidence::Bound, true)
        ) || path != member.path
            || super::protected_reference(&dir, &name).as_deref() != Some(path)
            || self.output_name_reserved(&dir, base).await
            || DeleteTarget::capture(path.to_owned(), window)
                .await?
                .as_ref()
                != Some(&target)
        {
            return Err(invalid());
        }
        let survivors = super::DeletionScopes::load(&self.db, true).await?;
        let residuals = super::cleanup_permit::Residuals::load(&self.db).await?;
        if survivors.overlaps(path, None).await?
            || (partial
                && base != name
                && survivors
                    .overlaps(&std::path::Path::new(&dir).join(base), None)
                    .await?)
            || residuals
                .conflicts(path, Some((&member.operation, &target)))
                .await?
        {
            return Err(invalid());
        }
        Ok((target, residuals, evidence))
    }

    /// Query the exact ordered selection without a live page, including a sealed rejection.
    pub async fn handback_result(
        &self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        operation: &str,
        members: &[(&str, i64)],
    ) -> Result<Option<Phase>, DbError> {
        let scope = session(&self.db, authority).await?;
        if operation.is_empty()
            || members.is_empty()
            || members
                .iter()
                .any(|(id, rev)| Uuid::parse_str(id).is_err() || *rev < 0)
            || members.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(invalid());
        }
        let request = Action {
            key: action.to_string(),
            intent: return_intent(scope, operation, members.iter().copied())?,
            step: Step::Return(scope, operation),
        };
        self.lookup_handback(authority, scope, action, &request)
            .await
    }

    async fn lookup_handback(
        &self,
        authority: &dyn LocalAuthority,
        scope: Session,
        action: Uuid,
        request: &Action<'_>,
    ) -> Result<Option<Phase>, DbError> {
        let Some(saved) = self
            .action_result(authority, scope, action, &request.intent)
            .await?
        else {
            return Ok(None);
        };
        let mut conn = self.db.pool().acquire().await?;
        let result = request.validate(&mut conn, &saved).await?;
        if authority.current() != Some(scope) {
            return Err(invalid());
        }
        Ok(Some(result))
    }

    /// Read a committed handback after reconnecting without opening any former paths.
    pub async fn returned_members(
        &self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        operation: &str,
    ) -> Result<Option<Vec<String>>, DbError> {
        let scope = session(&self.db, authority).await?;
        if action.is_nil() || operation.is_empty() {
            return Err(invalid());
        }
        let key = action.to_string();
        let mut conn = self.db.pool().acquire().await?;
        let record: Option<(String, String)> =
            sqlx::query_as("SELECT intent,result FROM removal_actions WHERE action_id=$1")
                .bind(&key)
                .fetch_optional(&mut *conn)
                .await?;
        let rows = if let Some((intent, result)) = record {
            let rows = returned_rows(&mut conn, scope, operation, &key, &intent, &result).await?;
            Some(rows.into_iter().map(|(id, _)| id).collect())
        } else {
            if sqlx::query("SELECT 1 FROM removal_observations WHERE action_id=$1 LIMIT 1")
                .bind(key)
                .fetch_optional(&mut *conn)
                .await?
                .is_some()
            {
                return Err(invalid());
            }
            None
        };
        if authority.current() != Some(scope) {
            return Err(invalid());
        }
        Ok(rows)
    }

    /// Hand back the complete retained set for one operation, in listing order.
    pub async fn return_retained(
        &mut self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        members: &[Member],
    ) -> Result<Phase, DbError> {
        let scope = session(&self.db, authority).await?;
        let first = members.first().ok_or_else(invalid)?;
        if members.iter().any(|m| {
            m.session != scope
                || m.operation != first.operation
                || m.view != first.view
                || m.task.is_some()
                || m.state != Phase::Retained
        }) || members.windows(2).any(|pair| pair[0].id >= pair[1].id)
        {
            return Err(invalid());
        }
        let request = Action {
            key: action.to_string(),
            intent: return_intent(
                scope,
                &first.operation,
                members.iter().map(|m| (m.id.as_str(), m.revision)),
            )?,
            step: Step::Return(scope, &first.operation),
        };
        if let Some(result) = self
            .lookup_handback(authority, scope, action, &request)
            .await?
        {
            return Ok(result);
        }
        let caller = Arc::new(());
        let gate = self.db.try_lock_reuse_publication().ok_or_else(invalid)?;
        let window = super::DeleteWindow::new(
            tokio::time::Instant::now() + super::DELETE_FILE_CLEANUP_TIMEOUT,
            &caller,
            gate,
        );
        let _leases = window
            .until(self.hold_retained(members, &first.operation, &window))
            .await??;
        let result = request
            .apply(
                &self.db,
                async |conn| {
                    advance_view(conn, first.view).await?;
                    for member in members {
                        let next = member.revision.checked_add(1).ok_or_else(invalid)?;
                        sqlx::query("UPDATE shared_cleanup_members SET revision=$1
                            WHERE operation_id=$2 AND member_id=$3 AND revision=$4 AND phase='retained'
                            AND NOT EXISTS (SELECT 1 FROM removal_observations WHERE member_id=$3)
                            RETURNING member_id")
                            .bind(next).bind(&member.operation).bind(&member.id).bind(member.revision)
                            .fetch_one(&mut *conn).await?;
                        sqlx::query("INSERT INTO removal_observations(operation_id,member_id,action_id,result)
                            VALUES($1,$2,$3,'returned') RETURNING member_id")
                            .bind(&member.operation).bind(&member.id).bind(&request.key)
                            .fetch_one(&mut *conn).await?;
                    }
                    Db::verify_history_retention(conn, &first.operation).await
                },
                || {
                    window.check()?;
                    if authority.current() != Some(scope)
                        || !authority.confirmed_return(action, members)
                        || authority.current() != Some(scope)
                    {
                        return Err(invalid());
                    }
                    window.check()?;
                    Ok(())
                },
            )
            .await?;
        Ok(match result {
            Applied::Fresh => Phase::Returned,
            Applied::Recorded(result) => result,
        })
    }

    async fn hold_retained(
        &self,
        members: &[Member],
        operation: &str,
        window: &super::DeleteWindow,
    ) -> Result<
        (
            Vec<(crate::temp_file_guard::TempFileGuard, std::fs::File)>,
            std::collections::HashMap<PathBuf, super::ReservedTempPath>,
        ),
        DbError,
    > {
        let deleted: String = sqlx::query_scalar("SELECT deleted_tasks FROM shared_cleanup_batches b
            WHERE operation_id=$1 AND member_count=(SELECT COUNT(*) FROM shared_cleanup_members WHERE operation_id=b.operation_id)")
            .bind(operation).fetch_one(self.db.pool()).await?;
        let tasks: Vec<String> = serde_json::from_str(&deleted).map_err(|_| invalid())?;
        let archives = self.in_flight_bt_archive_ids().await;
        if tasks.is_empty()
            || tasks
                .iter()
                .any(|task| self.result_in_use(task) || archives.contains(task))
        {
            return Err(invalid());
        }
        self.db
            .ensure_no_path_edits(members.iter().map(Member::path))
            .await
            .map_err(DbError::InvalidConfig)?;
        let mut reservations = std::collections::HashMap::new();
        let publications = crate::output::publication::reserved_paths(&self.db).await?;
        let mut protected = super::DeletionScopes::default();
        for path in publications {
            let scope = tokio::task::spawn_blocking(move || {
                super::content_reuse::protection::Scope::read(&path)
            })
            .await
            .map_err(std::io::Error::other)??;
            protected.claims.push((String::new(), scope));
        }
        let rows = sqlx::query("SELECT member_id,save_dir,name,evidence,phase,revision
            FROM shared_cleanup_members m WHERE operation_id=$1 AND phase NOT IN ('removed','transferred')
            AND NOT EXISTS (SELECT 1 FROM removal_observations o WHERE o.member_id=m.member_id)
            ORDER BY member_id").bind(operation).fetch_all(self.db.pool()).await?;
        if rows.len() != members.len() {
            return Err(invalid());
        }
        let survivors = super::DeletionScopes::load(&self.db, false).await?;
        let residuals = super::cleanup_permit::Residuals::load(&self.db).await?;
        let mut leases = Vec::with_capacity(rows.len());
        for (row, member) in rows.into_iter().zip(members) {
            let dir: String = row.try_get(1)?;
            let name: String = row.try_get(2)?;
            let (target, partial, proof): (DeleteTarget, bool, super::ClaimEvidence) =
                serde_json::from_str(&row.try_get::<String, _>(3)?).map_err(|_| invalid())?;
            let path = target.path();
            let base = super::cleanup_base_name(&name);
            if row.try_get::<String, _>(0)? != member.id
                || row.try_get::<String, _>(4)? != "retained"
                || row.try_get::<i64, _>(5)? != member.revision
                || path != member.path
                || matches!(proof, super::ClaimEvidence::Legacy(true))
                || super::protected_reference(&dir, &name).as_deref() != Some(path)
                || survivors.overlaps(path, None).await?
                || (partial
                    && base != name
                    && survivors
                        .overlaps(&std::path::Path::new(&dir).join(base), None)
                        .await?)
                || protected.overlaps(path, None).await?
                || self.db.intermediate_outputs.overlaps(path).await
                || self.db.is_bt_move_path(path).await
                || residuals.handback_conflicts(operation, &target).await?
            {
                return Err(invalid());
            }
            #[cfg(feature = "plugins")]
            if self.db.completion_hook_outputs.contains(path).await {
                return Err(invalid());
            }
            let reservation = super::download_temp_path(&dir, base);
            if let std::collections::hash_map::Entry::Vacant(entry) =
                reservations.entry(reservation)
            {
                let ticket = super::ReservedTempPath::acquire(
                    &self.reserved_temp_paths,
                    entry.key().clone(),
                    false,
                    false,
                )
                .await?
                .ok_or_else(invalid)?;
                entry.insert(ticket);
            }
            leases.push(target.hold_for_return(&self.db, window).await?);
        }
        Ok((leases, reservations))
    }

    /// Close a post-retirement deletion intent without releasing its protection.
    /// Repeating the identical child operation reads its decision, never another member.
    pub async fn retain_removal(
        &mut self,
        authority: &dyn LocalAuthority,
        action: Uuid,
        member: &Member,
    ) -> Result<Phase, DbError> {
        let scope = session(&self.db, authority).await?;
        if scope != member.session
            || member.task.is_some()
            || action.is_nil()
            || !matches!(member.state, Phase::Pending | Phase::Unknown)
        {
            return Err(invalid());
        }
        let _gate = self.db.try_lock_reuse_publication().ok_or_else(invalid)?;
        let (step, prior) = if member.state == Phase::Unknown {
            (Step::Stop, "in_flight")
        } else {
            (Step::Keep, "pending")
        };
        let request = Action {
            key: action.to_string(),
            intent: keep_intent(scope, &member.operation, &member.id, member.revision)?,
            step,
        };
        let result = request
            .apply(
                &self.db,
                async |conn| {
                    let next = member.revision.checked_add(1).ok_or_else(invalid)?;
                    advance_view(conn, member.view).await?;
                    sqlx::query(
                        "UPDATE shared_cleanup_members SET phase=$1,revision=$2
                        WHERE operation_id=$3 AND member_id=$4 AND revision=$5 AND phase=$6
                        AND NOT EXISTS (SELECT 1 FROM removal_observations WHERE member_id=$4)
                        RETURNING member_id",
                    )
                    .bind(step.success())
                    .bind(next)
                    .bind(&member.operation)
                    .bind(&member.id)
                    .bind(member.revision)
                    .bind(prior)
                    .fetch_one(&mut *conn)
                    .await?;
                    sqlx::query(
                        "SELECT 1 FROM shared_cleanup_members
                        WHERE operation_id=$1 AND member_id=$2 AND phase=$3 AND revision=$4",
                    )
                    .bind(&member.operation)
                    .bind(&member.id)
                    .bind(step.success())
                    .bind(next)
                    .fetch_one(conn)
                    .await?;
                    Ok(())
                },
                || {
                    if authority.current() != Some(scope)
                        || !authority.confirmed(action, member, Decision::Keep)
                        || authority.current() != Some(scope)
                    {
                        return Err(invalid());
                    }
                    Ok(())
                },
            )
            .await?;
        Ok(match result {
            Applied::Fresh => step.outcome(step.success())?,
            Applied::Recorded(result) => result,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{local_removal_admin, sched_manager};
    use super::*;
    use std::fs;
    use std::path::Path;

    struct Approval {
        scope: Session,
        action: Uuid,
        ids: Vec<String>,
    }

    impl LocalAuthority for Approval {
        fn current(&self) -> Option<Session> {
            Some(self.scope)
        }

        fn confirmed(&self, action: Uuid, member: &Member, decision: Decision) -> bool {
            action == self.action
                && matches!(decision, Decision::Keep | Decision::Retry)
                && self.ids.iter().any(|id| id == &member.id)
        }

        fn confirmed_return(&self, action: Uuid, members: &[Member]) -> bool {
            self.action == action && self.ids.iter().eq(members.iter().map(|member| &member.id))
        }
    }

    fn deadline() -> tokio::time::Instant {
        tokio::time::Instant::now() + std::time::Duration::from_secs(10)
    }

    async fn batch(db: &Db, dir: &Path, operation: &str, names: &[&str]) -> Approval {
        let save = dir.to_str().unwrap();
        db.insert_task(
            operation,
            "https://example.org/item",
            names[0],
            save,
            1,
            0,
            "",
            "",
            "",
            0,
        )
        .await
        .unwrap();
        db.update_task_status(operation, 3, "").await.unwrap();
        let caller = Arc::new(());
        let window = super::super::DeleteWindow::new(
            deadline(),
            &caller,
            db.try_lock_reuse_publication().unwrap(),
        );
        let mut entries = Vec::new();
        for &name in names {
            if name != names[0] {
                db.add_task_artifact(operation, name).await.unwrap();
            }
            let path = dir.join(name);
            fs::write(&path, name).unwrap();
            let target = DeleteTarget::capture(path, &window).await.unwrap().unwrap();
            entries.push((save, name, serde_json::to_string(&(target, false, false))));
        }
        db.delete_with_shared_outputs(&[operation.to_owned()], operation, entries.into_iter())
            .await
            .unwrap();
        let admin = local_removal_admin(db).await;
        let (members, _) = sched_manager(db, 1)
            .removal_page(&admin, None, 100)
            .await
            .unwrap();
        Approval {
            scope: admin.current().unwrap(),
            action: Uuid::new_v4(),
            ids: members
                .into_iter()
                .filter(|m| m.operation == operation)
                .map(|m| m.id)
                .collect(),
        }
    }

    async fn handback(db: &Db, dir: &Path) -> (Approval, Uuid, Vec<Member>) {
        let mut admin = batch(db, dir, "held", &["first", "second"]).await;
        let mut manager = sched_manager(db, 1);
        let (page, _) = manager.removal_page(&admin, None, 10).await.unwrap();
        let member = &page[0];
        let rejected = admin.action;
        assert_eq!(
            LOST_REPLY
                .scope(
                    ("retained", false),
                    manager.retain_removal(&admin, rejected, member)
                )
                .await
                .unwrap(),
            Phase::Rejected
        );
        assert_eq!(
            manager
                .retain_removal(&admin, rejected, member)
                .await
                .unwrap(),
            Phase::Rejected
        );
        assert_eq!(
            manager
                .retained_result(&admin, rejected, member)
                .await
                .unwrap(),
            Some(Phase::Rejected)
        );
        assert!(
            manager
                .retained_result(&admin, rejected, &page[1])
                .await
                .is_err()
        );
        assert!(
            manager
                .retry_result(&admin, rejected, "held", &member.id)
                .await
                .is_err()
        );
        admin.action = Uuid::new_v4();
        let kept = admin.action;
        assert_eq!(
            LOST_REPLY
                .scope(
                    ("retained", true),
                    manager.retain_removal(&admin, kept, member)
                )
                .await
                .unwrap(),
            Phase::Retained
        );
        let (page, _) = manager.removal_page(&admin, None, 10).await.unwrap();
        assert_eq!(page[0].state(), (Phase::Retained, 1));
        admin.action = Uuid::new_v4();
        manager
            .retain_removal(&admin, admin.action, &page[1])
            .await
            .unwrap();
        let (members, _) = manager.removal_page(&admin, None, 10).await.unwrap();
        let keys: Vec<_> = members
            .iter()
            .map(|m| (m.id.as_str(), m.revision))
            .collect();
        admin.action = Uuid::new_v4();
        let rejected = admin.action;
        assert_eq!(
            LOST_REPLY
                .scope(
                    ("returned_v2", false),
                    manager.return_retained(&admin, rejected, &members)
                )
                .await
                .unwrap(),
            Phase::Rejected
        );
        assert_eq!(
            manager
                .handback_result(&admin, rejected, "held", &keys)
                .await
                .unwrap(),
            Some(Phase::Rejected)
        );
        assert_eq!(
            manager
                .return_retained(&admin, rejected, &members)
                .await
                .unwrap(),
            Phase::Rejected
        );
        assert!(
            manager
                .handback_result(&admin, rejected, "held", &keys[..1])
                .await
                .is_err()
        );
        assert_eq!(
            manager
                .removal_page(&admin, None, 10)
                .await
                .unwrap()
                .0
                .len(),
            2
        );
        admin.action = Uuid::new_v4();
        assert_eq!(
            LOST_REPLY
                .scope(
                    ("returned_v2", true),
                    manager.return_retained(&admin, admin.action, &members)
                )
                .await
                .unwrap(),
            Phase::Returned
        );
        assert!(
            manager
                .removal_page(&admin, None, 10)
                .await
                .unwrap()
                .0
                .is_empty()
        );
        fs::write(member.path(), b"replacement").unwrap();
        assert_eq!(
            manager
                .return_retained(&admin, admin.action, &members)
                .await
                .unwrap(),
            Phase::Returned
        );
        assert_eq!(fs::read(member.path()).unwrap(), b"replacement");
        (admin, kept, members)
    }

    async fn check_handback(db: &Db, admin: &Approval, kept: Uuid, members: &[Member]) {
        let manager = sched_manager(db, 1);
        assert_eq!(
            manager
                .retained_member_result(admin, kept, "held", &members[0].id, 0)
                .await
                .unwrap(),
            Some(Phase::Retained)
        );
        let rows = manager
            .returned_members(admin, admin.action, "held")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows, admin.ids);
        let keys: Vec<_> = members
            .iter()
            .map(|m| (m.id.as_str(), m.revision))
            .collect();
        assert_eq!(
            manager
                .handback_result(admin, admin.action, "held", &keys)
                .await
                .unwrap(),
            Some(Phase::Returned)
        );
        let mut changed = keys;
        changed[1].1 += 1;
        assert!(
            manager
                .handback_result(admin, admin.action, "held", &changed)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn retained_decisions_survive_lost_replies_and_two_reopens() {
        use fluxdown_storage_guard::{Registry, Role, identity};
        let (_temp, db, dir) = Db::isolated_output().await;
        let (mut admin, kept, members) = handback(&db, &dir).await;
        db.close().await;
        drop(db);
        let base = dir.parent().unwrap();
        let control = base.join("control");
        let index = Registry::open(
            &control,
            identity(&fs::File::open(control.join("scopes.json")).unwrap()).unwrap(),
        )
        .unwrap();
        let data = base.join("data");
        for attempt in 0..2 {
            let (db, _guard) =
                Db::open_registered(&data, None, index.acquire(&data, Role::Engine).unwrap())
                    .await
                    .unwrap();
            admin.scope.session = Uuid::new_v4();
            check_handback(&db, &admin, kept, &members).await;
            if attempt == 1 {
                sqlx::query(
                    "UPDATE shared_cleanup_members SET revision=revision+1 WHERE member_id=$1",
                )
                .bind(&members[1].id)
                .execute(db.pool())
                .await
                .unwrap();
                assert!(
                    sched_manager(&db, 1)
                        .returned_members(&admin, admin.action, "held")
                        .await
                        .is_err()
                );
            }
            db.close().await;
        }
    }

    async fn retry_stages(db: &Db, dir: &Path) {
        let mut manager = sched_manager(db, 1);
        for (name, stage, committed, expected, unlinked) in [
            ("claim-rollback", "in_flight", false, Phase::Rejected, false),
            ("claim-commit", "in_flight", true, Phase::Unknown, false),
            ("receipt-rollback", "removed", false, Phase::Unknown, true),
            ("receipt-commit", "removed", true, Phase::Removed, true),
        ] {
            let admin = Arc::new(batch(db, dir, name, &[name]).await);
            let action = admin.action;
            let (page, _) = manager
                .removal_page(admin.as_ref(), None, 100)
                .await
                .unwrap();
            let member = page.iter().find(|m| m.operation == name).unwrap();
            let result = LOST_REPLY
                .scope(
                    (stage, committed),
                    manager.retry_removal(admin.clone(), action, member, deadline()),
                )
                .await
                .unwrap();
            assert_eq!(result, expected);
            assert_eq!(member.path().exists(), !unlinked);
            if unlinked {
                fs::write(member.path(), b"replacement").unwrap();
            }
            assert_eq!(
                manager
                    .retry_removal(admin.clone(), action, member, deadline())
                    .await
                    .unwrap(),
                expected
            );
            assert_eq!(
                manager
                    .retry_result(admin.as_ref(), action, name, &member.id)
                    .await
                    .unwrap(),
                Some(expected)
            );
            assert!(
                manager
                    .retained_result(admin.as_ref(), action, member)
                    .await
                    .is_err()
            );
            let contents = fs::read(member.path()).unwrap();
            assert_eq!(
                contents,
                if unlinked {
                    &b"replacement"[..]
                } else {
                    name.as_bytes()
                }
            );
            if stage == "removed" && !committed {
                let receipt = Action {
                    key: action.to_string(),
                    intent: retry_intent(admin.scope, name, &member.id).unwrap(),
                    step: Step::Receipt,
                };
                assert!(matches!(
                    receipt
                        .apply(db, async |_| panic!("late receipt won"), || Ok(()))
                        .await
                        .unwrap(),
                    Applied::Recorded(Phase::Unknown)
                ));
            }
        }
    }

    #[tokio::test]
    async fn lost_reply_and_suppressed_rejection_do_not_report_failure_or_issue_a_permit() {
        let (_temp, db, dir) = Db::isolated_output().await;
        let admin = Arc::new(batch(&db, &dir, "unsettled", &["held.bin"]).await);
        let mut manager = sched_manager(&db, 1);
        let (page, _) = manager.removal_page(admin.as_ref(), None, 1).await.unwrap();
        let member = &page[0];
        let action = admin.action;
        sqlx::query(
            "CREATE TRIGGER skip_rejection BEFORE INSERT ON removal_actions
            WHEN NEW.result='rejected' BEGIN SELECT RAISE(IGNORE); END",
        )
        .execute(db.pool())
        .await
        .unwrap();
        let error = LOST_REPLY
            .scope(
                ("in_flight", false),
                manager.retry_removal(admin.clone(), action, member, deadline()),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, DbError::RemovalActionUnknown { operation, .. }
            if operation == action.to_string())
        );
        assert_eq!(fs::read(member.path()).unwrap(), b"held.bin");
        assert_eq!(
            manager
                .retry_result(admin.as_ref(), action, "unsettled", &member.id)
                .await
                .unwrap(),
            None
        );
        sqlx::query("DROP TRIGGER skip_rejection")
            .execute(db.pool())
            .await
            .unwrap();
        let request = Action {
            key: action.to_string(),
            intent: retry_intent(admin.scope, "unsettled", &member.id).unwrap(),
            step: Step::Claim,
        };
        assert_eq!(request.reconcile(&db).await.unwrap(), Phase::Rejected);
        assert_eq!(
            manager
                .retry_removal(admin, action, member, deadline())
                .await
                .unwrap(),
            Phase::Rejected
        );
        assert_eq!(fs::read(member.path()).unwrap(), b"held.bin");
    }

    #[tokio::test]
    async fn retired_epoch_cannot_claim_or_seal_a_removal_action() {
        let (_temp, db, dir) = Db::isolated_output().await;
        let admin = batch(&db, &dir, "fenced", &["item"]).await;
        let mut manager = sched_manager(&db, 1);
        let (page, _) = manager.removal_page(&admin, None, 1).await.unwrap();
        let member = &page[0];
        let request = Action {
            key: admin.action.to_string(),
            intent: keep_intent(admin.scope, "fenced", &member.id, 0).unwrap(),
            step: Step::Keep,
        };
        let mut observer = db.pool().acquire().await.unwrap();
        // Exercise already-attached connections, not the pool's reconnect timeout.
        let old = db.pool().acquire().await.unwrap();
        let other = db.pool().acquire().await.unwrap();
        sqlx::query("UPDATE fluxdown_writer SET epoch=$1 WHERE slot=1")
            .bind(Uuid::new_v4().to_string())
            .execute(&mut *observer)
            .await
            .unwrap();
        drop((old, other));
        assert!(
            manager
                .retain_removal(&admin, admin.action, member)
                .await
                .is_err()
        );
        assert!(request.reconcile(&db).await.is_err());
        assert!(
            sqlx::query("SELECT 1 FROM removal_actions WHERE action_id=$1")
                .bind(request.key)
                .fetch_optional(&mut *observer)
                .await
                .unwrap()
                .is_none()
        );
        let phase: String =
            sqlx::query_scalar("SELECT phase FROM shared_cleanup_members WHERE member_id=$1")
                .bind(&member.id)
                .fetch_one(&mut *observer)
                .await
                .unwrap();
        assert_eq!(phase, "pending");
        assert_eq!(fs::read(member.path()).unwrap(), b"item");
    }

    #[tokio::test]
    async fn handback_rejects_a_silently_reverted_second_revision() {
        let (_temp, db, dir) = Db::isolated_output().await;
        let admin = batch(&db, &dir, "rollback", &["a", "b"]).await;
        for name in ["a", "b"] {
            db.settle_shared_output(
                "rollback",
                dir.to_str().unwrap(),
                name,
                super::super::SharedOutcome::Retained,
            )
            .await
            .unwrap();
        }
        let mut manager = sched_manager(&db, 1);
        let (members, _) = manager.removal_page(&admin, None, 10).await.unwrap();
        sqlx::query("CREATE TRIGGER revert_last AFTER UPDATE ON shared_cleanup_members
            WHEN NEW.member_id=(SELECT MAX(member_id) FROM shared_cleanup_members) AND NEW.revision=2
            BEGIN UPDATE shared_cleanup_members SET revision=OLD.revision WHERE member_id=NEW.member_id; END")
            .execute(db.pool()).await.unwrap();
        assert!(
            manager
                .return_retained(&admin, admin.action, &members)
                .await
                .is_err()
        );
        let (current, _) = manager.removal_page(&admin, None, 10).await.unwrap();
        assert_eq!(current.len(), 2);
        assert!(current.iter().all(|m| m.state() == (Phase::Retained, 1)));
        assert_eq!(
            manager
                .returned_members(&admin, admin.action, "rollback")
                .await
                .unwrap(),
            None
        );
        assert_eq!(fs::read(dir.join("a")).unwrap(), b"a");
        assert_eq!(fs::read(dir.join("b")).unwrap(), b"b");
    }

    #[tokio::test]
    async fn retry_decides_each_sql_stage_without_inventing_an_unlink() {
        let (_temp, db, dir) = Db::isolated_output().await;
        retry_stages(&db, &dir).await;
    }

    #[tokio::test]
    #[ignore = "requires isolated registered PG_TEST_URL and PG_TEST_SYSTEM"]
    async fn removal_decisions_postgres() {
        let (_temp, db, dir) = Db::isolated_pg_output().await.unwrap();
        let (admin, kept, members) = handback(&db, &dir).await;
        check_handback(&db, &admin, kept, &members).await;
        retry_stages(&db, &dir).await;
    }
}
