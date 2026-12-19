//! The cycle survives worker changes. Only a confirmed manual admission may
//! replace it; an old installation with no ledger has no automatic allowance.
use super::{Backend, Db, DbError, EngineWriteGuard, Schema};
use sqlx::{Any, AnyConnection, Row, Transaction};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

pub(super) async fn install(schema: &mut Schema<'_>) -> Result<(), DbError> {
    // This also covers bulk creation and group fission. Never backfill a
    // missing cycle on open: there is no proof of how much was already spent.
    let trigger = match schema.backend {
        Backend::Sqlite => "CREATE TRIGGER IF NOT EXISTS task_retry_created AFTER INSERT ON tasks
            BEGIN INSERT INTO task_retry_cycles(task_id,cycle) VALUES(NEW.id,lower(hex(randomblob(16)))); END;",
        Backend::Postgres => "CREATE OR REPLACE FUNCTION create_task_retry_cycle() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN INSERT INTO task_retry_cycles(task_id,cycle) VALUES(NEW.id,gen_random_uuid()::text);
            RETURN NULL; END; $$;
            DROP TRIGGER IF EXISTS task_retry_created ON tasks;
            CREATE TRIGGER task_retry_created AFTER INSERT ON tasks FOR EACH ROW EXECUTE FUNCTION create_task_retry_cycle();",
    };
    sqlx::raw_sql(trigger)
        .execute(&mut *schema.connection)
        .await?;
    Ok(())
}

#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Budget {
    pub(crate) cycle: String,
    pub(crate) auto: u32,
    pub(crate) intercept: u32,
    pub(crate) routes: u8,
    pub(crate) blocked: bool,
    pub(crate) recording: bool,
    pub(crate) revision: i64,
    pub(crate) failure: i64,
    pub(crate) request: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub(crate) enum Charge {
    Auto,
    Intercept,
    RecordingIntercept,
    Route(u8),
    ResolverRoutes(u8),
    Block,
    Manual,
    RecordingDebit,
    RecordingStart,
}

fn conflict() -> DbError {
    sqlx::Error::RowNotFound.into()
}

fn invalid() -> DbError {
    DbError::InvalidConfig("invalid or exhausted retry ledger".into())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Projection {
    Full,
    // A failed spent read must not prevent a one-way revocation. No other
    // operation may use this projection to change counters or grant authority.
    BlockOnly,
}

#[derive(Debug, PartialEq, Eq)]
struct State {
    budget: Budget,
    charged_failure: i64,
    status: i32,
    worker: String,
    run: String,
}

impl State {
    async fn load(
        connection: &mut AnyConnection,
        task: &str,
        projection: Projection,
    ) -> Result<Self, DbError> {
        let row = sqlx::query(
            "SELECT t.status,t.result_revision,t.request_revision,t.worker_nonce,t.run_nonce,
             c.cycle,c.revision,c.auto_used,c.intercept_used,c.routes,c.blocked,c.recording,c.charged_failure
             FROM tasks t LEFT JOIN task_retry_cycles c ON c.task_id=t.id WHERE t.id=$1",
        )
        .bind(task)
        .fetch_one(connection)
        .await?;
        let failure: i64 = row.try_get("result_revision")?;
        let request: i64 = row.try_get("request_revision")?;
        if failure < 0 || request < 0 {
            return Err(invalid());
        }
        let (budget, charged_failure) = match row.try_get::<Option<String>, _>("cycle")? {
            None => (
                Budget {
                    blocked: true,
                    failure,
                    request,
                    ..Budget::default()
                },
                -1,
            ),
            Some(cycle) if projection == Projection::BlockOnly => {
                let revision: i64 = row.try_get("revision")?;
                let blocked: i32 = row.try_get("blocked")?;
                if cycle.is_empty() || revision < 0 || !matches!(blocked, 0 | 1) {
                    return Err(invalid());
                }
                (
                    Budget {
                        cycle,
                        revision,
                        failure,
                        request,
                        blocked: blocked == 1,
                        ..Budget::default()
                    },
                    -1,
                )
            }
            Some(cycle) => {
                let revision: i64 = row.try_get("revision")?;
                let charged: i64 = row.try_get("charged_failure")?;
                let routes: i32 = row.try_get("routes")?;
                let blocked: i32 = row.try_get("blocked")?;
                let recording: i32 = row.try_get("recording")?;
                if cycle.is_empty()
                    || revision < 0
                    || !(-1..=failure).contains(&charged)
                    || !(0..=7).contains(&routes)
                    || !matches!(blocked, 0 | 1)
                    || !matches!(recording, 0 | 1)
                {
                    return Err(invalid());
                }
                let budget = Budget {
                    cycle,
                    auto: u32::try_from(row.try_get::<i64, _>("auto_used")?)
                        .map_err(|_| invalid())?,
                    intercept: u32::try_from(row.try_get::<i64, _>("intercept_used")?)
                        .map_err(|_| invalid())?,
                    routes: routes as u8,
                    blocked: blocked == 1,
                    recording: recording == 1,
                    revision,
                    failure,
                    request,
                };
                (budget, charged)
            }
        };
        Ok(Self {
            budget,
            charged_failure,
            status: row.try_get("status")?,
            worker: row.try_get("worker_nonce")?,
            run: row.try_get("run_nonce")?,
        })
    }

    fn advance(&mut self, charge: Charge, nonce: &str, operation: &str) -> Result<(), DbError> {
        let budget = &mut self.budget;
        if self.worker != nonce
            || (!nonce.is_empty() && self.run != nonce)
            || (budget.blocked && charge != Charge::Manual)
        {
            return Err(conflict());
        }
        match charge {
            Charge::Manual => {
                if !nonce.is_empty() || !matches!(self.status, 2 | 4) {
                    return Err(conflict());
                }
                *budget = budget.replacement(operation, self.status == 4, false)?;
                self.status = 0;
                self.run = operation.to_owned();
                self.charged_failure = -1;
                return Ok(());
            }
            Charge::RecordingStart | Charge::RecordingDebit => {
                if nonce.is_empty() || !matches!(self.status, 0 | 1 | 5) {
                    return Err(conflict());
                }
                if charge == Charge::RecordingStart && budget.recording {
                    return Ok(());
                }
                if charge == Charge::RecordingDebit && !budget.recording {
                    return Err(conflict());
                }
                budget.recording = true;
            }
            Charge::ResolverRoutes(mask) => {
                if !nonce.is_empty()
                    || !matches!(self.status, 0 | 1 | 2 | 4 | 5)
                    || !(1..=7).contains(&mask)
                    || mask & budget.routes != 0
                {
                    return Err(conflict());
                }
                budget.routes |= mask;
            }
            Charge::Block => budget.blocked = true,
            Charge::Auto | Charge::Intercept | Charge::RecordingIntercept | Charge::Route(_) => {
                if !nonce.is_empty()
                    || self.status != 4
                    || self.charged_failure == budget.failure
                    || (charge == Charge::Intercept && budget.recording)
                    || (charge == Charge::RecordingIntercept && !budget.recording)
                {
                    return Err(conflict());
                }
                if let Charge::Route(mask) = charge {
                    if mask & !7 != 0 || mask & !budget.routes == 0 {
                        return Err(conflict());
                    }
                    budget.routes |= mask;
                }
                self.charged_failure = budget.failure;
            }
        }
        if matches!(
            charge,
            Charge::Auto | Charge::RecordingDebit | Charge::RecordingIntercept
        ) {
            budget.auto = budget.auto.checked_add(1).ok_or_else(invalid)?;
        }
        if matches!(charge, Charge::Intercept | Charge::RecordingIntercept) {
            budget.intercept = budget.intercept.checked_add(1).ok_or_else(invalid)?;
        }
        budget.revision = budget.revision.checked_add(1).ok_or_else(invalid)?;
        Ok(())
    }
}

impl Budget {
    fn replacement(&self, operation: &str, failed: bool, unbound: bool) -> Result<Self, DbError> {
        Ok(Self {
            cycle: operation.to_owned(),
            revision: self.revision.checked_add(1).ok_or_else(invalid)?,
            failure: self
                .failure
                .checked_add(i64::from(failed))
                .ok_or_else(invalid)?,
            request: self
                .request
                .checked_add(i64::from(unbound))
                .ok_or_else(invalid)?,
            ..Self::default()
        })
    }

    async fn store(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        old: &Budget,
        charged_failure: i64,
    ) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO task_retry_cycles(task_id,cycle,revision,auto_used,intercept_used,routes,blocked,recording,charged_failure)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(task_id) DO UPDATE SET
             cycle=excluded.cycle,revision=excluded.revision,auto_used=excluded.auto_used,
             intercept_used=excluded.intercept_used,routes=excluded.routes,blocked=excluded.blocked,
             recording=excluded.recording,charged_failure=excluded.charged_failure
             WHERE task_retry_cycles.cycle=$10 AND task_retry_cycles.revision=$11 RETURNING task_id",
        )
        .bind(task)
        .bind(&self.cycle)
        .bind(self.revision)
        .bind(i64::from(self.auto))
        .bind(i64::from(self.intercept))
        .bind(i32::from(self.routes))
        .bind(i32::from(self.blocked))
        .bind(i32::from(self.recording))
        .bind(charged_failure)
        .bind(&old.cycle)
        .bind(old.revision)
        .fetch_one(&mut **tx)
        .await?;
        Ok(())
    }
}

// The resolver transfer uses its own admission ID as the same cycle decision
// key. Both receipts must have the same outcome, including a sealed rejection.
pub(super) struct Key<'a> {
    pub(super) number: &'a str,
    pub(super) task: &'a str,
    pub(super) expected: &'a Budget,
    pub(super) intent: &'a str,
}

impl Key<'_> {
    pub(super) async fn reserve(
        &self,
        tx: &mut Transaction<'_, Any>,
        accepted: bool,
    ) -> Result<bool, DbError> {
        Ok(sqlx::query(
            "INSERT INTO retry_cycle_decisions(operation_id,task_id,cycle,revision,failure,request,intent,decision)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(operation_id) DO NOTHING RETURNING operation_id",
        )
        .bind(self.number)
        .bind(self.task)
        .bind(&self.expected.cycle)
        .bind(self.expected.revision)
        .bind(self.expected.failure)
        .bind(self.expected.request)
        .bind(self.intent)
        .bind(i32::from(accepted))
        .fetch_optional(&mut **tx)
        .await?
        .is_some())
    }

    pub(super) async fn decision(&self, tx: &mut Transaction<'_, Any>) -> Result<bool, DbError> {
        let value: i32 = sqlx::query_scalar(
            "SELECT decision FROM retry_cycle_decisions WHERE operation_id=$1 AND task_id=$2
             AND cycle=$3 AND revision=$4 AND failure=$5 AND request=$6 AND intent=$7",
        )
        .bind(self.number)
        .bind(self.task)
        .bind(&self.expected.cycle)
        .bind(self.expected.revision)
        .bind(self.expected.failure)
        .bind(self.expected.request)
        .bind(self.intent)
        .fetch_one(&mut **tx)
        .await?;
        match value {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid()),
        }
    }

    pub(super) async fn transfer(&self, tx: &mut Transaction<'_, Any>) -> Result<(), DbError> {
        let next = self.expected.replacement(self.number, true, true)?;
        next.store(tx, self.task, self.expected, -1).await?;
        let stored = State::load(tx, self.task, Projection::Full).await?;
        if stored.budget != next || stored.charged_failure != -1 {
            return Err(conflict());
        }
        Ok(())
    }
}

pub(crate) struct Restart {
    pub(super) number: String,
    pub(super) task: String,
    pub(super) removal: String,
    previous: State,
    intent: String,
    pub(crate) next: Budget,
}

impl Restart {
    pub(super) fn key(&self) -> Key<'_> {
        Key {
            number: &self.number,
            task: &self.task,
            expected: &self.previous.budget,
            intent: &self.intent,
        }
    }

    async fn unchanged(&self, tx: &mut Transaction<'_, Any>) -> Result<(), DbError> {
        if State::load(tx, &self.task, Projection::Full).await? != self.previous {
            return Err(conflict());
        }
        Ok(())
    }

    pub(super) async fn verify(&self, tx: &mut Transaction<'_, Any>) -> Result<(), DbError> {
        let state = State::load(tx, &self.task, Projection::Full).await?;
        if state.budget != self.next
            || state.charged_failure != -1
            || state.status != 0
            || !state.worker.is_empty()
            || !state.run.is_empty()
            || !self.key().decision(tx).await?
        {
            return Err(conflict());
        }
        Ok(())
    }

    async fn reconcile(&self, tx: &mut Transaction<'_, Any>) -> Result<bool, DbError> {
        let key = self.key();
        // Even ON CONFLICT DO NOTHING fires BEFORE INSERT triggers. A historical
        // decision is strictly read-only; only two absent receipts may be sealed.
        let (cycle, removal): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT CAST(COUNT(*) AS BIGINT) FROM retry_cycle_decisions WHERE operation_id=$1),
                    (SELECT CAST(COUNT(*) AS BIGINT) FROM removal_actions WHERE action_id=$1)",
        )
        .bind(&self.number)
        .fetch_one(&mut **tx)
        .await?;
        if cycle != removal {
            return Err(conflict());
        }
        let sealed = cycle == 0;
        if sealed {
            self.unchanged(tx).await?;
            if !key.reserve(tx, false).await? {
                return Err(conflict());
            }
            sqlx::query("INSERT INTO removal_actions(action_id,intent,result) VALUES($1,$2,'restart_rejected') RETURNING action_id")
                .bind(&self.number).bind(&self.removal).fetch_one(&mut **tx).await?;
            self.unchanged(tx).await?;
        }
        let accepted = key.decision(tx).await?;
        if accepted && sealed {
            return Err(conflict());
        }
        let expected = if accepted {
            "restart_retained"
        } else {
            "restart_rejected"
        };
        sqlx::query("SELECT 1 FROM removal_actions WHERE action_id=$1 AND intent=$2 AND result=$3")
            .bind(&self.number)
            .bind(&self.removal)
            .bind(expected)
            .fetch_one(&mut **tx)
            .await?;
        Ok(accepted)
    }
}

struct Operation {
    number: String,
    expected: Budget,
    charge: Charge,
    projection: Projection,
    intent: String,
}

impl Operation {
    fn new(expected: &Budget, charge: Charge, nonce: &str) -> Result<Self, DbError> {
        let intent = serde_json::to_string(&(
            charge,
            nonce,
            expected.auto,
            expected.intercept,
            expected.routes,
            expected.blocked,
            expected.recording,
        ))
        .map_err(|_| invalid())?;
        Ok(Self {
            number: uuid::Uuid::new_v4().to_string(),
            expected: expected.clone(),
            charge,
            projection: Projection::Full,
            intent,
        })
    }

    fn key<'a>(&'a self, task: &'a str) -> Key<'a> {
        Key {
            number: &self.number,
            task,
            expected: &self.expected,
            intent: &self.intent,
        }
    }

    async fn apply(
        &self,
        db: &Db,
        tx: &mut Transaction<'_, Any>,
        task: &str,
    ) -> Result<State, DbError> {
        let charge = self.charge;
        let key = self.key(task);
        if !key.reserve(tx, true).await? {
            // A receipt cannot be converted into another permission to send.
            return Err(conflict());
        }
        if charge == Charge::RecordingDebit {
            check_recording_limit(db.backend, tx, self.expected.auto).await?;
        }
        let mut state = db.lock_retry_state(tx, task, self.projection).await?;
        if state.budget != self.expected
            || (self.projection == Projection::BlockOnly
                && db.run.is_none()
                && !matches!(state.status, 2 | 4))
        {
            return Err(conflict());
        }
        state.advance(charge, db.run_nonce(task)?, &self.number)?;
        if charge == Charge::Manual {
            sqlx::query(
                "UPDATE tasks SET status=0,error_message='',completed_at='',file_hash='',offline_failure_audio=0,run_nonce=$1
                 WHERE id=$2 AND status IN (2,4) AND worker_nonce='' AND result_revision=$3 AND request_revision=$4
                 AND NOT EXISTS (SELECT 1 FROM removal_plans WHERE task_id=tasks.id) RETURNING id",
            )
            .bind(&self.number)
            .bind(task)
            .bind(self.expected.failure)
            .bind(self.expected.request)
            .fetch_one(&mut **tx)
            .await?;
        }
        if self.projection == Projection::BlockOnly {
            sqlx::query(
                "UPDATE task_retry_cycles SET blocked=1,revision=$1 WHERE task_id=$2 AND cycle=$3
                 AND revision=$4 AND blocked=0 RETURNING task_id",
            )
            .bind(state.budget.revision)
            .bind(task)
            .bind(&self.expected.cycle)
            .bind(self.expected.revision)
            .fetch_one(&mut **tx)
            .await?;
        } else if state.budget != self.expected {
            state
                .budget
                .store(tx, task, &self.expected, state.charged_failure)
                .await?;
        }
        if !key.decision(tx).await? || State::load(tx, task, self.projection).await? != state {
            return Err(conflict());
        }
        Ok(state)
    }

    async fn resolve(&self, db: &Db, task: &str) -> Result<bool, DbError> {
        let guard = db.writer.as_ref().map(|lease| EngineWriteGuard {
            lease: lease.clone(),
        });
        if let Some(guard) = &guard {
            guard.verify_lease().await?;
        }
        let mut write = db.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        if db.backend == Backend::Postgres {
            // Drain every attempt which reserved this key. Read in a fresh
            // statement after the lock, never from the pre-wait snapshot.
            sqlx::query("LOCK TABLE retry_cycle_decisions IN SHARE ROW EXCLUSIVE MODE")
                .execute(&mut *tx)
                .await?;
        }
        let key = self.key(task);
        let sealed = key.reserve(&mut tx, false).await?;
        let accepted = key.decision(&mut tx).await?;
        if sealed {
            let state = State::load(&mut tx, task, Projection::BlockOnly).await?;
            if accepted
                || state.run == self.number
                || state.budget.cycle != self.expected.cycle
                || state.budget.revision != self.expected.revision
            {
                return Err(invalid());
            }
        }
        let committed = tx.commit().await;
        write.finish(committed).await?;
        if let Some(guard) = &guard {
            guard.verify_lease().await?;
        }
        Ok(accepted)
    }
}

async fn check_recording_limit(
    backend: Backend,
    tx: &mut Transaction<'_, Any>,
    used: u32,
) -> Result<(), DbError> {
    // A missing setting also needs protection against a concurrent INSERT.
    if backend == Backend::Postgres {
        sqlx::query("LOCK TABLE config IN SHARE MODE")
            .execute(&mut **tx)
            .await?;
    }
    let value: Option<String> =
        sqlx::query_scalar("SELECT value FROM config WHERE key='max_auto_retries'")
            .fetch_optional(&mut **tx)
            .await?;
    let limit = value
        .as_deref()
        .unwrap_or("3")
        .parse::<i32>()
        .map_err(|_| invalid())?;
    match limit {
        -1 => Ok(()),
        0.. if i64::from(used) < i64::from(limit) => Ok(()),
        0.. => Err(conflict()),
        _ => Err(invalid()),
    }
}

// Pin before polling COMMIT, including when that future is cancelled. A new
// epoch drains the previous writer; it reads spent facts, never reissues a ticket.
#[derive(Default)]
pub(super) struct Reservations(Mutex<HashMap<String, Pending>>);

#[derive(Clone)]
enum Pending {
    Retry(Arc<Operation>),
    Restart(Arc<Restart>),
}

impl Reservations {
    fn pending(&self, task: &str) -> Option<Pending> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(task)
            .cloned()
    }

    fn pin(&self, task: &str, op: &Arc<Operation>) -> Result<(), DbError> {
        self.insert(task, Pending::Retry(op.clone()))
    }

    pub(super) fn pin_restart(&self, op: &Arc<Restart>) -> Result<(), DbError> {
        self.insert(&op.task, Pending::Restart(op.clone()))
    }

    fn insert(&self, task: &str, pending: Pending) -> Result<(), DbError> {
        let mut pins = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if pins.contains_key(task) {
            return Err(conflict());
        }
        pins.insert(task.to_owned(), pending);
        Ok(())
    }

    fn release(&self, task: &str, op: &Arc<Operation>) {
        let mut pins = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(pins.get(task), Some(Pending::Retry(pinned)) if Arc::ptr_eq(pinned, op)) {
            pins.remove(task);
        }
    }
}

impl Db {
    pub(crate) fn pending_restart(&self, task: &str) -> Option<Arc<Restart>> {
        match self.retry_operations.pending(task) {
            Some(Pending::Restart(op)) => Some(op),
            _ => None,
        }
    }

    pub(crate) fn release_restart(&self, op: &Arc<Restart>) -> bool {
        let mut pins = self
            .retry_operations
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(pins.get(&op.task), Some(Pending::Restart(current)) if Arc::ptr_eq(current, op))
        {
            pins.remove(&op.task);
            return true;
        }
        false
    }

    pub(super) async fn reserve_restart(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        number: &str,
        expected: &Budget,
        removal: String,
    ) -> Result<Arc<Restart>, DbError> {
        let previous = self.lock_retry_state(tx, task, Projection::Full).await?;
        if previous.budget != *expected || previous.status != 3 || !previous.worker.is_empty() {
            return Err(conflict());
        }
        let intent = serde_json::to_string(&(
            "restart-v1",
            &removal,
            expected,
            previous.charged_failure,
            &previous.run,
        ))
        .map_err(std::io::Error::other)?;
        let op = Arc::new(Restart {
            number: number.to_owned(),
            task: task.to_owned(),
            removal,
            previous,
            intent,
            next: expected.replacement(number, true, true)?,
        });
        if !op.key().reserve(tx, true).await? {
            return Err(conflict());
        }
        Ok(op)
    }

    pub(crate) async fn restart_current(
        &self,
        task: &str,
        expected: &Budget,
    ) -> Result<bool, DbError> {
        let mut connection = self.pool().acquire().await?;
        let state = State::load(&mut connection, task, Projection::Full).await?;
        if state.budget != *expected
            || state.status != 0
            || !state.worker.is_empty()
            || !state.run.is_empty()
            || state.charged_failure != -1
        {
            return Ok(false);
        }
        Ok(sqlx::query("SELECT 1 FROM tasks WHERE id=$1 AND file_missing=4 AND status=0 AND worker_nonce='' AND result_revision=$2 AND request_revision=$3")
            .bind(task).bind(expected.failure).bind(expected.request).fetch_optional(&mut *connection).await?.is_some())
    }

    pub(crate) async fn resolve_missing_restart(&self, op: &Restart) -> Result<bool, DbError> {
        let guard = self.writer.as_ref().map(|lease| EngineWriteGuard {
            lease: lease.clone(),
        });
        if let Some(guard) = &guard {
            guard.verify_lease().await?;
        }
        let mut write = self.restart_write().await?;
        let mut tx = write.begin().await?;
        if self.backend == Backend::Postgres {
            sqlx::query("SELECT 1 FROM tasks WHERE id=$1 FOR UPDATE")
                .bind(&op.task)
                .fetch_optional(&mut *tx)
                .await?;
            sqlx::query("LOCK TABLE retry_cycle_decisions IN SHARE ROW EXCLUSIVE MODE")
                .execute(&mut *tx)
                .await?;
        }
        let accepted = op.reconcile(&mut tx).await;
        match accepted {
            Ok(_) => tx.commit().await?,
            Err(_) => tx.rollback().await?,
        }
        write.finish_restart().await?;
        if let Some(guard) = &guard {
            guard.verify_lease().await?;
        }
        accepted
    }

    async fn settle_retry(&self, task: &str) -> Result<(), DbError> {
        if let Some(pending) = self.retry_operations.pending(task) {
            let Pending::Retry(op) = pending else {
                return Err(conflict());
            };
            op.resolve(self, task).await?;
            self.retry_operations.release(task, &op);
        }
        Ok(())
    }

    async fn lock_retry_state(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        projection: Projection,
    ) -> Result<State, DbError> {
        if self.backend == Backend::Postgres {
            sqlx::query("SELECT 1 FROM tasks WHERE id=$1 FOR UPDATE")
                .bind(task)
                .fetch_one(&mut **tx)
                .await?;
        }
        if self.retry_operations.pending(task).is_some() {
            return Err(conflict());
        }
        State::load(tx, task, projection).await
    }

    #[cfg(feature = "plugins")]
    pub(super) async fn retry_matches(
        &self,
        tx: &mut Transaction<'_, Any>,
        task: &str,
        expected: &Budget,
    ) -> Result<bool, DbError> {
        match self.lock_retry_state(tx, task, Projection::Full).await {
            Ok(state) => Ok(state.budget == *expected),
            Err(DbError::Sqlx(sqlx::Error::RowNotFound)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn retry_budget(&self, id: &str) -> Result<Budget, DbError> {
        self.settle_retry(id).await?;
        let mut connection = self.pool().acquire().await?;
        Ok(State::load(&mut connection, id, Projection::Full)
            .await?
            .budget)
    }

    pub(crate) async fn block_retry_cycle(&self, id: &str) -> Result<(), DbError> {
        self.settle_retry(id).await?;
        let nonce = self.run_nonce(id)?;
        let state = {
            let mut connection = self.pool().acquire().await?;
            State::load(&mut connection, id, Projection::BlockOnly).await?
        };
        if state.worker != nonce
            || (!nonce.is_empty() && state.run != nonce)
            || (nonce.is_empty() && !matches!(state.status, 2 | 4))
        {
            return Err(conflict());
        }
        if state.budget.blocked {
            return Ok(());
        }
        let op = Operation {
            number: uuid::Uuid::new_v4().to_string(),
            expected: state.budget,
            charge: Charge::Block,
            projection: Projection::BlockOnly,
            intent: format!("block:{nonce}"),
        };
        self.commit_retry(id, op).await.map(|_| ())
    }

    pub(crate) async fn charge_retry(
        &self,
        id: &str,
        expected: &Budget,
        charge: Charge,
    ) -> Result<Budget, DbError> {
        self.settle_retry(id).await?;
        let op = Operation::new(expected, charge, self.run_nonce(id)?)?;
        self.commit_retry(id, op).await
    }

    async fn commit_retry(&self, id: &str, operation: Operation) -> Result<Budget, DbError> {
        let op = Arc::new(operation);
        let mut write = self.durable_storage_write().await?;
        let mut tx = write.begin().await?;
        let next = match op.apply(self, &mut tx, id).await.and_then(|state| {
            self.retry_operations.pin(id, &op)?;
            Ok(state)
        }) {
            Ok(next) => next,
            Err(error) => {
                let rollback = tx.rollback().await;
                write.finish(rollback).await?;
                return Err(error);
            }
        };
        match tx.commit().await {
            Ok(()) => write.finish(Ok(())).await?,
            Err(source) => {
                write.connection.close_on_drop();
                drop(write);
                tracing::warn!(%source, operation = %op.number, "retry decision unconfirmed");
                if !op.resolve(self, id).await? {
                    self.retry_operations.release(id, &op);
                    return Err(source.into());
                }
                let mut connection = self.pool().acquire().await?;
                if State::load(&mut connection, id, op.projection).await? != next {
                    self.retry_operations.release(id, &op);
                    return Err(conflict());
                }
            }
        }
        self.retry_operations.release(id, &op);
        Ok(next.budget)
    }
}

#[cfg(test)]
mod tests {
    use super::{Arc, Budget, Charge, Db, DbError, Operation};
    use std::time::Duration;

    const TASK: &str = "cycle-owner";

    async fn create(db: &Db, status: i32) -> Result<Budget, DbError> {
        db.insert_task(
            TASK,
            "https://example.org/file",
            "file",
            "/tmp",
            1,
            0,
            "",
            "",
            "",
            status,
        )
        .await?;
        db.retry_budget(TASK).await
    }

    async fn exercise(db: &Db) -> Result<Budget, DbError> {
        let initial = create(db, 4).await?;
        let resolved = db
            .charge_retry(TASK, &initial, Charge::ResolverRoutes(1))
            .await?;
        assert!(
            db.charge_retry(TASK, &resolved, Charge::ResolverRoutes(3))
                .await
                .is_err()
        );
        let routed = db.charge_retry(TASK, &resolved, Charge::Route(3)).await?;
        assert_eq!(routed.routes, 3);
        assert_eq!(routed.auto, 0);
        assert!(
            db.charge_retry(TASK, &routed, Charge::Intercept)
                .await
                .is_err()
        );
        assert!(db.charge_retry(TASK, &initial, Charge::Auto).await.is_err());

        db.update_task_status(TASK, 4, "").await?;
        let failure = db.retry_budget(TASK).await?;
        assert_ne!(routed.failure, failure.failure);
        sqlx::raw_sql("UPDATE tasks SET proxy_url='direct://'; UPDATE tasks SET proxy_url=''")
            .execute(db.pool())
            .await?;
        assert!(db.charge_retry(TASK, &failure, Charge::Auto).await.is_err());
        let edited = db.retry_budget(TASK).await?;
        assert_ne!(edited.request, failure.request);
        let spent = db.charge_retry(TASK, &edited, Charge::Auto).await?;
        assert_eq!(spent.auto, 1);
        assert_eq!(spent.routes, 3);
        let worker = db.claim_run(TASK, 7).await?;
        let active = db.retry_budget(TASK).await?;
        assert!(
            db.charge_retry(TASK, &active, Charge::Intercept)
                .await
                .is_err()
        );
        assert!(
            db.charge_retry(TASK, &active, Charge::Manual)
                .await
                .is_err()
        );
        worker.release_run().await?;
        let used = db.charge_retry(TASK, &active, Charge::Intercept).await?;
        assert_eq!((used.auto, used.intercept), (1, 1));
        db.charge_retry(TASK, &used, Charge::Block).await
    }

    async fn reopen(db: &Db, blocked: &Budget) -> Result<(), DbError> {
        assert_eq!(db.retry_budget(TASK).await?, *blocked);
        db.update_task_status(TASK, 4, "again").await?;
        let next = db.retry_budget(TASK).await?;
        for charge in [
            Charge::Auto,
            Charge::Intercept,
            Charge::Route(6),
            Charge::ResolverRoutes(4),
        ] {
            assert!(db.charge_retry(TASK, &next, charge).await.is_err());
        }
        assert!(
            db.charge_retry(TASK, blocked, Charge::Manual)
                .await
                .is_err()
        );
        assert_eq!(db.retry_budget(TASK).await?, next);
        let manual = db.charge_retry(TASK, &next, Charge::Manual).await?;
        assert_ne!(manual.cycle, blocked.cycle);
        assert_eq!((manual.auto, manual.intercept, manual.routes), (0, 0, 0));
        assert!(!manual.blocked);
        assert_eq!(db.load_task_by_id(TASK).await?.unwrap().status, 0);
        assert!(db.block_retry_cycle(TASK).await.is_err());
        assert_eq!(db.retry_budget(TASK).await?, manual);
        Ok(())
    }

    #[tokio::test]
    async fn retry_cycle_sqlite_reopen_preserves_fences() -> Result<(), DbError> {
        let root = tempfile::tempdir()?;
        let blocked = {
            let (db, _guard) = Db::open_exclusive(root.path()).await?;
            let blocked = exercise(&db).await?;
            db.close().await;
            blocked
        };
        let (db, _guard) = Db::open_exclusive(root.path()).await?;
        reopen(&db, &blocked).await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires isolated empty PG_TEST_URL"]
    async fn retry_cycle_postgres() -> Result<(), DbError> {
        let url = std::env::var("PG_TEST_URL").unwrap();
        let db = Db::postgres_fixture(&url).await?;
        let blocked = exercise(&db).await?;
        db.close().await;
        let db = Db::postgres_fixture(&url).await?;
        reopen(&db, &blocked).await?;
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn retry_cycle_missing_history_requires_committed_manual_admission() -> Result<(), DbError>
    {
        let root = tempfile::tempdir()?;
        {
            let (db, _guard) = Db::open_exclusive(root.path()).await?;
            create(&db, 2).await?;
            sqlx::query("DELETE FROM task_retry_cycles")
                .execute(db.pool())
                .await?;
            db.close().await;
        }
        let (db, _guard) = Db::open_exclusive(root.path()).await?;
        let old = db.retry_budget(TASK).await?;
        assert!(old.blocked);
        assert!(
            db.charge_retry(TASK, &old, Charge::ResolverRoutes(1))
                .await
                .is_err()
        );
        sqlx::raw_sql(
            "CREATE TRIGGER refuse_cycle BEFORE INSERT ON task_retry_cycles
            BEGIN SELECT RAISE(IGNORE); END;",
        )
        .execute(db.pool())
        .await?;
        assert!(db.charge_retry(TASK, &old, Charge::Manual).await.is_err());
        assert_eq!(db.load_task_by_id(TASK).await?.unwrap().status, 2);
        assert_eq!(db.retry_budget(TASK).await?, old);
        sqlx::query("DROP TRIGGER refuse_cycle")
            .execute(db.pool())
            .await?;
        let fresh = db.charge_retry(TASK, &old, Charge::Manual).await?;
        assert!(!fresh.blocked);
        assert_eq!(db.load_task_by_id(TASK).await?.unwrap().status, 0);
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn retry_cycle_recording_requires_current_run_and_live_limit() -> Result<(), DbError> {
        let db = Db::connect("sqlite::memory:").await?;
        let initial = create(&db, 1).await?;
        assert!(
            db.charge_retry(TASK, &initial, Charge::RecordingStart)
                .await
                .is_err()
        );
        let worker = db.claim_run(TASK, 9).await?;
        let recording = worker
            .charge_retry(TASK, &initial, Charge::RecordingStart)
            .await?;
        assert!(recording.recording);
        let first = worker
            .charge_retry(TASK, &recording, Charge::RecordingDebit)
            .await?;
        assert_eq!(first.auto, 1);
        assert!(
            worker
                .charge_retry(TASK, &recording, Charge::RecordingDebit)
                .await
                .is_err()
        );
        for limit in ["0", "1", "-2", "invalid"] {
            db.set_config("max_auto_retries", limit).await?;
            assert!(
                worker
                    .charge_retry(TASK, &first, Charge::RecordingDebit)
                    .await
                    .is_err()
            );
        }
        worker.release_run().await?;
        let successor = db.claim_run(TASK, 9).await?;
        assert_eq!(
            successor
                .charge_retry(TASK, &first, Charge::RecordingStart)
                .await?,
            first
        );
        db.set_config("max_auto_retries", "-1").await?;
        assert!(
            worker
                .charge_retry(TASK, &first, Charge::RecordingDebit)
                .await
                .is_err()
        );
        assert!(worker.block_retry_cycle(TASK).await.is_err());
        let second = successor
            .charge_retry(TASK, &first, Charge::RecordingDebit)
            .await?;
        assert_eq!(second.auto, 2);
        successor.update_task_status(TASK, 4, "disconnect").await?;
        successor.release_run().await?;
        let failed = db.retry_budget(TASK).await?;
        assert!(
            db.charge_retry(TASK, &failed, Charge::Intercept)
                .await
                .is_err()
        );
        let spent = db
            .charge_retry(TASK, &failed, Charge::RecordingIntercept)
            .await?;
        assert_eq!((spent.auto, spent.intercept), (3, 1));
        sqlx::query("UPDATE task_retry_cycles SET auto_used=-1")
            .execute(db.pool())
            .await?;
        assert!(db.retry_budget(TASK).await.is_err());
        db.block_retry_cycle(TASK).await?;
        sqlx::query("UPDATE task_retry_cycles SET auto_used=3")
            .execute(db.pool())
            .await?;
        let blocked = db.retry_budget(TASK).await?;
        assert!(blocked.blocked);
        assert_eq!((blocked.auto, blocked.intercept), (3, 1));
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn retry_cycle_lost_response_seals_original_key_or_blocks() -> Result<(), DbError> {
        let root = tempfile::tempdir()?;
        let spent = {
            let (db, _guard) = Db::open_exclusive(root.path()).await?;
            let old = create(&db, 4).await?;
            let rejected = Arc::new(Operation::new(&old, Charge::Auto, "")?);
            let mut tx = db.begin_write().await?;
            rejected.apply(&db, &mut tx, TASK).await?;
            db.retry_operations.pin(TASK, &rejected)?;
            tx.rollback().await?;
            sqlx::raw_sql(
                "CREATE TRIGGER refuse_seal BEFORE INSERT ON retry_cycle_decisions
                WHEN NEW.decision=0 BEGIN SELECT RAISE(IGNORE); END;",
            )
            .execute(db.pool())
            .await?;
            assert!(db.retry_budget(TASK).await.is_err());
            assert!(db.charge_retry(TASK, &old, Charge::Route(3)).await.is_err());
            sqlx::query("DROP TRIGGER refuse_seal")
                .execute(db.pool())
                .await?;
            assert_eq!(db.retry_budget(TASK).await?, old);
            let mut tx = db.begin_write().await?;
            assert!(rejected.apply(&db, &mut tx, TASK).await.is_err());
            tx.rollback().await?;

            let admitted = Arc::new(Operation::new(&old, Charge::Auto, "")?);
            let mut tx = db.begin_write().await?;
            let spent = admitted.apply(&db, &mut tx, TASK).await?.budget;
            db.retry_operations.pin(TASK, &admitted)?;
            {
                let read = db.retry_budget(TASK);
                tokio::pin!(read);
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), &mut read)
                        .await
                        .is_err()
                );
                tx.commit().await?;
                assert_eq!(read.await?, spent);
            }
            assert!(admitted.resolve(&db, TASK).await?);
            assert!(!rejected.resolve(&db, TASK).await?);
            assert!(
                db.charge_retry(TASK, &spent, Charge::Intercept)
                    .await
                    .is_err()
            );
            db.close().await;
            spent
        };
        let (db, _guard) = Db::open_exclusive(root.path()).await?;
        assert_eq!(db.retry_budget(TASK).await?, spent);
        assert!(db.charge_retry(TASK, &spent, Charge::Auto).await.is_err());
        db.close().await;
        Ok(())
    }
}
