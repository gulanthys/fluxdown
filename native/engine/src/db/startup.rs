use super::{Backend, Db, DbError};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PersistedBoost {
    pub(crate) priority: String,
    #[serde(default)]
    pub(crate) auto_paused: Vec<String>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Stamp {
    result: i64,
    request: i64,
    queue: String,
    control: i64,
}

#[derive(Serialize, Deserialize, Default)]
struct Plan {
    interrupted: Vec<String>,
    boost: Option<PersistedBoost>,
    stamps: HashMap<String, Stamp>,
}

pub(crate) struct StartupClaim {
    token: String,
    pub(crate) priority: Option<String>,
    pub(crate) ids: Vec<String>,
}

fn invalid(error: impl std::fmt::Display) -> DbError {
    DbError::InvalidConfig(format!("startup recovery: {error}"))
}

impl Plan {
    fn ordered(&self) -> (Option<String>, Vec<String>) {
        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        let mut append = |group: &[String]| {
            for id in group {
                if seen.insert(id.clone()) {
                    ids.push(id.clone());
                }
            }
        };
        let priority = self
            .boost
            .as_ref()
            .filter(|b| self.interrupted.contains(&b.priority));
        if let Some(boost) = priority {
            append(&boost.auto_paused);
        }
        append(&self.interrupted);
        if priority.is_none()
            && let Some(boost) = &self.boost
        {
            append(&boost.auto_paused);
        }
        (priority.map(|b| b.priority.clone()), ids)
    }
}

impl Db {
    pub(crate) async fn startup_snapshot(
        &self,
    ) -> Result<sqlx::Transaction<'static, sqlx::Any>, DbError> {
        let mut tx = self.pool().begin().await?;
        if self.backend == Backend::Postgres {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut *tx)
                .await?;
        }
        Ok(tx)
    }

    pub(crate) async fn claim_startup(&self) -> Result<StartupClaim, DbError> {
        let mut tx = self.begin_write().await?;
        if self.backend == Backend::Postgres {
            sqlx::query(
                "LOCK TABLE tasks, startup_claim, config, queues IN SHARE ROW EXCLUSIVE MODE",
            )
            .execute(&mut *tx)
            .await?;
        }
        let previous: Option<String> =
            sqlx::query_scalar("SELECT plan FROM startup_claim WHERE slot=1")
                .fetch_optional(&mut *tx)
                .await?;
        let mut plan: Plan = previous
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(invalid)?
            .unwrap_or_default();
        let setting: Option<String> =
            sqlx::query_scalar("SELECT value FROM config WHERE key='auto_resume_on_start'")
                .fetch_optional(&mut *tx)
                .await?;
        let enabled = match setting.as_deref() {
            None | Some("false") => false,
            Some("true") => true,
            _ => return Err(invalid("invalid auto resume setting")),
        };
        let raw: Option<String> =
            sqlx::query_scalar("SELECT value FROM config WHERE key='boost_state'")
                .fetch_optional(&mut *tx)
                .await?;
        if let Some(raw) = raw {
            let boost: PersistedBoost = serde_json::from_str(&raw).map_err(invalid)?;
            if boost.priority.is_empty() || boost.auto_paused.contains(&boost.priority) {
                return Err(invalid("invalid priority"));
            }
            if previous.is_some() {
                return Err(invalid("conflicting boost owner"));
            }
            plan.boost = Some(boost);
            if sqlx::query("DELETE FROM config WHERE key='boost_state' AND value=$1")
                .bind(raw)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                != 1
            {
                return Err(invalid("boost changed"));
            }
        }
        let fresh = Self::reset_interrupted(&mut tx).await?;
        if previous.is_some()
            && let Some(boost) = &plan.boost
            && !plan.interrupted.contains(&boost.priority)
        {
            // The old target was never interrupted. A new interruption may
            // resume normally, but cannot promote an old yield into priority.
            plan.interrupted.extend(boost.auto_paused.iter().cloned());
            plan.boost = None;
        }
        let mut known: HashSet<_> = plan.interrupted.iter().cloned().collect();
        for id in fresh {
            plan.stamps.remove(&id);
            if known.insert(id.clone()) {
                plan.interrupted.push(id);
            }
        }
        let (priority, mut ids) = plan.ordered();
        if !enabled {
            ids.clear();
            plan = Plan::default();
        }
        if !ids.is_empty() {
            let rows: Vec<(String,i64,i64,String,i64)> = sqlx::query_as("SELECT t.id,t.result_revision,t.request_revision,t.queue_id,q.control_revision FROM tasks t JOIN queues q ON q.id=t.queue_id WHERE t.status=2 AND t.worker_nonce='' AND t.request_method='' AND q.is_running<>0 AND NOT EXISTS (SELECT 1 FROM removal_plans p WHERE p.task_id=t.id)").fetch_all(&mut *tx).await?;
            let mut current: HashMap<_, _> = rows
                .into_iter()
                .map(|(id, result, request, queue, control)| {
                    (
                        id,
                        Stamp {
                            result,
                            request,
                            queue,
                            control,
                        },
                    )
                })
                .collect();
            ids.retain(|id| {
                let Some(stamp) = current.remove(id) else {
                    return false;
                };
                match plan.stamps.entry(id.clone()) {
                    std::collections::hash_map::Entry::Occupied(old) => old.get() == &stamp,
                    std::collections::hash_map::Entry::Vacant(slot) => {
                        slot.insert(stamp);
                        true
                    }
                }
            });
        }
        // Discard only confirmed ineligible members. A later change back to
        // the same queue or status must not restore their previous entitlement.
        let eligible: HashSet<_> = ids.iter().map(String::as_str).collect();
        plan.interrupted.retain(|id| eligible.contains(id.as_str()));
        plan.stamps.retain(|id, _| eligible.contains(id.as_str()));
        if let Some(boost) = &mut plan.boost {
            boost
                .auto_paused
                .retain(|id| eligible.contains(id.as_str()));
            if priority.is_some() && !eligible.contains(boost.priority.as_str()) {
                plan.interrupted.clone_from(&ids);
                plan.boost = None;
            }
        }
        let token = uuid::Uuid::new_v4().to_string();
        sqlx::query("INSERT INTO startup_claim(slot,claim,plan) VALUES(1,$1,$2) ON CONFLICT(slot) DO UPDATE SET claim=excluded.claim,plan=excluded.plan").bind(&token).bind(serde_json::to_string(&plan).map_err(invalid)?).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(StartupClaim {
            token,
            priority: priority.filter(|p| ids.contains(p)),
            ids,
        })
    }

    pub(crate) async fn validate_startup(&self, claim: &StartupClaim) -> Result<(), DbError> {
        let raw: String =
            sqlx::query_scalar("SELECT plan FROM startup_claim WHERE slot=1 AND claim=$1")
                .bind(&claim.token)
                .fetch_one(self.pool())
                .await?;
        let plan: Plan = serde_json::from_str(&raw).map_err(invalid)?;
        if claim.ids.is_empty() {
            return Ok(());
        }
        if self.get_config("auto_resume_on_start").await?.as_deref() != Some("true") {
            return Err(invalid("startup setting changed"));
        }
        for id in &claim.ids {
            let stamp = plan
                .stamps
                .get(id)
                .ok_or_else(|| invalid("unclaimed member"))?;
            let valid: Option<String> = sqlx::query_scalar(
                "SELECT t.id FROM tasks t JOIN queues q ON t.queue_id=q.id
                 WHERE t.id=$1 AND t.queue_id=$2 AND t.result_revision=$3
                 AND t.request_revision=$4 AND q.control_revision=$5 AND q.is_running<>0",
            )
            .bind(id)
            .bind(&stamp.queue)
            .bind(stamp.result)
            .bind(stamp.request)
            .bind(stamp.control)
            .fetch_optional(self.pool())
            .await?;
            if valid.is_none() {
                return Err(invalid("startup member changed"));
            }
        }
        Ok(())
    }

    pub(crate) async fn confirm_startup_dispatch<'a>(
        &self,
        ids: impl Iterator<Item = &'a String>,
    ) -> Result<(), DbError> {
        let mut tx = self.pool().begin().await?;
        Self::check_dispatch(&mut tx, ids).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn check_dispatch<'a>(
        tx: &mut sqlx::Transaction<'_, sqlx::Any>,
        ids: impl Iterator<Item = &'a String>,
    ) -> Result<(), DbError> {
        for id in ids {
            let state: Option<(i32, String)> =
                sqlx::query_as("SELECT status,worker_nonce FROM tasks WHERE id=$1")
                    .bind(id)
                    .fetch_optional(&mut **tx)
                    .await?;
            if matches!(state, Some((2, ref worker)) if worker.is_empty()) {
                return Err(invalid("dispatch not confirmed"));
            }
        }
        Ok(())
    }

    pub(crate) async fn finish_startup(
        &self,
        claim: &StartupClaim,
        transferred: &[String],
        boost: Option<&PersistedBoost>,
    ) -> Result<(), DbError> {
        let mut tx = self.begin_write().await?;
        if sqlx::query("DELETE FROM startup_claim WHERE slot=1 AND claim=$1")
            .bind(&claim.token)
            .execute(&mut *tx)
            .await?
            .rows_affected()
            != 1
        {
            return Err(invalid("superseded claim"));
        }
        if let Some(boost) = boost {
            // A successor and the retirement of its predecessor are atomic.
            // A crash can expose either obligation, never an unowned gap.
            let raw = serde_json::to_string(boost).map_err(invalid)?;
            if sqlx::query("INSERT INTO config(key,value) VALUES('boost_state',$1) ON CONFLICT(key) DO NOTHING")
                .bind(&raw).execute(&mut *tx).await?.rows_affected()!=1 {
                return Err(invalid("boost transfer not confirmed"));
            }
        }
        Self::check_dispatch(&mut tx, transferred.iter()).await?;
        tx.commit().await?;
        Ok(())
    }
}
