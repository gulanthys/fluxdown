//! Rebuild holds under the writer lease before any recovery can touch disk.
//! A member key identifies a journal entry, never permission to unlink an object.

use crate::db::{BT_MOVE_JOURNAL_PREFIX, Db, DbError, EngineWriteGuard};
use crate::download_manager::{
    cleanup_permit::Residuals, content_reuse::protection::Scope, protected_reference,
};
use crate::task_edit::storage::{JOURNAL_PREFIX, MovePlan};
use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};

fn invalid(message: &str) -> DbError {
    DbError::InvalidConfig(format!("startup protection: {message}"))
}

#[derive(Debug, Default)]
struct BootProtection {
    // Operations can have several members. Retain the original identifiers;
    // detached cleanup entries have no live task to look up or reconstruct.
    residuals: HashMap<String, (String, PathBuf)>,
    moves: Vec<(String, PathBuf)>,
    publications: Vec<PathBuf>,
}

fn anchored(path: &Path) -> Result<(), DbError> {
    if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
        return Err(invalid("unbound old root"));
    }
    Ok(())
}

impl BootProtection {
    fn residual(
        &mut self,
        member: String,
        operation: String,
        path: PathBuf,
    ) -> Result<(), DbError> {
        anchored(&path)?;
        if member.is_empty() || operation.is_empty() {
            return Err(invalid("missing member identity"));
        }
        match self.residuals.entry(member) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert((operation, path));
            }
            std::collections::hash_map::Entry::Occupied(old) if old.get() == &(operation, path) => {
            }
            _ => return Err(invalid("rebound cleanup member")),
        }
        Ok(())
    }

    fn relocation(&mut self, key: String, raw: &str) -> Result<(), DbError> {
        if let Some(id) = key.strip_prefix(JOURNAL_PREFIX) {
            let plan: MovePlan = serde_json::from_str(raw).map_err(std::io::Error::other)?;
            if id.is_empty() || plan.task_id != id {
                return Err(invalid("relocation owner mismatch"));
            }
            for (from, to) in plan.pairs {
                for path in [from, to] {
                    anchored(&path)?;
                    self.moves.push((key.clone(), path));
                }
            }
        } else {
            // Also parse the protected subset when the BT implementation is absent.
            #[derive(serde::Deserialize)]
            struct Members {
                from: String,
                to: String,
                names: Vec<String>,
            }
            let members: Members = serde_json::from_str(raw).map_err(std::io::Error::other)?;
            for dir in [members.from, members.to] {
                anchored(Path::new(&dir))?;
                for name in &members.names {
                    let path = protected_reference(&dir, name)
                        .ok_or_else(|| invalid("invalid move member"))?;
                    self.moves.push((key.clone(), path));
                }
            }
        }
        Ok(())
    }

    fn check(self) -> Result<(), DbError> {
        if self.moves.is_empty() && self.publications.is_empty() {
            return Ok(());
        }
        let mut held = Vec::new();
        for (_, path) in self.residuals.into_values() {
            held.push((None, Scope::read(&path)?));
        }
        for (key, path) in self.moves {
            let scope = Scope::read(&path)?;
            if held
                .iter()
                .any(|(owner, other)| owner.as_ref() != Some(&key) && scope.overlaps(other))
            {
                return Err(invalid("relocation overlaps another journal"));
            }
            held.push((Some(key), scope));
        }
        for path in self.publications {
            anchored(&path)?;
            let scope = Scope::read(&path)?;
            if held.iter().any(|(_, other)| scope.overlaps(other)) {
                return Err(invalid("publication overlaps unresolved journal"));
            }
        }
        Ok(())
    }
}

pub(crate) async fn reconcile(
    db: &Db,
    guard: &EngineWriteGuard,
    dir: &Path,
) -> Result<(), DbError> {
    guard.check_binding(db, dir)?;
    let _gate = db.lock_reuse_publication().await;
    db.queue_snapshot(|_, _, revision, pending| {
        if revision < 0 {
            return Err(invalid("negative queue revision"));
        }
        if !pending.is_empty() {
            serde_json::from_str::<Vec<String>>(pending).map_err(std::io::Error::other)?;
        }
        Ok(())
    })
    .await?;
    let index = db.boot_protection().await?;
    tokio::task::spawn_blocking(move || index.check())
        .await
        .map_err(std::io::Error::other)??;
    guard.check_binding(db, dir)
}

impl Db {
    async fn boot_protection(&self) -> Result<BootProtection, DbError> {
        // No actor exists yet. The publication gate and writer lease cover the
        // owner decoders as well as the relational snapshot (including PG).
        let mut tx = self.startup_snapshot().await?;
        let conflict: Option<String> = sqlx::query_scalar("SELECT p.operation FROM output_publications p LEFT JOIN tasks t ON t.id=p.task_id WHERE t.id IS NULL OR t.request_revision<>p.old_request OR t.result_revision<>p.old_revision+p.committed OR p.operation='' OR p.committed NOT IN (0,1) LIMIT 1").fetch_optional(&mut *tx).await?;
        if conflict.is_some() {
            return Err(invalid("publication request conflict"));
        }
        let mut index = BootProtection::default();
        let rows: Vec<(String,String,String,String)> = sqlx::query_as("SELECT member_id,operation_id,save_dir,name FROM shared_cleanup_members m WHERE phase IN ('pending','in_flight','retained','stopped_unknown') AND NOT EXISTS (SELECT 1 FROM removal_observations o WHERE o.member_id=m.member_id) UNION ALL SELECT d.member_id,p.operation_id,d.save_dir,d.name FROM removal_deferred d JOIN removal_plans p ON p.task_id=d.task_id").fetch_all(&mut *tx).await?;
        for (member, op, dir, name) in rows {
            index.residual(
                member,
                op,
                protected_reference(&dir, &name)
                    .ok_or_else(|| invalid("invalid retained member"))?,
            )?;
        }
        let steps: Vec<(String,String,String)> = sqlx::query_as("SELECT s.member_id,s.operation_id,s.evidence FROM removal_steps s JOIN removal_plans p ON p.task_id=s.task_id AND p.operation_id=s.operation_id").fetch_all(&mut *tx).await?;
        #[derive(serde::Deserialize)]
        struct Target {
            path: PathBuf,
        }
        for (member, op, evidence) in steps {
            let target: Target = serde_json::from_str(&evidence).map_err(std::io::Error::other)?;
            index.residual(member, op, target.path)?;
        }
        tx.commit().await?;
        Residuals::load(self).await?;
        for prefix in [JOURNAL_PREFIX, BT_MOVE_JOURNAL_PREFIX] {
            for (key, raw) in self.list_config_with_prefix(prefix).await? {
                index.relocation(key, &raw)?;
            }
        }
        index.publications = crate::output::publication::reserved_paths(self).await?;
        Ok(index)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn startup_authority_queue_and_unbound_journals_fail_before_recovery()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let other = tempfile::tempdir()?;
        let (db, guard) = Db::open_exclusive(dir.path()).await?;
        assert!(reconcile(&db, &guard, other.path()).await.is_err());
        db.seed_builtin_queues().await?;
        sqlx::query("UPDATE queues SET control_pending='broken'")
            .execute(db.pool())
            .await?;
        assert!(reconcile(&db, &guard, dir.path()).await.is_err());
        sqlx::query("UPDATE queues SET control_pending=''")
            .execute(db.pool())
            .await?;
        db.set_config(
            "bt_move_old",
            r#"{"from":"relative","to":"other","names":["x"]}"#,
        )
        .await?;
        assert!(reconcile(&db, &guard, dir.path()).await.is_err());
        db.delete_config("bt_move_old").await?;
        sqlx::query("INSERT INTO output_publications(operation,task_id,worker_nonce,old_dir,old_name,old_revision,old_request,manifest) VALUES('old','absent','w','d','x',0,0,'{}')").execute(db.pool()).await?;
        assert!(reconcile(&db, &guard, dir.path()).await.is_err());
        sqlx::query("DELETE FROM output_publications")
            .execute(db.pool())
            .await?;
        reconcile(&db, &guard, dir.path()).await?;
        db.close().await;
        Ok(())
    }

    #[test]
    fn detached_members_keep_original_scope_and_operation() -> anyhow::Result<()> {
        let root = tempfile::tempdir()?;
        let mut index = BootProtection::default();
        for member in ["video", "audio", "video"] {
            index.residual(member.into(), "op".into(), root.path().join(member))?;
        }
        assert_eq!(index.residuals.len(), 2);
        assert!(
            index
                .residual("video".into(), "other".into(), root.path().join("video"))
                .is_err()
        );
        assert!(
            index
                .residual("video".into(), "op".into(), root.path().join("new"))
                .is_err()
        );
        for path in [PathBuf::from("relative"), root.path().join("../other")] {
            assert!(index.residual("bad".into(), "op".into(), path).is_err());
        }
        std::fs::write(root.path().join("audio"), b"old")?;
        std::fs::hard_link(root.path().join("audio"), root.path().join("alias"))?;
        index.publications.push(root.path().join("alias"));
        assert!(index.check().is_err());
        Ok(())
    }
}
