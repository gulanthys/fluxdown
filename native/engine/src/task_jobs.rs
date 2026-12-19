//! 同一任务同类作业只能有一个。等待方离开即请求取消，最后一个执行方退出才允许重入。

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::ops::Deref;
use std::sync::{Arc, Mutex, PoisonError};

use tokio_util::sync::CancellationToken;

/// 在途作业登记表；每类作业各持一张。
#[derive(Clone, Debug, Default)]
pub(crate) struct TaskJobs {
    running: Arc<Mutex<HashMap<Arc<str>, CancellationToken>>>,
}

impl TaskJobs {
    /// 登记一次作业；该任务已有同类作业在跑时返回 `None`。
    pub(crate) fn begin(&self, task_id: &str) -> Option<TaskJobGuard> {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        if running.contains_key(task_id) {
            return None;
        }
        // 每次登记独占一个分配；按文本查重，按分配身份交还。
        let task_id = Arc::<str>::from(task_id);
        let token = CancellationToken::new();
        running.insert(Arc::clone(&task_id), token.clone());
        Some(TaskJobGuard(Arc::new(Registration {
            jobs: self.clone(),
            task_id,
            token,
        })))
    }

    /// A live guard pins its registration. Equal task names in another registry
    /// do not authorize that registry to consume the result.
    pub(crate) fn owns(&self, task_id: &str, guard: &TaskJobGuard) -> bool {
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_key_value(task_id)
            .is_some_and(|(owner, _)| Arc::ptr_eq(owner, &guard.0.task_id))
    }

    /// 该任务是否有本类作业在跑。
    pub(crate) fn is_running(&self, task_id: &str) -> bool {
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(task_id)
    }

    pub(crate) fn running_ids(&self) -> Vec<String> {
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .map(ToString::to_string)
            .collect()
    }

    /// 取消该任务的在途作业（没有则无操作）。
    pub(crate) fn cancel(&self, task_id: &str) {
        // cancel 可同步唤醒并重入登记表；只带出本次信号，不持锁也不延长作业寿命。
        let token = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(task_id)
            .cloned();
        if let Some(token) = token {
            token.cancel();
        }
    }

    /// 取消全部在途作业。
    pub(crate) fn cancel_all(&self) {
        let tokens: Vec<_> = self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        for token in tokens {
            token.cancel();
        }
    }
}

/// 仅等待方离开时自动取消；执行方释放令牌不影响其他执行方。
#[derive(Debug)]
pub(crate) struct TaskJobGuard(Arc<Registration>);

impl TaskJobGuard {
    /// 将令牌移入阻塞作业；即便等待它的 future 被丢弃，作业仍持有登记。
    pub(crate) fn token(&self) -> TaskJobToken {
        TaskJobToken(Arc::clone(&self.0))
    }
}

impl Drop for TaskJobGuard {
    fn drop(&mut self) {
        self.0.token.cancel();
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TaskJobToken(Arc<Registration>);

impl Deref for TaskJobToken {
    type Target = CancellationToken;

    fn deref(&self) -> &Self::Target {
        &self.0.token
    }
}

#[derive(Debug)]
struct Registration {
    jobs: TaskJobs,
    task_id: Arc<str>,
    token: CancellationToken,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut running = self
            .jobs
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Entry::Occupied(entry) = running.entry(Arc::clone(&self.task_id))
            && Arc::ptr_eq(entry.key(), &self.task_id)
        {
            entry.remove();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier, Mutex};
    use std::task::{Context, Wake, Waker};

    use super::{CancellationToken, TaskJobGuard, TaskJobs};

    /// 同一任务同时只允许一个作业；凭据释放后可再次开始；取消会传到在途作业。
    #[test]
    fn registry_rejects_duplicates_and_propagates_cancel() {
        let jobs = TaskJobs::default();
        let first = jobs.begin("t").expect("first");
        assert!(jobs.begin("t").is_none());
        assert!(jobs.is_running("t") && !jobs.is_running("u"));
        let other = jobs.begin("u").expect("other");
        assert!(jobs.owns("t", &first));
        assert!(!jobs.owns("u", &first));
        let other_registry = TaskJobs::default();
        let same_name = other_registry
            .begin("t")
            .expect("same text, different registration");
        assert!(!jobs.owns("t", &same_name));
        jobs.cancel("t");
        assert!(first.token().is_cancelled());
        assert!(!other.token().is_cancelled());
        assert!(jobs.begin("t").is_none());
        drop(first);
        assert!(!jobs.is_running("t"));
        let again = jobs.begin("t").expect("again");
        jobs.cancel_all();
        assert!(again.token().is_cancelled() && other.token().is_cancelled());
    }

    #[test]
    fn concurrent_begin_has_one_owner() {
        let jobs = TaskJobs::default();
        let start = Barrier::new(2);
        let begin = || {
            start.wait();
            jobs.begin("t")
        };
        let (first, second) = std::thread::scope(|scope| {
            let other = scope.spawn(begin);
            (begin(), other.join().expect("competing caller"))
        });
        assert_ne!(first.is_some(), second.is_some());
        drop((first, second));
        assert!(!jobs.is_running("t"));
    }

    #[tokio::test]
    async fn dropped_waiter_cancels_but_does_not_retire_blocking_worker() {
        let jobs = TaskJobs::default();
        let guard = jobs.begin("t").expect("first");
        let token = guard.token();
        let worker_token = token.clone();
        let (release, wait) = tokio::sync::oneshot::channel();
        let mut worker = tokio::task::spawn_blocking(move || {
            wait.blocking_recv().expect("release worker");
            worker_token.is_cancelled()
        });
        {
            let mut waiter = std::pin::pin!(async {
                let result = (&mut worker).await;
                drop((guard, token));
                result
            });
            let mut context = Context::from_waker(Waker::noop());
            assert!(waiter.as_mut().poll(&mut context).is_pending());
        }
        assert_eq!(jobs.running_ids(), ["t"]);
        assert!(jobs.begin("t").is_none());
        release.send(()).expect("worker still waiting");
        assert!(worker.await.expect("worker exits"));
        let next = jobs.begin("t").expect("worker has exited");
        assert!(!next.token().is_cancelled());
    }

    #[test]
    fn cancellation_wake_can_retire_and_restart_without_cancelling_successor() {
        struct Restart {
            jobs: TaskJobs,
            current: Mutex<Option<TaskJobGuard>>,
        }

        impl Wake for Restart {
            fn wake(self: Arc<Self>) {
                assert!(
                    self.jobs.running.try_lock().is_ok(),
                    "woke under registry lock"
                );
                let mut current = self.current.lock().expect("current job");
                drop(current.take());
                *current = Some(self.jobs.begin("t").expect("reentrant restart"));
            }
        }

        for all in [false, true] {
            let jobs = TaskJobs::default();
            let first = jobs.begin("t").expect("first");
            // 与登记表的取消快照相同：只观察信号，不是仍在执行的作业。
            let signal = CancellationToken::clone(&first.token());
            let restart = Arc::new(Restart {
                jobs: jobs.clone(),
                current: Mutex::new(Some(first)),
            });
            let waker = Waker::from(Arc::clone(&restart));
            let mut context = Context::from_waker(&waker);
            let mut cancelled = std::pin::pin!(signal.cancelled());
            assert!(cancelled.as_mut().poll(&mut context).is_pending());
            if all {
                jobs.cancel_all();
            } else {
                jobs.cancel("t");
            }
            assert!(signal.is_cancelled());
            let current = restart.current.lock().expect("current job");
            assert!(!current.as_ref().expect("successor").token().is_cancelled());
            assert!(jobs.begin("t").is_none());
        }
    }
}
