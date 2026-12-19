use super::{EngineEvent, EventSink, HashMap, ProgressUpdate, TaskSpeedState};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::Duration;
use tokio::sync::{OnceCell, mpsc, watch};

const DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// A writer's input counter. Neither queued samples nor the reporter may keep
/// the progress channel open after the last producer leaves.
#[derive(Clone, Debug)]
pub(crate) struct Received(Arc<Input>);

#[derive(Debug)]
struct Input {
    task_id: String,
    tx: mpsc::WeakSender<ProgressUpdate>,
    bytes: AtomicI64,
    retired: AtomicBool,
    acknowledged: OnceCell<()>,
}

/// Opaque generation identity on a sample, or a FIFO settlement request.
#[derive(Clone, Debug)]
pub struct Receipt {
    owner: Received,
    ack: Option<watch::Sender<()>>,
}

impl Received {
    pub(crate) fn new(task_id: &str, tx: mpsc::WeakSender<ProgressUpdate>) -> Self {
        Self(Arc::new(Input {
            task_id: task_id.to_owned(),
            tx,
            bytes: AtomicI64::new(0),
            retired: AtomicBool::new(false),
            acknowledged: OnceCell::new(),
        }))
    }

    pub(crate) fn record(&self, bytes: usize) {
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        self.0
            .bytes
            .update(Ordering::Relaxed, Ordering::Relaxed, |total| {
                total.saturating_add(bytes)
            });
    }

    pub(crate) fn total(&self) -> i64 {
        self.0.bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn sample(&self) -> Receipt {
        Receipt {
            owner: self.clone(),
            ack: None,
        }
    }

    pub(super) fn same_input(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    // Only the projection retires an input. A late sample or another barrier
    // can outlive its task's slot, including after reuse of the same task ID.
    pub(super) fn retire(&self) -> Option<i64> {
        (!self.0.retired.swap(true, Ordering::Relaxed)).then(|| self.total())
    }

    pub(crate) async fn drain(&self) -> io::Result<()> {
        if self.total() == 0 {
            return Ok(());
        }
        // The inner writer and its retirement guard can race. Share a success,
        // but leave a failed or cancelled attempt retryable by the guard.
        tokio::time::timeout(
            DRAIN_TIMEOUT,
            self.0.acknowledged.get_or_try_init(|| self.barrier()),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "progress barrier timed out"))?
        .copied()
    }

    async fn barrier(&self) -> io::Result<()> {
        let closed = || io::Error::new(io::ErrorKind::BrokenPipe, "progress receiver closed");
        let tx = self.0.tx.upgrade().ok_or_else(closed)?;
        // Wait behind queued samples under the same deadline as the acknowledgement.
        let permit = tx.reserve().await.map_err(|_| closed())?;
        let (ack, mut completion) = watch::channel(());
        permit.send(ProgressUpdate {
            task_id: self.0.task_id.clone(),
            receipt: Some(Receipt {
                owner: self.clone(),
                ack: Some(ack),
            }),
            ..Default::default()
        });
        drop(tx);
        completion.changed().await.map_err(|_| {
            io::Error::new(
                io::ErrorKind::BrokenPipe,
                "progress barrier not acknowledged",
            )
        })
    }
}

impl Receipt {
    /// Control messages never become progress frames. Only the manager's
    /// original ordered receiver can certify that all preceding samples ran.
    pub(super) fn accept(
        self,
        task_id: &str,
        ordered: bool,
        states: &mut HashMap<String, TaskSpeedState>,
        sink: &dyn EventSink,
    ) -> Option<Received> {
        if self.owner.0.task_id != task_id {
            return None;
        }
        let retired = self.owner.0.retired.load(Ordering::Relaxed);
        let Some(ack) = self.ack else {
            return (!retired).then_some(self.owner);
        };
        if !ordered {
            return None;
        }
        if !retired {
            if let Some(state) = states.get_mut(task_id).filter(|state| {
                state
                    .input
                    .as_ref()
                    .is_some_and(|input| input.same_input(&self.owner))
            }) {
                state.finish_transfer(task_id, sink);
            } else if let Some(bytes) = self.owner.retire() {
                // No sample made it into the queue. There is no speed state to
                // update, and a slot with the same name may be a different run.
                sink.emit(EngineEvent::TaskTransferred {
                    task_id: task_id.to_owned(),
                    bytes,
                });
            }
        }
        if ack.send(()).is_err() {
            tracing::debug!("progress barrier waiter left before settlement");
        }
        None
    }
}
