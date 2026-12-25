//! Per-execution identity and storage-failure channel. Placement checks prevent
//! using a context outside its handler; the failure latch separately prevents
//! catching a storage error from authorizing more work or a terminal write.
use crate::provider::OwnerToken;
use crate::{Error, Result};
use std::sync::{Arc, OnceLock};
use tokio::sync::Notify;

#[derive(Clone)]
pub(crate) struct Execution(Arc<Inner>);

#[derive(Default)]
struct Inner {
    workflow_id: String,
    /// The token this execution took its run with. `None` for an execution
    /// that took none: a replay verification, or a run on a provider that
    /// keeps no token.
    owner: Option<OwnerToken>,
    failure: OnceLock<Arc<Error>>,
    /// Set once storage has refused a write because another execution owns
    /// the run. Unlike `failure` it asks for no recovery: the run is in other
    /// hands, and this execution only waits for its outcome.
    superseded: std::sync::atomic::AtomicBool,
    changed: Notify,
}

tokio::task_local! {
    static CURRENT_EXECUTION: Execution;
}

impl Execution {
    /// An execution of `workflow_id` that took its run with `owner`, if it
    /// took one.
    pub(crate) fn new(workflow_id: &str, owner: Option<OwnerToken>) -> Self {
        Self(Arc::new(Inner {
            workflow_id: workflow_id.to_owned(),
            owner,
            ..Inner::default()
        }))
    }

    /// Scope invocation and every poll, restoring the previous execution on
    /// return or unwind. A spawned task does not inherit this capability.
    pub(crate) fn scope<F, Fut>(
        &self,
        body: F,
    ) -> impl std::future::Future<Output = Fut::Output> + use<F, Fut>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future,
    {
        let running = CURRENT_EXECUTION.sync_scope(self.clone(), body);
        CURRENT_EXECUTION.scope(self.clone(), running)
    }

    pub(crate) fn check_placement(&self, operation: &'static str) -> Result<()> {
        // A workflow id can name multiple recovery/verification executions.
        // Only this allocation owns this context's counter and pending calls.
        if CURRENT_EXECUTION
            .try_with(|current| Arc::ptr_eq(&current.0, &self.0))
            .unwrap_or(false)
        {
            Ok(())
        } else {
            Err(Error::DurableCallOutsideExecution {
                workflow_id: self.0.workflow_id.clone(),
                operation: operation.to_owned(),
            })
        }
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.superseded() {
            return Err(Error::WorkflowConflict(self.0.workflow_id.clone()));
        }
        match self.0.failure.get() {
            Some(error) => Err(Error::RecoveryRequired(error.clone())),
            None => Ok(()),
        }
    }

    /// Whether another execution has taken this one's run. Checked before a
    /// failure is settled: a superseded execution must not claim the run back.
    pub(crate) fn superseded(&self) -> bool {
        self.0.superseded.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Classify only a provider/storage result, never a user body result.
    /// Providers also return semantic rejections (missing destination, closed
    /// stream, unsupported operation); those remain ordinary catchable errors.
    /// The exceptions are this execution's own run being gone or taken by
    /// another execution: nothing it does can be recorded any more, so it
    /// stops instead of running on.
    pub(crate) fn record(&self, error: Error) -> Error {
        match provider_error(error) {
            interruption @ Error::RecoveryRequired(_) => self.interrupt(interruption),
            Error::NonExistentWorkflow(id) if id == self.0.workflow_id => {
                self.interrupt(Error::NonExistentWorkflow(id))
            }
            // The run is another execution's now. A body that caught this
            // would go on running steps none of which can be recorded.
            Error::WorkflowConflict(id) if id == self.0.workflow_id => {
                self.0
                    .superseded
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                self.0.changed.notify_one();
                Error::WorkflowConflict(id)
            }
            rejection => rejection,
        }
    }

    /// A body may return another execution's interruption (for example from
    /// a child handle). Adopt that control signal before rollback or retry can
    /// replace it. Ordinary body errors, including Db, remain business errors.
    pub(crate) fn body_error(&self, error: Error) -> Error {
        if matches!(
            error,
            Error::RecoveryRequired(_) | Error::ObservationFailed(_)
        ) {
            self.interrupt(error)
        } else {
            error
        }
    }

    /// A known infrastructure failure, including an inconsistent stored row
    /// whose diagnostic uses App. Do not use for user-value serialization.
    pub(crate) fn interrupt(&self, error: Error) -> Error {
        let first = self
            .0
            .failure
            .get_or_init(|| match error {
                Error::RecoveryRequired(cause) | Error::ObservationFailed(cause) => cause,
                error => Arc::new(error),
            })
            .clone();
        self.0.changed.notify_one();
        Error::RecoveryRequired(first)
    }

    pub(crate) fn storage<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|error| self.record(error))
    }

    pub(crate) async fn failed(&self) -> Error {
        loop {
            let changed = self.0.changed.notified();
            if let Err(error) = self.check() {
                return error;
            }
            changed.await;
        }
    }
}

/// The token the current execution must still hold to write for
/// `workflow_id`: its own, when the call is made from inside the execution of
/// that workflow. `None` anywhere else (an engine or client call, a spawned
/// task, another workflow's execution), where a write is not fenced.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub(crate) fn owner_of(workflow_id: &str) -> Option<OwnerToken> {
    CURRENT_EXECUTION
        .try_with(|current| {
            (current.0.workflow_id == workflow_id)
                .then(|| current.0.owner.clone())
                .flatten()
        })
        .ok()
        .flatten()
}

/// Normalize an infrastructure failure once; callers already carrying the
/// recovery channel retain the original cause and wrapper.
pub(crate) fn recovery_error(error: Error) -> Error {
    match error {
        Error::RecoveryRequired(_) => error,
        Error::ObservationFailed(cause) => Error::RecoveryRequired(cause),
        other => Error::RecoveryRequired(Arc::new(other)),
    }
}

/// Preserve infrastructure origin at a provider read/write boundary, including
/// observers with no local execution latch. Never apply this to user-body errors.
pub(crate) fn provider_error(error: Error) -> Error {
    if is_storage_failure(&error) {
        recovery_error(error)
    } else {
        error
    }
}

/// Failure to observe an operation does not establish that its target stopped.
/// Keep the cause for retry diagnostics without making it recordable business data.
pub(crate) fn observation_error(error: Error) -> Error {
    match error {
        Error::ObservationFailed(_) => error,
        Error::RecoveryRequired(cause) => Error::ObservationFailed(cause),
        error if is_storage_failure(&error) => Error::ObservationFailed(Arc::new(error)),
        error => error,
    }
}

/// The provider boundary's error contract, not a global classification of an
/// arbitrary Error: a Db/Serde returned by application code is a business result.
/// Recorded driver errors are snapshots of business failures, not live failures.
pub(crate) fn is_storage_failure(error: &Error) -> bool {
    matches!(
        error,
        Error::Db(_)
            | Error::Migrate(_)
            | Error::Serde(_)
            | Error::Serialization(_)
            | Error::RecoveryRequired(_)
            | Error::ObservationFailed(_)
    )
}

#[cfg(test)]
pub(crate) mod test_provider;

#[cfg(test)]
mod boundary_tests;

#[cfg(test)]
mod scope_tests;
