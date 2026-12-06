use crate::replay::Divergence;
use crate::serialize::PortableWorkflowError;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// A stable, programmatic classification of an [`Error`](enum@Error), returned by
/// [`Error::code`]. Lets callers branch on *what kind* of failure occurred
/// without matching every concrete variant. Non-exhaustive: new codes may be
/// added as the SDK grows, so always include a `_` arm when matching.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorCode {
    /// An execution was interrupted without establishing a business outcome;
    /// recovery must reconcile durable state before that execution continues.
    RecoveryRequired,
    /// A database query or connection failed.
    Database,
    /// Setting up the system database (e.g. running migrations) failed.
    Initialization,
    /// A value could not be serialized or deserialized.
    Serialization,
    /// No workflow is registered under the requested name.
    WorkflowNotRegistered,
    /// No queue is registered under the requested name.
    QueueNotRegistered,
    /// The referenced workflow id does not exist.
    NonExistentWorkflow,
    /// An enqueue was rejected because its deduplication key is already in use
    /// on the queue.
    QueueDeduplicated,
    /// The caller's authentication context does not satisfy the workflow's
    /// required roles.
    NotAuthorized,
    /// The workflow was cancelled; execution was refused.
    WorkflowCancelled,
    /// The workflow exceeded its configured recovery-attempt cap and was parked
    /// in the terminal `MAX_RECOVERY_ATTEMPTS_EXCEEDED` (dead-letter) state; it
    /// will not be recovered or re-run again.
    MaxRecoveryAttemptsExceeded,
    /// Two workflows were registered under the same name (or configured-instance
    /// key) when building the engine.
    ConflictingRegistration,
    /// A blocking operation or workflow deadline elapsed.
    Timeout,
    /// A replay found a different step recorded at this position — the
    /// workflow function is non-deterministic.
    UnexpectedStep,
    /// A durable operation was created or polled inside another durable
    /// operation's body, where it cannot hold its position across a replay.
    NestedDurableCall,
    /// A durable operation used a context outside its originating execution.
    DurableCallOutsideExecution,
    /// Another live execution of the same workflow id checkpointed this step
    /// first; this execution no longer owns the workflow.
    WorkflowConflict,
    /// A recorded workflow no longer replays its history under the current
    /// code (see [`DurableEngine::verify_replay`](crate::DurableEngine::verify_replay)).
    ReplayDiverged,
    /// An error raised by user code.
    Application,
    /// An existing workflow ID or deduplication key names a different workflow target.
    WorkflowTargetConflict,
    /// The database cancelled a read-only listing that ran past its statement
    /// timeout.
    QueryTimeout,
}

/// The crate-wide error type.
///
/// Step closures and workflow functions return `Result<T>`; application errors
/// should use [`Error::app`]. Use [`Error::code`] for programmatic handling and
/// the `is_*` helpers to classify the underlying database failure.
#[derive(Debug, Error)]
pub enum Error {
    /// Execution stopped without a durable business outcome (for example a
    /// storage/decoding failure or workflow panic). This is not a recorded failure.
    /// The workflow remains recoverable unless a concurrent terminal transition
    /// already committed. It cannot be encoded
    /// as a business failure, even when returned by another workflow. Its `is_*`
    /// predicates describe the cause, not permission to retry a business body.
    /// See the durability guide.
    #[error("workflow execution requires recovery: {0}")]
    RecoveryRequired(#[source] std::sync::Arc<Error>),

    /// An infrastructure failure while creating, locating or observing a
    /// workflow. It says nothing about whether the target execution stopped.
    /// Retry the observation (or creation with the same id), not recovery of
    /// the target based on this signal alone. A creation retry establishes
    /// existence, not that a task owns an existing direct run; see the durability
    /// guide for ambiguous creation and explicit recovery.
    /// A durable body that propagates this signal interrupts its
    /// own execution; the observation failure cannot be recorded as an outcome.
    /// [`code`](Self::code) and the diagnostic predicates describe the cause.
    #[error("workflow operation could not be observed: {0}")]
    ObservationFailed(#[source] std::sync::Arc<Error>),

    /// A persisted driver, migration, or JSON error. Its message, [`code`](Self::code),
    /// and `is_*` classifications survive replay; its original source object does
    /// not. A durable boundary returns this on the initial execution too.
    #[error("{0}")]
    Recorded(Box<RecordedError>),

    /// A database error from the underlying `sqlx` driver.
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),

    /// A schema migration failed to apply.
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),

    /// A JSON (de)serialization error.
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    /// The body returned successfully, but its output could not be serialized.
    /// Retrying the body cannot repair this conversion. Durable operations
    /// record its serialization diagnostic without consulting body retry policy.
    #[error("serialization error: {0}")]
    OutputSerialization(#[source] serde_json::Error),

    /// A stored value could not be decoded: an unrecognized serialization
    /// format, or corrupt base64.
    #[error("serialization format error: {0}")]
    Serialization(String),

    /// No workflow is registered under the given name.
    #[error("no workflow registered under name `{0}`")]
    UnknownWorkflow(String),

    /// No queue is registered under the given name.
    #[error("no queue registered under name `{0}`")]
    UnknownQueue(String),

    /// The referenced workflow id does not exist (e.g. sending to it).
    #[error("workflow `{0}` does not exist")]
    NonExistentWorkflow(String),

    /// The caller's authentication context does not satisfy a workflow's
    /// required roles (see
    /// [`DurableEngine::require_roles`](crate::DurableEngine::require_roles)).
    /// Terminal when raised at execution: the run is finalized `ERROR`.
    #[error("not authorized: {0}")]
    NotAuthorized(String),

    /// An enqueue collided with an existing workflow holding the same
    /// deduplication key on the queue.
    #[error("deduplication id `{dedup_id}` already in use on queue `{queue_name}`")]
    QueueDeduplicated {
        /// The queue the collision occurred on.
        queue_name: String,
        /// The deduplication id already held by another active workflow.
        dedup_id: String,
    },

    /// The workflow was cancelled by an operator; execution was refused.
    #[error("workflow `{0}` was cancelled")]
    Cancelled(String),

    /// The workflow was recovered more times than the configured cap
    /// (`max_recovery_attempts`) and has been parked in the terminal
    /// `MAX_RECOVERY_ATTEMPTS_EXCEEDED` (dead-letter) state — it will not be
    /// recovered or re-run again. Awaiting its result surfaces this error so a
    /// caller can distinguish a parked workflow from one that ran to completion.
    #[error("workflow `{0}` exceeded its maximum recovery attempts")]
    MaxRecoveryAttemptsExceeded(String),

    /// Two workflows were registered under the same name (or configured-instance
    /// key) when building the engine — the name→function registry must be
    /// unambiguous for recovery to re-dispatch correctly.
    #[error("workflow name `{0}` is registered more than once")]
    ConflictingRegistration(String),

    /// A blocking operation (recv/get_event/result) or a workflow deadline
    /// elapsed before completion.
    #[error("operation timed out")]
    Timeout,

    /// The database cancelled a listing, step, event or aggregate query that
    /// ran longer than the provider's observability query timeout. Nothing was
    /// changed; narrow the filter and ask again.
    #[error("query cancelled after exceeding its {0:?} statement timeout")]
    QueryTimeout(std::time::Duration),

    /// A replay found a different operation recorded at this step position:
    /// the workflow is now executing `expected` where `recorded` ran on the
    /// original execution. The workflow function is non-deterministic — its
    /// steps were reordered, renamed, added, or removed between executions —
    /// so replaying the stored checkpoint would return the wrong step's result.
    #[error(
        "workflow `{workflow_id}` step {step_id} is `{expected}` but `{recorded}` \
         is recorded there — the workflow function is non-deterministic"
    )]
    UnexpectedStep {
        /// The workflow whose replay diverged.
        workflow_id: String,
        /// The step position (function id) at which the divergence was detected.
        step_id: i32,
        /// The operation the workflow is executing now.
        expected: String,
        /// The operation recorded at this position by the original execution.
        recorded: String,
    },

    /// A durable operation was **created** inside another durable operation's
    /// body — a step inside a step, a durable call inside a
    /// [`select`](crate::DurableContext::select) branch, or anything reached
    /// while a transaction body is running.
    ///
    /// Do the work the body needs with a plain function call, or move the
    /// durable operation out into the workflow body. Why a body may not contain
    /// one is in [the determinism
    /// guide](crate::determinism#a-durable-call-belongs-to-the-workflow-body).
    #[error(
        "workflow `{workflow_id}`: `{operation}` was created inside another \
         durable operation's body — a durable call cannot hold its position there"
    )]
    NestedDurableCall {
        /// The workflow whose body made the call.
        workflow_id: String,
        /// The operation that was refused.
        operation: String,
    },

    /// A durable operation built in the workflow body was **polled** inside a
    /// step, a transaction or a [`select`](crate::DurableContext::select)
    /// branch.
    ///
    /// Its position is claimed on every replay, but the body it is awaited in
    /// does not run on one, so its outcome would be recorded for an execution
    /// that never asked for it. Retry, cancellation and timeout have no owner
    /// across that boundary either. Await a durable call where it was built; see
    /// [the determinism
    /// guide](crate::determinism#a-durable-call-belongs-to-the-workflow-body).
    #[error(
        "`{0}` was built outside the durable body it is being awaited in — \
         await it where it was built"
    )]
    DurableCallCrossedBody(String),

    /// A durable call was created or polled outside the workflow execution that
    /// supplied its context. This includes spawned tasks and contexts retained
    /// from another run, even when both runs have the same workflow id.
    ///
    /// This is a catchable programming error, not a request for infrastructure
    /// recovery. Keep durable calls in the workflow body (for example using
    /// `tokio::join!`), or start a child workflow. Plain tasks inside a step and
    /// reading context metadata remain allowed.
    #[error(
        "workflow `{workflow_id}`: `{operation}` was used outside its original workflow execution; \
         keep durable calls in the workflow body or start a child workflow"
    )]
    DurableCallOutsideExecution {
        /// The workflow whose context or pending call was used.
        workflow_id: String,
        /// The refused durable operation.
        operation: String,
    },

    /// Another live execution of workflow `{0}` checkpointed the step this
    /// execution was about to record: two executions of the same workflow id
    /// were running at once (e.g. overlapping recovery sweeps), and this one
    /// lost the checkpoint race. The losing execution must stop executing and
    /// wait for the winner's recorded outcome instead.
    #[error(
        "workflow `{0}` is being executed concurrently by another process; \
         this execution lost the step-checkpoint race"
    )]
    WorkflowConflict(String),

    /// A recorded workflow no longer replays its history under the current code:
    /// what [`ReplayReport::into_result`](crate::ReplayReport::into_result)
    /// returns for a report that does not pass, and what a durable call refused
    /// during [`verify_replay`](crate::DurableEngine::verify_replay) returns.
    /// Distinct from [`App`](Self::App) so a CI step can tell a divergence from
    /// a failure in its own code.
    #[error("workflow `{workflow_id}` no longer replays its recorded history: {divergence}")]
    ReplayDiverged {
        /// The workflow whose history the code no longer replays.
        workflow_id: String,
        /// The first place the re-run and the history disagreed.
        divergence: Divergence,
    },

    /// An error raised by user code inside a step or workflow, with an optional
    /// underlying `source` so `{:?}` and error-reporting tools can walk the
    /// cause chain inside the body or its retry predicate. The source is not
    /// persisted: a durable boundary removes it from the initial return as well
    /// as replay, so the caller sees the same representation in both cases.
    #[error("{message}")]
    App {
        /// The error message.
        message: String,
        /// Optional underlying cause, available before the error is recorded.
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
    },

    /// A structured, cross-language error raised by user code: a type/class
    /// `name`, a human `message`, and optional app-level `code`/`data`. Under
    /// portable serialization it is stored as the [`PortableWorkflowError`]
    /// envelope so an observer in any language reads its structure; the display
    /// form is the message. Application envelopes are read back with their
    /// fields; typed SDK records are reconstructed as the corresponding variant.
    // Boxed so this (otherwise large) structured envelope — its two
    // `Option<Value>` fields dominate the enum's size — does not inflate every
    // `Result<_, Error>` that flows through the hot path.
    #[error("{}", .0.message)]
    Portable(Box<PortableWorkflowError>),
}

impl Error {
    /// A cancellation is a control outcome only for the workflow it names.
    pub(crate) fn is_cancellation_for(&self, workflow_id: &str) -> bool {
        matches!(self, Self::Cancelled(id) if id == workflow_id)
    }

    /// Retrying a body cannot repair an invalid durable-call scope. Use the
    /// stable code so a re-raised recorded diagnostic follows the same policy.
    pub(crate) fn is_scope_violation(&self) -> bool {
        matches!(
            self.code(),
            ErrorCode::NestedDurableCall | ErrorCode::DurableCallOutsideExecution
        )
    }

    pub(crate) fn workflow_target_conflict(id: &str) -> Self {
        Self::Portable(Box::new(PortableWorkflowError {
            name: "durare.WorkflowTargetConflict".into(),
            message: format!("workflow `{id}` already belongs to a different workflow target"),
            code: Some(serde_json::json!("workflow_target_conflict")),
            data: Some(serde_json::json!({"workflow_id": id})),
        }))
    }

    /// Construct an application-level error from anything string-like.
    pub fn app(msg: impl Into<String>) -> Self {
        Error::App {
            message: msg.into(),
            source: None,
        }
    }

    /// Like [`app`](Self::app), but keeping an underlying error as the
    /// [`source`](std::error::Error::source) so `{:?}` and error-reporting tools
    /// can walk the cause chain — instead of flattening it into the message.
    /// Only the message is persisted. After a successful checkpoint the caller
    /// receives the recorded representation, without this source, on both the
    /// initial execution and replay. Live retry predicates still see the source.
    pub fn app_source(
        msg: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Error::App {
            message: msg.into(),
            source: Some(Box::new(source)),
        }
    }

    /// Construct a structured cross-language error with a type `name` and a
    /// `message` (no `code`/`data`). To set those, build the variant with a
    /// boxed [`PortableWorkflowError`] — its fields are public:
    /// `Error::Portable(Box::new(PortableWorkflowError { … }))`.
    pub fn portable(name: impl Into<String>, message: impl Into<String>) -> Self {
        Error::Portable(Box::new(PortableWorkflowError {
            name: name.into(),
            message: message.into(),
            code: None,
            data: None,
        }))
    }

    /// Construct a [`Error::NonExistentWorkflow`] for the given workflow id.
    pub fn nonexistent_workflow(id: impl Into<String>) -> Self {
        Error::NonExistentWorkflow(id.into())
    }

    /// Construct a [`Error::MaxRecoveryAttemptsExceeded`] for a workflow parked
    /// in the dead-letter state.
    pub fn max_recovery_attempts_exceeded(id: impl Into<String>) -> Self {
        Error::MaxRecoveryAttemptsExceeded(id.into())
    }

    /// Construct a [`Error::ConflictingRegistration`] for a duplicate name.
    pub fn conflicting_registration(name: impl Into<String>) -> Self {
        Error::ConflictingRegistration(name.into())
    }

    /// Construct a [`Error::QueueDeduplicated`] for a rejected enqueue.
    pub fn queue_deduplicated(queue_name: impl Into<String>, dedup_id: impl Into<String>) -> Self {
        Error::QueueDeduplicated {
            queue_name: queue_name.into(),
            dedup_id: dedup_id.into(),
        }
    }

    /// Construct an [`Error::UnexpectedStep`] for a replay that found
    /// `recorded` where the workflow is now executing `expected`.
    pub fn unexpected_step(
        workflow_id: impl Into<String>,
        step_id: i32,
        expected: impl Into<String>,
        recorded: impl Into<String>,
    ) -> Self {
        Error::UnexpectedStep {
            workflow_id: workflow_id.into(),
            step_id,
            expected: expected.into(),
            recorded: recorded.into(),
        }
    }

    /// The stable [`ErrorCode`] for this error, for programmatic handling.
    pub fn code(&self) -> ErrorCode {
        match self {
            Error::RecoveryRequired(_) => ErrorCode::RecoveryRequired,
            Error::ObservationFailed(cause) => cause.code(),
            Error::Recorded(error) => error.code,
            Error::Db(_) => ErrorCode::Database,
            Error::Migrate(_) => ErrorCode::Initialization,
            Error::Serde(_) | Error::OutputSerialization(_) | Error::Serialization(_) => {
                ErrorCode::Serialization
            }
            Error::UnknownWorkflow(_) => ErrorCode::WorkflowNotRegistered,
            Error::UnknownQueue(_) => ErrorCode::QueueNotRegistered,
            Error::NonExistentWorkflow(_) => ErrorCode::NonExistentWorkflow,
            Error::QueueDeduplicated { .. } => ErrorCode::QueueDeduplicated,
            Error::NotAuthorized(_) => ErrorCode::NotAuthorized,
            Error::Cancelled(_) => ErrorCode::WorkflowCancelled,
            Error::MaxRecoveryAttemptsExceeded(_) => ErrorCode::MaxRecoveryAttemptsExceeded,
            Error::ConflictingRegistration(_) => ErrorCode::ConflictingRegistration,
            Error::Timeout => ErrorCode::Timeout,
            Error::QueryTimeout(_) => ErrorCode::QueryTimeout,
            Error::UnexpectedStep { .. } => ErrorCode::UnexpectedStep,
            Error::NestedDurableCall { .. } | Error::DurableCallCrossedBody { .. } => {
                ErrorCode::NestedDurableCall
            }
            Error::DurableCallOutsideExecution { .. } => ErrorCode::DurableCallOutsideExecution,
            Error::WorkflowConflict(_) => ErrorCode::WorkflowConflict,
            Error::ReplayDiverged { .. } => ErrorCode::ReplayDiverged,
            Error::Portable(info)
                if info.name == "durare.WorkflowTargetConflict"
                    && info.code.as_ref().and_then(serde_json::Value::as_str)
                        == Some("workflow_target_conflict") =>
            {
                ErrorCode::WorkflowTargetConflict
            }
            Error::App { .. } | Error::Portable(_) => ErrorCode::Application,
        }
    }

    // Internal transaction recovery is only for a live driver failure. A saved
    // diagnostic cannot clear when the transaction is retried; it belongs to
    // the caller's bounded retry policy even if its historical flags are true.
    pub(crate) fn should_retry_live_transaction(&self) -> bool {
        matches!(self, Self::Db(_)) && (self.is_tx_conflict() || self.is_retryable())
    }

    /// Whether this wraps a database unique-constraint violation.
    pub fn is_unique_violation(&self) -> bool {
        if let Self::RecoveryRequired(cause) | Self::ObservationFailed(cause) = self {
            return cause.is_unique_violation();
        }
        if let Self::Recorded(error) = self {
            return error.unique_violation;
        }
        matches!(self, Error::Db(sqlx::Error::Database(e)) if e.is_unique_violation())
    }

    /// Whether this wraps a database foreign-key violation.
    pub fn is_foreign_key_violation(&self) -> bool {
        if let Self::RecoveryRequired(cause) | Self::ObservationFailed(cause) = self {
            return cause.is_foreign_key_violation();
        }
        if let Self::Recorded(error) = self {
            return error.foreign_key_violation;
        }
        matches!(self, Error::Db(sqlx::Error::Database(e)) if e.is_foreign_key_violation())
    }

    /// Whether this wraps a transient database failure worth retrying:
    /// connection loss, a closed/timed-out pool, or a busy/locked database.
    /// Serialization failures are *not* included — those need the whole
    /// transaction retried, which is the caller's decision.
    /// For [`Error::Recorded`], this describes the original failure; it does
    /// not authorize the engine's unbounded live-database retry loop.
    pub fn is_retryable(&self) -> bool {
        if let Self::RecoveryRequired(cause) | Self::ObservationFailed(cause) = self {
            return cause.is_retryable();
        }
        if let Self::Recorded(error) = self {
            return error.retryable;
        }
        let Error::Db(e) = self else { return false };
        match e {
            sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed => true,
            sqlx::Error::Database(db) => {
                db.code().map(|c| is_retryable_db_code(&c)).unwrap_or(false)
            }
            _ => false,
        }
    }

    /// A transaction-level conflict that must be retried by restarting the whole
    /// transaction on a fresh one: Postgres `40001` serialization_failure / `40P01`
    /// deadlock_detected, or SQLite `SQLITE_BUSY` / `SQLITE_LOCKED`.
    pub fn is_tx_conflict(&self) -> bool {
        if let Self::RecoveryRequired(cause) | Self::ObservationFailed(cause) = self {
            return cause.is_tx_conflict();
        }
        if let Self::Recorded(error) = self {
            return error.tx_conflict;
        }
        let Error::Db(sqlx::Error::Database(db)) = self else {
            return false;
        };
        db.code().map(|c| is_tx_conflict_code(&c)).unwrap_or(false)
    }
}

/// The durable diagnostic behind [`Error::Recorded`]. Use [`Error::code`] and
/// its `is_*` helpers to inspect the saved classifications. Unlike a live driver
/// error, this value has no downcastable source or connection to the driver.
#[derive(Debug, Serialize, Deserialize, Error)]
#[error("{message}")]
pub struct RecordedError {
    code: ErrorCode,
    message: String,
    retryable: bool,
    tx_conflict: bool,
    unique_violation: bool,
    foreign_key_violation: bool,
}

impl RecordedError {
    pub(crate) fn capture(error: &Error) -> Self {
        Self {
            code: error.code(),
            message: error.to_string(),
            retryable: error.is_retryable(),
            tx_conflict: error.is_tx_conflict(),
            unique_violation: error.is_unique_violation(),
            foreign_key_violation: error.is_foreign_key_violation(),
        }
    }
}

/// Classify a database error code as a transaction-level conflict (see
/// [`Error::is_tx_conflict`]).
fn is_tx_conflict_code(code: &str) -> bool {
    if code.len() == 5 {
        matches!(code, "40001" | "40P01")
    } else {
        code.parse::<i32>().is_ok_and(|n| matches!(n & 0xFF, 5 | 6))
    }
}

/// Classify a database error code as a transient (retryable) failure.
/// Postgres reports five-character SQLSTATEs; the connection-exception class is
/// `08xxx`, plus a few admin/shutdown codes. SQLite reports numeric result
/// codes whose low byte is `5` (BUSY) or `6` (LOCKED), including their extended
/// variants.
fn is_retryable_db_code(code: &str) -> bool {
    if code.len() == 5 {
        return code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03" | "53300");
    }
    code.parse::<i32>().is_ok_and(|n| matches!(n & 0xFF, 5 | 6))
}

/// The crate-wide result type: `Result<T, Error>`.
pub type Result<T> = std::result::Result<T, Error>;

/// Extract a human-readable message from a caught panic payload — the
/// `Box<dyn Any + Send>` returned by `catch_unwind`. In the common case
/// (`panic!`, `unwrap`, `assert!`) the payload is a `&str` or `String`.
pub(crate) fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "panicked with a non-string payload".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_map_to_variants() {
        // Published numeric casts must survive additions to this non-exhaustive enum.
        assert_eq!(ErrorCode::NotAuthorized as isize, 8);
        assert_eq!(ErrorCode::Application as isize, 18);
        assert_eq!(Error::app("x").code(), ErrorCode::Application);
        assert_eq!(Error::Timeout.code(), ErrorCode::Timeout);
        assert_eq!(
            Error::nonexistent_workflow("wf").code(),
            ErrorCode::NonExistentWorkflow
        );
        assert_eq!(
            Error::queue_deduplicated("q", "d").code(),
            ErrorCode::QueueDeduplicated
        );
        assert_eq!(
            Error::max_recovery_attempts_exceeded("wf").code(),
            ErrorCode::MaxRecoveryAttemptsExceeded
        );
        assert_eq!(
            Error::UnknownWorkflow("n".into()).code(),
            ErrorCode::WorkflowNotRegistered
        );
        assert_eq!(
            Error::unexpected_step("wf", 3, "new", "old").code(),
            ErrorCode::UnexpectedStep
        );
        let diverged = Error::ReplayDiverged {
            workflow_id: "wf".into(),
            divergence: Divergence::Extra {
                position: 2,
                operation: "c".into(),
            },
        };
        assert_eq!(diverged.code(), ErrorCode::ReplayDiverged);
        assert_eq!(
            diverged.to_string(),
            "workflow `wf` no longer replays its recorded history: step 2: the code now \
             issues `c`, which the recorded history does not have"
        );
    }

    #[test]
    fn non_db_errors_are_not_retryable_or_violations() {
        let e = Error::app("boom");
        assert!(!e.is_retryable());
        assert!(!e.is_unique_violation());
        assert!(!e.is_foreign_key_violation());
    }

    #[test]
    fn app_source_exposes_the_cause_chain() {
        use std::error::Error as _;
        let cause = std::io::Error::other("disk gone");
        let err = Error::app_source("save failed", cause);
        // Display is the message; the code is still Application.
        assert_eq!(err.to_string(), "save failed");
        assert_eq!(err.code(), ErrorCode::Application);
        // The underlying cause is reachable via `source()`.
        assert_eq!(
            err.source().expect("app_source sets a source").to_string(),
            "disk gone"
        );
        // Plain `app()` has no source.
        assert!(Error::app("x").source().is_none());
    }

    #[test]
    fn db_code_classification() {
        assert!(is_retryable_db_code("08006")); // pg connection failure
        assert!(is_retryable_db_code("57P01")); // pg admin shutdown
        assert!(is_retryable_db_code("5")); // sqlite BUSY
        assert!(is_retryable_db_code("261")); // sqlite BUSY_RECOVERY (5 | 1<<8)
        assert!(!is_retryable_db_code("23505")); // unique violation: not retryable
        assert!(!is_retryable_db_code("40001")); // serialization failure: opt-in only
    }

    #[test]
    fn tx_conflict_classification() {
        assert!(is_tx_conflict_code("40001")); // pg serialization failure
        assert!(is_tx_conflict_code("40P01")); // pg deadlock detected
        assert!(is_tx_conflict_code("5")); // sqlite BUSY
        assert!(is_tx_conflict_code("6")); // sqlite LOCKED
        assert!(!is_tx_conflict_code("23505")); // unique violation: not a conflict
        assert!(!is_tx_conflict_code("08006")); // connection failure: not a tx conflict
    }
}
