use crate::engine::{Runtime, WorkflowOptions};
use crate::error::{panic_message, Error, ErrorCode, Result};
use crate::handle::WorkflowHandle;
use crate::provider::{
    CancelOptions, ChangeWait, ManagementCall, NotificationInsert, StateProvider, StepOutcome,
    WorkflowStatus, STATUS_CANCELLED,
};
use crate::replay::{Divergence, Verification};
use crate::tx::{TransactionOptions, Tx, TxBody};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use futures_util::FutureExt;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::future::{poll_fn, Future};
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::task::futures::TaskLocalFuture;
use tracing::Instrument;

tokio::task_local! {
    /// The durable body whose poll is in progress on this task.
    ///
    /// Set by [`in_body`] around a step closure, a transaction body and the
    /// polling of `select`'s branches — and around nothing else. It does not
    /// reach a spawned task; the execution placement check separately refuses
    /// durable calls there. It is a *scope*, so it is set when a body's poll
    /// begins and
    /// restored when the poll returns, however it returns: ready, pending, an
    /// early `?`, a drop mid-poll, or a panic unwinding through it. Nothing has
    /// to clear it, which is the point: a flag that outlives one poll cannot
    /// tell a body that is *running* from a body that is merely *in flight*,
    /// and would refuse a sibling call the workflow body makes in between.
    static CURRENT_BODY: ();
}

/// Whether a durable body is being polled on this task.
///
/// The scope carries no value because there is nothing to tell apart: a call
/// can never be *built* inside a body — that is refused before it claims a
/// position — so "which body" has no valid answer to distinguish. Presence is
/// the whole question.
fn in_a_body() -> bool {
    CURRENT_BODY.try_with(|()| ()).is_ok()
}

/// Runs a durable body in its own scope: the closure's own work *and* the
/// future it returns.
///
/// **Not an `async fn`.** A closure does its synchronous work where it is
/// *called*, not where the future it returns is polled, so a body written
/// `|| { let p = ctx.step(..); async move { p.await } }` reaches `ctx.step`
/// before anything is awaited. Calling the closure inside a synchronous scope
/// here is what puts that work inside the body too; an `async fn` would enter
/// the scope one step too late and let the call through.
///
/// The return type is named rather than `impl Future` so that the result can be
/// boxed with a borrow in it, which the transaction path needs.
///
/// The operation's own machinery — the replay lookup, the checkpoint write —
/// stays outside the scope, so an operation never trips its own check.
fn in_body<F, Fut>(body: F) -> TaskLocalFuture<(), Fut>
where
    F: FnOnce() -> Fut,
    Fut: Future,
{
    // `sync_scope` restores the previous value on the way out, including when
    // the closure panics, so a body that fails synchronously leaves nothing set.
    let running = CURRENT_BODY.sync_scope((), body);
    CURRENT_BODY.scope((), running)
}

/// A position the nesting guard has already cleared.
///
/// Its own module, so that its fields cannot be filled in from anywhere else in
/// this file: [`Position::claim`] is the only way to make one, and it runs the
/// check. Since [`PendingStep`] cannot be built holding a position without one,
/// a durable operation that skips the guard cannot be written by *omission* —
/// there is nothing to pass. It also carries the operation's name, so each call
/// site spells it once rather than two or three times.
mod position {
    use super::{DurableContext, Result};

    #[derive(Clone)]
    pub(super) struct Position {
        seq: i32,
        operation: &'static str,
        pub(super) execution: crate::execution::Execution,
    }

    impl Position {
        /// Claim the next position for `operation`, refusing to claim one
        /// inside another durable operation's body.
        ///
        /// The refusal happens before the counter moves, so the calls around a
        /// refused one keep the positions they would have had — the failure is
        /// as deterministic as the code that caused it, and a replay refuses in
        /// the same place.
        pub(super) fn claim(ctx: &DurableContext, operation: &'static str) -> Result<Self> {
            ctx.refuse_inside_body(operation)?;
            Ok(Self {
                seq: ctx.next_seq(),
                operation,
                execution: ctx.execution.clone(),
            })
        }

        pub(super) fn seq(&self) -> i32 {
            self.seq
        }

        pub(super) fn operation(&self) -> &'static str {
            self.operation
        }
    }
}

use position::Position;

/// Construction and polling share error precedence. Once interrupted, an
/// execution cannot turn its recovery signal into a recordable body refusal.
fn check_call(
    execution: &crate::execution::Execution,
    operation: &'static str,
    body_error: impl FnOnce() -> Error,
) -> Result<()> {
    execution.check_placement(operation)?;
    execution.check()?;
    if in_a_body() {
        return Err(body_error());
    }
    Ok(())
}

/// Protect PendingStep and the async calls that do not yet return one before
/// polling any of their user or provider work.
fn check_call_poll(execution: &crate::execution::Execution, operation: &'static str) -> Result<()> {
    check_call(execution, operation, || {
        Error::DurableCallCrossedBody(operation.to_owned())
    })
}

async fn poll_in_execution<T>(
    execution: &crate::execution::Execution,
    operation: &'static str,
    running: impl Future<Output = Result<T>>,
) -> Result<T> {
    let mut running = std::pin::pin!(running);
    poll_fn(|cx| match check_call_poll(execution, operation) {
        Ok(()) => running.as_mut().poll(cx),
        Err(error) => Poll::Ready(Err(error)),
    })
    .await
}

/// Claim the position for a durable operation, or hand the refusal straight
/// back to the caller as an already-failed call.
///
/// A macro rather than a function because the refusal is an early return of the
/// caller's own `PendingStep<T>`, whose `T` the helper would have to name.
macro_rules! claim {
    ($self:expr, $operation:expr) => {
        match $self.claim_position($operation) {
            Ok(position) => position,
            Err(e) => return PendingStep::failed(e),
        }
    };
}

/// Predicate deciding whether a step error is retryable — see
/// [`StepOptions::retry_if`]. Returning `false` stops retries at once.
pub type RetryPredicate = Arc<dyn Fn(&Error) -> bool + Send + Sync>;

/// Identity and retry metadata for the attempt currently running inside a
/// durable step body.
///
/// The step position is claimed when [`DurableContext::step`] or
/// [`DurableContext::step_with`] is constructed. It does not change when an
/// attempt is retried or when a saved result is replayed. The attempt number
/// starts at zero and increases only for retries within this execution.
/// Replay serves a completed checkpoint without calling the body, so it does
/// not create another `StepCtx` for that saved result.
///
/// This value does not grant permission to make nested durable calls.
pub struct StepCtx {
    workflow_id: Arc<str>,
    step_id: i32,
    attempt: u32,
    max_attempts: u64,
    // These are used only for a read while the step body runs. A caught body
    // panic drops the future; it does not resume a partially-polled observer.
    // Preserve StepCtx's existing unwind-safety auto traits for callers.
    provider: AssertUnwindSafe<Arc<dyn StateProvider>>,
    execution: AssertUnwindSafe<crate::execution::Execution>,
}

impl Clone for StepCtx {
    fn clone(&self) -> Self {
        Self {
            workflow_id: self.workflow_id.clone(),
            step_id: self.step_id,
            attempt: self.attempt,
            max_attempts: self.max_attempts,
            provider: AssertUnwindSafe(self.provider.0.clone()),
            execution: AssertUnwindSafe(self.execution.0.clone()),
        }
    }
}

impl std::fmt::Debug for StepCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StepCtx")
            .field("workflow_id", &self.workflow_id)
            .field("step_id", &self.step_id)
            .field("attempt", &self.attempt)
            .field("max_attempts", &self.max_attempts)
            .finish_non_exhaustive()
    }
}

impl StepCtx {
    fn new(
        workflow_id: Arc<str>,
        step_id: i32,
        attempt: u32,
        max_attempts: u64,
        provider: Arc<dyn StateProvider>,
        execution: crate::execution::Execution,
    ) -> Self {
        Self {
            workflow_id,
            step_id,
            attempt,
            max_attempts,
            provider: AssertUnwindSafe(provider),
            execution: AssertUnwindSafe(execution),
        }
    }

    /// The workflow whose history owns this step.
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// This step's claimed position, stable across its retries and replay.
    pub fn step_id(&self) -> i32 {
        self.step_id
    }

    /// Zero-based attempt number within this execution.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Maximum attempts allowed by the retry policy, including the first.
    /// A `retry_if` predicate may stop the step before this many attempts run.
    pub fn max_attempts(&self) -> u64 {
        self.max_attempts
    }

    /// Wait until this workflow's stored status becomes `CANCELLED`.
    ///
    /// This is an opt-in, fallible observation of persisted state, so it also
    /// sees cancellation from another process or a standalone [`crate::Client`].
    /// It checks immediately and then polls storage about twice per second
    /// while this future is awaited. Drop it to stop polling. A successful
    /// return means cancellation was observed; it does not undo an external
    /// effect already performed by the body. A storage read failure interrupts
    /// the execution for recovery.
    ///
    /// Cancellation is cooperative. Use this future in `select!` with the
    /// body's work, stop that work, and return [`Error::Cancelled`]. That control
    /// error is neither retried nor checkpointed, allowing an explicit resume
    /// to run the unfinished step again. A workflow deadline still drops the
    /// body at its deadline; this method does not provide a cleanup grace period.
    /// Resume only after the previous execution has stopped. A cancel followed
    /// immediately by resume can change the stored status before this polling
    /// future observes it.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Error, Result, StepCtx};
    /// # async fn send_request() -> Result<()> { Ok(()) }
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// ctx.step("request", |step: StepCtx| async move {
    ///     tokio::select! {
    ///         result = send_request() => result,
    ///         signal = step.cancelled() => {
    ///             signal?;
    ///             Err(Error::Cancelled(step.workflow_id().to_owned()))
    ///         }
    ///     }
    /// }).await
    /// # }
    /// ```
    pub async fn cancelled(&self) -> Result<()> {
        loop {
            self.execution.0.check()?;
            let status = self
                .execution
                .0
                .storage(self.provider.0.get_workflow_status(&self.workflow_id).await)?
                .ok_or_else(|| {
                    self.execution
                        .0
                        .interrupt(Error::nonexistent_workflow(self.workflow_id.as_ref()))
                })?;
            if status.status == STATUS_CANCELLED {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Append `value` to this workflow's stream `key` from inside the step.
    ///
    /// The entry carries this step's position and takes no position of its
    /// own, so a long step can report progress without the workflow's history
    /// growing by one checkpoint per write. That makes the write at-least-once
    /// rather than exactly-once: a retried attempt, or a recovered execution
    /// running this step again, appends again, so readers must tolerate
    /// duplicates. From the workflow body, [`DurableContext::write_stream`]
    /// checkpoints each write instead.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Error, Result, StepCtx};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// ctx.step("import", |step: StepCtx| async move {
    ///     for batch in 0..10 {
    ///         // ... process the batch ...
    ///         step.write_stream("progress", batch).await?;
    ///     }
    ///     Ok::<_, Error>(())
    /// }).await
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Fails if the stream was already closed, and on a value that will not
    /// serialize. A storage failure interrupts the execution for recovery.
    pub async fn write_stream<T: Serialize>(&self, key: &str, value: T) -> Result<()> {
        let encoded = serde_json::to_value(value)?;
        self.append(key, Some(encoded)).await
    }

    /// Close this workflow's stream `key` from inside the step, sealing it
    /// against further writes. Like [`write_stream`](Self::write_stream) it
    /// takes no position of its own, so a retried attempt or a recovered
    /// execution reaching it again finds the stream already closed and fails.
    /// Close from the workflow body with [`DurableContext::close_stream`] when
    /// the close must be exactly-once.
    ///
    /// # Errors
    ///
    /// Fails if the stream was already closed. A storage failure interrupts
    /// the execution for recovery.
    pub async fn close_stream(&self, key: &str) -> Result<()> {
        self.append(key, None).await
    }

    async fn append(&self, key: &str, value: Option<Value>) -> Result<()> {
        self.execution.0.check()?;
        self.execution.0.storage(
            self.provider
                .0
                .write_stream(&self.workflow_id, key, value, self.step_id)
                .await,
        )
    }

    /// A stable, fixed-length key for one external effect in this step.
    ///
    /// Use a distinct, stable `effect` label for each external operation whose
    /// receiver shares an idempotency-key namespace. Include an application
    /// namespace in the label if several applications share that receiver. The
    /// key is the same across this step's retries and recovery, but a fork gets
    /// a new workflow id and therefore a different key for re-executed steps.
    /// The attempt number and retry policy are deliberately excluded.
    ///
    /// The key is a versioned SHA-256 digest of the workflow id, step position,
    /// and effect label, with unambiguous field lengths. Its encoding is stable
    /// across SDK versions. It is not a secret or an authorization token.
    /// Durare cannot make an external effect exactly once by generating a key:
    /// pass it to a receiver that atomically deduplicates requests by that key.
    /// Do not use the same label for two distinct effects at one receiver. If
    /// the meaning of an effect changes, give it a new label so an earlier
    /// accepted request cannot suppress the changed request.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Error, Result, StepCtx};
    /// # async fn demo(ctx: DurableContext) -> Result<String> {
    /// ctx.step("charge", |step: StepCtx| async move {
    ///     let key = step.idempotency_key_for("payments/charge");
    ///     // Send `key` with the external request; its receiver must deduplicate.
    ///     Ok::<_, Error>(key)
    /// }).await
    /// # }
    /// ```
    pub fn idempotency_key_for(&self, effect: &str) -> String {
        const DOMAIN: &[u8] = b"durare.step.idempotency.v1\0";
        let mut digest = Sha256::new();
        digest.update(DOMAIN);
        digest.update((self.workflow_id.len() as u64).to_be_bytes());
        digest.update(self.workflow_id.as_bytes());
        digest.update(self.step_id.to_be_bytes());
        digest.update((effect.len() as u64).to_be_bytes());
        digest.update(effect.as_bytes());
        format!(
            "durare-step-v1-{}",
            URL_SAFE_NO_PAD.encode(digest.finalize())
        )
    }
}

/// Accepts both existing `|| async { ... }` bodies and bodies that opt in to
/// `|step: StepCtx| async { ... }`, without a second public step method.
#[doc(hidden)]
pub trait StepBody<Args, T>: Send {
    type Future: Future<Output = Result<T>> + Send;
    fn call(self, make_step: impl FnOnce() -> StepCtx) -> Self::Future;
}

impl<T, F, Fut> StepBody<(), T> for F
where
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<T>> + Send,
{
    type Future = Fut;

    fn call(self, _: impl FnOnce() -> StepCtx) -> Fut {
        self()
    }
}

impl<T, F, Fut> StepBody<(StepCtx,), T> for F
where
    F: FnOnce(StepCtx) -> Fut + Send,
    Fut: Future<Output = Result<T>> + Send,
{
    type Future = Fut;

    fn call(self, make_step: impl FnOnce() -> StepCtx) -> Fut {
        self(make_step())
    }
}

/// Retry-capable counterpart of [`StepBody`].
#[doc(hidden)]
pub trait RetryStepBody<Args, T>: Send {
    type Future: Future<Output = Result<T>> + Send;
    fn call(&mut self, make_step: impl FnOnce() -> StepCtx) -> Self::Future;
}

impl<T, F, Fut> RetryStepBody<(), T> for F
where
    F: FnMut() -> Fut + Send,
    Fut: Future<Output = Result<T>> + Send,
{
    type Future = Fut;

    fn call(&mut self, _: impl FnOnce() -> StepCtx) -> Fut {
        self()
    }
}

impl<T, F, Fut> RetryStepBody<(StepCtx,), T> for F
where
    F: FnMut(StepCtx) -> Fut + Send,
    Fut: Future<Output = Result<T>> + Send,
{
    type Future = Fut;

    fn call(&mut self, make_step: impl FnOnce() -> StepCtx) -> Fut {
        self(make_step())
    }
}

/// Retry policy for a durable step.
///
/// Defaults: no retries, factor 2.0, 100ms base, 5s cap.
#[derive(Clone)]
pub struct StepOptions {
    /// Step name recorded with the checkpoint.
    pub name: String,
    /// Additional attempts after the first failure (0 = run once, no retry).
    pub max_retries: u32,
    /// Exponential backoff multiplier between attempts.
    pub backoff_factor: f64,
    /// Delay before the first retry.
    pub base_interval: Duration,
    /// Upper bound on any single backoff delay.
    pub max_interval: Duration,
    /// Optional predicate deciding whether a given step error is retryable. When
    /// it returns `false` the step is *not* retried — the error propagates
    /// immediately even if `max_retries` attempts remain, so a permanent failure
    /// fails fast. `None` (the default) retries body errors up to `max_retries`.
    /// Durable-scope violations and execution/observation interruptions bypass
    /// this policy, including the predicate.
    pub retry_if: Option<RetryPredicate>,
}

impl StepOptions {
    /// Default policy (no retries) for a step named `name`.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            max_retries: 0,
            backoff_factor: 2.0,
            base_interval: Duration::from_millis(100),
            max_interval: Duration::from_secs(5),
            retry_if: None,
        }
    }

    /// Set the number of retries (attempts after the first).
    pub fn max_retries(mut self, n: u32) -> Self {
        self.max_retries = n;
        self
    }

    /// Set the backoff multiplier.
    pub fn backoff_factor(mut self, f: f64) -> Self {
        self.backoff_factor = f;
        self
    }

    /// Set the initial retry delay.
    pub fn base_interval(mut self, d: Duration) -> Self {
        self.base_interval = d;
        self
    }

    /// Set the maximum retry delay.
    pub fn max_interval(mut self, d: Duration) -> Self {
        self.max_interval = d;
        self
    }

    /// Set a predicate that decides whether a step error is retryable. It is
    /// consulted on body failures before backoff, except durable-scope violations
    /// and execution/observation interruptions. Returning `false` stops retries
    /// at once (the error propagates), so permanent errors don't burn attempts:
    ///
    /// ```
    /// use durare::{Error, StepOptions};
    ///
    /// let opts = StepOptions::new("fetch")
    ///     .max_retries(5)
    ///     .retry_if(|e: &Error| e.is_retryable());
    /// ```
    pub fn retry_if<P>(mut self, predicate: P) -> Self
    where
        P: Fn(&Error) -> bool + Send + Sync + 'static,
    {
        self.retry_if = Some(Arc::new(predicate));
        self
    }
}

/// The identity a workflow runs under: the user it was started on behalf of,
/// the role assumed for this run, and the full set of roles available to that
/// user. It is persisted with the workflow and flows into any work the workflow
/// starts, so an audit trail and authorization decisions stay consistent across
/// a workflow tree and across recovery.
///
/// All fields are optional — a workflow started without an identity carries an
/// empty `AuthContext`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuthContext {
    /// User on whose behalf the workflow was started.
    pub authenticated_user: Option<String>,
    /// Role assumed for this run.
    pub assumed_role: Option<String>,
    /// Roles available to the authenticated user.
    pub authenticated_roles: Vec<String>,
}

impl AuthContext {
    /// The identity a top-level run takes from its options.
    pub(crate) fn from_options(opts: &crate::WorkflowOptions) -> Self {
        Self {
            authenticated_user: opts.authenticated_user.clone(),
            assumed_role: opts.assumed_role.clone(),
            authenticated_roles: opts.authenticated_roles.clone(),
        }
    }

    /// Lift the identity recorded on a persisted workflow row.
    pub(crate) fn from_status(s: &WorkflowStatus) -> Self {
        Self {
            authenticated_user: s.authenticated_user.clone(),
            assumed_role: s.assumed_role.clone(),
            authenticated_roles: s.authenticated_roles.clone(),
        }
    }

    /// `true` when no identity was attached.
    pub fn is_empty(&self) -> bool {
        self.authenticated_user.is_none()
            && self.assumed_role.is_none()
            && self.authenticated_roles.is_empty()
    }
}

/// Handle passed into every workflow function. It carries the workflow id, the
/// state backend, the identity the workflow runs under, and a deterministic
/// per-execution step counter.
///
/// All durable operations a workflow performs go through this context:
/// [`DurableContext::step`] / [`DurableContext::step_with`] for checkpointed work
/// and [`DurableContext::sleep`] for durable timers.
///
/// Clones share the original execution's authority and step counter. Durable
/// calls must claim their positions and be polled within that execution,
/// including after a future returns `Pending`. A spawned task or another execution cannot use
/// them and receives [`Error::DurableCallOutsideExecution`]. Metadata access
/// does not require this scope. Use `join!` for independent checkpointed steps,
/// child workflows for independent multi-step work, and ordinary tasks inside a
/// step for work covered by that step's checkpoint.
#[derive(Clone)]
pub struct DurableContext {
    workflow_id: String,
    provider: Arc<dyn StateProvider>,
    /// Shared execution core, so a workflow can start child workflows.
    runtime: Arc<Runtime>,
    auth: AuthContext,
    // Monotonic step index. Because the workflow's control flow is
    // deterministic, the same code path yields the same seq on every replay,
    // which is how we match a step call to its stored checkpoint.
    seq: Arc<AtomicI32>,
    // Set while a transaction body is running (shared across context clones, so a
    // clone captured inside a body sees it). Guards against nesting a transaction
    // inside another — which would deadlock on the outer's write lock.
    in_transaction: Arc<AtomicBool>,
    // `Some` in a replay verification run (`DurableEngine::verify_replay`): the
    // run serves recorded outcomes, refuses to execute anything live, and books
    // what it saw here.
    //
    // One field rather than a flag beside a cell, because they are one fact:
    // there is no such thing as a verification run without somewhere to report
    // to, and no report to fill outside one. Whether this is a verification is
    // read off the `Option`, which copies with the clone; only the report it
    // points at is shared, which is the point — a divergence a clone runs into
    // has to be visible to the verifier.
    verify: Option<Arc<Verification>>,
    execution: crate::execution::Execution,
}

impl DurableContext {
    pub(crate) fn new(
        workflow_id: String,
        runtime: Arc<Runtime>,
        auth: AuthContext,
        owner: Option<crate::provider::OwnerToken>,
    ) -> Self {
        Self {
            execution: crate::execution::Execution::new(&workflow_id, owner),
            workflow_id,
            provider: runtime.provider().clone(),
            runtime,
            auth,
            seq: Arc::new(AtomicI32::new(0)),
            in_transaction: Arc::new(AtomicBool::new(false)),
            verify: None,
        }
    }

    /// A context for a **replay verification** run
    /// ([`DurableEngine::verify_replay`](crate::DurableEngine::verify_replay)):
    /// every durable operation is served from its record, and the first one with
    /// nothing recorded at its position stops the run instead of executing.
    ///
    /// Nothing else about the run differs — same counter, same identity, same
    /// provider — because the point is to reach the same positions in the same
    /// order as a real replay would.
    pub(crate) fn new_verifying(
        workflow_id: String,
        runtime: Arc<Runtime>,
        auth: AuthContext,
        verification: Arc<Verification>,
    ) -> Self {
        Self {
            verify: Some(verification),
            ..Self::new(workflow_id, runtime, auth, None)
        }
    }

    pub(crate) fn execution(&self) -> crate::execution::Execution {
        self.execution.clone()
    }

    /// The id of the workflow this context belongs to.
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// The identity this workflow runs under (see [`AuthContext`]).
    pub fn auth(&self) -> &AuthContext {
        &self.auth
    }

    /// The user this workflow was started on behalf of, if any.
    pub fn authenticated_user(&self) -> Option<&str> {
        self.auth.authenticated_user.as_deref()
    }

    /// The role assumed for this run, if any.
    pub fn assumed_role(&self) -> Option<&str> {
        self.auth.assumed_role.as_deref()
    }

    /// The roles available to the authenticated user.
    pub fn authenticated_roles(&self) -> &[String] {
        &self.auth.authenticated_roles
    }

    /// Take the next position, with no check.
    ///
    /// Not the way to claim one: [`Position::claim`] is, and going through it is
    /// what keeps a durable call from claiming a position inside another
    /// operation's body. The four callers left here are all already past that
    /// check — [`patch`](Self::patch) and
    /// [`deprecate_patch`](Self::deprecate_patch), whose position depends on a
    /// database read and so cannot be claimed when they are built, and the
    /// second slot [`recv`](Self::recv) and [`get_event`](Self::get_event) take
    /// for their deadline.
    fn next_seq(&self) -> i32 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Claim the next position for `operation`, refusing to claim one inside
    /// another durable operation's body. See [`Position::claim`].
    fn claim_position(&self, operation: &'static str) -> Result<Position> {
        Position::claim(self, operation)
    }

    /// The check itself, for the two durable calls that take their position at
    /// poll time rather than at construction ([`patch`](Self::patch) and
    /// [`deprecate_patch`](Self::deprecate_patch)) and so cannot go through
    /// [`claim_position`](Self::claim_position).
    pub(super) fn refuse_inside_body(&self, operation: &'static str) -> Result<()> {
        check_call(&self.execution, operation, || Error::NestedDurableCall {
            workflow_id: self.workflow_id.clone(),
            operation: operation.to_owned(),
        })
    }

    /// Check the operation now executing at `seq` against the name recorded
    /// there — the comparison every path that serves a record makes.
    ///
    /// A different name is the classic non-deterministic replay: the recorded
    /// outcome belongs to another operation, and returning it would be a wrong
    /// replay rather than a failed one. A verification run books the same
    /// comparison as its verdict — a match is one more recorded operation
    /// reached, a mismatch is the divergence it was looking for — and then
    /// returns the error every run returns.
    fn check_recorded(&self, seq: i32, expected: &str, recorded: &str) -> Result<()> {
        if recorded != expected {
            if let Some(verify) = &self.verify {
                verify.saw(Divergence::Mismatch {
                    position: seq,
                    expected: expected.to_owned(),
                    recorded: recorded.to_owned(),
                });
            }
            return Err(Error::unexpected_step(
                &self.workflow_id,
                seq,
                expected,
                recorded,
            ));
        }
        self.served_record(seq);
        Ok(())
    }

    /// Whether this is a [replay
    /// verification](crate::DurableEngine::verify_replay) run rather than an
    /// execution.
    fn verifying(&self) -> bool {
        self.verify.is_some()
    }

    /// Book one recorded operation served to a verification run, where the name
    /// is already known to match and there is nothing to compare — the
    /// [`patch`](Self::patch) marker paths. A no-op in a normal run.
    fn served_record(&self, seq: i32) {
        if let Some(verify) = &self.verify {
            verify.served_record(seq);
        }
    }

    /// Book position `seq` as claimed for an `operation` record this call may
    /// never ask for — a wait's deadline. A no-op in a normal run.
    fn reserved_record(&self, seq: i32, operation: &'static str) {
        if let Some(verify) = &self.verify {
            verify.reserved_record(seq, operation);
        }
    }

    /// The point where a run that found nothing recorded at `seq` would start
    /// doing the work itself.
    ///
    /// Nothing to refuse in a normal run: that position is the replay frontier,
    /// and reaching it is how a replay becomes a live execution again. A
    /// verification run may not execute, write, or emit anything, so this is
    /// where it stops. Against a complete history that is a
    /// [`Divergence::Extra`]; against one still being written it is the end of
    /// what there is to check, booked as a fact rather than a divergence.
    ///
    /// The returned error is a courtesy, not the channel — a body may swallow it
    /// (see [`Verification`]) — so what was seen is booked before it is handed
    /// back.
    fn refuse_live_work(&self, seq: i32, operation: &str) -> Result<()> {
        let Some(verify) = &self.verify else {
            return Ok(());
        };
        if verify.complete() {
            let divergence = Divergence::Extra {
                position: seq,
                operation: operation.to_owned(),
            };
            verify.saw(divergence.clone());
            return Err(Error::ReplayDiverged {
                workflow_id: self.workflow_id.clone(),
                divergence,
            });
        }
        verify.stopped(seq, operation);
        Err(Error::app(format!(
            "replay verification of workflow `{}` reached the end of the recorded history at step {seq}",
            self.workflow_id
        )))
    }

    /// What the in-transaction flag reports.
    const CONCURRENT_TRANSACTION: &'static str =
        "a transaction is already running in this workflow";

    /// Take the in-transaction flag, refusing a second transaction while one is
    /// already running — it would deadlock on the outer's write lock.
    ///
    /// This is a *concurrency* guard, not a nesting one. Nesting is refused by
    /// [`claim_position`](Self::claim_position) before the counter moves, with
    /// [`Error::NestedDurableCall`]. What is left for the flag is two
    /// transactions running at once on one workflow through `join!`, which
    /// the body scope cannot observe, since it is
    /// unset whenever a body is between polls. The guard clears it on drop.
    fn begin_transaction(&self) -> Result<TxFlagGuard<'_>> {
        if self.in_transaction.swap(true, Ordering::SeqCst) {
            return Err(Error::app(Self::CONCURRENT_TRANSACTION));
        }
        Ok(TxFlagGuard(&self.in_transaction))
    }

    /// The span covering one durable operation (a step or a transaction),
    /// carrying the DBOS trace attributes (see the
    /// [`observability`](crate::observability) guide). Created inside the
    /// workflow's instrumented future, so it parents under the workflow span
    /// contextually.
    fn op_span(&self, op: &'static str, name: &str, seq: i32) -> tracing::Span {
        tracing::info_span!(
            "step",
            otel.name = %name,
            dbos.operation.type = op,
            dbos.operation.workflow_id = %self.workflow_id,
            dbos.step.id = seq,
            dbos.step.replayed = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        )
    }

    /// The current step index — the `seq` the next durable operation will use,
    /// i.e. how many durable operations (steps, sleeps, sends, child workflows)
    /// this execution has performed so far.
    pub fn current_step_id(&self) -> i32 {
        self.seq.load(Ordering::Relaxed)
    }

    /// Decide whether this workflow should run the **patched** (new) code at this
    /// point: returns `true` for new code, `false` for old.
    ///
    /// **Await this where it is written.** Unlike every other durable call, a
    /// patch cannot claim its position when it is built: whether it occupies one
    /// at all depends on what is already recorded there, which is a read of the
    /// database. It therefore takes its position when it is first polled, and a
    /// patch built alongside other durable calls and awaited out of order would
    /// collide with them. Nothing races a patch in practice — it is a branch
    /// point in the workflow's own control flow — so the rule costs nothing to
    /// keep.
    ///
    /// This lets you change a workflow's body while long-lived workflows are
    /// still running. Wrap the changed region in a patch:
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// if ctx.patch("use-v2-pricing").await? {
    ///     // new code
    /// } else {
    ///     // old code
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A workflow that reaches this point for the first time (new, or one that
    /// started but hadn't got here yet) records a marker and takes the new path.
    /// A workflow that already executed past this point before the patch existed
    /// takes the old path, and its existing checkpoints stay aligned because the
    /// marker only consumes a step slot on the new path.
    pub async fn patch(&self, name: &str) -> Result<bool> {
        self.refuse_inside_body("patch")?;
        poll_in_execution(&self.execution, "patch", async {
            let seq = self.current_step_id();
            let marker = format!("{PATCH_PREFIX}{name}");
            let patched = match self
                .provider
                .get_step_name(&self.workflow_id, seq)
                .await
                .map_err(|error| self.execution.record(error))?
            {
                // Not seen before: record the marker and take the new path. The
                // marker is a write, so a verification run stops here instead.
                None => {
                    self.refuse_live_work(seq, &marker)?;
                    self.provider
                        .record_patch(&self.workflow_id, seq, &marker)
                        .await
                        .map_err(|error| self.execution.record(error))?;
                    true
                }
                // Our own marker (a replay/recovery of a patched run): new path.
                Some(recorded) if recorded == marker => {
                    self.served_record(seq);
                    true
                }
                // A different step already occupies this slot (a pre-patch run): old path.
                Some(_) => false,
            };
            if patched {
                // The marker takes its own step slot, so new-path steps that follow
                // are numbered after it. Old-path runs don't consume it.
                self.next_seq();
            }
            Ok(patched)
        })
        .await
    }

    /// Remove a patch once every workflow that recorded it has finished migrating
    /// — the counterpart to [`patch`](Self::patch). Call it where the `patch`
    /// call used to be, then keep only the new code.
    ///
    /// For a run that recorded this patch, it consumes the marker's step slot so
    /// the following checkpoints still line up; for any other run it does
    /// nothing. Once no running workflow carries the marker, the call can be
    /// deleted entirely.
    pub async fn deprecate_patch(&self, name: &str) -> Result<()> {
        self.refuse_inside_body("deprecate_patch")?;
        poll_in_execution(&self.execution, "deprecate_patch", async {
            let seq = self.current_step_id();
            let marker = format!("{PATCH_PREFIX}{name}");
            if self
                .provider
                .get_step_name(&self.workflow_id, seq)
                .await
                .map_err(|error| self.execution.record(error))?
                .as_deref()
                == Some(marker.as_str())
            {
                // The marker's slot is consumed, not re-recorded: read-only on every
                // run, verification included.
                self.served_record(seq);
                self.next_seq();
            }
            Ok(())
        })
        .await
    }

    /// Start a **child workflow** from within this workflow and return a handle
    /// to it. Await its result with [`WorkflowHandle::result`].
    ///
    /// The child runs durably and independently of the parent. It is keyed to
    /// this call's step position: unless `opts.workflow_id` is set, it gets the
    /// deterministic id `{parent_id}-{seq}`, and the parent→child link is
    /// checkpointed. On replay the parent re-attaches to that child instead of
    /// creating another child for this call. The child's own workflow body can
    /// still run again during recovery.
    ///
    /// The child inherits this workflow's identity ([`AuthContext`]) field by
    /// field — each auth field set on `opts` overrides just that field — and
    /// records its `parent_workflow_id`. Pass
    /// `opts.queue` to route the child through a queue instead of running it inline.
    /// A queued target absent from the local registry requires an explicit
    /// nonempty `app_version`. If it matches this producer's version, the queue
    /// must be excluded with `listen_queues`; see [`enqueue_workflow`](Self::enqueue_workflow).
    /// An unregistered inline child returns [`Error::UnknownWorkflow`].
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result, WorkflowOptions};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// // Fan out durable children, then gather their results.
    /// let mut handles = Vec::new();
    /// for region in ["us", "eu", "ap"] {
    ///     let h = ctx
    ///         .start_workflow::<_, u64>("count_orders", region.to_string(), WorkflowOptions::default())
    ///         .await?;
    ///     handles.push(h);
    /// }
    /// let mut total = 0;
    /// for h in handles {
    ///     total += h.result().await?;
    /// }
    /// # let _ = total;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`Error::RecoveryRequired`] wrapping [`Error::UnknownWorkflow`] if an
    /// inline target is not registered on this engine (queued targets need not
    /// be); configuration refusals interrupt the execution rather than return to
    /// the body — see [`enqueue_workflow`](Self::enqueue_workflow).
    /// [`Error::UnexpectedStep`] if a replay finds a different child (or
    /// operation) recorded at this position.
    pub fn start_workflow<'a, I, O>(
        &'a self,
        name: &str,
        input: I,
        opts: WorkflowOptions,
    ) -> PendingStep<'a, WorkflowHandle<O>>
    where
        I: Serialize,
        O: Send + 'a,
    {
        self.start_workflow_impl(name, input, opts, "start_workflow")
    }

    /// Enqueue a child workflow by name, including one implemented in another
    /// process or language. No local workflow registration is required.
    ///
    /// The queue must be registered with the engine. `opts.queue` is overridden
    /// by `queue_name`. A remote target (not registered locally) requires an
    /// explicit nonempty [`WorkflowOptions::app_version`] naming its worker version.
    /// If that version differs from this producer's, the version gate prevents
    /// this producer from claiming the child. If it matches, exclude the queue
    /// from local dispatch with [`DurableEngine::listen_queues`](crate::DurableEngine::listen_queues).
    /// Unsafe same-version routing returns an application error before insertion.
    /// Locally registered targets use the engine version by default, just like
    /// `start_workflow`. Unversioned client rows route only to the latest
    /// registered application version, not to arbitrary worker versions.
    ///
    /// Like [`start_workflow`](Self::start_workflow), this consumes one durable
    /// position after input serialization succeeds, records the child link,
    /// inherits identity per field, and returns the original child on replay.
    /// Argument and registration errors return without a checkpoint. They still
    /// consume a position, matching 0.5.0; verification repeats these read-only
    /// checks. `Reject` deduplication and target conflicts are checkpointed:
    /// replay preserves a caught rejection even after its key is freed.
    /// Input serialization failures consume no position,
    /// preserving released 0.5.0 histories. An omitted or empty child ID derives from
    /// the parent ID and position. This is an enqueue operation, not a step body
    /// operation: call it directly from the workflow body.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result, WorkflowOptions};
    /// # async fn example(ctx: DurableContext) -> Result<()> {
    /// let child = ctx.enqueue_workflow::<_, String>(
    ///     "python-workers", "process_order", "order-123",
    ///     WorkflowOptions::default().app_version("python-worker-v1"),
    /// ).await?;
    /// let output = child.result().await?;
    /// # let _ = output;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// An application error for an empty queue or workflow name or invalid
    /// deduplication options; these depend only on the call and return to the
    /// body. [`Error::RecoveryRequired`] for refusals that depend on this
    /// process's configuration — an unregistered queue (wrapping
    /// [`Error::UnknownQueue`]), a missing or empty remote target version, or
    /// unsafe same-version routing: the execution is interrupted and the
    /// workflow stays pending until a correctly configured process recovers it.
    /// Neither is checkpointed.
    /// [`ErrorCode::WorkflowTargetConflict`] identifies an existing ID/key that
    /// belongs to a different workflow name, class, or configured instance.
    /// [`Error::QueueDeduplicated`] reports a conflicting key under `Reject`;
    /// the same scope and replay errors as `start_workflow` also apply.
    pub fn enqueue_workflow<'a, I, O>(
        &'a self,
        queue_name: &str,
        workflow_name: &str,
        input: I,
        mut opts: WorkflowOptions,
    ) -> PendingStep<'a, WorkflowHandle<O>>
    where
        I: Serialize,
        O: Send + 'a,
    {
        opts.queue = Some(queue_name.to_owned());
        self.start_workflow_impl(workflow_name, input, opts, "enqueue_workflow")
    }

    fn start_workflow_impl<'a, I, O>(
        &'a self,
        name: &str,
        input: I,
        mut opts: WorkflowOptions,
        operation: &'static str,
    ) -> PendingStep<'a, WorkflowHandle<O>>
    where
        I: Serialize,
        O: Send + 'a,
    {
        // Preserve released 0.5.0 positions: input serialization failures do
        // not consume a slot. Check scope first, before invoking user serde.
        if let Err(error) = self.refuse_inside_body(operation) {
            return PendingStep::failed(error);
        }
        let input_json = match serde_json::to_value(input) {
            Ok(value) => value,
            Err(error) => return PendingStep::failed(error.into()),
        };
        let position = claim!(self, operation);
        let name = name.to_owned();
        let seq = position.seq();
        PendingStep::new(position, async move {
            // Replay: re-attach to the child already started at this step. A
            // different workflow name recorded here means the parent is
            // non-deterministic — re-attaching would hand back the wrong child.
            if let Some((child_id, recorded)) = self
                .provider
                .check_child_workflow(&self.workflow_id, seq)
                .await
                .map_err(|error| self.execution.record(error))?
            {
                self.check_recorded(seq, &name, &recorded)?;
                return Ok(WorkflowHandle::polling(child_id, self.provider.clone()));
            }
            // Replay insert rejections before consulting today's configuration.
            if let Some(recorded) = self
                .provider
                .get_step_result(&self.workflow_id, seq)
                .await
                .map_err(|error| self.execution.record(error))?
            {
                self.check_recorded(seq, &name, &recorded.name)?;
                self.recorded_value::<Value>(recorded.outcome)?;
                return Err(Error::unexpected_step(
                    &self.workflow_id,
                    seq,
                    "child workflow",
                    "ordinary step",
                ));
            }
            // Keep 0.5.0 positions: serialization fails before claiming a slot;
            // other refusals consume a slot but write nothing. Validate before
            // the verification gate so verification observes the same outcome
            // without permitting any insertion. Configuration refusals interrupt
            // the execution; see `Runtime::validate_child_configuration`.
            self.runtime.validate_child_arguments(&name, &opts)?;
            self.runtime
                .validate_child_configuration(&name, &opts)
                .map_err(|error| self.execution.interrupt(error))?;
            self.refuse_live_work(seq, &name)?;
            if let Some(status) = self
                .execution
                .storage(self.provider.get_workflow_status(&self.workflow_id).await)?
            {
                if status.status == STATUS_CANCELLED {
                    return Err(Error::Cancelled(self.workflow_id.clone()));
                }
            }
            let outcome = async {
                let child_id = opts
                    .workflow_id
                    .clone()
                    // An explicit empty id means "assign one for me": fall through to the
                    // deterministic `{parent}-{seq}` so an empty id is never persisted.
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| format!("{}-{}", self.workflow_id, seq));
                opts.workflow_id = Some(child_id.clone());

                // The child inherits this workflow's identity **per field**: each auth
                // field set on `opts` overrides just that field, and every unset field
                // falls back to the parent's — so overriding only the assumed role still
                // carries the parent's user and roles (matching the reference SDKs).
                let child_auth = AuthContext {
                    authenticated_user: opts
                        .authenticated_user
                        .clone()
                        .or_else(|| self.auth.authenticated_user.clone()),
                    assumed_role: opts
                        .assumed_role
                        .clone()
                        .or_else(|| self.auth.assumed_role.clone()),
                    authenticated_roles: if opts.authenticated_roles.is_empty() {
                        self.auth.authenticated_roles.clone()
                    } else {
                        opts.authenticated_roles.clone()
                    },
                };

                self.runtime
                    .spawn_child(
                        &child_id,
                        &name,
                        input_json,
                        opts,
                        (&self.workflow_id, seq),
                        child_auth,
                    )
                    .await
            }
            .await;
            let child_id = match outcome {
                Ok(id) => id,
                Err(error) => {
                    let error = self.execution.record(error);
                    // Only semantic insert rejections are durable outcomes.
                    // Storage faults and execution-control errors pass through.
                    if !matches!(error, Error::QueueDeduplicated { .. } | Error::Portable(_))
                        || !matches!(
                            error.code(),
                            ErrorCode::QueueDeduplicated | ErrorCode::WorkflowTargetConflict
                        )
                    {
                        return Err(error);
                    }
                    return self
                        .record_failure::<String>(seq, &name, error, None)
                        .await
                        .map(|id| WorkflowHandle::polling(id, self.provider.clone()));
                }
            };
            Ok(WorkflowHandle::polling(child_id, self.provider.clone()))
        })
    }

    /// Run a durable step with the default policy (no retries).
    ///
    /// On the first execution, `f` runs and its result is checkpointed to the
    /// state backend. Once that checkpoint commits, later replays return its
    /// result without running `f` again. If an external side effect succeeds
    /// but the checkpoint does not commit, recovery can run `f` again; see the
    /// [at-least-once window](crate::durability#the-at-least-once-window).
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Error, Result};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let charge_id = ctx
    ///     .step("charge_card", || async {
    ///         // Any side effect: an HTTP call, an email, a write to another system.
    ///         Ok::<_, Error>("ch_123".to_string())
    ///     })
    ///     .await?;
    /// # let _ = charge_id;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// `f` is `FnOnce`: it is invoked at most once per call. For automatic
    /// retries, use [`step_with`](Self::step_with). Existing zero-argument
    /// closures continue to work. A closure that needs this step's claimed
    /// position can accept a [`StepCtx`] instead. Spell out the parameter type
    /// on an async closure so Rust can distinguish the two callback shapes:
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Error, Result, StepCtx};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let id = ctx.step("charge", |step: StepCtx| async move {
    ///     // `current_step_id()` on the outer context points to the *next*
    ///     // position. This id belongs to the body actually running here.
    ///     Ok::<_, Error>((step.workflow_id().to_owned(), step.step_id()))
    /// }).await?;
    /// # let _ = id;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the error `f` failed with — checkpointed, so a replay yields the
    /// same error without re-running `f`. [`Error::Cancelled`] naming this
    /// workflow is a control outcome: it stops without checkpointing this step,
    /// so an explicit resume can run it again. Cancellation of another workflow
    /// is checkpointed as this step's failure. Also [`Error::UnexpectedStep`]
    /// if a replay finds a different operation recorded at this step position.
    pub fn step<'a, T, F, Args>(&'a self, name: &str, f: F) -> PendingStep<'a, T>
    where
        T: Serialize + DeserializeOwned + Send + 'a,
        F: StepBody<Args, T> + 'a,
        F::Future: 'a,
    {
        let position = claim!(self, "step");
        let seq = position.seq();
        let span = self.op_span("step", name, seq);
        let name = name.to_owned();
        PendingStep::new(position, async move {
            let out = async {
                // Taken before the replay check, so a recorded duration spans
                // the whole call as the reference SDKs measure it.
                let started = chrono::Utc::now().timestamp_millis();
                if let Some(stored) = self.replay_or_guard::<T>(seq, &name).await? {
                    return Ok(stored);
                }
                match run_step_catching(
                    &name,
                    in_body(|| {
                        f.call(|| {
                            StepCtx::new(
                                Arc::from(self.workflow_id.as_str()),
                                seq,
                                0,
                                1,
                                self.provider.clone(),
                                self.execution.clone(),
                            )
                        })
                    }),
                )
                .await
                {
                    Ok(v) => self.checkpoint(seq, &name, v, Some(started)).await,
                    Err(e) if e.is_cancellation_for(&self.workflow_id) => Err(e),
                    Err(e) => self.record_failure(seq, &name, e, Some(started)).await,
                }
            }
            .instrument(span.clone())
            .await;
            span.record("otel.status_code", if out.is_ok() { "OK" } else { "ERROR" });
            out
        })
    }

    /// Run a durable step with an explicit retry [`StepOptions`] policy.
    ///
    /// If the closure errors, it is retried with exponential backoff up to
    /// `max_retries` times. Only the **final** outcome is checkpointed, so a
    /// replay never re-runs a step that previously succeeded. Before running a
    /// fresh (non-replayed) attempt, the workflow's status is checked: a
    /// `CANCELLED` workflow refuses to run the step and returns
    /// [`Error::Cancelled`].
    /// The closure may take a [`StepCtx`] by value to inspect its zero-based
    /// attempt and the total allowed attempts; its step id stays fixed. A
    /// zero-argument closure still works and does not construct this metadata.
    /// Annotate the parameter as `|step: StepCtx|` when opting in.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Error, Result, StepOptions};
    /// # async fn fetch_quote() -> Result<f64> { Ok(1.0) }
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let quote = ctx
    ///     .step_with(
    ///         StepOptions::new("fetch_quote").max_retries(5),
    ///         || async { fetch_quote().await },
    ///     )
    ///     .await?;
    /// # let _ = quote;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the **final** error once retries are exhausted (or immediately,
    /// if a [`retry_if`](StepOptions::retry_if) predicate rejects it) —
    /// checkpointed, so a replay yields the same error without re-running.
    /// [`Error::Cancelled`] for this workflow bypasses retry and checkpointing,
    /// allowing an explicit resume to run the unfinished step. Cancellation of
    /// another workflow is handled as a step failure. Also [`Error::UnexpectedStep`]
    /// on a divergent replay.
    pub fn step_with<'a, T, F, Args>(&'a self, opts: StepOptions, mut f: F) -> PendingStep<'a, T>
    where
        T: Serialize + DeserializeOwned + Send + 'a,
        F: RetryStepBody<Args, T> + 'a,
        F::Future: 'a,
    {
        let position = claim!(self, "step");
        let seq = position.seq();
        let span = self.op_span("step", &opts.name, seq);
        PendingStep::new(position, async move {
            let out = async {
                let started = chrono::Utc::now().timestamp_millis();
                if let Some(stored) = self.replay_or_guard::<T>(seq, &opts.name).await? {
                    return Ok(stored);
                }
                // Run with retries; only the final result/error is observed, then
                // checkpointed — a success as its output, a failure as its error.
                match self.run_with_retries(seq, &opts, &mut f).await {
                    Ok(v) => self.checkpoint(seq, &opts.name, v, Some(started)).await,
                    Err(e) if e.is_cancellation_for(&self.workflow_id) => Err(e),
                    Err(e) => self.record_failure(seq, &opts.name, e, Some(started)).await,
                }
            }
            .instrument(span.clone())
            .await;
            span.record("otel.status_code", if out.is_ok() { "OK" } else { "ERROR" });
            out
        })
    }

    /// Run a **transactional step**: the closure's SQL writes and this step's
    /// checkpoint commit in **one** database transaction, so the writes happen
    /// exactly once. On replay the recorded output is returned without
    /// re-running the body; on a body error the transaction rolls back (nothing
    /// the body wrote persists) and the step re-runs on replay, like an ordinary
    /// step. Requires a SQL backend (Postgres or SQLite); on the in-memory
    /// backend it returns an error.
    ///
    /// This is the default transactional step: the body stays portable across
    /// backends. When a step's types outgrow [`Param`](crate::Param) (`jsonb`,
    /// arrays, `uuid`, …) or it should reuse sqlx-typed helpers, switch that
    /// step to [`transaction_on`](Self::transaction_on) — see the
    /// [`transactions`](crate::transactions) guide's "Which transaction API?"
    /// table.
    ///
    /// The body receives a [`Tx`] and returns a boxed future — `Box::pin(async
    /// move { … })`, mirroring sqlx's own transaction closures. (Its sibling
    /// [`transaction_on`](Self::transaction_on) takes a plain `async |conn|`
    /// closure instead; this path cannot, because it hands the body to the
    /// provider through a `dyn` boundary, and stable Rust has no way to require
    /// that an async closure's future is `Send`. Use
    /// [`#[transaction]`](macro@crate::transaction) to skip the scaffolding.)
    /// SQL is written with `?` placeholders (rewritten to `$1, $2, …` for
    /// Postgres) and bound via [`params!`](crate::params):
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result, params};
    /// # async fn ex(ctx: DurableContext) -> Result<()> {
    /// let bal: i64 = ctx
    ///     .transaction("debit", |tx| Box::pin(async move {
    ///         tx.execute("UPDATE acct SET bal = bal - ? WHERE id = ?",
    ///                    &params![10_i64, 1_i64]).await?;
    ///         let row = tx.query_one("SELECT bal FROM acct WHERE id = ?",
    ///                                &params![1_i64]).await?;
    ///         Ok(row.get::<i64>("bal"))
    ///     }))
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn transaction<'a, T, F>(&'a self, name: &str, f: F) -> PendingStep<'a, T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: for<'t, 'c> Fn(&'t mut Tx<'c>) -> Pin<Box<dyn Future<Output = Result<T>> + Send + 't>>
            + Send
            + Sync
            + 'static,
    {
        self.transaction_with(TransactionOptions::new(name), f)
    }

    /// Like [`transaction`](Self::transaction) but with explicit
    /// [`TransactionOptions`] — isolation level and read-only.
    ///
    /// Under `RepeatableRead`/`Serializable` a serialization conflict restarts
    /// the whole transaction on a fresh one, so the body may run more than once;
    /// it must therefore be `Fn` (re-runnable). Capture `Copy` data freely;
    /// clone other captures inside the closure.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, IsolationLevel, Result, TransactionOptions, params};
    /// # async fn ex(ctx: DurableContext) -> Result<()> {
    /// let opts = TransactionOptions::new("transfer").isolation(IsolationLevel::Serializable);
    /// ctx.transaction_with::<(), _>(opts, |tx| Box::pin(async move {
    ///     tx.execute("UPDATE acct SET bal = bal - ? WHERE id = ?", &params![10_i64, 1_i64]).await?;
    ///     Ok(())
    /// })).await?;
    /// # Ok(()) }
    /// ```
    pub fn transaction_with<'a, T, F>(
        &'a self,
        opts: TransactionOptions,
        f: F,
    ) -> PendingStep<'a, T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        F: for<'t, 'c> Fn(&'t mut Tx<'c>) -> Pin<Box<dyn Future<Output = Result<T>> + Send + 't>>
            + Send
            + Sync
            + 'static,
    {
        // The nesting guard first, so a transaction opened inside a body reports
        // the same error as any other durable call made there. The flag below
        // cannot tell that case apart from a concurrent one: it is held for as
        // long as a transaction runs, and a body that is parked is still holding
        // it. What it uniquely catches is two transactions running at once in
        // one workflow, which the guard cannot see, because a task-local scope
        // is not set while a body is between polls.
        let position = claim!(self, "transaction");
        let seq = position.seq();
        let span = self.op_span("transaction", &opts.name, seq);
        PendingStep::new(position, async move {
            let out = async {
                // A transaction's own replay check runs inside the provider, in
                // the database transaction it is about to open — too late for a
                // verification run, which must not open one. Consult the record
                // here first: a recorded outcome is served, and nothing recorded
                // at this position stops the run before the body can execute.
                let started = chrono::Utc::now().timestamp_millis();
                if self.verifying() {
                    if let Some(stored) = self.replay_or_guard::<T>(seq, &opts.name).await? {
                        return Ok(stored);
                    }
                }
                let _guard = self.begin_transaction()?;
                // Separate the call from the `async move`: `f(tx)` borrows `f`
                // and yields a future that we move in, so the wrapper stays `Fn`
                // (re-runnable).
                let execution = self.execution.clone();
                let body: TxBody = Box::new(move |tx| {
                    // Entered here rather than inside the `async move`: `f`'s
                    // own work happens at this call, and it is part of the body
                    // too.
                    let running = in_body(|| f(tx));
                    let execution = execution.clone();
                    Box::pin(async move {
                        let out = running.await.map_err(|error| execution.body_error(error))?;
                        serde_json::to_value(out).map_err(Error::OutputSerialization)
                    })
                });
                let result = self
                    .provider
                    .run_transaction_step(&self.workflow_id, seq, started, &opts, body)
                    .await;
                match result {
                    Ok(value) => self.recorded_value(StepOutcome::Output(value)),
                    Err(error) if !crate::execution::is_storage_failure(&error) => Err(error),
                    Err(error) => {
                        // The provider API returns both recorded body errors and
                        // storage failures as Err. Only a durable row establishes
                        // an outcome; it also resolves a lost commit response.
                        let recorded = self
                            .execution
                            .storage(self.provider.get_step_result(&self.workflow_id, seq).await)?;
                        if let Some(recorded) = recorded {
                            self.check_recorded(seq, &opts.name, &recorded.name)?;
                            self.recorded_value(recorded.outcome)
                        } else {
                            Err(self.execution.record(error))
                        }
                    }
                }
            }
            .instrument(span.clone())
            .await;
            span.record("otel.status_code", if out.is_ok() { "OK" } else { "ERROR" });
            out
        })
    }

    /// Run a durable transaction with a native SQL connection.
    ///
    /// [`transaction`](Self::transaction) commits the body's SQL and the step
    /// checkpoint together — but only in the *system* database. This runs the
    /// body against your own database through a
    /// [`PgDataSource`](crate::PgDataSource) or
    /// [`SqliteDataSource`](crate::SqliteDataSource), keeping the same
    /// exactly-once guarantee with a two-commit protocol: the body's writes
    /// and a `transaction_completion` witness row commit atomically on the
    /// application database, then the ordinary checkpoint is written to the
    /// system database. Recovery replays in layers — checkpoint first, then
    /// the completion row (a crash between the two commits) — and re-runs the
    /// body only when neither exists.
    ///
    /// The body receives the backend's **native `sqlx` connection**
    /// (`&mut sqlx::PgConnection` / `&mut sqlx::SqliteConnection`), so
    /// existing queries, `sqlx` macros, and data-access helpers work
    /// unchanged. durare owns the transaction: there is no commit method on a
    /// plain connection, and on Postgres a raw `COMMIT`/`ROLLBACK` statement
    /// smuggled through SQL is detected and fails the step.
    ///
    /// The body is an **async closure** — `async |conn| { … }`, with no
    /// `Box::pin` scaffolding (unlike [`transaction`](Self::transaction),
    /// which hands its body through a `dyn` boundary that stable Rust cannot
    /// combine with async closures). It must be re-runnable (`AsyncFn`, not
    /// `AsyncFnOnce`): a serialization conflict or deadlock restarts it on a
    /// fresh transaction, so write `async move |conn|` and clone anything the
    /// body consumes rather than moving it out of a capture.
    ///
    /// The call claims its checkpoint position immediately, before its future
    /// is polled, just like [`step`](Self::step). Construct calls in a repeatable
    /// order; awaiting them in another order does not change their positions.
    /// Dropping an unpolled call still spends its position but does no database
    /// work. Scope violations are refused at construction without taking a
    /// position, and the execution scope is checked again on every poll.
    /// Constructing several calls is allowed, but native transactions within
    /// one workflow must be awaited sequentially: overlapping execution is
    /// refused by the transaction guard.
    ///
    /// If your application tables live **in the system database**, get the
    /// data source from the provider instead —
    /// `PostgresProvider::system_datasource` /
    /// `SqliteProvider::system_datasource`. Sameness is then known by
    /// construction, and this call takes a **single-commit fast path**: the
    /// body's writes and the checkpoint commit in one transaction (no witness
    /// row, no crash window) while the body keeps the native connection —
    /// unlike [`transaction`](Self::transaction), whose
    /// [`Param`](crate::Param) bindings cover only a small portable type set.
    /// A system data source is bound to the provider that minted it; used
    /// under a different engine it is rejected rather than misrouting its
    /// checkpoint.
    ///
    /// # The data source is part of the workflow's contract
    ///
    /// Which database `ds` points at is invisible to the engine — it cannot
    /// tell a right database from a wrong one, and running against the wrong
    /// one **succeeds silently**. Two rules keep that from biting:
    ///
    /// - **Derive `ds` from the workflow's input**, deterministically (e.g.
    ///   look the tenant up in a map keyed by an input field) — never from
    ///   ambient state that can disagree with the input, and never captured
    ///   once at registration for all runs.
    /// - **Keep the wiring stable across executions**, exactly like the
    ///   workflow's code: recovery looks for the witness row in whatever
    ///   database `ds` points at *now*, so repointing it while runs are
    ///   in flight (e.g. migrating a tenant's data mid-run) strands the
    ///   witness and re-runs the body. Drain in-flight workflows before
    ///   moving a database, or move the `transaction_completion` table with
    ///   the data.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, PgDataSource, Result};
    /// # async fn ex(ctx: DurableContext, ds: PgDataSource) -> Result<()> {
    /// let total: i64 = ctx
    ///     .transaction_on(&ds, "record-order", async |conn| {
    ///         sqlx::query("INSERT INTO orders(item) VALUES ($1)")
    ///             .bind("widget")
    ///             .execute(&mut *conn)
    ///             .await?;
    ///         let n = sqlx::query_scalar("SELECT count(*) FROM orders")
    ///             .fetch_one(&mut *conn)
    ///             .await?;
    ///         Ok(n)
    ///     })
    ///     .await?;
    /// # let _ = total;
    /// # Ok(()) }
    /// ```
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    #[must_use = "await this durable call to run it or observe a construction error"]
    pub fn transaction_on<'ctx, 'ds, DS, T, F>(
        &'ctx self,
        ds: &'ds DS,
        name: &str,
        f: F,
    ) -> impl Future<Output = Result<T>> + use<'ctx, 'ds, DS, T, F>
    where
        DS: crate::datasource::DataSource,
        T: Serialize + DeserializeOwned + 'static,
        F: AsyncFn(&mut DS::Conn) -> Result<T> + Send + Sync,
    {
        self.transaction_on_with(ds, TransactionOptions::new(name), f)
    }

    /// Like [`transaction_on`](Self::transaction_on) but with explicit
    /// [`TransactionOptions`] — isolation level (advisory on SQLite),
    /// read-only, and the application-error retry policy. Conflicts and
    /// transient database errors are retried on a fresh transaction
    /// regardless, without consuming the `max_retries` budget; once that
    /// budget is exhausted the failure is recorded in **both** databases, so a
    /// replay returns the same error without re-running the body.
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    #[must_use = "await this durable call to run it or observe a construction error"]
    pub fn transaction_on_with<'ctx, 'ds, DS, T, F>(
        &'ctx self,
        ds: &'ds DS,
        opts: TransactionOptions,
        f: F,
    ) -> impl Future<Output = Result<T>> + use<'ctx, 'ds, DS, T, F>
    where
        DS: crate::datasource::DataSource,
        T: Serialize + DeserializeOwned + 'static,
        F: AsyncFn(&mut DS::Conn) -> Result<T> + Send + Sync,
    {
        let position = self.claim_position("transaction");
        // Keep the concrete future: boxing into PendingStep would require a
        // Send bound on AsyncFn's returned future that stable Rust cannot name.
        // Its Send implementation is instead inferred for each callback, as
        // with an async fn. Only identity is eager; database work stays lazy.
        async move {
            let position = position?;
            let seq = position.seq();
            poll_in_execution(&position.execution, "transaction", async {
                let _guard = self.begin_transaction()?;

                let span = self.op_span("transaction", &opts.name, seq);
                let out = self
                    .run_datasource_transaction(ds, &opts, &f, seq)
                    .instrument(span.clone())
                    .await;
                span.record("otel.status_code", if out.is_ok() { "OK" } else { "ERROR" });
                out
            })
            .await
        }
    }

    /// The two-commit protocol behind [`transaction_on`](Self::transaction_on):
    /// layered replay, then fresh execution under the same two-loop retry
    /// structure as the single-database transactional step.
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    async fn run_datasource_transaction<DS, T, F>(
        &self,
        ds: &DS,
        opts: &TransactionOptions,
        f: &F,
        seq: i32,
    ) -> Result<T>
    where
        DS: crate::datasource::DataSource,
        T: Serialize + DeserializeOwned + 'static,
        F: AsyncFn(&mut DS::Conn) -> Result<T> + Send + Sync,
    {
        let started = chrono::Utc::now().timestamp_millis();
        // Layer 1: the system-database checkpoint — a completed run.
        if let Some(stored) = self.replay_or_guard::<T>(seq, &opts.name).await? {
            return Ok(stored);
        }
        let ser = self.provider.serializer();

        // A system data source runs on the system database's own pool, so one
        // commit can cover the body's writes and the checkpoint — no witness
        // row, no crash window, no layer 2. But only under the engine whose
        // provider minted it: the fast path writes the checkpoint through the
        // data source's pool, which is only this workflow's system database if
        // the identities match. A mismatch is a wiring bug — fail loudly
        // rather than splitting the checkpoint from the status row.
        //
        // This check deliberately sits AFTER the layer-1 replay above: a step
        // that already completed replays from its checkpoint even when the
        // wiring is now foreign, so recovering finished work is never hostage
        // to a configuration change — only a fresh execution is rejected. Do
        // not hoist the (cheaper) match above the replay read.
        match ds.kind() {
            crate::datasource::DataSourceKind::System(identity)
                if self
                    .provider
                    .provider_identity()
                    .is_some_and(|own| identity.matches(own)) =>
            {
                return self
                    .run_system_datasource_transaction(ds, opts, f, seq, &ser, started)
                    .await;
            }
            crate::datasource::DataSourceKind::System(_) => {
                return Err(Error::app(
                    "this system data source was minted by a different provider than the \
                     one this workflow runs on; use system_datasource() from this \
                     engine's own provider (or an external data source)",
                ));
            }
            crate::datasource::DataSourceKind::External => {}
        }

        // Layer 2: a completion row without a checkpoint — the application
        // transaction committed but the run crashed before the system commit.
        // Replay the stored outcome without re-running the body.
        if let Some(row) = self
            .execution
            .storage(ds.fetch_completion(&self.workflow_id, seq).await)?
        {
            return self
                .replay_completion_row(seq, &opts.name, row, started)
                .await;
        }

        // OUTER loop: the user-facing retry policy for application errors,
        // mirroring the single-database transactional step. Conflicts are
        // handled by the inner loop and don't count against this budget.
        let mut user_attempt: u32 = 0;
        let body_err = loop {
            // INNER loop: one committed attempt, or an application error
            // surfaced to the outer loop. A serialization/deadlock conflict or
            // transient DB error rolls back and retries on a fresh transaction
            // — unbounded (until it clears or the workflow is cancelled).
            let mut conflict_attempt: u32 = 0;
            let outcome = loop {
                match self.datasource_attempt(ds, opts, f, seq, &ser).await {
                    Ok(DsAttempt::Committed(value)) => break Ok(value),
                    Ok(DsAttempt::BodyFailed(error)) => break Err(error),
                    // Another execution committed this step first. An identical
                    // stored row is a replay/retry of this same logical write —
                    // converge on it. A divergent one is a live rival execution:
                    // stop, and let the engine adopt the recorded workflow
                    // outcome rather than doubling every remaining step.
                    Ok(DsAttempt::AlreadyCompleted { value }) => {
                        let row = ds
                            .fetch_completion(&self.workflow_id, seq)
                            .await
                            .map_err(|error| self.execution.record(error))?
                            .ok_or_else(|| {
                                self.execution.interrupt(Error::app(
                                    "transaction_completion row vanished after a duplicate insert",
                                ))
                            })?;
                        if !self
                            .execution
                            .storage(completion_row_matches(&ser, &row, &value))?
                        {
                            return Err(Error::WorkflowConflict(self.workflow_id.clone()));
                        }
                        return self
                            .replay_completion_row(seq, &opts.name, row, started)
                            .await;
                    }
                    Err(e) if e.should_retry_live_transaction() => {
                        self.datasource_conflict_wait(conflict_attempt).await?;
                        conflict_attempt = conflict_attempt.saturating_add(1);
                    }
                    Err(e) => return Err(self.execution.record(e)),
                }
            };
            match outcome {
                Ok(value) => {
                    // Second commit: checkpoint into the system database. The
                    // application transaction is already durable, so a racing
                    // writer's canonical outcome wins if there is one.
                    let stored = self
                        .provider
                        .record_step_result(
                            &self.workflow_id,
                            seq,
                            &opts.name,
                            value,
                            None,
                            Some(started),
                            Some(self.runtime.executor_id()),
                        )
                        .await
                        .map_err(|error| self.execution.record(error))?;
                    return self.recorded_value(stored);
                }
                Err(e) if opts.should_user_retry(&e, user_attempt) => {
                    let delay = opts.user_retry_backoff(user_attempt);
                    tracing::warn!(
                        step = %opts.name,
                        attempt = user_attempt + 1,
                        error = %e,
                        "transaction failed; retrying after backoff"
                    );
                    tokio::time::sleep(delay).await;
                    user_attempt += 1;
                }
                Err(e) => break e,
            }
        };

        // Mirror the permanent failure into the application database (the
        // body's transaction rolled back, so this is a standalone insert),
        // written before the system-database record to keep the
        // layer-1-then-layer-2 recovery order. Best-effort: the system
        // database remains the source of truth.
        let encoded = crate::serialize::encode_error(&ser, &body_err)
            .map_err(|error| self.execution.record(error))?;
        if let Err(mirror_err) = ds
            .insert_failure(&self.workflow_id, seq, &encoded, ser.name())
            .await
        {
            tracing::warn!(
                step = %opts.name,
                error = %mirror_err,
                "failed to mirror the transaction failure into the application database"
            );
        }
        self.record_failure(seq, &opts.name, body_err, Some(started))
            .await
    }

    /// One fresh application-database attempt: begin, run the body, write the
    /// completion row, commit — all atomic. Begins a fresh transaction on
    /// every call so a closed/aborted one never leaks into a retry.
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    async fn datasource_attempt<DS, T, F>(
        &self,
        ds: &DS,
        opts: &TransactionOptions,
        f: &F,
        seq: i32,
        ser: &crate::serialize::Serializer,
    ) -> Result<DsAttempt>
    where
        DS: crate::datasource::DataSource,
        T: Serialize + DeserializeOwned + 'static,
        F: AsyncFn(&mut DS::Conn) -> Result<T> + Send + Sync,
    {
        let mut tx = ds.begin(opts.isolation, opts.read_only).await?;
        let fingerprint = ds.tx_fingerprint(&mut *tx).await?;
        match in_body(|| f(&mut *tx))
            .await
            .map_err(|error| self.execution.body_error(error))
        {
            Ok(v) => {
                let value = match serde_json::to_value(v) {
                    Ok(value) => value,
                    Err(error) => {
                        ds.rollback(tx).await?;
                        return Ok(DsAttempt::BodyFailed(Error::OutputSerialization(error)));
                    }
                };
                // A body that ended our transaction via raw SQL would make the
                // completion row commit separately from the writes it
                // witnesses — detect and refuse instead of breaking atomicity.
                if let Some(expected) = &fingerprint {
                    if ds.tx_fingerprint(&mut *tx).await?.as_ref() != Some(expected) {
                        ds.rollback(tx).await?;
                        return Ok(DsAttempt::BodyFailed(Error::app(TX_TERMINATED_MSG)));
                    }
                }
                // A read-only body writes nothing, so there is nothing for
                // the witness row to witness — and Postgres rejects any write
                // inside a read-only transaction. Commit the read; the caller
                // checkpoints to the system database ordinary-step-style
                // (at-least-once is harmless for a pure read).
                if opts.read_only {
                    ds.commit(tx).await?;
                    return Ok(DsAttempt::Committed(value));
                }
                let encoded = ser.encode(&value)?;
                if !ds
                    .insert_completion(
                        &mut *tx,
                        &self.workflow_id,
                        seq,
                        Some(&encoded),
                        None,
                        ser.name(),
                    )
                    .await?
                {
                    // The competing commit, not this cleanup response, decides
                    // the outcome. Dropping the consumed transaction cannot
                    // commit our writes. The caller must read the winner's row.
                    if let Err(error) = ds.rollback(tx).await {
                        tracing::warn!(%error, "rollback after duplicate checkpoint failed; reading the committed outcome");
                    }
                    return Ok(DsAttempt::AlreadyCompleted { value });
                }
                ds.commit(tx).await?;
                Ok(DsAttempt::Committed(value))
            }
            Err(e) => {
                ds.rollback(tx).await?;
                if e.should_retry_live_transaction() {
                    Err(e)
                } else {
                    Ok(DsAttempt::BodyFailed(e))
                }
            }
        }
    }

    /// The single-commit fast path behind [`transaction_on`](Self::transaction_on)
    /// for a **system** data source (one built by a provider's
    /// `system_datasource`): the pool is the system database's own, so the
    /// step checkpoint commits inside the body's transaction — same guarantee
    /// as [`transaction`](Self::transaction), no witness row, no crash window.
    /// Same two-loop retry structure as the two-commit path.
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    async fn run_system_datasource_transaction<DS, T, F>(
        &self,
        ds: &DS,
        opts: &TransactionOptions,
        f: &F,
        seq: i32,
        ser: &crate::serialize::Serializer,
        started: i64,
    ) -> Result<T>
    where
        DS: crate::datasource::DataSource,
        T: Serialize + DeserializeOwned + 'static,
        F: AsyncFn(&mut DS::Conn) -> Result<T> + Send + Sync,
    {
        let mut user_attempt: u32 = 0;
        let body_err = loop {
            let mut conflict_attempt: u32 = 0;
            let outcome = loop {
                match self
                    .system_datasource_attempt(ds, opts, f, seq, ser, started)
                    .await
                {
                    Ok(DsAttempt::Committed(value)) => break Ok(value),
                    Ok(DsAttempt::BodyFailed(error)) => break Err(error),
                    // Another execution checkpointed this step first. An
                    // identical recorded output is a replay/retry of this same
                    // logical write — converge on it. Anything else is a live
                    // rival execution: stop, and let the engine adopt the
                    // recorded workflow outcome rather than doubling every
                    // remaining step.
                    Ok(DsAttempt::AlreadyCompleted { value }) => {
                        let rec = self
                            .provider
                            .get_step_result(&self.workflow_id, seq)
                            .await
                            .map_err(|error| self.execution.record(error))?
                            .ok_or_else(|| {
                                self.execution.interrupt(Error::app(
                                    "checkpoint row vanished after a duplicate insert",
                                ))
                            })?;
                        self.check_recorded(seq, &opts.name, &rec.name)?;
                        if !matches!(&rec.outcome, StepOutcome::Output(stored) if *stored == value)
                        {
                            return Err(Error::WorkflowConflict(self.workflow_id.clone()));
                        }
                        tracing::Span::current().record("dbos.step.replayed", true);
                        return self.recorded_value(StepOutcome::Output(value));
                    }
                    Err(e) if e.should_retry_live_transaction() => {
                        self.datasource_conflict_wait(conflict_attempt).await?;
                        conflict_attempt = conflict_attempt.saturating_add(1);
                    }
                    Err(e) => return Err(self.execution.record(e)),
                }
            };
            match outcome {
                Ok(value) => {
                    // The read-only fast path skipped the in-transaction
                    // checkpoint (a read-only transaction cannot write one);
                    // record it now, ordinary-step-style — the canonical
                    // stored outcome wins if a rival got there first.
                    if opts.read_only {
                        let stored = self
                            .provider
                            .record_step_result(
                                &self.workflow_id,
                                seq,
                                &opts.name,
                                value,
                                None,
                                Some(started),
                                Some(self.runtime.executor_id()),
                            )
                            .await
                            .map_err(|error| self.execution.record(error))?;
                        return self.recorded_value(stored);
                    }
                    return self.recorded_value(StepOutcome::Output(value));
                }
                Err(e) if opts.should_user_retry(&e, user_attempt) => {
                    let delay = opts.user_retry_backoff(user_attempt);
                    tracing::warn!(
                        step = %opts.name,
                        attempt = user_attempt + 1,
                        error = %e,
                        "transaction failed; retrying after backoff"
                    );
                    tokio::time::sleep(delay).await;
                    user_attempt += 1;
                }
                Err(e) => break e,
            }
        };
        // No witness table on the fast path: the failure is recorded in the
        // system database only, like the single-database transactional step.
        self.record_failure(seq, &opts.name, body_err, Some(started))
            .await
    }

    /// One fast-path attempt: begin on the system pool, run the body, insert
    /// the `operation_outputs` checkpoint in the same transaction, commit.
    /// `AlreadyCompleted` means another execution checkpointed this step
    /// first: this attempt rolled back — its writes discarded — and the
    /// caller replays the canonical outcome.
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    async fn system_datasource_attempt<DS, T, F>(
        &self,
        ds: &DS,
        opts: &TransactionOptions,
        f: &F,
        seq: i32,
        ser: &crate::serialize::Serializer,
        started: i64,
    ) -> Result<DsAttempt>
    where
        DS: crate::datasource::DataSource,
        T: Serialize + DeserializeOwned + 'static,
        F: AsyncFn(&mut DS::Conn) -> Result<T> + Send + Sync,
    {
        let mut tx = ds.begin(opts.isolation, opts.read_only).await?;
        let fingerprint = ds.tx_fingerprint(&mut *tx).await?;
        match in_body(|| f(&mut *tx))
            .await
            .map_err(|error| self.execution.body_error(error))
        {
            Ok(v) => {
                let value = match serde_json::to_value(v) {
                    Ok(value) => value,
                    Err(error) => {
                        ds.rollback(tx).await?;
                        return Ok(DsAttempt::BodyFailed(Error::OutputSerialization(error)));
                    }
                };
                // Ending our transaction via raw SQL would split the writes
                // from their checkpoint — detect and refuse.
                if let Some(expected) = &fingerprint {
                    if ds.tx_fingerprint(&mut *tx).await?.as_ref() != Some(expected) {
                        ds.rollback(tx).await?;
                        return Ok(DsAttempt::BodyFailed(Error::app(TX_TERMINATED_MSG)));
                    }
                }
                // A read-only body has no writes to make atomic with the
                // checkpoint — and Postgres rejects the insert in a read-only
                // transaction. Commit the read; the caller checkpoints
                // afterwards, ordinary-step-style.
                if opts.read_only {
                    ds.commit(tx).await?;
                    return Ok(DsAttempt::Committed(value));
                }
                let encoded = ser.encode(&value)?;
                if !ds
                    .insert_checkpoint(
                        &mut *tx,
                        &self.workflow_id,
                        seq,
                        &opts.name,
                        &encoded,
                        ser.name(),
                        started,
                    )
                    .await?
                {
                    // Another execution already checkpointed this step. Roll
                    // back — discarding this attempt's writes keeps the step
                    // exactly-once even under duplicate execution — and let
                    // the caller classify the stored row.
                    // The competing commit, not this cleanup response, decides
                    // the outcome. Dropping the consumed transaction cannot
                    // commit our writes. The caller must read the winner's row.
                    if let Err(error) = ds.rollback(tx).await {
                        tracing::warn!(%error, "rollback after duplicate checkpoint failed; reading the committed outcome");
                    }
                    return Ok(DsAttempt::AlreadyCompleted { value });
                }
                ds.commit(tx).await?;
                Ok(DsAttempt::Committed(value))
            }
            Err(e) => {
                ds.rollback(tx).await?;
                if e.should_retry_live_transaction() {
                    Err(e)
                } else {
                    Ok(DsAttempt::BodyFailed(e))
                }
            }
        }
    }

    /// Replay a layer-2 completion row: backfill the system-database
    /// checkpoint from it, then surface the stored outcome — the recorded
    /// output, or the recorded failure as its reconstructed error.
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    async fn replay_completion_row<T: DeserializeOwned>(
        &self,
        seq: i32,
        name: &str,
        row: crate::datasource::CompletionRow,
        started: i64,
    ) -> Result<T> {
        tracing::Span::current().record("dbos.step.replayed", true);
        if let Some(err_text) = row.error.as_deref() {
            let (message, info) =
                crate::serialize::decode_error(row.serialization.as_deref(), err_text);
            let error = self
                .execution
                .storage(crate::recorded_error::try_from_parts(message, info))?;
            let encoded = crate::serialize::encode_error(&self.provider.serializer(), &error)
                .map_err(|error| self.execution.record(error))?;
            let stored = self
                .provider
                .record_step_result(
                    &self.workflow_id,
                    seq,
                    name,
                    Value::Null,
                    Some(&encoded),
                    Some(started),
                    Some(self.runtime.executor_id()),
                )
                .await
                .map_err(|error| self.execution.record(error))?;
            return self.recorded_value(stored);
        }
        let output = row.output.as_deref().ok_or_else(|| {
            self.execution.interrupt(Error::app(
                "transaction completion row has neither output nor error",
            ))
        })?;
        let ser = self.provider.serializer();
        let value = self.execution.storage(crate::serialize::decode(
            &ser,
            row.serialization.as_deref(),
            output,
        ))?;
        let stored = self
            .provider
            .record_step_result(
                &self.workflow_id,
                seq,
                name,
                value,
                None,
                Some(started),
                Some(self.runtime.executor_id()),
            )
            .await
            .map_err(|error| self.execution.record(error))?;
        self.recorded_value(stored)
    }

    /// Back off after an application-database conflict, bailing out if the
    /// workflow has been cancelled — so a transaction stuck on contention or a
    /// transient outage keeps retrying until it clears or the workflow is
    /// actually cancelled.
    #[cfg(any(feature = "postgres", feature = "sqlite"))]
    async fn datasource_conflict_wait(&self, attempt: u32) -> Result<()> {
        if let Some(status) = self
            .execution
            .storage(self.provider.get_workflow_status(&self.workflow_id).await)?
        {
            if status.status == STATUS_CANCELLED {
                return Err(Error::Cancelled(self.workflow_id.clone()));
            }
        }
        let ms = (1u64 << attempt.min(10)).min(1000);
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        Ok(())
    }

    /// Race several async `branches` and return the `(index, value)` of the first
    /// to complete — a **durable** select.
    ///
    /// The winning index and value are recorded as a single step, so a replay
    /// returns the same winner without re-running anything. On a tie the lowest
    /// index wins.
    ///
    /// The branches are **plain async work**: a branch is a durable body, so a
    /// durable operation created in one is refused with
    /// [`Error::NestedDurableCall`] and one built outside and awaited in one with
    /// [`Error::DurableCallCrossedBody`]. On a replay the branches are not polled
    /// at all — the recorded winner is returned — so a durable call inside a
    /// branch would claim a position on the first run that no replay claims
    /// again, and every later operation would shift onto it. Race the plain work
    /// here and put the durable operations around the race; for a race between
    /// recorded operations, give each branch a child workflow.
    ///
    /// This is a step whose body is a race, and the step contract applies to it
    /// in full. The winner's own side effect is [at-least-once]: if the process
    /// stops after a branch completed but before this operation's row commits,
    /// the whole race runs again on recovery and a different branch may win.
    /// Losing branches are dropped, which cancels their futures but does not
    /// undo whatever they did before that, and does not stop tasks they spawned.
    ///
    /// [at-least-once]: crate::durability#the-at-least-once-window
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # async fn fetch_primary() -> String { String::new() }
    /// # async fn fetch_fallback() -> String { String::new() }
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let (winner, value) = ctx
    ///     .select(vec![
    ///         Box::pin(async { fetch_primary().await }),
    ///         Box::pin(async { fetch_fallback().await }),
    ///     ])
    ///     .await?;
    /// # let _ = (winner, value);
    /// # Ok(())
    /// # }
    /// ```
    pub fn select<'a, T>(
        &'a self,
        mut branches: Vec<Pin<Box<dyn Future<Output = T> + Send + 'a>>>,
    ) -> PendingStep<'a, (usize, T)>
    where
        T: Serialize + DeserializeOwned + Send + 'a,
    {
        // Refused before the position is claimed, so a race that cannot run
        // moves no counter and the calls around it keep their positions.
        if branches.is_empty() {
            return PendingStep::failed(Error::app("select requires at least one branch"));
        }
        let position = claim!(self, "select");
        let seq = position.seq();
        PendingStep::new(position, async move {
            let started = chrono::Utc::now().timestamp_millis();
            if let Some(stored) = self
                .replay_or_guard::<(usize, T)>(seq, "DBOS.select")
                .await?
            {
                return Ok(stored);
            }

            // Poll the branches in index order on this one task; the first ready wins
            // (lowest index on a tie). The losers are dropped — and so cancelled —
            // when `branches` goes out of scope.
            let race = poll_fn(|cx| {
                for (i, branch) in branches.iter_mut().enumerate() {
                    if let Poll::Ready(value) = branch.as_mut().poll(cx) {
                        return Poll::Ready((i, value));
                    }
                }
                Poll::Pending
            });
            let (index, value) = in_body(|| race).await;

            self.checkpoint(seq, "DBOS.select", (index, value), Some(started))
                .await
        })
    }

    /// Consult the record at `seq` for the operation `expected`, now executing:
    /// the one gate every durable call passes through before doing work.
    /// `Ok(Some(v))` means "return `v`"; `Ok(None)` means "nothing recorded,
    /// proceed". A replay that finds a *different* operation recorded at this
    /// position fails with [`Error::UnexpectedStep`] — the workflow is
    /// non-deterministic, and the stored checkpoint would be the wrong step's
    /// result — and a verification run stops at the first position with nothing
    /// recorded ([`refuse_live_work`](Self::refuse_live_work)).
    async fn serve_recorded<T: DeserializeOwned>(
        &self,
        seq: i32,
        expected: &str,
    ) -> Result<Option<T>> {
        if let Some(rec) = self
            .provider
            .get_step_result(&self.workflow_id, seq)
            .await
            .map_err(|error| self.execution.record(error))?
        {
            self.check_recorded(seq, expected, &rec.name)?;
            // Mark the enclosing operation span; a no-op for callers without
            // one (the field is not declared on any other span).
            tracing::Span::current().record("dbos.step.replayed", true);
            // A recorded failure replays as its error, so a failed step is not
            // re-run (and a non-deterministic step cannot succeed on replay).
            return Ok(Some(self.recorded_value(rec.outcome)?));
        }
        // Nothing recorded here: a live run proceeds from this position, a
        // verification run stops at it.
        self.refuse_live_work(seq, expected)?;
        Ok(None)
    }

    /// Shared step preamble: [`serve_recorded`](Self::serve_recorded), then
    /// refuse to start fresh work on a `CANCELLED` workflow. `Ok(Some(v))` means
    /// "return `v`"; `Ok(None)` means "proceed to run the closure".
    async fn replay_or_guard<T: DeserializeOwned>(
        &self,
        seq: i32,
        expected: &str,
    ) -> Result<Option<T>> {
        if let Some(stored) = self.serve_recorded(seq, expected).await? {
            return Ok(Some(stored));
        }
        if let Some(status) = self
            .execution
            .storage(self.provider.get_workflow_status(&self.workflow_id).await)?
        {
            if status.status == STATUS_CANCELLED {
                return Err(Error::Cancelled(self.workflow_id.clone()));
            }
        }
        Ok(None)
    }

    fn recorded_value<T: DeserializeOwned>(&self, outcome: StepOutcome) -> Result<T> {
        match outcome {
            // Converting an already-recorded JSON value to the user's type is
            // an ordinary, repeatable API error, not failure to read storage.
            StepOutcome::Output(value) => serde_json::from_value(value).map_err(Error::from),
            StepOutcome::Failure { message, info } => {
                let error = self
                    .execution
                    .storage(crate::recorded_error::try_from_parts(message, info))?;
                Err(error)
            }
        }
    }

    /// Persist one step outcome and return the provider's canonical result.
    /// A concurrent writer may have committed a different result first.
    async fn write_step_outcome<T: DeserializeOwned>(
        &self,
        seq: i32,
        name: &str,
        value: Value,
        encoded_error: Option<&str>,
        started_at_ms: Option<i64>,
        completed_at_ms: Option<i64>,
    ) -> Result<T> {
        let outcome = self
            .provider
            .record_timed_step_result(
                &self.workflow_id,
                seq,
                name,
                value,
                encoded_error,
                started_at_ms,
                completed_at_ms,
                Some(self.runtime.executor_id()),
            )
            .await
            .map_err(|error| self.execution.record(error))?;
        self.recorded_value(outcome)
    }

    /// Durably record a successful `result` under `(workflow_id, seq)` and return
    /// the canonical stored value (a racing writer's outcome wins if there is one
    /// — including a recorded failure, which is then surfaced as an error).
    /// `started_at_ms` is when the step's work began, for duration introspection.
    async fn checkpoint<T: Serialize + DeserializeOwned>(
        &self,
        seq: i32,
        name: &str,
        result: T,
        started_at_ms: Option<i64>,
    ) -> Result<T> {
        self.checkpoint_timed(seq, name, result, started_at_ms, None)
            .await
    }

    /// [`checkpoint`](Self::checkpoint) with the completion instant given: a
    /// durable timer records its wake instant there, so the row spans the wait.
    async fn checkpoint_timed<T: Serialize + DeserializeOwned>(
        &self,
        seq: i32,
        name: &str,
        result: T,
        started_at_ms: Option<i64>,
        completed_at_ms: Option<i64>,
    ) -> Result<T> {
        self.execution.check()?;
        let json = match serde_json::to_value(&result) {
            Ok(value) => value,
            Err(error) => {
                // The body already ran. Persist this deterministic result
                // encoding failure so recovery does not repeat its effects.
                return self
                    .record_failure(seq, name, error.into(), started_at_ms)
                    .await;
            }
        };
        self.write_step_outcome(seq, name, json, None, started_at_ms, completed_at_ms)
            .await
    }

    /// Durably record a failed step's error under `(workflow_id, seq)`. Returns
    /// the recorded outcome, using the same error representation as replay.
    /// A concurrent writer's canonical result takes precedence over `err`.
    async fn record_failure<T: DeserializeOwned>(
        &self,
        seq: i32,
        name: &str,
        err: Error,
        started_at_ms: Option<i64>,
    ) -> Result<T> {
        self.execution.check()?;
        let encoded = crate::serialize::encode_error(&self.provider.serializer(), &err)
            .map_err(|error| self.execution.record(error))?;
        self.write_step_outcome(seq, name, Value::Null, Some(&encoded), started_at_ms, None)
            .await
    }

    /// Drive `f` to success, retrying on error per `opts` with exponential
    /// backoff. Returns the last error if all attempts are exhausted.
    async fn run_with_retries<T, F, Args>(
        &self,
        seq: i32,
        opts: &StepOptions,
        f: &mut F,
    ) -> Result<T>
    where
        F: RetryStepBody<Args, T>,
    {
        let mut attempt: u32 = 0;
        let mut workflow_id: Option<Arc<str>> = None;
        let max_attempts = u64::from(opts.max_retries) + 1;
        loop {
            match run_step_catching(
                &opts.name,
                in_body(|| {
                    f.call(|| {
                        let id = workflow_id
                            .get_or_insert_with(|| Arc::from(self.workflow_id.as_str()))
                            .clone();
                        StepCtx::new(
                            id,
                            seq,
                            attempt,
                            max_attempts,
                            self.provider.clone(),
                            self.execution.clone(),
                        )
                    })
                }),
            )
            .await
            {
                Ok(v) => return Ok(v),
                Err(error @ (Error::RecoveryRequired(_) | Error::ObservationFailed(_))) => {
                    return Err(self.execution.body_error(error));
                }
                Err(error) if error.is_cancellation_for(&self.workflow_id) => return Err(error),
                Err(error) if error.is_scope_violation() => return Err(error),
                Err(e) => {
                    // A predicate that rejects the error stops retries immediately,
                    // regardless of remaining attempts (fail fast on permanent errors).
                    let retryable = opts.retry_if.as_ref().is_none_or(|p| p(&e));
                    if !retryable || attempt >= opts.max_retries {
                        return Err(e);
                    }
                    let backoff =
                        opts.base_interval.as_secs_f64() * opts.backoff_factor.powi(attempt as i32);
                    let delay = Duration::from_secs_f64(backoff).min(opts.max_interval);
                    self.runtime
                        .counters
                        .step_retries
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        step = %opts.name,
                        attempt = attempt + 1,
                        error = %e,
                        "step failed; retrying after backoff"
                    );
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                }
            }
        }
    }

    /// Durably sleep for `dur`.
    ///
    /// The absolute wake time is fixed and persisted on the first call as an
    /// ordinary `DBOS.sleep` step in `operation_outputs`, so the timer does not
    /// drift if the workflow crashes and is replayed: a replay reads the same
    /// wake instant and only waits the *remaining* time. A workflow can safely
    /// sleep for days:
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # use std::time::Duration;
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// ctx.sleep(Duration::from_secs(7 * 24 * 3600)).await?; // a restart doesn't reset it
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Fails only on a storage error, or [`Error::UnexpectedStep`] on a
    /// divergent replay.
    #[doc(alias = "timer")]
    #[doc(alias = "delay")]
    pub fn sleep(&self, dur: Duration) -> PendingStep<'_, ()> {
        let position = claim!(self, "sleep");
        let seq = position.seq();
        PendingStep::new(position, async move {
            let wake_at = self.durable_wake_at(seq, dur).await?;
            let now = chrono::Utc::now();
            // A verification run reads the recorded wake instant and moves on.
            // Waiting it out would stall the check for however long the timer
            // has left — and there is nothing to wait for: no later operation
            // runs, so none can depend on the delay having elapsed.
            if wake_at > now && !self.verifying() {
                let remaining = (wake_at - now).to_std().unwrap_or(Duration::ZERO);
                tokio::time::sleep(remaining).await;
            }
            Ok(())
        })
    }

    /// Run `observe` at its own position under the reserved `name`, recording
    /// what it returns, value or error, and replaying that record from then
    /// on. The machinery behind the calls a workflow makes about other
    /// workflows: what they answer changes with every moment, so a workflow
    /// that branches on the answer has to see the same one on every replay.
    ///
    /// `observe` reports a storage failure through
    /// [`Execution::storage`](crate::execution::Execution::storage), which
    /// interrupts this execution: nothing is recorded for it, and recovery asks
    /// again.
    fn observation<'a, T, F, Fut>(&'a self, name: &'static str, observe: F) -> PendingStep<'a, T>
    where
        T: Serialize + DeserializeOwned + Send + 'a,
        F: FnOnce() -> Fut + Send + 'a,
        Fut: Future<Output = Result<T>> + Send + 'a,
    {
        let position = claim!(self, name);
        let seq = position.seq();
        PendingStep::new(position, self.observation_at(seq, name, observe))
    }

    /// [`observation`](Self::observation) at a position already claimed.
    async fn observation_at<T, F, Fut>(&self, seq: i32, name: &str, observe: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let started = chrono::Utc::now().timestamp_millis();
        if let Some(stored) = self.replay_or_guard::<T>(seq, name).await? {
            return Ok(stored);
        }
        match observe().await {
            Ok(seen) => self.checkpoint(seq, name, seen, Some(started)).await,
            Err(e) if e.is_cancellation_for(&self.workflow_id) => Err(e),
            Err(e) => self.record_failure(seq, name, e, Some(started)).await,
        }
    }

    /// Wait until one of the workflows `ids` has finished, and return the first
    /// of them in the order given: a tie has one answer, where the order the
    /// database returns rows in has none. Reads no payloads while it waits,
    /// and gives up when this workflow is cancelled meanwhile.
    async fn first_finished(&self, ids: &[String]) -> Result<String> {
        let finished = crate::provider::ListFilter {
            workflow_ids: ids.to_vec(),
            status: crate::provider::TERMINAL_STATUSES
                .map(str::to_owned)
                .to_vec(),
            load_input: false,
            load_output: false,
            ..Default::default()
        };
        // About once a second.
        const OWN_STATE_EVERY: u32 = 10;
        for poll in 1_u32.. {
            let rows = self
                .execution
                .storage(self.provider.list_workflows(&finished).await)?;
            if let Some(id) = ids.iter().find(|id| rows.iter().any(|row| row.id == **id)) {
                return Ok(id.clone());
            }
            if poll % OWN_STATE_EVERY == 0 {
                let own = self
                    .execution
                    .storage(self.provider.get_workflow_status(&self.workflow_id).await)?;
                if own.is_some_and(|row| row.status == STATUS_CANCELLED) {
                    return Err(Error::Cancelled(self.workflow_id.clone()));
                }
            }
            tokio::time::sleep(crate::handle::RESULT_POLL_INTERVAL).await;
        }
        unreachable!("the poll count does not run out")
    }

    /// The status of workflow `workflow_id` as of this call, or `None` if no
    /// such workflow exists. Recorded as a `DBOS.getStatus` step: a replay
    /// returns the status this call first saw, not the current one, so a
    /// workflow may branch on it.
    ///
    /// The whole row is stored in this workflow's history, the other
    /// workflow's input and output included.
    /// [`WorkflowHandle::get_status`] reads the current status and records
    /// nothing; inside a workflow, prefer this.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result, STATUS_SUCCESS};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let done = ctx
    ///     .get_workflow_status("order-42")
    ///     .await?
    ///     .is_some_and(|status| status.status == STATUS_SUCCESS);
    /// # let _ = done;
    /// # Ok(()) }
    /// ```
    pub fn get_workflow_status(
        &self,
        workflow_id: &str,
    ) -> PendingStep<'_, Option<crate::provider::WorkflowStatus>> {
        let workflow_id = workflow_id.to_owned();
        self.observation("DBOS.getStatus", move || async move {
            self.execution
                .storage(self.provider.get_workflow_status(&workflow_id).await)
        })
    }

    /// Wait for the workflow behind `handle` to finish and return its output.
    /// Recorded as a `DBOS.getResult` step holding the output or the error, so
    /// a replay returns the same outcome without waiting and without reading
    /// the other workflow again, even if it has since been deleted or resumed.
    ///
    /// [`WorkflowHandle::result`] waits the same way and records nothing;
    /// inside a workflow, prefer this.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result, WorkflowOptions};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let child = ctx.start_workflow::<_, i64>("child", 7, WorkflowOptions::default()).await?;
    /// let total = ctx.get_result(&child).await?;
    /// # let _ = total;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// The awaited workflow's own error, [`Error::Cancelled`] if it was
    /// cancelled, or [`Error::MaxRecoveryAttemptsExceeded`] if it was parked,
    /// each recorded and replayed. An output that does not decode as `O` is a
    /// decode error and is not recorded: the output is, so the same call with
    /// the right type succeeds on a replay. A workflow that does not exist is
    /// waited for indefinitely. Asking for this workflow's own result is
    /// refused before a position is taken.
    pub fn get_result<'a, O>(&'a self, handle: &WorkflowHandle<O>) -> PendingStep<'a, O>
    where
        O: DeserializeOwned + Send + 'a,
    {
        self.get_workflow_result(handle.id())
    }

    /// [`get_result`](Self::get_result) for a workflow known by id.
    pub fn get_workflow_result<'a, O>(&'a self, workflow_id: &str) -> PendingStep<'a, O>
    where
        O: DeserializeOwned + Send + 'a,
    {
        if workflow_id == self.workflow_id {
            return PendingStep::failed(Error::app(
                "get_result: a workflow cannot wait for its own result",
            ));
        }
        let awaited = [workflow_id.to_owned()];
        let position = claim!(self, "DBOS.getResult");
        let seq = position.seq();
        PendingStep::new(position, async move {
            let output: Value = self
                .observation_at(seq, "DBOS.getResult", || async {
                    // The wait reads no payloads, so the outcome is a second
                    // read, and the workflow may have been resumed in between:
                    // a row that is running again is waited for again, not
                    // read as a result.
                    let finished = loop {
                        let id = self.first_finished(&awaited).await?;
                        let row = self
                            .execution
                            .storage(self.provider.get_workflow_status(&id).await)?
                            .ok_or_else(|| Error::nonexistent_workflow(&id))?;
                        if crate::provider::is_terminal(&row.status) {
                            break row;
                        }
                    };
                    // An error record that cannot be read is a storage failure.
                    self.execution
                        .storage(crate::handle::terminal_outcome(finished))?
                })
                .await?;
            Ok(serde_json::from_value(output)?)
        })
    }

    /// Wait until one of `handles` has finished and return its index. Recorded
    /// as a `DBOS.waitFirst` step holding the winning workflow's id, so a
    /// replay names the same winner without waiting. Racing handles with
    /// `tokio::select!` is not replay-safe: the order workflows finish in is
    /// not recorded.
    ///
    /// Finished means it will not run again by itself: succeeded, failed,
    /// cancelled, or parked past its recovery limit. Only the winner is
    /// recorded; read its outcome with [`get_result`](Self::get_result). When
    /// several have already finished, the first of them in `handles` wins. A
    /// handle whose workflow does not exist never wins.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result, WorkflowOptions};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let racers = [
    ///     ctx.start_workflow::<_, String>("fetch", "primary", WorkflowOptions::default()).await?,
    ///     ctx.start_workflow::<_, String>("fetch", "mirror", WorkflowOptions::default()).await?,
    /// ];
    /// let first = ctx.wait_first(&racers).await?;
    /// let body = ctx.get_result(&racers[first]).await?;
    /// # let _ = body;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// An application error, before any position is taken, for an empty
    /// `handles`, one that names a workflow twice, or one that names this
    /// workflow. [`Error::UnexpectedStep`] on a replay whose `handles` no
    /// longer include the recorded winner.
    pub fn wait_first<'a, O>(&'a self, handles: &[WorkflowHandle<O>]) -> PendingStep<'a, usize> {
        let ids: Vec<String> = handles.iter().map(|h| h.id().to_owned()).collect();
        let mut seen = std::collections::HashSet::new();
        let refused = if ids.is_empty() {
            Some("handles must not be empty".to_owned())
        } else if ids.contains(&self.workflow_id) {
            Some("a workflow cannot wait for itself".to_owned())
        } else {
            ids.iter()
                .find(|id| !seen.insert(id.as_str()))
                .map(|twice| format!("workflow `{twice}` is named twice"))
        };
        if let Some(why) = refused {
            return PendingStep::failed(Error::app(format!("wait_first: {why}")));
        }
        const NAME: &str = "DBOS.waitFirst";
        let position = claim!(self, NAME);
        let seq = position.seq();
        PendingStep::new(position, async move {
            let winner: String = self
                .observation_at(seq, NAME, || self.first_finished(&ids))
                .await?;
            match ids.iter().position(|id| *id == winner) {
                Some(index) => Ok(index),
                // The record is of another race than the one the code now runs.
                None => {
                    let recorded = format!("{NAME} won by `{winner}`");
                    if let Some(verify) = &self.verify {
                        verify.saw(Divergence::Mismatch {
                            position: seq,
                            expected: NAME.to_owned(),
                            recorded: recorded.clone(),
                        });
                    }
                    Err(Error::unexpected_step(
                        &self.workflow_id,
                        seq,
                        NAME,
                        recorded,
                    ))
                }
            }
        })
    }

    /// The workflows matching `filter` as of this call. Recorded as a
    /// `DBOS.listWorkflows` step holding the whole listing, so a replay sees
    /// the same rows. Everything listed is stored in this workflow's history:
    /// set a [`limit`](crate::ListFilter::limit), and turn
    /// [`load_input`](crate::ListFilter::load_input) and
    /// [`load_output`](crate::ListFilter::load_output) off unless the workflow
    /// reads them. A default filter lists every workflow with its payloads.
    ///
    /// # Errors
    ///
    /// [`Error::QueryTimeout`] when the listing runs past the provider's
    /// observability timeout. Like any outcome of this call it is recorded: a
    /// listing that timed out once fails at this position on every replay,
    /// however fast the database has become since. Narrow the filter.
    pub fn list_workflows(
        &self,
        filter: &crate::provider::ListFilter,
    ) -> PendingStep<'_, Vec<crate::provider::WorkflowStatus>> {
        let filter = filter.clone();
        self.observation("DBOS.listWorkflows", move || async move {
            self.execution
                .storage(crate::provider::observing(self.provider.list_workflows(&filter)).await)
        })
    }

    /// The recorded operations of workflow `workflow_id` as of this call, in
    /// step order. Recorded as a `DBOS.listWorkflowSteps` step holding the
    /// listing, so a replay sees the same steps. The listing is stored in this
    /// workflow's history with every step's output.
    ///
    /// # Errors
    ///
    /// [`Error::QueryTimeout`], as [`list_workflows`](Self::list_workflows).
    pub fn list_workflow_steps(
        &self,
        workflow_id: &str,
    ) -> PendingStep<'_, Vec<crate::provider::StepInfo>> {
        let workflow_id = workflow_id.to_owned();
        self.observation("DBOS.listWorkflowSteps", move || async move {
            self.execution.storage(
                crate::provider::observing(self.provider.get_workflow_steps(&workflow_id)).await,
            )
        })
    }

    /// Refuses a call that would cancel, resume or delete the workflow making
    /// it: none of them leaves this execution something it can record.
    fn refuse_own(&self, verb: &str, ids: &[String]) -> Option<Error> {
        ids.contains(&self.workflow_id)
            .then(|| Error::app(format!("a workflow cannot {verb} itself")))
    }

    /// The nearest ancestor of this workflow among `ids`, if any: the one a
    /// cascade from `ids` would reach this workflow through. Parent links are
    /// written once, so the answer cannot change under the walk.
    async fn ancestor_among(&self, ids: &[String]) -> Result<Option<String>> {
        let mut at = self.workflow_id.clone();
        let mut walked = std::collections::HashSet::new();
        while walked.insert(at.clone()) {
            let filter = crate::provider::ListFilter {
                workflow_ids: vec![at],
                load_input: false,
                load_output: false,
                ..Default::default()
            };
            let row = self
                .execution
                .storage(self.provider.list_workflows(&filter).await)?
                .pop();
            match row.and_then(|row| row.parent_workflow_id) {
                Some(parent) if ids.contains(&parent) => return Ok(Some(parent)),
                Some(parent) => at = parent,
                None => break,
            }
        }
        Ok(None)
    }

    /// Claim a position for the change `call` builds from it, recorded under
    /// the reserved `name`, and hand what the step recorded to `read`. The
    /// change and its record commit together, so a recovery returns the
    /// record and changes nothing again.
    fn managed<'a, T: 'a>(
        &'a self,
        name: &'static str,
        call: impl FnOnce(i32) -> ManagementCall + Send + 'a,
        read: impl FnOnce(Value) -> Result<T> + Send + 'a,
    ) -> PendingStep<'a, T> {
        let position = claim!(self, name);
        let seq = position.seq();
        PendingStep::new(position, async move {
            read(self.management_at(seq, name, call(seq)).await?)
        })
    }

    /// [`managed`](Self::managed) at a position already claimed.
    async fn management_at(&self, seq: i32, name: &str, call: ManagementCall) -> Result<Value> {
        if let Some(recorded) = self.replay_or_guard::<Value>(seq, name).await? {
            return Ok(recorded);
        }
        // A cascade that reaches this workflow would leave it nothing to
        // record the step in.
        let cascade = match &call {
            ManagementCall::Cancel { ids, options } if options.cancel_children => {
                Some((ids, "cancel"))
            }
            ManagementCall::Delete {
                ids,
                delete_children: true,
            } => Some((ids, "delete")),
            _ => None,
        };
        let mut refused = None;
        if let Some((ids, verb)) = cascade {
            if let Some(root) = self.ancestor_among(ids).await? {
                refused = Some(format!(
                    "to {verb} `{root}` with its children would {verb} it"
                ));
            }
        }
        if let ManagementCall::Fork { params, .. } = &call {
            // The fork would copy this very step, unfinished, as its own.
            if params.original_id == self.workflow_id && params.start_step > seq {
                refused = Some(format!(
                    "it cannot fork itself from step {}, past this one",
                    params.start_step
                ));
            }
        }
        if let Some(why) = refused {
            let refusal = Error::app(format!("workflow `{}`: {why}", self.workflow_id));
            return self.record_failure(seq, name, refusal, None).await;
        }
        let made = self.execution.storage(
            self.provider
                .manage_from_workflow(&self.workflow_id, seq, name, &call)
                .await,
        );
        match made {
            // What the database answered, with nothing changed: the answer is
            // this step's record.
            Err(answer)
                if matches!(
                    answer.code(),
                    ErrorCode::NonExistentWorkflow | ErrorCode::WorkflowTargetConflict
                ) =>
            {
                self.record_failure(seq, name, answer, None).await
            }
            made => made,
        }
    }

    /// Cancel workflow `id`, as
    /// [`DurableEngine::cancel_workflow`](crate::DurableEngine::cancel_workflow)
    /// does. Recorded as a `DBOS.cancelWorkflow` step that commits with the
    /// cancellation: a recovery does not cancel again, so a workflow resumed
    /// since stays resumed.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result, WorkflowOptions};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let slow = ctx.start_workflow::<_, ()>("export", (), WorkflowOptions::default()).await?;
    /// ctx.cancel_workflow(slow.id()).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// An application error, before any position is taken, when `id` is this
    /// workflow: return an error from the body to stop it instead. A workflow
    /// that does not exist or has finished is left alone without an error.
    pub fn cancel_workflow(&self, id: &str) -> PendingStep<'_, ()> {
        self.cancel_workflows_with_options(&[id.to_owned()], CancelOptions::default())
    }

    /// Cancel `ids`, and with
    /// [`cancel_children`](CancelOptions::cancel_children) every descendant
    /// of theirs, in one recorded `DBOS.cancelWorkflow` step. See
    /// [`cancel_workflow`](Self::cancel_workflow).
    ///
    /// # Errors
    ///
    /// An application error, before any position is taken, when `ids` names
    /// this workflow. With `cancel_children`, an application error when one
    /// of `ids` is an ancestor of this workflow: nothing is cancelled, and
    /// the refusal is recorded and replayed.
    pub fn cancel_workflows_with_options(
        &self,
        ids: &[String],
        options: CancelOptions,
    ) -> PendingStep<'_, ()> {
        if let Some(refusal) = self.refuse_own("cancel", ids) {
            return PendingStep::failed(refusal);
        }
        let call = ManagementCall::Cancel {
            ids: ids.to_vec(),
            options,
        };
        self.managed("DBOS.cancelWorkflow", move |_| call, |_| Ok(()))
    }

    /// Resume workflow `id` onto the internal queue, as
    /// [`DurableEngine::resume_workflow`](crate::DurableEngine::resume_workflow)
    /// does, and return a handle to it. Recorded as a `DBOS.resumeWorkflow`
    /// step that commits with the change: a recovery does not resume again,
    /// so a workflow cancelled since stays cancelled. Read the resumed
    /// workflow's outcome with [`get_result`](Self::get_result).
    ///
    /// # Errors
    ///
    /// An application error, before any position is taken, when `id` is this
    /// workflow. [`Error::NonExistentWorkflow`] when no such workflow existed
    /// at the first execution; that, too, is recorded and replayed.
    pub fn resume_workflow<'a, O: Send + 'a>(
        &'a self,
        id: &str,
    ) -> PendingStep<'a, WorkflowHandle<O>> {
        self.resume_workflow_on(id, crate::engine::INTERNAL_QUEUE)
    }

    /// Like [`resume_workflow`](Self::resume_workflow), onto `queue`.
    pub fn resume_workflow_on<'a, O: Send + 'a>(
        &'a self,
        id: &str,
        queue: &str,
    ) -> PendingStep<'a, WorkflowHandle<O>> {
        let id = id.to_owned();
        if let Some(refusal) = self.refuse_own("resume", std::slice::from_ref(&id)) {
            return PendingStep::failed(refusal);
        }
        let call = ManagementCall::Resume {
            ids: vec![id.clone()],
            queue: queue.to_owned(),
        };
        self.managed(
            "DBOS.resumeWorkflow",
            move |_| call,
            move |found| {
                let found: Vec<String> = serde_json::from_value(found)?;
                if !found.contains(&id) {
                    return Err(Error::nonexistent_workflow(&id));
                }
                Ok(WorkflowHandle::polling(id, self.provider.clone()))
            },
        )
    }

    /// Fork workflow `original_id` from `start_step`, as
    /// [`DurableEngine::fork_workflow`](crate::DurableEngine::fork_workflow)
    /// does, and return a handle to the fork. Recorded as a
    /// `DBOS.forkWorkflow` step holding the fork's id, committed with the
    /// fork: a recovery returns the same fork and makes no second one. With
    /// no [`workflow_id`](WorkflowOptions::workflow_id) in `opts`, the fork's
    /// id is this workflow's id and the step's position, joined by a hyphen.
    ///
    /// # Errors
    ///
    /// The engine's argument errors, before any position is taken. Recorded
    /// and replayed: [`Error::NonExistentWorkflow`] when the original did not
    /// exist at the first execution,
    /// [`ErrorCode::WorkflowTargetConflict`] when the fork's id was already a
    /// workflow, and an application error when this workflow forks itself
    /// from a step past this one.
    pub fn fork_workflow<'a, O: Send + 'a>(
        &'a self,
        original_id: &str,
        start_step: i32,
        opts: WorkflowOptions,
    ) -> PendingStep<'a, WorkflowHandle<O>> {
        // No id is drawn here: a replay could not draw a random one again.
        let (mut params, timeout_ms) =
            match crate::engine::fork_params(original_id, start_step, opts, String::new()) {
                Ok(built) => built,
                Err(refusal) => return PendingStep::failed(refusal),
            };
        self.managed(
            "DBOS.forkWorkflow",
            move |seq| {
                if params.new_id.is_empty() {
                    params.new_id = format!("{}-{}", self.workflow_id, seq);
                }
                ManagementCall::Fork { params, timeout_ms }
            },
            |fork| {
                let fork: String = serde_json::from_value(fork)?;
                Ok(WorkflowHandle::polling(fork, self.provider.clone()))
            },
        )
    }

    /// Delete `ids` with their steps, events and streams, and with
    /// `delete_children` every descendant of theirs, as
    /// [`DurableEngine::delete_workflows`](crate::DurableEngine::delete_workflows)
    /// does. Recorded as a `DBOS.deleteWorkflow` step that commits with the
    /// deletion: a recovery does not delete a workflow started under one of
    /// the ids since.
    ///
    /// # Errors
    ///
    /// An application error, before any position is taken, when `ids` names
    /// this workflow. With `delete_children`, an application error when one
    /// of `ids` is an ancestor of this workflow: nothing is deleted, and the
    /// refusal is recorded and replayed. Ids that do not exist are skipped.
    pub fn delete_workflows(&self, ids: &[String], delete_children: bool) -> PendingStep<'_, ()> {
        if let Some(refusal) = self.refuse_own("delete", ids) {
            return PendingStep::failed(refusal);
        }
        let call = ManagementCall::Delete {
            ids: ids.to_vec(),
            delete_children,
        };
        self.managed("DBOS.deleteWorkflow", move |_| call, |_| Ok(()))
    }

    /// Make the `DELAYED` workflow `id` due `delay` from now, as
    /// [`DurableEngine::set_workflow_delay`](crate::DurableEngine::set_workflow_delay)
    /// does. Recorded as a `DBOS.setWorkflowDelay` step holding whether a
    /// row changed, committed with the change: a recovery returns the same
    /// answer and does not push the workflow back a second time.
    pub fn set_workflow_delay(&self, id: &str, delay: Duration) -> PendingStep<'_, bool> {
        // Read on the first execution only: a replay returns the record.
        self.delay_workflow(id, move || {
            chrono::Utc::now().timestamp_millis() + delay.as_millis() as i64
        })
    }

    /// Like [`set_workflow_delay`](Self::set_workflow_delay), due at the
    /// instant `at`.
    pub fn set_workflow_delay_until(
        &self,
        id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> PendingStep<'_, bool> {
        self.delay_workflow(id, move || at.timestamp_millis())
    }

    fn delay_workflow<'a>(
        &'a self,
        id: &str,
        until_ms: impl FnOnce() -> i64 + Send + 'a,
    ) -> PendingStep<'a, bool> {
        let id = id.to_owned();
        self.managed(
            "DBOS.setWorkflowDelay",
            move |_| ManagementCall::SetDelay {
                id,
                delay_until_ms: until_ms(),
            },
            |changed| Ok(changed == Value::Bool(true)),
        )
    }

    /// A durable wall-clock read. Records the current instant on first execution
    /// and replays that same instant thereafter, so a timestamp taken inside a
    /// workflow is stable across recovery — where a bare `Utc::now()` would
    /// silently return a different value and break determinism.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # async fn ex(ctx: DurableContext) -> Result<()> {
    /// let started = ctx.now().await?; // same value on every replay
    /// # Ok(()) }
    /// ```
    pub fn now(&self) -> PendingStep<'_, chrono::DateTime<chrono::Utc>> {
        self.durable_value("DBOS.now", chrono::Utc::now)
    }

    /// A durable random UUID (v4): minted on first execution and replayed
    /// thereafter. The safe way to generate an id inside a workflow — a bare
    /// `Uuid::new_v4()` would differ on recovery. Returned as a string.
    pub fn uuid(&self) -> PendingStep<'_, String> {
        self.durable_value("DBOS.uuid", || uuid::Uuid::new_v4().to_string())
    }

    /// A durable random `f64` in `[0, 1)`: drawn on first execution and replayed
    /// thereafter. For any randomness a workflow's control flow depends on.
    pub fn random(&self) -> PendingStep<'_, f64> {
        self.durable_value("DBOS.random", || {
            // 48 fully-random bits from a v4 UUID (OS-entropy-backed via
            // getrandom). Bytes 0..6 precede the version/variant nibbles, so
            // they are uniformly random; 48 bits are exactly representable in an
            // f64 mantissa, giving a uniform value in [0, 1).
            let b = uuid::Uuid::new_v4().into_bytes();
            let n = (0..6).fold(0u64, |acc, i| (acc << 8) | b[i] as u64);
            n as f64 / (1u64 << 48) as f64
        })
    }

    /// Record (first execution) or replay (thereafter) a non-deterministic value
    /// under a reserved `DBOS.*` op at the next seq, so a clock/RNG/UUID read
    /// returns the same value on every replay. The shared machinery behind
    /// [`now`](Self::now), [`uuid`](Self::uuid), and [`random`](Self::random).
    fn durable_value<'a, T, P>(&'a self, name: &'static str, produce: P) -> PendingStep<'a, T>
    where
        T: Serialize + DeserializeOwned + Send + 'a,
        P: FnOnce() -> T + Send + 'a,
    {
        let position = match self.claim_position(name) {
            Ok(position) => position,
            Err(e) => return PendingStep::failed(e),
        };
        let seq = position.seq();
        PendingStep::new(position, self.durable_value_at(seq, name, produce))
    }

    /// [`durable_value`](Self::durable_value)'s run, once the position is
    /// claimed: serve the recorded value, or produce and checkpoint one. Timers
    /// go through [`durable_wake_at`](Self::durable_wake_at) instead.
    ///
    /// No cancellation check, unlike [`replay_or_guard`](Self::replay_or_guard):
    /// reading the clock or minting an id is not work a cancelled workflow is
    /// refused.
    async fn durable_value_at<T, P>(&self, seq: i32, name: &str, produce: P) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        P: FnOnce() -> T,
    {
        if let Some(value) = self.serve_recorded(seq, name).await? {
            return Ok(value);
        }
        self.checkpoint(seq, name, produce(), None).await
    }

    /// The instant a durable timer claimed at `seq` fires: the recorded one, or
    /// `dur` from now, recorded as a `DBOS.sleep` step whose start is now and
    /// whose completion is the wake instant, so the row spans the wait and a
    /// timer never extends across a crash. Behind [`sleep`](Self::sleep) and
    /// the `recv`/`get_event` timeouts.
    async fn durable_wake_at(
        &self,
        seq: i32,
        dur: Duration,
    ) -> Result<chrono::DateTime<chrono::Utc>> {
        if let Some(recorded) = self.serve_recorded(seq, "DBOS.sleep").await? {
            return Ok(recorded);
        }
        let started = chrono::Utc::now();
        let wake_at =
            started + chrono::Duration::from_std(dur).unwrap_or_else(|_| chrono::Duration::zero());
        self.checkpoint_timed(
            seq,
            "DBOS.sleep",
            wake_at,
            Some(started.timestamp_millis()),
            Some(wake_at.timestamp_millis()),
        )
        .await
    }

    /// Durably send a message to another workflow on `topic`. Recorded as a
    /// `DBOS.send` step, so a replay does not re-send.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// ctx.send("order-1001", "approved".to_string(), "review").await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The send and its checkpoint commit together, so a replay never re-sends
    /// and a second execution of this workflow reaching the same position sends
    /// nothing. The receiving side ([`recv`](Self::recv)) consumes exactly once.
    /// An empty `topic` is the topic-less mailbox every DBOS SDK shares, so a
    /// message sent without a topic from another SDK is received here with
    /// `""`, and the other way round.
    ///
    /// # Errors
    ///
    /// [`Error::NonExistentWorkflow`] if the destination workflow does not
    /// exist; otherwise storage errors, [`Error::Cancelled`], or
    /// [`Error::UnexpectedStep`] on a divergent replay.
    #[doc(alias = "signal")]
    pub fn send<T: Serialize>(
        &self,
        destination_id: &str,
        message: T,
        topic: &str,
    ) -> PendingStep<'_, ()> {
        // Encoded before the position is claimed, so a message that will not
        // serialize fails without moving the counter.
        let encoded = match serde_json::to_value(message) {
            Ok(encoded) => encoded,
            Err(e) => return PendingStep::failed(e.into()),
        };
        let row = NotificationInsert::new(destination_id, topic, encoded, None);
        let position = claim!(self, "send");
        let seq = position.seq();
        PendingStep::new(position, async move {
            if let Some(_done) = self.replay_or_guard::<Value>(seq, "DBOS.send").await? {
                return Ok(());
            }
            self.provider
                .send_from_workflow(&self.workflow_id, seq, "DBOS.send", &[row])
                .await
                .map_err(|error| self.execution.record(error))
        })
    }

    /// **Replace** the custom attributes attached to workflow `id` (commonly
    /// this workflow's own — [`workflow_id`](Self::workflow_id)); `None` or an
    /// empty map clears them. Recorded as one durable step
    /// (`DBOS.updateWorkflowAttributes`, the cross-SDK name), so under
    /// recovery the replacement happens exactly once and a replay does not
    /// re-run it. Replace, not merge.
    ///
    /// # Errors
    ///
    /// [`Error::NonExistentWorkflow`] if the target workflow does not exist;
    /// otherwise storage errors, [`Error::Cancelled`], or
    /// [`Error::UnexpectedStep`] on a divergent replay.
    pub fn set_workflow_attributes(
        &self,
        id: &str,
        attributes: Option<serde_json::Map<String, Value>>,
    ) -> PendingStep<'_, ()> {
        let id = id.to_owned();
        let position = claim!(self, "set_workflow_attributes");
        let seq = position.seq();
        PendingStep::new(position, async move {
            if let Some(_done) = self
                .replay_or_guard::<Value>(seq, "DBOS.updateWorkflowAttributes")
                .await?
            {
                return Ok(());
            }
            self.provider
                .set_workflow_attributes_from_workflow(
                    &self.workflow_id,
                    seq,
                    "DBOS.updateWorkflowAttributes",
                    &id,
                    attributes.as_ref(),
                )
                .await
                .map_err(|error| self.execution.record(error))
        })
    }

    /// Send many messages in one durable operation — the fan-out counterpart
    /// of [`send`](Self::send). The whole batch is one recorded step
    /// (`DBOS.send_bulk`): on replay nothing is re-delivered, and on the SQL
    /// backends the messages land atomically (all or none — see
    /// [`SendMessage`](crate::SendMessage) for per-message fields).
    ///
    /// # Errors
    ///
    /// [`Error::NonExistentWorkflow`] if any destination does not exist;
    /// otherwise storage errors, [`Error::Cancelled`], or
    /// [`Error::UnexpectedStep`] on a divergent replay.
    pub fn send_bulk<T: Serialize>(
        &self,
        messages: &[crate::SendMessage<T>],
    ) -> PendingStep<'_, ()> {
        // Validate + serialize before claiming the seq, so a bad batch fails
        // without consuming a checkpoint slot.
        let rows = match crate::engine::prepare_bulk(messages) {
            Ok(rows) => rows,
            Err(e) => return PendingStep::failed(e),
        };
        let position = claim!(self, "send_bulk");
        let seq = position.seq();
        PendingStep::new(position, async move {
            if let Some(_done) = self.replay_or_guard::<Value>(seq, "DBOS.send_bulk").await? {
                return Ok(());
            }
            self.provider
                .send_from_workflow(&self.workflow_id, seq, "DBOS.send_bulk", &rows)
                .await
                .map_err(|error| self.execution.record(error))
        })
    }

    /// Receive the oldest unconsumed message sent to this workflow on `topic`,
    /// waiting up to `timeout`. Messages are consumed FIFO, exactly once: the
    /// claim and the step checkpoint commit
    /// atomically, and a replay returns the recorded message without consuming
    /// another. Returns `None` on timeout (also recorded, so a replay does not
    /// wait again). The timeout deadline itself is durable: a crash mid-wait
    /// resumes with the *remaining* time, not a fresh timeout. An empty
    /// `topic` is the topic-less mailbox, shared with the other SDKs (see
    /// [`send`](Self::send)).
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # use std::time::Duration;
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// // Block this workflow until an approval message arrives (or a day passes).
    /// match ctx.recv::<String>("review", Duration::from_secs(24 * 3600)).await? {
    ///     Some(decision) => println!("decision: {decision}"),
    ///     None => println!("timed out waiting for review"),
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// A timeout is **not** an error — it is `Ok(None)`. A message whose
    /// payload serializes to JSON `null` (such as `()`) is recorded the same way
    /// as a timeout and is also returned as `None`. Fails on storage or decode
    /// errors, [`Error::Cancelled`], or [`Error::UnexpectedStep`] on a
    /// divergent replay.
    #[doc(alias = "signal")]
    pub fn recv<'a, T: DeserializeOwned + Send + 'a>(
        &'a self,
        topic: &str,
        timeout: Duration,
    ) -> PendingStep<'a, Option<T>> {
        let topic = crate::provider::wire_topic(topic).to_owned();
        let position = claim!(self, "recv");
        let seq = position.seq();
        let deadline_seq = self.next_seq();
        PendingStep::new(position, async move {
            // Construction reserves positions; only a polled wait accounts for
            // its deadline during verification. Do this before the replay gate,
            // which may stop at an in-flight wait with only a deadline recorded.
            self.reserved_record(deadline_seq, "DBOS.sleep");
            if let Some(stored) = self.replay_or_guard::<Option<T>>(seq, "DBOS.recv").await? {
                return Ok(stored);
            }

            let mut deadline: Option<chrono::DateTime<chrono::Utc>> = None;
            loop {
                // Watch before checking, so a message written between the check
                // and the wait wakes the wait instead of waiting out the backstop.
                let changed = self.provider.watch_change(ChangeWait::Notification {
                    workflow_id: &self.workflow_id,
                    topic: &topic,
                });
                if let Some(msg) = self
                    .provider
                    .consume_notification(&self.workflow_id, &topic, seq, "DBOS.recv")
                    .await
                    .map_err(|error| self.execution.record(error))?
                {
                    // The position's settled outcome: taken now, or recorded
                    // by a rival execution first (`Null` is a timeout).
                    return self.recorded_value(StepOutcome::Output(msg));
                }

                // Mailbox empty: fix the durable deadline (first miss only), then
                // poll until a message arrives or the deadline passes.
                let deadline = match deadline {
                    Some(d) => d,
                    None => *deadline.insert(self.durable_wake_at(deadline_seq, timeout).await?),
                };
                let now = chrono::Utc::now();
                if now >= deadline {
                    self.provider
                        .record_step_result(
                            &self.workflow_id,
                            seq,
                            "DBOS.recv",
                            Value::Null,
                            None,
                            None,
                            Some(self.runtime.executor_id()),
                        )
                        .await
                        .map_err(|error| self.execution.record(error))?;
                    return Ok(None);
                }
                let remaining = (deadline - now).to_std().unwrap_or(Duration::ZERO);
                let _ = tokio::time::timeout(remaining.min(self.wait_interval()), changed).await;
            }
        })
    }

    /// Publish (or overwrite) the value of event `key` on this workflow.
    /// Recorded as a `DBOS.setEvent` step; other workflows and external code
    /// read it with `get_event` — the natural way to expose progress or a
    /// result to observers:
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// ctx.set_event("status", "shipped".to_string()).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Fails on a storage error, [`Error::Cancelled`], or
    /// [`Error::UnexpectedStep`] on a divergent replay.
    pub fn set_event<T: Serialize>(&self, key: &str, value: T) -> PendingStep<'_, ()> {
        // Encoded before the position is claimed, so a value that will not
        // serialize fails without moving the counter and leaving every later
        // call one slot along.
        let encoded = match serde_json::to_value(value) {
            Ok(encoded) => encoded,
            Err(e) => return PendingStep::failed(e.into()),
        };
        let key = key.to_owned();
        let position = claim!(self, "set_event");
        let seq = position.seq();
        PendingStep::new(position, async move {
            if let Some(_done) = self.replay_or_guard::<Value>(seq, "DBOS.setEvent").await? {
                return Ok(());
            }
            self.provider
                .set_event_from_workflow(&self.workflow_id, seq, "DBOS.setEvent", &key, encoded)
                .await
                .map_err(|error| self.execution.record(error))
        })
    }

    /// Read event `key` of another workflow, waiting up to `timeout` for it to
    /// be set. The value observed is recorded as a `DBOS.getEvent` step, so
    /// replays see the same value even if the event is overwritten later.
    /// Returns `None` on timeout.
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # use std::time::Duration;
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// let status: Option<String> = ctx
    ///     .get_event("order-1001", "status", Duration::from_secs(60))
    ///     .await?;
    /// # let _ = status;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// A timeout is **not** an error — it is `Ok(None)`. Fails on storage or
    /// decode errors, [`Error::Cancelled`], or [`Error::UnexpectedStep`] on a
    /// divergent replay.
    pub fn get_event<'a, T: DeserializeOwned + Send + 'a>(
        &'a self,
        target_workflow_id: &str,
        key: &str,
        timeout: Duration,
    ) -> PendingStep<'a, Option<T>> {
        let target_workflow_id = target_workflow_id.to_owned();
        let key = key.to_owned();
        let position = claim!(self, "get_event");
        let seq = position.seq();
        let deadline_seq = self.next_seq();
        PendingStep::new(position, async move {
            // Construction reserves positions; only a polled wait accounts for
            // its deadline during verification. Do this before the replay gate,
            // which may stop at an in-flight wait with only a deadline recorded.
            self.reserved_record(deadline_seq, "DBOS.sleep");
            if let Some(stored) = self
                .replay_or_guard::<Option<T>>(seq, "DBOS.getEvent")
                .await?
            {
                return Ok(stored);
            }

            let mut deadline: Option<chrono::DateTime<chrono::Utc>> = None;
            loop {
                // Watch before checking, so an event set between the check and
                // the wait wakes the wait instead of waiting out the backstop.
                let changed = self.provider.watch_change(ChangeWait::Event {
                    workflow_id: &target_workflow_id,
                    key: &key,
                });
                if let Some(value) = self
                    .provider
                    .get_event_value(&target_workflow_id, &key)
                    .await
                    .map_err(|error| self.execution.record(error))?
                {
                    let outcome = self
                        .provider
                        .record_step_result(
                            &self.workflow_id,
                            seq,
                            "DBOS.getEvent",
                            value,
                            None,
                            None,
                            Some(self.runtime.executor_id()),
                        )
                        .await
                        .map_err(|error| self.execution.record(error))?;
                    return Ok(Some(self.recorded_value(outcome)?));
                }

                let deadline = match deadline {
                    Some(d) => d,
                    None => *deadline.insert(self.durable_wake_at(deadline_seq, timeout).await?),
                };
                let now = chrono::Utc::now();
                if now >= deadline {
                    self.provider
                        .record_step_result(
                            &self.workflow_id,
                            seq,
                            "DBOS.getEvent",
                            Value::Null,
                            None,
                            None,
                            Some(self.runtime.executor_id()),
                        )
                        .await
                        .map_err(|error| self.execution.record(error))?;
                    return Ok(None);
                }
                let remaining = (deadline - now).to_std().unwrap_or(Duration::ZERO);
                let _ = tokio::time::timeout(remaining.min(self.wait_interval()), changed).await;
            }
        })
    }

    /// Append `value` to the append-only durable stream `key` on this workflow.
    /// Recorded as a `DBOS.writeStream` step, so a replay does not re-append.
    /// Each write lands at the next offset; readers drain values in order with
    /// [`DurableEngine::read_stream`](crate::DurableEngine::read_stream).
    ///
    /// The append and its checkpoint commit together, so a replay never
    /// re-appends and a second execution of this workflow reaching the same
    /// position appends nothing. Inside a step body, use
    /// [`StepCtx::write_stream`].
    ///
    /// ```no_run
    /// # use durare::{DurableContext, Result};
    /// # async fn demo(ctx: DurableContext) -> Result<()> {
    /// for i in 0..3 {
    ///     ctx.write_stream("progress", format!("chunk {i}")).await?;
    /// }
    /// ctx.close_stream("progress").await?; // seal it; readers stop cleanly
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Fails if the stream was already closed by
    /// [`close_stream`](Self::close_stream); otherwise storage errors,
    /// [`Error::Cancelled`], or [`Error::UnexpectedStep`] on a divergent replay.
    pub fn write_stream<T: Serialize>(&self, key: &str, value: T) -> PendingStep<'_, ()> {
        let encoded = match serde_json::to_value(value) {
            Ok(encoded) => encoded,
            Err(e) => return PendingStep::failed(e.into()),
        };
        let key = key.to_owned();
        let position = claim!(self, "write_stream");
        let seq = position.seq();
        PendingStep::new(position, async move {
            if self
                .replay_or_guard::<Value>(seq, "DBOS.writeStream")
                .await?
                .is_some()
            {
                return Ok(());
            }
            self.provider
                .write_stream_from_workflow(
                    &self.workflow_id,
                    seq,
                    "DBOS.writeStream",
                    &key,
                    Some(encoded),
                )
                .await
                .map_err(|error| self.execution.record(error))
        })
    }

    /// Close the durable stream `key` on this workflow, sealing it against
    /// further writes. Recorded as a `DBOS.closeStream` step. A reader draining
    /// the stream observes the close and stops. Writing to a closed stream
    /// errors.
    pub fn close_stream(&self, key: &str) -> PendingStep<'_, ()> {
        let key = key.to_owned();
        let position = claim!(self, "close_stream");
        let seq = position.seq();
        PendingStep::new(position, async move {
            if self
                .replay_or_guard::<Value>(seq, "DBOS.closeStream")
                .await?
                .is_some()
            {
                return Ok(());
            }
            self.provider
                .write_stream_from_workflow(&self.workflow_id, seq, "DBOS.closeStream", &key, None)
                .await
                .map_err(|error| self.execution.record(error))
        })
    }

    /// Read the durable stream `key` produced by `workflow_id` (another workflow,
    /// or this one), blocking until the stream is closed or its producer goes
    /// inactive. Returns every value in order and whether the stream is closed —
    /// the consumer side of [`write_stream`](Self::write_stream).
    ///
    /// Unlike the write side, this is a **live read, not a durable step**: it is
    /// not checkpointed, so on replay it re-reads from the start (matching the
    /// other SDKs, where the producer's writes are durable but a reader is not).
    pub async fn read_stream<T: DeserializeOwned>(
        &self,
        workflow_id: &str,
        key: &str,
    ) -> Result<(Vec<T>, bool)> {
        crate::provider::drain_stream(self.provider.as_ref(), workflow_id, key).await
    }

    /// Read the currently-available values of stream `key` on `workflow_id` from
    /// `from_offset`, without blocking — the non-blocking counterpart to
    /// [`read_stream`](Self::read_stream). Returns the values in order and whether
    /// the close sentinel has been reached; pass the count read so far as the next
    /// `from_offset` to poll incrementally. Also a live read (not checkpointed).
    pub async fn read_stream_snapshot<T: DeserializeOwned>(
        &self,
        workflow_id: &str,
        key: &str,
        from_offset: i32,
    ) -> Result<(Vec<T>, bool)> {
        crate::provider::snapshot_stream(self.provider.as_ref(), workflow_id, key, from_offset)
            .await
    }

    /// Read the durable stream `key` on `workflow_id` as an asynchronous
    /// [`Stream`](futures_util::Stream), yielding each value in order as it is
    /// committed — the incremental counterpart to [`read_stream`](Self::read_stream),
    /// which instead blocks and returns the whole stream at once. The stream ends
    /// when the producer closes it or goes inactive; a decode or backend failure is
    /// the final `Err` item. Also a live read (not checkpointed). Consume it with
    /// [`StreamExt::next`](futures_util::StreamExt::next):
    ///
    /// ```no_run
    /// use durare::StreamExt;
    /// # use durare::{DurableContext, Result};
    /// # async fn demo(ctx: DurableContext, id: &str) -> Result<()> {
    /// let mut values = ctx.read_stream_values::<String>(id, "events");
    /// while let Some(v) = values.next().await {
    ///     println!("{}", v?);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn read_stream_values<T: DeserializeOwned + 'static>(
        &self,
        workflow_id: &str,
        key: &str,
    ) -> impl futures_util::Stream<Item = Result<T>> + '_ {
        crate::provider::stream_values(self.provider.as_ref(), workflow_id, key)
    }

    /// Escape hatch for building application errors inside steps.
    pub fn err(&self, msg: impl Into<String>) -> Error {
        Error::app(msg)
    }

    fn wait_interval(&self) -> Duration {
        wait_interval(self.provider.as_ref())
    }
}

/// How long a blocked `recv`/`get_event` waits before re-checking the
/// database. On a backend with push wake-ups (Postgres `LISTEN`/`NOTIFY`)
/// this is just a long backstop: the [`StateProvider::watch_change`] taken
/// before each check resolves as soon as the awaited row is written, so we
/// poll rarely. Otherwise it is the short polling interval.
pub(crate) fn wait_interval(provider: &dyn StateProvider) -> Duration {
    if provider.supports_listen_notify() {
        LISTEN_NOTIFY_BACKSTOP
    } else {
        NOTIFICATION_POLL_INTERVAL
    }
}

/// Wait up to `timeout` for event `key` of `workflow_id` outside any workflow:
/// nothing is checkpointed. Woken by the provider when it pushes change
/// signals, and polling otherwise.
pub(crate) async fn wait_for_event(
    provider: &dyn StateProvider,
    workflow_id: &str,
    key: &str,
    timeout: Duration,
) -> Result<Option<Value>> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        // Watch before checking, so an event set between the check and the
        // wait wakes the wait.
        let changed = provider.watch_change(ChangeWait::Event { workflow_id, key });
        if let Some(value) = provider.get_event_value(workflow_id, key).await? {
            return Ok(Some(value));
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Ok(None);
        }
        // Read each time round: a listener that lost its connection polls.
        let interval = wait_interval(provider);
        let _ = tokio::time::timeout((deadline - now).min(interval), changed).await;
    }
}

/// How often blocked `recv`/`get_event` calls re-check the database on a backend
/// that only polls (in-memory, SQLite). Short, for responsiveness.
const NOTIFICATION_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Backstop re-check interval on a backend with push wake-ups (Postgres
/// `LISTEN`/`NOTIFY`): the watch resolves promptly when the row is written, so we
/// only fall back to a database re-check this often (covering a signal lost to a
/// listener reconnect).
const LISTEN_NOTIFY_BACKSTOP: Duration = Duration::from_secs(5);

/// Prefix on the `function_name` of a patch marker recorded in `operation_outputs`.
/// A shared identifier, so a patch decision a worker in any language recorded is
/// read back consistently.
const PATCH_PREFIX: &str = "DBOS.patch-";

/// Error for a `transaction_on` body that ended durare's database transaction
/// via raw SQL, which would split the writes from their durability record.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
const TX_TERMINATED_MSG: &str =
    "the transaction body terminated the surrounding database transaction (a raw \
     COMMIT or ROLLBACK?), so its writes cannot be committed atomically with the \
     durability record";

/// Clears the in-transaction flag on drop (see
/// [`DurableContext::begin_transaction`]).
struct TxFlagGuard<'a>(&'a AtomicBool);

impl Drop for TxFlagGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Outcome of one application-database attempt in the two-commit protocol
/// behind [`DurableContext::transaction_on`].
#[cfg(any(feature = "postgres", feature = "sqlite"))]
enum DsAttempt {
    /// The body ran and its transaction committed; carries the JSON output.
    Committed(Value),
    /// A user body failure, distinct from transaction/checkpoint machinery.
    BodyFailed(Error),
    /// A completion row already existed — another execution committed this
    /// step first, and this attempt rolled back. Carries the output this
    /// attempt computed, so the caller can classify the stored row: identical
    /// content is a replay/retry converging on the canonical outcome, anything
    /// else is a live rival execution ([`Error::WorkflowConflict`]).
    AlreadyCompleted {
        /// The rolled-back attempt's computed output.
        value: Value,
    },
}

/// Whether a stored completion row records the same successful outcome this
/// attempt computed: a recorded success whose decoded output equals `value`.
/// A recorded failure, or a divergent output, is another live execution's
/// write — the caller reports [`Error::WorkflowConflict`]. (The witness table
/// carries no step name or start instant, so content is the whole comparison.)
#[cfg(any(feature = "postgres", feature = "sqlite"))]
fn completion_row_matches(
    ser: &crate::serialize::Serializer,
    row: &crate::datasource::CompletionRow,
    value: &Value,
) -> Result<bool> {
    let Some(output) = row.output.as_deref() else {
        return Ok(false);
    };
    if row.error.is_some() {
        return Ok(false);
    }
    let stored = crate::serialize::decode(ser, row.serialization.as_deref(), output)?;
    Ok(stored == *value)
}

/// Await a step's future, converting a panic in the step body into an error so
/// it flows through the normal failure path — retry (per [`StepOptions`]), then
/// checkpoint the failure — instead of unwinding the whole workflow. A step that
/// panics is treated as a failed step, subject to its retry policy.
async fn run_step_catching<T>(name: &str, body: impl Future<Output = Result<T>>) -> Result<T> {
    match AssertUnwindSafe(body).catch_unwind().await {
        Ok(result) => result,
        Err(payload) => Err(Error::app(format!(
            "step `{name}` panicked: {}",
            panic_message(&*payload)
        ))),
    }
}

/// A durable operation that has claimed its position in the workflow but has
/// not run yet.
///
/// Most durable calls on a [`DurableContext`] return this type. Native
/// transactions return an opaque future with the same construction-time
/// position rule; patches allocate conditionally when polled. The difference
/// from an `async fn` is where the call's **position** is
/// decided. A position is the `(workflow_id, seq)` key its checkpoint is written
/// under, and a replay finds the recorded result only by asking for the same
/// position the first run asked for.
///
/// An `async fn` body does not begin until something polls it, so a position
/// taken inside one follows *poll* order — which the combinator driving the
/// futures decides, not the code. `tokio::select!` polls in a randomised order;
/// awaiting two calls in the opposite order to the one they were written in
/// reverses them. Either way a replay is free to number the same calls
/// differently, and two calls that share a name then replay each other's
/// results with nothing to notice it.
///
/// Building one of these takes the position immediately. When calls are
/// constructed in a repeatable order, polling order cannot change their
/// positions. Awaiting is then
/// only *running* something that already knows where it stands. Independent
/// non-transaction steps may be awaited together with `tokio::join!`; this
/// does not permit overlapping transactions or dynamic multi-step branches.
///
/// A call can only run in its originating workflow execution and outside any
/// step, transaction, or select body. This is checked on every poll, including
/// when a suspended call is moved. See [`Error::DurableCallOutsideExecution`]
/// and [`Error::DurableCallCrossedBody`].
///
/// # A built call has spent its position
///
/// The position is claimed at the call, so building one and dropping it without
/// awaiting still moves the counter. That is deterministic — a replay runs the
/// same code and skips the same position — but it is no longer the no-op it
/// would be for a plain future, which is why this is `#[must_use]`.
#[must_use = "await this durable call to run it or observe a construction error"]
pub struct PendingStep<'a, T> {
    running: Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>,
    /// The claimed position and its execution, or `None` for a call refused
    /// before it claimed one. A refusal must report why it was refused wherever
    /// it is awaited, rather than being refused a second time for being there.
    position: Option<Position>,
}

impl<'a, T> PendingStep<'a, T> {
    /// Wraps the run of a call whose position has already been claimed.
    fn new(position: Position, running: impl Future<Output = Result<T>> + Send + 'a) -> Self {
        Self {
            running: Box::pin(running),
            position: Some(position),
        }
    }

    /// A call that failed before it could run, and so never claimed a position.
    /// Returned in place of a claim, never after one.
    fn failed(e: Error) -> Self {
        Self {
            running: Box::pin(async move { Err(e) }),
            position: None,
        }
    }
}

impl<T> Future for PendingStep<'_, T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        // Checked on *every* poll, not just the first: this type is `Unpin`, so
        // a call polled once in the workflow body can still be moved into a
        // step body afterwards.
        //
        // Only a call that holds a position is checked. A refusal carries none,
        // and reports what it was refused for wherever it is awaited. Asking
        // whether this call holds a position, rather than remembering which body
        // it was built in, is also what makes this a backstop: a durable
        // operation that skipped the check at construction is still refused.
        if let Some(position) = &self.position {
            if let Err(error) = check_call_poll(&position.execution, position.operation()) {
                return Poll::Ready(Err(error));
            }
        }
        self.running.as_mut().poll(cx)
    }
}

impl<T> std::fmt::Debug for PendingStep<'_, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingStep").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod scope_tests {
    use super::*;

    #[tokio::test]
    async fn a_latched_failure_precedes_a_poll_body_refusal() {
        let execution = crate::execution::Execution::new("faulted", None);
        execution.record(Error::Db(sqlx::Error::PoolTimedOut));
        execution
            .scope(|| {
                in_body(|| async {
                    assert!(matches!(
                        check_call_poll(&execution, "step"),
                        Err(Error::RecoveryRequired(_))
                    ));
                })
            })
            .await;
    }
}
