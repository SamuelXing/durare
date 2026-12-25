use crate::context::{AuthContext, DurableContext};
use crate::error::{panic_message, Error, ErrorCode, Result};
use crate::handle::WorkflowHandle;
use crate::provider::{
    claiming, fresh_owner_token, is_terminal, CancelOptions, DequeueRequest, ForkParams,
    ListFilter, OwnerToken, RecoveryClaim, RecoveryClaimRequest, StateProvider, StepAggregate,
    StepAggregateQuery, StepInfo, StepListOptions, VersionInfo, WorkflowAggregate,
    WorkflowAggregateQuery, WorkflowStatus, STATUS_CANCELLED, STATUS_DELAYED, STATUS_ENQUEUED,
    STATUS_ERROR, STATUS_PENDING, STATUS_SUCCESS,
};
use crate::queue::WorkflowQueue;
use crate::replay::{History, ReplayReport, Verification};
use crate::schedule::{
    ApplySchedule, ScheduleFilter, ScheduleOptions, ScheduleStatus, ScheduleUpdate,
    WorkflowSchedule,
};
use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::Instrument;

/// How often the schedule reconciler lists persisted schedules and installs or
/// retires per-schedule firing loops. Short so a freshly created or paused
/// schedule takes effect promptly.
const SCHEDULE_RECONCILE_INTERVAL: Duration = Duration::from_millis(500);

/// Name of the always-on internal queue every engine dispatches. Out-of-process
/// callers (a [`Client`](crate::Client)) and the engine itself route re-executed
/// work with no user queue (resume / fork of a direct run) here, so any live
/// engine claims and runs it — rather than relying on a restart's recovery.
pub(crate) const INTERNAL_QUEUE: &str = "_dbos_internal_queue";

/// The internal queue, polled faster than the 1s default so re-executed work
/// starts promptly.
fn internal_queue() -> WorkflowQueue {
    let mut q = WorkflowQueue::new(INTERNAL_QUEUE);
    q.base_polling_interval = Duration::from_millis(100);
    q
}

/// A type-erased workflow handler: takes a context + JSON input, returns JSON output.
pub type WorkflowFn = Arc<
    dyn Fn(DurableContext, Value) -> Pin<Box<dyn Future<Output = Result<Value>> + Send>>
        + Send
        + Sync,
>;

/// Whether `name` is registered, directly or as a configured instance
/// (`name/<config>`), the key shape [`registry_key`] produces.
fn is_registered(workflows: &HashMap<String, WorkflowFn>, name: &str) -> bool {
    let configured_prefix = format!("{name}/");
    workflows.contains_key(name) || workflows.keys().any(|k| k.starts_with(&configured_prefix))
}

/// The registry key for a workflow: plain `name`, or an instance-qualified
/// `name/config` when a non-empty config name is present. Keeps un-configured
/// registrations keyed exactly by name (backward compatible) while letting
/// several configured instances share one workflow name.
pub(crate) fn registry_key(name: &str, config_name: Option<&str>) -> String {
    match config_name {
        Some(c) if !c.is_empty() => format!("{name}/{c}"),
        _ => name.to_string(),
    }
}

/// Erase a typed `async fn(DurableContext, Input) -> Result<Output>` into the
/// JSON-in / JSON-out [`WorkflowFn`] the engine stores.
///
/// This is the single place input/output (de)serialization happens. Both
/// [`DurableEngine::register`] and the `#[durare::workflow]` macro funnel through
/// it, so the manual and auto-registered paths behave identically.
pub fn erase<I, O, F, Fut>(f: F) -> WorkflowFn
where
    I: DeserializeOwned + Send + 'static,
    O: Serialize + Send + 'static,
    F: Fn(DurableContext, I) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O>> + Send + 'static,
{
    let f = Arc::new(f);
    Arc::new(move |ctx, input_json| {
        let f = f.clone();
        Box::pin(async move {
            let input: I = serde_json::from_value(input_json)?;
            let output: O = f(ctx, input).await?;
            Ok(serde_json::to_value(output)?)
        })
    })
}

/// A compile-time workflow registration emitted by `#[durare::workflow]`.
///
/// Collected via the `inventory` crate: every annotated workflow in the binary
/// submits one of these, and [`DurableEngine::new`] iterates them so no manual
/// `register` call is needed.
pub struct WorkflowRegistration {
    /// The name the workflow is registered (and persisted) under.
    pub name: &'static str,
    /// Builds the type-erased handler. Typically `|| durare::erase(my_fn)`.
    pub builder: fn() -> WorkflowFn,
    /// A cron spec (6-field, second precision) if this is a scheduled workflow;
    /// emitted by `#[workflow(schedule = "...")]`. `None` otherwise.
    pub schedule: Option<&'static str>,
}

inventory::collect!(WorkflowRegistration);

/// A compile-time recovery-attempt cap for one workflow, emitted by
/// `#[workflow(max_recovery_attempts = N)]` alongside its
/// [`WorkflowRegistration`] and collected the same way. See
/// [`DurableEngine::max_recovery_attempts_for`].
pub struct WorkflowRecoveryCap {
    /// The workflow's registered name.
    pub name: &'static str,
    /// Recovery claims allowed before its runs are parked.
    pub max_recovery_attempts: i32,
}

inventory::collect!(WorkflowRecoveryCap);

/// A compile-time, typed reference to a registered workflow.
///
/// `#[durare::workflow]` emits one of these for every annotated function: a
/// zero-sized marker named by the function in `UpperCamelCase` (so
/// `process_order` yields a `ProcessOrder` marker). Passing the marker to
/// [`DurableEngine::start_with`] fixes the input and output types from the
/// function's own signature, so the call is checked without a turbofish and a
/// wrong input type is a compile error:
///
/// ```
/// use durare::{DurableContext, DurableEngine, InMemoryProvider, Result, WorkflowOptions};
/// use std::sync::Arc;
///
/// #[durare::workflow]
/// async fn process_order(ctx: DurableContext, order_id: String) -> Result<String> {
///     Ok(format!("receipt for {order_id}"))
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// # let engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
/// // input checked as String, output inferred as String:
/// let handle = engine.start_with(ProcessOrder, "1001".into(), WorkflowOptions::default()).await?;
/// let receipt: String = handle.await?;
/// # assert_eq!(receipt, "receipt for 1001");
/// # Ok(())
/// # }
/// ```
pub trait WorkflowDef {
    /// The workflow's input type — its second parameter.
    type Input;
    /// The workflow's output type — the `Ok` type of its returned `Result`.
    type Output;
    /// The name the workflow is registered and persisted under.
    const NAME: &'static str;
}

/// Projects the `Ok` type out of a `Result` at the type level. Lets the
/// `#[durare::workflow]` macro name a workflow's output as
/// `<ReturnType as WorkflowResult>::Ok` instead of parsing the return type's
/// tokens — the compiler does the extraction, through any `Result` alias.
/// Macro plumbing, not public API.
#[doc(hidden)]
pub trait WorkflowResult {
    /// The `Ok` type of the `Result`.
    type Ok;
}

impl<T, E> WorkflowResult for std::result::Result<T, E> {
    type Ok = T;
}

/// A workflow registered on a [`DurableEngine`], as reported by
/// [`DurableEngine::list_registered_workflows`]. The `name` is the identifier
/// the workflow is registered and persisted under.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisteredWorkflow {
    /// The name the workflow is registered under.
    pub name: String,
    /// The cron schedule (6-field, second precision) for a
    /// `#[workflow(schedule = "...")]` workflow; `None` for an unscheduled one.
    pub cron_schedule: Option<String>,
}

/// Engine-level identity settings, resolved at construction.
///
/// Each field follows the same precedence, matching the platform convention
/// shared by every DBOS SDK:
///
/// 1. the environment variable, when set and non-empty
///    (`DBOS__APPVERSION` / `DBOS__VMID` — set by the hosting platform);
/// 2. the explicit value configured here;
/// 3. the default — a sha-256 of the running executable for the application
///    version (distinct builds get distinct versions, so version-gated queue
///    dispatch and recovery never mix incompatible code), and `"local"` for
///    the executor id (stable across restarts of a local process, so its
///    crashed runs are attributable to it).
#[derive(Clone, Debug, Default)]
pub struct EngineConfig {
    /// Application version stamped on runs and used to gate dequeue/recovery.
    pub app_version: Option<String>,
    /// This process's executor id, recorded as the owner of claimed runs.
    pub executor_id: Option<String>,
    /// Whether [`launch`](DurableEngine::launch) recovers this executor's
    /// pending workflows in the background on startup. `None` resolves to the
    /// default, **off** — recovery is opt-in because it is only sound when each
    /// live process has a *unique* executor id (recovering "this executor's"
    /// pending work assumes the previous owner is gone, not running concurrently).
    /// Enable it for a single-process app, or when you set a distinct
    /// `DBOS__VMID` per process; otherwise drive recovery yourself with
    /// [`recover_pending_for`](DurableEngine::recover_pending_for) after confirming
    /// the selected owners have stopped. Before launch, all executions in this
    /// executor's recovery snapshot must have stopped too; a unique executor id
    /// alone does not make it safe to recover work started before launch.
    pub recover_on_launch: Option<bool>,
    /// Automatic history retention. When set, [`launch`](DurableEngine::launch)
    /// starts a background sweeper that periodically enforces the policy via
    /// [`garbage_collect`](DurableEngine::garbage_collect); `None` (the
    /// default) means history is kept forever unless something else trims it.
    /// See [`RetentionPolicy`].
    pub retention: Option<RetentionPolicy>,
}

/// Automatic history-retention policy for [`EngineConfig::retention`]: how old
/// (or how numerous) terminal workflow history may get before a background
/// sweep deletes it via [`garbage_collect`](DurableEngine::garbage_collect).
///
/// A **durare extension**: no reference DBOS SDK offers client-side retention
/// (they enforce only a DBOS-Cloud-pushed policy). It is opt-in at runtime —
/// with no policy configured (the default), behavior is identical to the
/// reference SDKs.
///
/// At least one bound is required — [`launch`](DurableEngine::launch) rejects
/// a boundless policy. In-flight and still-queued work
/// (`PENDING`/`ENQUEUED`/`DELAYED`) is never collected regardless of the
/// bounds, and deleted history is unrecoverable (export first if you need an
/// archive).
///
/// Every executor configured with a policy sweeps independently; the delete is
/// idempotent, so a fleet needs no coordination — configuring one process or
/// all of them are both correct (sweep starts are jittered per executor so a
/// fleet's sweeps don't land on the database in lockstep). A DBOS-console
/// retention policy arriving over the conductor composes the same way: both
/// are cutoffs into the same idempotent delete, so the stricter one wins.
///
/// ```no_run
/// # use durare::{DurableEngine, EngineConfig, InMemoryProvider, RetentionPolicy, Result};
/// # use std::sync::Arc;
/// # use std::time::Duration;
/// # async fn run() -> Result<()> {
/// let config = EngineConfig::default().retention(
///     RetentionPolicy::new()
///         .period(Duration::from_secs(30 * 24 * 3600)) // keep 30 days
///         .max_rows(1_000_000),                        // and at most 1M workflows
/// );
/// let engine = DurableEngine::with_config(Arc::new(InMemoryProvider::new()), config).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct RetentionPolicy {
    /// Collect workflows that *finished* longer ago than this. (`completed_at`
    /// is the reference bound across the DBOS SDKs — a workflow created 100 days
    /// ago that finished yesterday has one day of history and survives a 90-day
    /// period.)
    pub period: Option<Duration>,
    /// Keep at most the newest N completed workflows: the Nth-newest
    /// `completed_at` becomes the cutoff. Must be positive. In-flight work is
    /// not counted against the limit.
    pub max_rows: Option<i64>,
    /// How often the sweeper enforces the policy. Defaults to one hour.
    pub sweep_interval: Duration,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            period: None,
            max_rows: None,
            sweep_interval: Duration::from_secs(3600),
        }
    }
}

impl RetentionPolicy {
    /// A policy with no bounds yet (set at least one) and an hourly sweep.
    pub fn new() -> Self {
        Self::default()
    }

    /// Collect workflows that finished longer ago than `period`.
    pub fn period(mut self, period: Duration) -> Self {
        self.period = Some(period);
        self
    }

    /// Keep at most the newest `max_rows` completed workflows.
    pub fn max_rows(mut self, max_rows: i64) -> Self {
        self.max_rows = Some(max_rows);
        self
    }

    /// Sweep every `interval` instead of the hourly default.
    pub fn sweep_interval(mut self, interval: Duration) -> Self {
        self.sweep_interval = interval;
        self
    }
}

impl EngineConfig {
    /// Set the application version (still overridden by `DBOS__APPVERSION`).
    pub fn app_version(mut self, version: impl Into<String>) -> Self {
        self.app_version = Some(version.into());
        self
    }

    /// Set the executor id (still overridden by `DBOS__VMID`).
    pub fn executor_id(mut self, id: impl Into<String>) -> Self {
        self.executor_id = Some(id.into());
        self
    }

    /// Enable [`launch`](DurableEngine::launch) recovering this executor's
    /// pending workflows on startup (off by default — see the field docs for why
    /// it is opt-in). Leave it off to drive recovery yourself via
    /// [`recover`](DurableEngine::recover).
    pub fn recover_on_launch(mut self, yes: bool) -> Self {
        self.recover_on_launch = Some(yes);
        self
    }

    /// Enable automatic history retention (see [`RetentionPolicy`]).
    pub fn retention(mut self, policy: RetentionPolicy) -> Self {
        self.retention = Some(policy);
        self
    }

    pub(crate) fn resolve_app_version(&self) -> String {
        if let Ok(v) = std::env::var("DBOS__APPVERSION") {
            if !v.is_empty() {
                return v;
            }
        }
        if let Some(v) = &self.app_version {
            return v.clone();
        }
        binary_version().to_string()
    }

    pub(crate) fn resolve_executor_id(&self) -> String {
        if let Ok(v) = std::env::var("DBOS__VMID") {
            if !v.is_empty() {
                return v;
            }
        }
        if let Some(v) = &self.executor_id {
            return v.clone();
        }
        "local".to_string()
    }

    pub(crate) fn resolve_recover_on_launch(&self) -> bool {
        self.recover_on_launch.unwrap_or(false)
    }
}

/// The default application version: a hex sha-256 of the running executable,
/// computed once per process. Distinct builds hash differently, so two
/// deployments sharing a system database never claim each other's queued or
/// recovering work. Falls back to `""` — meaning "unset", persisted as SQL
/// NULL and claimable by any executor — if the
/// executable cannot be read, with a warning.
fn binary_version() -> &'static str {
    static HASH: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    HASH.get_or_init(|| {
        let hash = || -> std::io::Result<String> {
            use sha2::{Digest, Sha256};
            let exe = std::env::current_exe()?.canonicalize()?;
            let mut file = std::fs::File::open(exe)?;
            let mut hasher = Sha256::new();
            std::io::copy(&mut file, &mut hasher)?;
            Ok(format!("{:x}", hasher.finalize()))
        };
        match hash() {
            Ok(h) => h,
            Err(e) => {
                tracing::warn!(error = %e, "failed to hash the executable for the default application version");
                String::new()
            }
        }
    })
}

/// Per-workflow start options.
///
/// `timeout` fixes a deadline when the workflow starts (at claim time for
/// queued workflows); a run that overruns it is cancelled.
/// How a queue-scoped deduplication-id collision is handled on enqueue.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DeduplicationPolicy {
    /// Reject the enqueue with a
    /// [`QueueDeduplicated`](crate::ErrorCode::QueueDeduplicated) error — the
    /// default.
    #[default]
    Reject,
    /// Instead of erroring, return a handle to the workflow already enqueued
    /// under this deduplication id. Requires a deduplication id.
    ReturnExisting,
}

/// Per-invocation options for starting or enqueuing a workflow — its
/// idempotency key, queue and priority, deduplication, timeout, app version, and
/// authenticated identity. Build with the chained setters (e.g.
/// [`WorkflowOptions::with_id`] then [`queue`](WorkflowOptions::queue)); all
/// fields default to unset.
#[derive(Clone, Default)]
pub struct WorkflowOptions {
    /// Explicit idempotency key. If `None`, a uuid is generated.
    pub workflow_id: Option<String>,
    /// Queue-scoped deduplication key.
    pub dedup_id: Option<String>,
    /// How a deduplication-id collision is handled (queued runs only); requires
    /// `dedup_id` when not [`Reject`](DeduplicationPolicy::Reject).
    pub dedup_policy: DeduplicationPolicy,
    /// Application version to stamp on this run, overriding the engine/client
    /// default. `None` uses the default (an empty default lets any executor
    /// claim the work).
    pub app_version: Option<String>,
    /// Route through this queue instead of running inline.
    pub queue: Option<String>,
    /// Dispatch priority within a queue; lower runs first.
    pub priority: i32,
    /// Partition key for a partitioned queue (see
    /// [`WorkflowQueue::partitioned`](crate::WorkflowQueue::partitioned)). Each
    /// partition gets its own concurrency / rate-limit budget. Ignored by
    /// non-partitioned queues and direct runs.
    pub partition_key: Option<String>,
    /// Wall-clock deadline for the whole workflow.
    pub timeout: Option<Duration>,
    /// Delay before the workflow becomes eligible to run (queued workflows
    /// only): it sits in `DELAYED` until the dispatcher transitions it.
    pub delay: Option<Duration>,
    /// User on whose behalf the workflow runs; persisted and readable from the
    /// workflow via [`DurableContext::authenticated_user`].
    pub authenticated_user: Option<String>,
    /// Role assumed for this run.
    pub assumed_role: Option<String>,
    /// Roles available to the authenticated user.
    pub authenticated_roles: Vec<String>,
    /// Custom attributes attached to the workflow at creation: arbitrary
    /// user-defined key-value metadata, searchable later via
    /// [`ListFilter::attributes`](crate::ListFilter::attributes) containment
    /// (Postgres). Not inherited by child workflows. Replace them later with
    /// [`DurableEngine::set_workflow_attributes`].
    pub attributes: Option<serde_json::Map<String, serde_json::Value>>,
    /// Config / instance name: routes this run to the handler registered for that
    /// instance under the same workflow name (see
    /// [`DurableEngine::register_configured`]), and is recorded so recovery
    /// re-dispatches to the same instance.
    pub config_name: Option<String>,
    /// Class / namespace name recorded on the row (cross-SDK metadata). Not used
    /// for routing on its own.
    pub class_name: Option<String>,
    /// Carry the current span's W3C trace context with the workflow, so its
    /// run — inline, queued, or recovered — parents under the caller's trace
    /// instead of starting its own. Stored in the attributes under the
    /// `dbos.otelContext` key the Python SDK uses; not inherited by child
    /// workflows. See [`observability`](crate::observability).
    #[cfg(feature = "otel")]
    #[cfg_attr(docsrs, doc(cfg(feature = "otel")))]
    pub propagate_trace_context: bool,
}

impl WorkflowOptions {
    pub(crate) fn validate_deduplication(&self, queue: Option<&str>) -> Result<()> {
        if self.partition_key.is_some() && self.dedup_id.is_some() {
            return Err(Error::app(
                "partition key and deduplication id cannot be used together",
            ));
        }
        if self.dedup_policy != DeduplicationPolicy::Reject {
            if self.dedup_id.is_none() {
                return Err(Error::app(
                    "a deduplication policy requires a deduplication id",
                ));
            }
            if queue.is_none_or(str::is_empty) {
                return Err(Error::app("a deduplication policy requires a queue name"));
            }
        }
        Ok(())
    }

    /// The id the run gets: the pinned one, or a fresh uuid. An explicit empty
    /// id means "assign one for me", so an empty id is never persisted.
    pub(crate) fn id_or_fresh(&self) -> String {
        self.workflow_id
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
    }

    /// Convenience: options that only pin the workflow id.
    pub fn with_id(id: impl Into<String>) -> Self {
        Self {
            workflow_id: Some(id.into()),
            ..Default::default()
        }
    }

    /// Enqueue onto the named queue instead of running in-process: the row is
    /// persisted `ENQUEUED` and a dispatcher on any executor claims it. Pair with
    /// [`start`](DurableEngine::start)/[`start_with`](DurableEngine::start_with).
    pub fn queue(mut self, name: impl Into<String>) -> Self {
        self.queue = Some(name.into());
        self
    }

    /// Set the user the workflow runs on behalf of.
    pub fn authenticated_user(mut self, user: impl Into<String>) -> Self {
        self.authenticated_user = Some(user.into());
        self
    }

    /// Set the role assumed for this run.
    pub fn assumed_role(mut self, role: impl Into<String>) -> Self {
        self.assumed_role = Some(role.into());
        self
    }

    /// Attach custom attributes (see [`WorkflowOptions::attributes`]).
    pub fn attributes(mut self, attributes: serde_json::Map<String, serde_json::Value>) -> Self {
        self.attributes = Some(attributes);
        self
    }

    /// Carry the current trace context with the workflow (see
    /// [`WorkflowOptions::propagate_trace_context`]).
    #[cfg(feature = "otel")]
    #[cfg_attr(docsrs, doc(cfg(feature = "otel")))]
    pub fn propagate_trace_context(mut self) -> Self {
        self.propagate_trace_context = true;
        self
    }

    /// Set the partition key for a partitioned queue.
    pub fn partition_key(mut self, key: impl Into<String>) -> Self {
        self.partition_key = Some(key.into());
        self
    }

    /// Set the queue-scoped deduplication id.
    pub fn dedup_id(mut self, id: impl Into<String>) -> Self {
        self.dedup_id = Some(id.into());
        self
    }

    /// Set how a deduplication-id collision is handled (see
    /// [`DeduplicationPolicy`]).
    pub fn dedup_policy(mut self, policy: DeduplicationPolicy) -> Self {
        self.dedup_policy = policy;
        self
    }

    /// Route this run to the handler registered for a configured instance under
    /// the same workflow name (see [`DurableEngine::register_configured`]).
    pub fn config_name(mut self, name: impl Into<String>) -> Self {
        self.config_name = Some(name.into());
        self
    }

    /// Set the class / namespace name recorded on the row (cross-SDK metadata).
    pub fn class_name(mut self, name: impl Into<String>) -> Self {
        self.class_name = Some(name.into());
        self
    }

    /// Stamp a specific application version on this run, overriding the default.
    pub fn app_version(mut self, version: impl Into<String>) -> Self {
        self.app_version = Some(version.into());
        self
    }

    /// Set the roles available to the authenticated user.
    pub fn authenticated_roles<I, S>(mut self, roles: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.authenticated_roles = roles.into_iter().map(Into::into).collect();
        self
    }
}

/// One message in a bulk send ([`DurableEngine::send_bulk`],
/// [`DurableContext::send_bulk`](crate::DurableContext::send_bulk),
/// [`Client::send_bulk`](crate::Client::send_bulk)): its own destination,
/// topic, and optional at-most-once idempotency key. Mixed payload types in
/// one batch: use `T = serde_json::Value`.
#[derive(Clone, Debug)]
pub struct SendMessage<T> {
    /// Destination workflow id.
    pub destination_id: String,
    /// Topic the destination's `recv` listens on.
    pub topic: String,
    /// The message payload.
    pub message: T,
    /// Optional at-most-once key, scoped per destination like
    /// [`send_with_idempotency_key`](DurableEngine::send_with_idempotency_key);
    /// the same key must not repeat within one bulk call.
    pub idempotency_key: Option<String>,
}

impl<T> SendMessage<T> {
    /// A message for `destination_id` on `topic`, without an idempotency key.
    pub fn new(destination_id: impl Into<String>, message: T, topic: impl Into<String>) -> Self {
        Self {
            destination_id: destination_id.into(),
            topic: topic.into(),
            message,
            idempotency_key: None,
        }
    }

    /// Attach an at-most-once idempotency key.
    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

/// The attributes column for a new run: the caller's attributes plus, when
/// asked, the current trace context, or `NULL` when that leaves nothing.
pub(crate) fn attributes_for_row(opts: &WorkflowOptions) -> Option<Value> {
    let attributes = opts.attributes.clone();
    #[cfg(feature = "otel")]
    let attributes = if opts.propagate_trace_context {
        crate::otel::with_current_carrier(attributes)
    } else {
        attributes
    };
    attributes.filter(|m| !m.is_empty()).map(Value::Object)
}

/// Validate a bulk-send batch and serialize it to provider rows: duplicate
/// provided idempotency keys are rejected up front (each names a distinct
/// at-most-once delivery — a repeat within one call is a caller bug, matching
/// the reference behavior), payloads are serialized once.
/// One message from outside any workflow, for the engine's and the client's
/// `send`: the topic as the API spells it, the payload serialized here.
pub(crate) async fn send_one<T: Serialize>(
    provider: &dyn StateProvider,
    destination_id: &str,
    message: T,
    topic: &str,
    idempotency_key: Option<&str>,
) -> Result<()> {
    provider
        .insert_notification(
            destination_id,
            crate::provider::wire_topic(topic),
            serde_json::to_value(message)?,
            idempotency_key,
        )
        .await
}

pub(crate) fn prepare_bulk<T: Serialize>(
    messages: &[SendMessage<T>],
) -> Result<Vec<crate::provider::NotificationInsert>> {
    let mut keys: Vec<&str> = messages
        .iter()
        .filter_map(|m| m.idempotency_key.as_deref())
        .collect();
    keys.sort_unstable();
    let mut duplicates: Vec<&str> = keys
        .windows(2)
        .filter(|w| w[0] == w[1])
        .map(|w| w[0])
        .collect();
    duplicates.dedup();
    if !duplicates.is_empty() {
        return Err(Error::app(format!(
            "send_bulk received duplicate idempotency keys: {}",
            duplicates.join(", ")
        )));
    }
    messages
        .iter()
        .map(|m| {
            Ok(crate::provider::NotificationInsert::new(
                &m.destination_id,
                &m.topic,
                serde_json::to_value(&m.message)?,
                m.idempotency_key.as_deref(),
            ))
        })
        .collect()
}

/// A point-in-time readiness report from [`DurableEngine::health`].
///
/// Each axis is `None` when healthy and carries the failure reason otherwise,
/// so a probe handler can render the whole story without re-deriving it.
#[derive(Debug, Clone)]
pub struct HealthReport {
    /// The state backend: `None` when it is reachable and its dbos system
    /// schema is present and current; the reason otherwise (connection error,
    /// schema missing, schema behind this binary).
    pub database: Option<String>,
    /// Work dispatch: `None` when this process is claiming work — launched,
    /// not deactivated, not shut down, every dispatcher task alive; the
    /// reason otherwise.
    pub dispatch: Option<String>,
}

impl HealthReport {
    /// Ready to serve: every axis is healthy.
    pub fn is_ready(&self) -> bool {
        self.database.is_none() && self.dispatch.is_none()
    }
}

/// A point-in-time metrics snapshot from [`DurableEngine::metrics`] — the
/// poll-style shape (like tokio's runtime metrics): read it on your exporter's
/// scrape interval and map the fields onto whatever metrics system you run.
/// The `*_total` counters are process-lifetime and monotonic; the rest are
/// instantaneous.
#[derive(Debug, Clone)]
pub struct EngineMetrics {
    /// Workflow-run tasks currently in flight on this process (a background
    /// launch-recovery dispatch, while active, counts as one).
    pub workflows_in_flight: usize,
    /// `ENQUEUED` workflows per registered queue (the shared internal queue
    /// included) — work waiting fleet-wide, not just for this process. Every
    /// registered queue has an entry, so exporters see stable keys.
    pub queue_depth: HashMap<String, i64>,
    /// Workflows this process re-dispatched through recovery.
    pub workflows_recovered_total: u64,
    /// Step retry attempts (each backoff-and-rerun of a retrying step body).
    pub step_retries_total: u64,
    /// Workflows this process parked in `MAX_RECOVERY_ATTEMPTS_EXCEEDED`.
    pub dead_lettered_total: u64,
    /// Failed dequeue polls across this process's queue dispatchers.
    pub dequeue_errors_total: u64,
    /// Workflows this process deleted through garbage collection — manual
    /// [`garbage_collect`](DurableEngine::garbage_collect) calls and the
    /// [`RetentionPolicy`] sweeper both count.
    pub workflows_collected_total: u64,
}

/// The durable execution engine.
///
/// Holds the state backend, a registry of workflow functions by name, and this
/// process's identity (`executor_id`, `app_version`). There is no separate
/// server process: the engine is a library that lives in your worker and talks
/// directly to the [`StateProvider`].
pub struct DurableEngine {
    provider: Arc<dyn StateProvider>,
    workflows: HashMap<String, WorkflowFn>,
    queue_config: Arc<std::sync::RwLock<QueueConfig>>,
    /// If set, only these registered queues get a dispatcher at
    /// [`launch`](Self::launch); `None` dispatches every registered queue. Set
    /// by [`listen_queues`](Self::listen_queues).
    /// `(workflow_name, cron_spec)` for `#[workflow(schedule = …)]` workflows;
    /// each gets a scheduler task in [`launch`](Self::launch).
    scheduled: Vec<(String, String)>,
    executor_id: String,
    app_version: String,
    /// Recovery re-dispatches beyond this count park the workflow in
    /// `MAX_RECOVERY_ATTEMPTS_EXCEEDED`.
    max_recovery_attempts: i32,
    /// Whether [`launch`](Self::launch) recovers this executor's pending
    /// workflows in the background on startup (off by default; opt-in). See
    /// [`EngineConfig::recover_on_launch`].
    recover_on_launch: bool,
    /// Automatic history retention enforced by a [`launch`](Self::launch)-spawned
    /// sweeper, if configured. See [`EngineConfig::retention`].
    retention: Option<RetentionPolicy>,
    /// Required-roles declarations keyed by workflow name; see
    /// [`require_roles`](Self::require_roles).
    required_roles: HashMap<String, Vec<String>>,
    /// Per-workflow recovery-attempt caps keyed by workflow name; see
    /// [`max_recovery_attempts_for`](Self::max_recovery_attempts_for).
    recovery_caps: Arc<std::sync::RwLock<HashMap<String, i32>>>,
    /// Cancelled by [`shutdown`](Self::shutdown) to stop the background loops.
    /// [`launch`](Self::launch) installs a fresh token after a shutdown, since a
    /// cancelled token can't be reset.
    shutdown_token: Arc<std::sync::Mutex<CancellationToken>>,
    /// Set by [`deactivate`](Self::deactivate): this process stops claiming new
    /// work (dispatchers/scheduler aborted) but keeps serving in-flight runs and
    /// the admin server. Idempotent.
    deactivated: Arc<AtomicBool>,
    automatic_recovery_stop: CancellationToken,
    /// Tracks every in-flight workflow-run task so [`shutdown`](Self::shutdown)
    /// can drain them before returning. A run is spawned *through* the tracker,
    /// so it is counted from the instant it is created — no separate guard to
    /// keep in sync.
    tasks: TaskTracker,
    /// Per-queue dispatcher tasks spawned by [`launch`](Self::launch).
    dispatchers: std::sync::Mutex<Vec<JoinHandle<()>>>,
    /// Shared execution core, built once from the registrations on first run and
    /// reused by every run path (and by workflows that start child workflows).
    runtime: std::sync::OnceLock<Arc<Runtime>>,
}

/// Builds a [`DurableEngine`] with a complete, conflict-checked registry.
///
/// Obtained from [`DurableEngine::builder`] or [`DurableEngine::connect`].
/// Collect all registrations, then call [`build`](Self::build) once. Registering
/// is only possible on the builder — so, unlike the [`new`](DurableEngine::new) +
/// `&mut` [`register`](DurableEngine::register) path, a registration after the
/// engine is running cannot be expressed, and a duplicate name is a build-time
/// [`Error::ConflictingRegistration`] instead of a silent overwrite.
pub struct DurableEngineBuilder {
    provider: Arc<dyn StateProvider>,
    config: EngineConfig,
    /// Explicit registrations in call order (keyed like the engine's map: plain
    /// `name`, or `name/config` for a configured instance).
    workflows: Vec<(String, WorkflowFn)>,
    queues: Vec<WorkflowQueue>,
    listen_filter: Option<std::collections::HashSet<String>>,
    max_recovery_attempts: i32,
    required_roles: HashMap<String, Vec<String>>,
    recovery_caps: HashMap<String, i32>,
}

impl DurableEngineBuilder {
    /// Register a workflow handler under `name`. See [`DurableEngine::register`].
    pub fn register<I, O, F, Fut>(&mut self, name: &str, f: F) -> &mut Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(DurableContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        self.workflows.push((name.to_string(), erase(f)));
        self
    }

    /// Register a configured-instance handler. See
    /// [`DurableEngine::register_configured`].
    pub fn register_configured<I, O, F, Fut>(
        &mut self,
        name: &str,
        config_name: &str,
        f: F,
    ) -> &mut Self
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(DurableContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        self.workflows
            .push((registry_key(name, Some(config_name)), erase(f)));
        self
    }

    /// Register a durable queue. See [`DurableEngine::register_queue`].
    pub fn register_queue(&mut self, queue: WorkflowQueue) -> &mut Self {
        self.queues.push(queue);
        self
    }

    /// Declare the roles required to invoke workflow `name` — see
    /// [`DurableEngine::require_roles`]. Validated against the registrations
    /// at [`build`](Self::build).
    pub fn require_roles<I, S>(&mut self, name: impl Into<String>, roles: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.required_roles
            .insert(name.into(), roles.into_iter().map(Into::into).collect());
        self
    }

    /// Restrict which registered queues this process dispatches. See
    /// [`DurableEngine::listen_queues`].
    pub fn listen_queues<I, S>(&mut self, names: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.listen_filter = Some(names.into_iter().map(Into::into).collect());
        self
    }

    /// Set the application version (still overridden by `DBOS__APPVERSION`). See
    /// [`EngineConfig`].
    pub fn app_version(&mut self, version: impl Into<String>) -> &mut Self {
        self.config.app_version = Some(version.into());
        self
    }

    /// Set this process's executor id (still overridden by `DBOS__VMID`).
    pub fn executor_id(&mut self, id: impl Into<String>) -> &mut Self {
        self.config.executor_id = Some(id.into());
        self
    }

    /// Enable [`launch`](DurableEngine::launch) recovering this executor's
    /// pending workflows on startup (off by default; opt-in). See
    /// [`EngineConfig::recover_on_launch`].
    pub fn recover_on_launch(&mut self, yes: bool) -> &mut Self {
        self.config.recover_on_launch = Some(yes);
        self
    }

    /// Set the recovery-attempt cap before a workflow is parked in
    /// `MAX_RECOVERY_ATTEMPTS_EXCEEDED` (default 100). Counts successful recovery
    /// claims after process loss or infrastructure interruption;
    /// it is not a process-crash counter. Repeated storage outages can exhaust
    /// this budget even when the workflow code is healthy. Checkpoint progress
    /// does not reset it; explicit resume resets the count. Workflow-body panics
    /// park immediately with zero automatic body retries, independently of this cap.
    pub fn max_recovery_attempts(&mut self, max: i32) -> &mut Self {
        self.max_recovery_attempts = max;
        self
    }

    /// Cap recovery attempts for workflow `name` alone, overriding
    /// [`max_recovery_attempts`](Self::max_recovery_attempts). See
    /// [`DurableEngine::max_recovery_attempts_for`].
    pub fn max_recovery_attempts_for(&mut self, name: impl Into<String>, max: i32) -> &mut Self {
        self.recovery_caps.insert(name.into(), max);
        self
    }

    /// Initialize the backend and build the engine, collecting every
    /// `#[durare::workflow]` in the binary plus the explicit registrations into
    /// one registry. Errors with [`Error::ConflictingRegistration`] if any name
    /// (or configured-instance key) is registered twice.
    pub async fn build(self) -> Result<DurableEngine> {
        let app_version = self.config.resolve_app_version();
        let executor_id = self.config.resolve_executor_id();
        self.provider.init().await?;

        let mut workflows: HashMap<String, WorkflowFn> = HashMap::new();
        let mut scheduled = Vec::new();
        // Reserve the internal debouncer workflow first, so a user workflow
        // colliding with its reserved name is rejected by the checks below
        // rather than silently overwriting — or being overwritten by — it.
        workflows.insert(
            crate::debounce::DEBOUNCER_WF.to_string(),
            erase(crate::debounce::internal_debouncer),
        );
        // Auto-registered `#[durare::workflow]`s.
        let mut recovery_caps = HashMap::new();
        for reg in inventory::iter::<WorkflowRegistration> {
            if workflows
                .insert(reg.name.to_string(), (reg.builder)())
                .is_some()
            {
                return Err(Error::conflicting_registration(reg.name));
            }
            if let Some(spec) = reg.schedule {
                scheduled.push((reg.name.to_string(), spec.to_string()));
            }
        }
        for cap in inventory::iter::<WorkflowRecoveryCap> {
            recovery_caps.insert(cap.name.to_string(), cap.max_recovery_attempts);
        }
        // An explicit cap overrides the attribute's.
        recovery_caps.extend(self.recovery_caps);
        // Explicit registrations — strict: no silent overwrite.
        for (key, f) in self.workflows {
            if workflows.insert(key.clone(), f).is_some() {
                return Err(Error::conflicting_registration(key));
            }
        }

        // A required-roles declaration or a recovery cap must name a
        // registered workflow.
        for name in self.required_roles.keys().chain(recovery_caps.keys()) {
            if !is_registered(&workflows, name) {
                return Err(Error::UnknownWorkflow(name.clone()));
            }
        }

        // Reserve the internal queue first, then add user queues strictly: a
        // duplicate queue name — or a collision with the reserved internal
        // queue that resume/fork/debouncer route through — is rejected, not
        // silently merged.
        let mut queues = HashMap::new();
        queues.insert(INTERNAL_QUEUE.to_string(), Arc::new(internal_queue()));
        for q in self.queues {
            let name = q.name.clone();
            if queues.insert(name.clone(), Arc::new(q)).is_some() {
                return Err(Error::conflicting_registration(name));
            }
        }

        Ok(DurableEngine {
            provider: self.provider,
            workflows,
            queue_config: Arc::new(std::sync::RwLock::new(QueueConfig {
                queues,
                listen_filter: self.listen_filter.clone(),
            })),
            scheduled,
            executor_id,
            app_version,
            max_recovery_attempts: self.max_recovery_attempts,
            recover_on_launch: self.config.resolve_recover_on_launch(),
            retention: self.config.retention,
            required_roles: self.required_roles,
            recovery_caps: Arc::new(std::sync::RwLock::new(recovery_caps)),
            shutdown_token: Arc::new(std::sync::Mutex::new(CancellationToken::new())),
            deactivated: Arc::new(AtomicBool::new(false)),
            automatic_recovery_stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
            dispatchers: std::sync::Mutex::new(Vec::new()),
            runtime: std::sync::OnceLock::new(),
        })
    }
}

impl DurableEngine {
    /// Create an engine with a generated executor id and a default app version.
    ///
    /// Every workflow annotated with `#[durare::workflow]` anywhere in the binary
    /// is auto-registered here (via `inventory`).
    ///
    /// The application version and executor id resolve as
    /// [`EngineConfig`] documents: `DBOS__APPVERSION` / `DBOS__VMID` environment
    /// overrides, then a sha-256 of the running executable / `"local"`.
    pub async fn new(provider: Arc<dyn StateProvider>) -> Result<Self> {
        Self::with_config(provider, EngineConfig::default()).await
    }

    /// Like [`new`](Self::new) but pins the application version used to stamp and
    /// version-gate workflows (recovery only re-runs rows of a matching version).
    /// A non-empty `DBOS__APPVERSION` environment variable still wins.
    pub async fn new_with_version(
        provider: Arc<dyn StateProvider>,
        app_version: impl Into<String>,
    ) -> Result<Self> {
        Self::with_config(
            provider,
            EngineConfig {
                app_version: Some(app_version.into()),
                ..Default::default()
            },
        )
        .await
    }

    /// Build an engine with explicit [`EngineConfig`] settings; anything left
    /// `None` resolves from the environment, then to the documented default.
    pub async fn with_config(
        provider: Arc<dyn StateProvider>,
        config: EngineConfig,
    ) -> Result<Self> {
        let app_version = config.resolve_app_version();
        let executor_id = config.resolve_executor_id();
        provider.init().await?;
        let mut workflows = HashMap::new();
        let mut scheduled = Vec::new();
        let mut recovery_caps = HashMap::new();
        for reg in inventory::iter::<WorkflowRegistration> {
            workflows.insert(reg.name.to_string(), (reg.builder)());
            if let Some(spec) = reg.schedule {
                scheduled.push((reg.name.to_string(), spec.to_string()));
            }
        }
        for cap in inventory::iter::<WorkflowRecoveryCap> {
            recovery_caps.insert(cap.name.to_string(), cap.max_recovery_attempts);
        }
        // The internal debouncer workflow is always available (operates over
        // JSON, so one registration serves every debounced target).
        workflows.insert(
            crate::debounce::DEBOUNCER_WF.to_string(),
            erase(crate::debounce::internal_debouncer),
        );
        let mut queues = HashMap::new();
        queues.insert(INTERNAL_QUEUE.to_string(), Arc::new(internal_queue()));
        Ok(Self {
            provider,
            workflows,
            queue_config: Arc::new(std::sync::RwLock::new(QueueConfig {
                queues,
                listen_filter: None,
            })),
            scheduled,
            executor_id,
            app_version,
            max_recovery_attempts: 100,
            recover_on_launch: config.resolve_recover_on_launch(),
            retention: config.retention,
            required_roles: HashMap::new(),
            recovery_caps: Arc::new(std::sync::RwLock::new(recovery_caps)),
            shutdown_token: Arc::new(std::sync::Mutex::new(CancellationToken::new())),
            deactivated: Arc::new(AtomicBool::new(false)),
            automatic_recovery_stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
            dispatchers: std::sync::Mutex::new(Vec::new()),
            runtime: std::sync::OnceLock::new(),
        })
    }

    /// Start building an engine over `provider`, sealing registration behind
    /// [`build`](DurableEngineBuilder::build).
    ///
    /// This is the recommended construction path. Unlike [`new`](Self::new) +
    /// [`register`](Self::register), the builder collects every registration up
    /// front and `build()` rejects a duplicate workflow name with
    /// [`Error::ConflictingRegistration`] — so an ambiguous name→function
    /// registry (which recovery cannot dispatch correctly) is a build-time error
    /// rather than a silent last-writer-wins overwrite. Every
    /// `#[durare::workflow]` in the binary is collected automatically, as with
    /// [`new`](Self::new).
    ///
    /// ```no_run
    /// # use durare::{DurableEngine, PostgresProvider};
    /// # async fn f() -> durare::Result<()> {
    /// # let provider = std::sync::Arc::new(PostgresProvider::connect("postgres://localhost/db").await?);
    /// let mut b = DurableEngine::builder(provider);
    /// b.app_version("1.2.0");
    /// let engine = b.build().await?;
    /// # Ok(()) }
    /// ```
    pub fn builder(provider: Arc<dyn StateProvider>) -> DurableEngineBuilder {
        DurableEngineBuilder {
            provider,
            config: EngineConfig::default(),
            workflows: Vec::new(),
            queues: Vec::new(),
            listen_filter: None,
            max_recovery_attempts: 100,
            required_roles: HashMap::new(),
            recovery_caps: HashMap::new(),
        }
    }

    /// Connect to a state backend from a URL and return a [builder](DurableEngineBuilder).
    ///
    /// The scheme selects the provider: `postgres://…` / `postgresql://…` →
    /// [`PostgresProvider`](crate::PostgresProvider), `sqlite://…` /
    /// `sqlite::memory:` → [`SqliteProvider`](crate::SqliteProvider), and
    /// `memory:` / `memory://` → [`InMemoryProvider`](crate::InMemoryProvider).
    /// For a custom pool or system-DB schema, construct the provider yourself and
    /// use [`builder`](Self::builder).
    ///
    /// ```no_run
    /// # use durare::DurableEngine;
    /// # async fn f() -> durare::Result<()> {
    /// let engine = DurableEngine::connect("postgres://localhost/db").await?.build().await?;
    /// # Ok(()) }
    /// ```
    pub async fn connect(url: &str) -> Result<DurableEngineBuilder> {
        if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            #[cfg(feature = "postgres")]
            return Ok(Self::builder(Arc::new(
                crate::PostgresProvider::connect(url).await?,
            )));
            #[cfg(not(feature = "postgres"))]
            return Err(crate::error::Error::app(format!(
                "`{url}` is a Postgres URL but the `postgres` feature is not enabled"
            )));
        }
        if url.starts_with("sqlite:") {
            #[cfg(feature = "sqlite")]
            return Ok(Self::builder(Arc::new(
                crate::SqliteProvider::connect(url).await?,
            )));
            #[cfg(not(feature = "sqlite"))]
            return Err(crate::error::Error::app(format!(
                "`{url}` is a SQLite URL but the `sqlite` feature is not enabled"
            )));
        }
        if url == "memory:" || url == "memory://" {
            return Ok(Self::builder(Arc::new(crate::InMemoryProvider::new())));
        }
        Err(crate::error::Error::app(format!(
            "unrecognized state-backend URL scheme in `{url}` \
             (expected postgres://, sqlite://, or memory:)"
        )))
    }

    /// The shared execution core, built once from the current registrations.
    ///
    /// Workflow handlers are captured on the first run. Queue registrations
    /// remain shared with the engine and may be added until `launch`.
    fn runtime(&self) -> Arc<Runtime> {
        self.runtime
            .get_or_init(|| {
                Arc::new(Runtime {
                    provider: self.provider.clone(),
                    workflows: self.workflows.clone(),
                    queue_config: self.queue_config.clone(),
                    required_roles: self.required_roles.clone(),
                    recovery_caps: self.recovery_caps.clone(),
                    executor_id: self.executor_id.clone(),
                    app_version: self.app_version.clone(),
                    tasks: self.tasks.clone(),
                    counters: EngineCounters::default(),
                    shutdown_token: self.shutdown_token.clone(),
                    max_recovery_attempts: self.max_recovery_attempts,
                    automatic_recovery_stop: self.automatic_recovery_stop.clone(),
                })
            })
            .clone()
    }

    /// This process's unique executor id.
    pub fn executor_id(&self) -> &str {
        &self.executor_id
    }

    /// The application version stamped onto workflows started here.
    pub fn app_version(&self) -> &str {
        &self.app_version
    }

    /// The shared state backend.
    pub(crate) fn provider(&self) -> &Arc<dyn StateProvider> {
        &self.provider
    }

    /// A [`Debouncer`](crate::Debouncer) for `target_workflow`: coalesce rapid
    /// repeated triggers (grouped by key) into a single delayed run with the
    /// latest input. The target must be registered, and a launched engine must
    /// dispatch the queue the run waits on (the internal queue unless the
    /// debouncer's options name another).
    pub fn debouncer(&self, target_workflow: &str) -> crate::debounce::Debouncer<'_> {
        crate::debounce::Debouncer::new(self, target_workflow)
    }

    /// Whether this engine can run `target` the way `opts` ask: registered
    /// here, as for [`start`](Self::start), and on a queue it knows. Checked
    /// before a debounce touches the database, since a bounce that lands on an
    /// existing run would otherwise never reach the enqueue that reports it.
    pub(crate) fn check_run_target(&self, target: &str, opts: &WorkflowOptions) -> Result<()> {
        let rt = self.runtime();
        if !rt
            .workflows
            .contains_key(&registry_key(target, opts.config_name.as_deref()))
        {
            return Err(Error::UnknownWorkflow(target.to_string()));
        }
        if let Some(queue) = &opts.queue {
            if !rt
                .queue_config
                .read()
                .expect("queue configuration lock poisoned")
                .queues
                .contains_key(queue)
            {
                return Err(Error::UnknownQueue(queue.clone()));
            }
        }
        Ok(())
    }

    /// Enqueue a run of `name` from `opts`, letting `stamp` set on the row what
    /// options cannot carry. Returns the run's id.
    pub(crate) async fn enqueue_stamped(
        &self,
        name: &str,
        input: Value,
        opts: &WorkflowOptions,
        stamp: impl FnOnce(&mut WorkflowStatus),
    ) -> Result<String> {
        let (row, _, _) = self
            .runtime()
            .insert_stamped_run(name, input, opts, stamp)
            .await?;
        Ok(row.id)
    }

    /// Register a workflow under `name`.
    ///
    /// The handler is a plain async function `(DurableContext, Input) -> Result<Output>`.
    /// `Input` and `Output` only need to be serde-serializable.
    pub fn register<I, O, F, Fut>(&mut self, name: &str, f: F)
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(DurableContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        self.workflows.insert(name.to_string(), erase(f));
    }

    /// Register a workflow handler for a **configured instance** under `name`.
    ///
    /// Several instances can share one workflow `name`, each distinguished by its
    /// `config_name`. A run started or enqueued with a matching
    /// [`WorkflowOptions::config_name`] is dispatched to that instance's handler,
    /// and because the config name is persisted on the row, recovery re-dispatches
    /// to the same one. Register every instance (with the same config name) on
    /// each process start, before [`launch`](Self::launch). The instance's state
    /// is simply captured by the handler closure.
    pub fn register_configured<I, O, F, Fut>(&mut self, name: &str, config_name: &str, f: F)
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(DurableContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O>> + Send + 'static,
    {
        self.workflows
            .insert(registry_key(name, Some(config_name)), erase(f));
    }

    /// Register a durable queue. Must be called before [`launch`](Self::launch);
    /// enqueueing to an unregistered queue is an error.
    pub fn register_queue(&mut self, queue: WorkflowQueue) {
        self.queue_config
            .write()
            .expect("queue configuration lock poisoned")
            .queues
            .insert(queue.name.clone(), Arc::new(queue));
    }

    /// Declare the roles required to invoke workflow `name`: before the body
    /// runs — on **every** execution path (direct, queued, scheduled, child,
    /// recovery) — the run's [`AuthContext`](crate::AuthContext) must hold at
    /// least one of `roles`, and the first match becomes the run's assumed
    /// role. A run that fails the check is finalized `ERROR` with a typed
    /// [`Error::NotAuthorized`] — terminal by construction, since the
    /// persisted auth context can never satisfy the check on a retry.
    ///
    /// Must be called before [`launch`](Self::launch), which validates that
    /// `name` is a registered workflow. A workflow with no declaration is
    /// unrestricted (the default).
    pub fn require_roles<I, S>(&mut self, name: impl Into<String>, roles: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.required_roles
            .insert(name.into(), roles.into_iter().map(Into::into).collect());
        self
    }

    /// Cap recovery attempts for workflow `name` alone: its runs are parked in
    /// `MAX_RECOVERY_ATTEMPTS_EXCEEDED` after `max` recovery claims, whatever
    /// the engine-wide [`max_recovery_attempts`](DurableEngineBuilder::max_recovery_attempts)
    /// says. The cap belongs to the registration, not the stored workflow, so
    /// a process that does not register `name` applies its own default to that
    /// workflow's queued runs. It applies to every configured instance of
    /// `name`, and overrides a `#[workflow(max_recovery_attempts = N)]`
    /// attribute on the definition.
    ///
    /// Must be called before [`launch`](Self::launch), which validates that
    /// `name` is a registered workflow.
    pub fn max_recovery_attempts_for(&mut self, name: impl Into<String>, max: i32) -> &mut Self {
        self.recovery_caps
            .write()
            .expect("recovery caps poisoned")
            .insert(name.into(), max);
        self
    }

    /// Whether [`launch`](Self::launch) has started this engine's dispatchers.
    fn is_launched(&self) -> bool {
        !self
            .dispatchers
            .lock()
            .expect("dispatcher lock poisoned")
            .is_empty()
    }

    /// Restrict which registered queues this process dispatches at
    /// [`launch`](Self::launch) to the named subset. By default every registered
    /// queue gets a dispatcher; call this before `launch` to have a process
    /// that *enqueues* to many queues but only *runs* work from some of them.
    /// Names that are not registered are ignored.
    ///
    /// # Errors
    ///
    /// An application error once the engine is launched: the dispatcher set is
    /// fixed while running, and the filter is left unchanged.
    pub fn listen_queues<I, S>(&mut self, names: I) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if self.is_launched() {
            return Err(Error::app(
                "listen_queues must be called before launch; the dispatcher set is fixed while running",
            ));
        }
        self.queue_config
            .write()
            .expect("queue configuration lock poisoned")
            .listen_filter = Some(names.into_iter().map(Into::into).collect());
        Ok(())
    }

    /// All queues registered on this engine, sorted by name. Includes queues this
    /// process does not dispatch (see [`listen_queues`](Self::listen_queues)).
    pub fn list_registered_queues(&self) -> Vec<WorkflowQueue> {
        let mut queues: Vec<WorkflowQueue> = self
            .queue_config
            .read()
            .expect("queue configuration lock poisoned")
            .queues
            .values()
            .filter(|q| q.name != INTERNAL_QUEUE)
            .map(|q| (**q).clone())
            .collect();
        queues.sort_by(|a, b| a.name.cmp(&b.name));
        queues
    }

    /// Every queue persisted in the shared `queues` table, sorted by name — the
    /// database-backed, fleet-wide registry (queues any executor registered
    /// against this database persist on `launch`). Unlike
    /// [`list_registered_queues`](Self::list_registered_queues), which returns
    /// only the queues registered in *this* process, this reads the table the
    /// conductor and the DBOS control plane use.
    pub async fn list_queues(&self) -> Result<Vec<WorkflowQueue>> {
        self.provider.list_queues().await
    }

    /// All workflows registered on this engine — both `#[durare::workflow]`
    /// auto-registrations and manual [`register`](Self::register) calls — sorted
    /// by name. Each entry carries its cron schedule if it is a scheduled
    /// workflow.
    pub fn list_registered_workflows(&self) -> Vec<RegisteredWorkflow> {
        let schedules: HashMap<&str, &str> = self
            .scheduled
            .iter()
            .map(|(name, spec)| (name.as_str(), spec.as_str()))
            .collect();
        let mut out: Vec<RegisteredWorkflow> = self
            .workflows
            .keys()
            .map(|name| RegisteredWorkflow {
                name: name.clone(),
                cron_schedule: schedules.get(name.as_str()).map(|s| s.to_string()),
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// The subset of [`list_registered_workflows`](Self::list_registered_workflows)
    /// that are scheduled (have a cron schedule), sorted by name.
    pub fn list_scheduled_workflows(&self) -> Vec<RegisteredWorkflow> {
        let mut out = self.list_registered_workflows();
        out.retain(|w| w.cron_schedule.is_some());
        out
    }

    /// Create a durable cron schedule that fires `workflow_name` on each tick of
    /// `cron` (a 6-field, second-precision spec). The reconciler started by
    /// [`launch`](Self::launch) installs it on its next pass.
    ///
    /// # Errors
    ///
    /// Fails if the cron spec or `ScheduleOptions` timezone is invalid, the
    /// workflow is not registered here, or a schedule with this name already
    /// exists.
    #[doc(alias = "cron")]
    pub async fn create_schedule(
        &self,
        schedule_name: &str,
        workflow_name: &str,
        cron: &str,
        opts: ScheduleOptions,
    ) -> Result<()> {
        if schedule_name.is_empty() {
            return Err(Error::app("schedule_name is required"));
        }
        parse_cron(cron)?;
        if let Some(tz) = &opts.cron_timezone {
            parse_timezone(tz)?;
        }
        if !self.workflows.contains_key(workflow_name) {
            return Err(Error::UnknownWorkflow(workflow_name.to_string()));
        }
        let schedule = WorkflowSchedule {
            schedule_id: uuid::Uuid::new_v4().to_string(),
            schedule_name: schedule_name.to_string(),
            workflow_name: workflow_name.to_string(),
            schedule: cron.to_string(),
            status: ScheduleStatus::Active,
            context: opts.context,
            last_fired_at: None,
            automatic_backfill: opts.automatic_backfill,
            cron_timezone: opts.cron_timezone,
            queue_name: opts.queue_name,
        };
        self.provider.create_schedule(&schedule).await
    }

    /// Update only the supplied definition fields of an existing schedule.
    /// Preserves its id, active/paused status, and last fired tick. Live loops
    /// pick up changes on the next reconciliation pass. An empty update still
    /// errors for an unknown schedule. Nullable fields can be explicitly cleared.
    pub async fn update_schedule(&self, name: &str, update: ScheduleUpdate) -> Result<()> {
        update.validate(name)?;
        self.provider.update_schedule(name, &update).await
    }

    /// The schedule named `schedule_name`, or `None` if there is none.
    pub async fn get_schedule(&self, schedule_name: &str) -> Result<Option<WorkflowSchedule>> {
        let schedules = self
            .provider
            .list_schedules(&ScheduleFilter {
                name_prefixes: vec![schedule_name.to_string()],
                ..Default::default()
            })
            .await?;
        Ok(schedules
            .into_iter()
            .find(|s| s.schedule_name == schedule_name))
    }

    /// All schedules matching `filter` (a default filter returns every
    /// schedule), ordered by name. Schedules another SDK put on a durable
    /// object are left out.
    pub async fn list_schedules(&self, filter: &ScheduleFilter) -> Result<Vec<WorkflowSchedule>> {
        self.provider.list_schedules(filter).await
    }

    /// Pause a schedule so it stops firing. Returns whether a schedule matched.
    pub async fn pause_schedule(&self, schedule_name: &str) -> Result<bool> {
        self.provider
            .set_schedule_status(schedule_name, ScheduleStatus::Paused)
            .await
    }

    /// Resume a paused schedule. Returns whether a schedule matched.
    pub async fn resume_schedule(&self, schedule_name: &str) -> Result<bool> {
        self.provider
            .set_schedule_status(schedule_name, ScheduleStatus::Active)
            .await
    }

    /// Delete a schedule. Returns whether a schedule was removed.
    pub async fn delete_schedule(&self, schedule_name: &str) -> Result<bool> {
        self.provider.delete_schedule(schedule_name).await
    }

    /// Create or replace each schedule by name, in one call. Useful for declaring
    /// a fixed set of schedules at startup: an existing schedule of the same name
    /// is replaced (a fresh `schedule_id`, so the reconciler re-seats its firing
    /// loop). Every entry is validated (cron, timezone, workflow registered)
    /// before any write, so a bad entry rejects the whole batch.
    pub async fn apply_schedules(&self, schedules: Vec<ApplySchedule>) -> Result<()> {
        for req in &schedules {
            if req.schedule_name.is_empty() {
                return Err(Error::app("schedule_name is required"));
            }
            parse_cron(&req.schedule)?;
            if let Some(tz) = &req.options.cron_timezone {
                parse_timezone(tz)?;
            }
            if !self.workflows.contains_key(&req.workflow_name) {
                return Err(Error::UnknownWorkflow(req.workflow_name.clone()));
            }
        }
        // Build the replacement set up front, then apply the whole batch in one
        // transaction so it is all-or-nothing (a mid-batch failure rolls back,
        // leaving any schedules the batch would have replaced untouched).
        let built: Vec<WorkflowSchedule> = schedules
            .into_iter()
            .map(|req| WorkflowSchedule {
                schedule_id: uuid::Uuid::new_v4().to_string(),
                schedule_name: req.schedule_name,
                workflow_name: req.workflow_name,
                schedule: req.schedule,
                status: ScheduleStatus::Active,
                context: req.options.context,
                last_fired_at: None,
                automatic_backfill: req.options.automatic_backfill,
                cron_timezone: req.options.cron_timezone,
                queue_name: req.options.queue_name,
            })
            .collect();
        self.provider.apply_schedules(&built).await
    }

    /// Fire a schedule's ticks for every cron instant in `(start, end)` (start
    /// exclusive, end exclusive), under the same deterministic per-tick ids the
    /// live loop uses — so a tick that already ran is skipped, not duplicated.
    /// Returns the id of every tick in the range (including skipped ones).
    pub async fn backfill_schedule(
        &self,
        schedule_name: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<String>> {
        let schedule = self
            .get_schedule(schedule_name)
            .await?
            .ok_or_else(|| Error::app(format!("schedule not found: {schedule_name}")))?;
        backfill_ticks(&self.runtime(), &schedule, start, end).await
    }

    /// Fire a schedule's workflow immediately, once, returning a handle to the
    /// run. The tick uses a distinct `sched-{name}-trigger-{time}` id (it does
    /// not collide with or replace a regular cron tick) and the schedule's queue
    /// if it has one.
    pub async fn trigger_schedule<O>(&self, schedule_name: &str) -> Result<WorkflowHandle<O>>
    where
        O: DeserializeOwned,
    {
        let schedule = self
            .get_schedule(schedule_name)
            .await?
            .ok_or_else(|| Error::app(format!("schedule not found: {schedule_name}")))?;
        let rt = self.runtime();
        let handler = rt
            .workflows
            .get(&registry_key(&schedule.workflow_name, None))
            .cloned()
            .ok_or_else(|| Error::UnknownWorkflow(schedule.workflow_name.clone()))?;
        let now = Utc::now();
        let stamp = now.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        let wf_id = format!("sched-{schedule_name}-trigger-{stamp}");
        let owner = fresh_owner_token();
        let insert = rt.persist_scheduled_run(&schedule, &wf_id, now);
        let (canonical, queued, created) = claiming(owner.clone(), insert).await?;
        Ok(self.handle_for(&rt, canonical, queued, created, handler, owner))
    }

    /// Every registered application version, newest first. Versions are recorded
    /// in `application_versions` when an engine of that version launches.
    pub async fn list_application_versions(&self) -> Result<Vec<VersionInfo>> {
        crate::provider::observing(self.provider.list_application_versions()).await
    }

    /// The latest registered application version (most recent `version_timestamp`),
    /// or `None` if none are registered.
    pub async fn get_latest_application_version(&self) -> Result<Option<VersionInfo>> {
        self.provider.get_latest_application_version().await
    }

    /// Mark a registered version as latest (bumps its `version_timestamp` to now).
    /// Returns whether a matching version existed.
    pub async fn set_latest_application_version(&self, version_name: &str) -> Result<bool> {
        if version_name.is_empty() {
            return Err(Error::app("version_name is required"));
        }
        self.provider
            .set_latest_application_version(version_name)
            .await
    }

    /// Start background processing: one dispatcher task per registered queue and
    /// one scheduler task per `#[workflow(schedule = …)]` workflow. Workflow
    /// timeouts are enforced inline per run, so they need no separate sweep. Call
    /// once per launch; safe to call again after `shutdown`.
    ///
    /// When [`recover_on_launch`](EngineConfig::recover_on_launch) is enabled
    /// (off by default), this also recovers this executor's workflows left
    /// pending by a previous run, re-dispatching them on a background task — so a
    /// crash and restart resumes unfinished work without a separate call. It is
    /// opt-in because the selected executions must have stopped and each live
    /// process needs a unique executor id. Do not include live work started before
    /// launch in that snapshot. For other stopped owners, use
    /// [`recover_pending_for`](Self::recover_pending_for).
    pub async fn launch(&self) -> Result<()> {
        // A deactivated process must not start claiming work again.
        if self.is_deactivated() {
            return Ok(());
        }
        // Reject a boundless retention policy up front, before any background
        // loop starts — it is a configuration mistake, not a no-op.
        if let Some(policy) = &self.retention {
            if policy.period.is_none() && policy.max_rows.is_none() {
                return Err(Error::app(
                    "a retention policy needs a period or a max_rows bound",
                ));
            }
        }
        // A required-roles declaration or a recovery cap for an unregistered
        // workflow is a typo that would silently enforce nothing — reject it
        // up front.
        for name in self.required_roles.keys().chain(
            self.recovery_caps
                .read()
                .expect("recovery caps poisoned")
                .keys(),
        ) {
            if !is_registered(&self.workflows, name) {
                return Err(Error::UnknownWorkflow(name.clone()));
            }
        }
        // A prior `shutdown` cancelled the token and closed the tracker. Install a
        // fresh token (a cancelled one can't be reset) and reopen the tracker, so
        // this launch's loops and runs are live and the next `shutdown` stops and
        // drains them.
        let cancel = {
            let mut token = self.shutdown_token.lock().expect("shutdown token poisoned");
            if token.is_cancelled() {
                *token = CancellationToken::new();
            }
            token.clone()
        };
        self.tasks.reopen();
        let rt = self.runtime();

        let queues = self
            .queue_config
            .read()
            .expect("queue configuration lock poisoned")
            .queues
            .clone();

        // Register this process's application version.
        if let Err(e) = self
            .provider
            .create_application_version(&self.app_version)
            .await
        {
            tracing::warn!(version = %self.app_version, error = %e, "failed to register application version");
        }

        // Resolve the queue-registry conflict policy from the application version
        // (matching Go's default): this process may overwrite an existing queue
        // row only if it runs the latest registered version, so an older executor
        // mid-rolling-deploy can't clobber a newer queue's configuration. Treat a
        // lookup failure as "not latest" — don't overwrite on uncertainty. This
        // also drives the not-the-latest warning.
        let update_existing = match self.provider.get_latest_application_version().await {
            Ok(Some(latest)) => {
                if latest.version_name != self.app_version {
                    tracing::warn!(
                        current = %self.app_version, latest = %latest.version_name,
                        "current application version is not the latest"
                    );
                }
                latest.version_name == self.app_version
            }
            Ok(None) => true, // no versions registered yet: this process is first
            Err(_) => false,  // unknown: don't overwrite
        };

        // Persist the registered queues into the `queues` table so the conductor
        // (and a foreign SDK's control plane) can see this executor's queues
        // fleet-wide. The internal queue is an implementation detail and stays
        // unsurfaced, matching `list_registered_queues`.
        for queue in queues.values() {
            if queue.name == INTERNAL_QUEUE {
                continue;
            }
            if let Err(e) = self.provider.upsert_queue(queue, update_existing).await {
                tracing::warn!(queue = %queue.name, error = %e, "failed to persist queue to the registry");
            }
        }

        // When recovery-on-launch is opted into, snapshot this executor's pending
        // workflows *before* starting dispatchers and returning, so recovery picks
        // up only a previous run's leftovers — not a workflow this process creates
        // afterward. Opt-in (off by default) because it is only sound when each
        // live process has a unique executor id; the dispatch runs on a background
        // task below.
        let to_recover = if self.recover_on_launch {
            list_pending_workflows(&rt, std::slice::from_ref(&self.executor_id)).await?
        } else {
            Vec::new()
        };

        let mut tasks = self.dispatchers.lock().expect("dispatcher lock poisoned");
        for queue in queues.values() {
            // Skip queues this process is configured not to listen to. The
            // internal queue is always dispatched (re-execution depends on it).
            if rt.is_producer_only(&queue.name) {
                continue;
            }
            tasks.push(tokio::spawn(queue_dispatch_loop(
                queue.clone(),
                rt.clone(),
                cancel.clone(),
            )));
        }
        tasks.push(tokio::spawn(schedule_reconciler(
            rt.clone(),
            cancel.clone(),
            self.macro_schedules(),
        )));
        if let Some(policy) = &self.retention {
            // Jitter the interval per executor (±10%, derived from the executor
            // id) so a fleet's sweeps don't land on the database in lockstep.
            // The sweep itself is idempotent, so overlap is only wasted work.
            let interval = policy
                .sweep_interval
                .mul_f64(jitter_factor(&self.executor_id));
            tasks.push(tokio::spawn(retention_sweep_loop(
                policy.clone(),
                interval,
                rt.clone(),
                cancel.clone(),
            )));
        }

        // Dispatch the recovery snapshot taken above on a background task, so
        // launch stays prompt. The dispatch loop is tracked, and every
        // recovered run it starts is spawned through the tracker as its own
        // task — `shutdown` drains recovered runs like any other, and a run
        // parked on `recv` or a timer stalls neither its siblings nor the
        // loop. Once shutdown begins, the loop stops starting workflows it
        // has not reached yet. (`spawn` is not an await, so holding the
        // dispatcher lock above across it is fine.)
        if !to_recover.is_empty() {
            let rt = rt.clone();
            let cancel = cancel.clone();
            self.tasks.spawn(async move {
                match dispatch_pending_workflows(&rt, to_recover, &cancel).await {
                    Ok(ids) => {
                        tracing::info!(count = ids.len(), "recovered pending workflows on launch")
                    }
                    Err(e) => tracing::warn!(error = %e, "recover-on-launch failed"),
                }
            });
        }
        Ok(())
    }

    /// In-memory schedules for the `#[workflow(schedule = …)]` workflows, named
    /// after the workflow. These are *not* persisted: a decorator-style schedule
    /// is pure code, so it is re-seeded from the registry each launch and stops
    /// firing the moment the attribute is removed. Persisted, manageable
    /// schedules come from [`create_schedule`](Self::create_schedule) instead.
    /// The synthetic `macro:` id lets the reconciler tell them apart and re-seat
    /// a loop only when the cron spec changes.
    fn macro_schedules(&self) -> Vec<WorkflowSchedule> {
        self.scheduled
            .iter()
            .map(|(name, spec)| WorkflowSchedule {
                schedule_id: format!("macro:{name}:{spec}"),
                schedule_name: name.clone(),
                workflow_name: name.clone(),
                schedule: spec.clone(),
                status: ScheduleStatus::Active,
                context: None,
                last_fired_at: None,
                automatic_backfill: false,
                cron_timezone: None,
                queue_name: None,
            })
            .collect()
    }

    /// Stop claiming new work without shutting the process down: abort the queue
    /// dispatchers and the schedule reconciler, but leave in-flight workflow
    /// tasks running and keep any admin server serving. Stopped executions can
    /// still requeue or park through their ownership CAS; direct recovery
    /// dispatch is stopped. [`shutdown`](Self::shutdown) stops that settlement
    /// too. Idempotent — a second call is a no-op. Used by the admin server's
    /// `GET /deactivate`.
    pub fn deactivate(&self) {
        if self.deactivated.swap(true, Ordering::SeqCst) {
            return;
        }
        self.automatic_recovery_stop.cancel();
        tracing::info!(executor = %self.executor_id, "deactivating executor: stopping dispatch");
        for d in self
            .dispatchers
            .lock()
            .expect("dispatcher lock poisoned")
            .drain(..)
        {
            d.abort();
        }
    }

    /// Whether [`deactivate`](Self::deactivate) has been called on this engine.
    pub fn is_deactivated(&self) -> bool {
        self.deactivated.load(Ordering::SeqCst)
    }

    /// A point-in-time readiness report: is the state backend reachable with a
    /// current system schema, and is this process dispatching work?
    ///
    /// Never fails — a probe endpoint must always produce an answer; failures
    /// are the report's *content*. One cheap backend round trip, suitable for
    /// a load-balancer or orchestrator probe interval. The admin server
    /// (feature `admin`) serves it as `GET /readyz`; wire it into your own
    /// HTTP handler otherwise:
    ///
    /// ```
    /// # use durare::{DurableEngine, InMemoryProvider, Result};
    /// # use std::sync::Arc;
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<()> {
    /// let engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
    /// engine.launch().await?;
    /// let report = engine.health().await;
    /// assert!(report.is_ready());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn health(&self) -> HealthReport {
        let database = self.provider.ping().await.err().map(|e| e.to_string());
        HealthReport {
            database,
            dispatch: self.dispatch_state(),
        }
    }

    /// A point-in-time [`EngineMetrics`] snapshot: queue depths from one
    /// backend aggregate query, everything else from process-local state.
    /// Poll it on your exporter's scrape interval; see the
    /// [`observability`](crate::observability) guide for wiring it into
    /// Prometheus or any other metrics system.
    ///
    /// # Errors
    ///
    /// Fails only if the queue-depth query does — use
    /// [`health`](Self::health) for a probe that never fails.
    pub async fn metrics(&self) -> Result<EngineMetrics> {
        // Scraped on an interval: a slow one must not pile up on the pool.
        let depth = WorkflowAggregateQuery {
            by_queue_name: true,
            select_count: true,
            status: vec![STATUS_ENQUEUED.to_string()],
            ..Default::default()
        };
        let rows =
            crate::provider::observing(self.provider.get_workflow_aggregates(&depth)).await?;
        // Every registered queue gets an entry (0 when idle), so exporters
        // see stable series; rows for unregistered queues (another process's
        // registrations against the shared database) are included as-is.
        let mut queue_depth: HashMap<String, i64> = self
            .queue_config
            .read()
            .expect("queue configuration lock poisoned")
            .queues
            .keys()
            .map(|q| (q.clone(), 0))
            .collect();
        for row in rows {
            if let (Some(Some(queue)), Some(count)) =
                (row.group.get("queue_name").cloned(), row.count)
            {
                queue_depth.insert(queue, count);
            }
        }
        let counters = &self.runtime().counters;
        Ok(EngineMetrics {
            workflows_in_flight: self.tasks.len(),
            queue_depth,
            workflows_recovered_total: counters.workflows_recovered.load(Ordering::Relaxed),
            step_retries_total: counters.step_retries.load(Ordering::Relaxed),
            dead_lettered_total: counters.dead_lettered.load(Ordering::Relaxed),
            dequeue_errors_total: counters.dequeue_errors.load(Ordering::Relaxed),
            workflows_collected_total: counters.workflows_collected.load(Ordering::Relaxed),
        })
    }

    /// The dispatch axis of [`health`](Self::health): `None` when this process
    /// is claiming work, else why not. Ordered by intent — a deliberate state
    /// (deactivated, shut down) is reported as itself, not as its side effect
    /// (aborted dispatcher tasks).
    fn dispatch_state(&self) -> Option<String> {
        if self.is_deactivated() {
            return Some("deactivated: this process stopped claiming new work".into());
        }
        if self
            .shutdown_token
            .lock()
            .expect("shutdown token poisoned")
            .is_cancelled()
        {
            return Some("shut down".into());
        }
        let dispatchers = self.dispatchers.lock().expect("dispatcher lock poisoned");
        if dispatchers.is_empty() {
            return Some("not launched".into());
        }
        // A dispatcher task can only be finished here if it died — launch
        // spawned it to run until shutdown, and both deliberate stops were
        // handled above.
        let dead = dispatchers.iter().filter(|d| d.is_finished()).count();
        if dead > 0 {
            return Some(format!(
                "{dead} of {} dispatcher tasks have exited unexpectedly",
                dispatchers.len()
            ));
        }
        None
    }

    /// Cancel every workflow still in a non-terminal queueable state
    /// (`PENDING`/`ENQUEUED`/`DELAYED`) that was created at or before
    /// `cutoff_epoch_ms`. Returns how many were cancelled. Backs the admin
    /// server's `POST /dbos-global-timeout`.
    pub async fn cancel_all_before(&self, cutoff_epoch_ms: i64) -> Result<usize> {
        let filter = ListFilter {
            status: vec![
                STATUS_PENDING.to_string(),
                STATUS_ENQUEUED.to_string(),
                STATUS_DELAYED.to_string(),
            ],
            end_time_ms: Some(cutoff_epoch_ms),
            load_input: false,
            load_output: false,
            ..Default::default()
        };
        let ids: Vec<String> = self
            .provider
            .list_workflows(&filter)
            .await?
            .into_iter()
            .map(|w| w.id)
            .collect();
        if ids.is_empty() {
            return Ok(0);
        }
        self.cancel_workflows(&ids).await?;
        Ok(ids.len())
    }

    /// Garbage-collect workflow history: delete every workflow that **finished**
    /// strictly before a cutoff — along with its step, event, and stream rows —
    /// and return how many were deleted. The retention counterpart to
    /// [`delete_workflows`](Self::delete_workflows)' targeted delete, with the
    /// same cross-SDK semantics as the other DBOS SDKs (the DBOS console's
    /// retention policy calls this through the conductor, and the admin
    /// server's `POST /dbos-garbage-collect` exposes it over HTTP).
    ///
    /// The cutoff is the more restrictive (newer) of the two bounds:
    ///
    /// - `cutoff_epoch_ms` — delete anything that finished before this epoch-ms
    ///   instant;
    /// - `rows_threshold` — keep (at most) the newest N completed workflows: the
    ///   `completed_at` of the Nth-newest becomes the cutoff. Must be positive.
    ///
    /// Both `None` is a no-op returning `0`. In-flight and still-queued work
    /// survives regardless of age — it has no `completed_at` for either bound to
    /// select — and is not counted against `rows_threshold`. Deleted history is
    /// gone: run exports ([`export_workflow`](Self::export_workflow)) first if
    /// you need an archive.
    pub async fn garbage_collect(
        &self,
        cutoff_epoch_ms: Option<i64>,
        rows_threshold: Option<i64>,
    ) -> Result<u64> {
        let deleted = self
            .provider
            .garbage_collect(cutoff_epoch_ms, rows_threshold)
            .await?;
        if deleted > 0 {
            self.runtime()
                .counters
                .workflows_collected
                .fetch_add(deleted, Ordering::Relaxed);
            tracing::info!(deleted, "garbage collected workflows");
        }
        Ok(deleted)
    }

    /// Stop the queue dispatchers and wait for in-flight workflow tasks started
    /// here to drain (up to `timeout`). Runs re-dispatched by recovery —
    /// [`recover`](Self::recover) or
    /// [`recover_on_launch`](EngineConfig::recover_on_launch) — drain too: a
    /// recovery still working through its snapshot finishes the run it is on,
    /// starts no more, and leaves the untouched remainder `PENDING` for a later
    /// recovery.
    ///
    /// If the timeout expires, this still returns `Ok(())`. Running workflow
    /// tasks are not aborted and may continue to commit results. Neither this
    /// return value nor subsequently dropping the engine proves that its old
    /// executions stopped. Confirm they have stopped before another executor
    /// takes them over; see [`recover_pending_for`](Self::recover_pending_for).
    pub async fn shutdown(&self, timeout: Duration) -> Result<()> {
        self.shutdown_token
            .lock()
            .expect("shutdown token poisoned")
            .cancel();
        // Stop claiming new work first, then drain what is already running. An
        // aborted dispatcher can leave a freshly claimed workflow PENDING; the
        // next launch's recover() re-runs it from its checkpoints.
        for d in self
            .dispatchers
            .lock()
            .expect("dispatcher lock poisoned")
            .drain(..)
        {
            d.abort();
        }
        // Drain in-flight runs, bounded by `timeout`: `close` lets `wait` return
        // once the tracked set empties. A run still going when the deadline passes
        // keeps running. A takeover must wait for the old execution to stop.
        self.tasks.close();
        let _ = tokio::time::timeout(timeout, self.tasks.wait()).await;
        Ok(())
    }

    /// Start (or attach to) a workflow and return a [`WorkflowHandle`] **without
    /// blocking** on its completion.
    ///
    /// The status row is created idempotently under the resolved id. Without a
    /// queue, the workflow runs immediately on a spawned task. With
    /// `opts.queue` set, the row is persisted `ENQUEUED` (or `DELAYED` when
    /// `opts.delay` is set) and a polling handle is returned — a dispatcher on
    /// any executor claims and runs it. If the id already exists in a terminal
    /// state and names the same workflow, class, and configured instance, a
    /// polling handle over the stored result is returned instead of re-running.
    /// A different target returns [`ErrorCode::WorkflowTargetConflict`], carried
    /// by [`Error::Portable`], rather than exposing the other workflow's result.
    ///
    /// ```
    /// # use durare::{DurableContext, DurableEngine, InMemoryProvider, Result, WorkflowOptions};
    /// # use std::sync::Arc;
    /// # #[durare::workflow]
    /// # async fn greet(ctx: DurableContext, name: String) -> Result<String> {
    /// #     Ok(format!("hello, {name}"))
    /// # }
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<()> {
    /// # let engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
    /// // Start by registered name; the id is the idempotency key.
    /// let handle = engine
    ///     .start::<_, String>("greet", "world".to_string(), WorkflowOptions::with_id("greet-1"))
    ///     .await?;
    /// assert_eq!(handle.await?, "hello, world");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// For compile-time input/output checking without the turbofish, use
    /// [`start_with`](Self::start_with).
    ///
    /// # Errors
    ///
    /// [`Error::UnknownWorkflow`] if `name` is not registered;
    /// [`Error::QueueDeduplicated`] if `opts.dedup_id` collides with an active
    /// workflow on the queue (under the default `Reject` policy); an
    /// application error if a non-default deduplication policy is set without
    /// a deduplication id or queue, or a partition key is combined with a
    /// deduplication id.
    pub async fn start<I, O>(
        &self,
        name: &str,
        input: I,
        opts: WorkflowOptions,
    ) -> Result<WorkflowHandle<O>>
    where
        I: Serialize,
    {
        let rt = self.runtime();
        let id = opts.id_or_fresh();
        let input_json = serde_json::to_value(input)?;
        opts.validate_deduplication(opts.queue.as_deref())?;
        let handler = rt
            .workflows
            .get(&registry_key(name, opts.config_name.as_deref()))
            .cloned()
            .ok_or_else(|| Error::UnknownWorkflow(name.to_string()))?;

        // A top-level run takes its identity from the options.
        let auth = AuthContext::from_options(&opts);
        let owner = fresh_owner_token();
        let insert = rt.insert_run_with_dedup(&id, name, input_json, &opts, None, &auth);
        let (canonical, queued, created) = claiming(owner.clone(), insert).await?;
        Ok(self.handle_for(&rt, canonical, queued, created, handler, owner))
    }

    /// The handle for a run this call just persisted: over the task when the
    /// call created a direct run that has not finished, else polling.
    ///
    /// Terminal already, owned by a queue, or created by an earlier call
    /// (`created == false`): observe via polling. A live `PENDING` run is
    /// never re-executed here — the workflow id is the idempotency key and
    /// its one execution belongs to whoever created it (or to `recover`,
    /// if that owner crashed). Spawning a second execution would race the
    /// first step by step, and two attempts at the same in-progress step
    /// is a doubled effect before either records. The scheduler's tick
    /// path applies this exact guard too.
    fn handle_for<O>(
        &self,
        rt: &Arc<Runtime>,
        canonical: WorkflowStatus,
        queued: bool,
        created: bool,
        handler: WorkflowFn,
        owner: OwnerToken,
    ) -> WorkflowHandle<O> {
        let id = canonical.id.clone();
        if queued || !created || is_terminal(&canonical.status) {
            return WorkflowHandle::polling(id, self.provider.clone());
        }
        let join = rt.spawn_owned(canonical, handler, owner);
        WorkflowHandle::local(id, self.provider.clone(), join)
    }

    /// Start a workflow from its typed [`WorkflowDef`] reference — the marker
    /// `#[durare::workflow]` emits — returning a [`WorkflowHandle`] immediately.
    ///
    /// The reference fixes the input and output types from the workflow's own
    /// signature, so neither needs a turbofish and a wrong input type is a
    /// compile error:
    ///
    /// ```
    /// # use durare::{DurableContext, DurableEngine, InMemoryProvider, Result, WorkflowOptions};
    /// # use std::sync::Arc;
    /// # #[durare::workflow]
    /// # async fn process_order(ctx: DurableContext, order: String) -> Result<String> {
    /// #     Ok(format!("receipt for {order}"))
    /// # }
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<()> {
    /// # let engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
    /// # let order = String::from("1001");
    /// let handle = engine.start_with(ProcessOrder, order, WorkflowOptions::default()).await?;
    /// let receipt: String = handle.await?;
    /// # assert_eq!(receipt, "receipt for 1001");
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This is sugar for [`start`](Self::start) with the name
    /// taken from `W::NAME`; set `opts.queue` to enqueue onto a queue instead of
    /// running in-process.
    pub async fn start_with<W>(
        &self,
        _wf: W,
        input: W::Input,
        opts: WorkflowOptions,
    ) -> Result<WorkflowHandle<W::Output>>
    where
        W: WorkflowDef,
        W::Input: Serialize,
    {
        self.start::<W::Input, W::Output>(W::NAME, input, opts)
            .await
    }

    /// Send a message to a workflow from **outside** any workflow (e.g. an API
    /// handler nudging a waiting workflow). Not durable — there is no calling
    /// workflow to checkpoint into; from workflow code use
    /// [`DurableContext::send`] instead.
    ///
    /// # Errors
    ///
    /// [`Error::NonExistentWorkflow`] if the destination workflow does not
    /// exist.
    pub async fn send<T: Serialize>(
        &self,
        destination_id: &str,
        message: T,
        topic: &str,
    ) -> Result<()> {
        crate::engine::send_one(self.provider.as_ref(), destination_id, message, topic, None).await
    }

    /// Like [`send`](Self::send) but idempotent: the message is delivered **at
    /// most once** for a given `idempotency_key` and destination, so a caller that
    /// retries after a transient failure never double-delivers. Two sends with the
    /// same key to the same workflow collapse to one; distinct keys each deliver.
    pub async fn send_with_idempotency_key<T: Serialize>(
        &self,
        destination_id: &str,
        message: T,
        topic: &str,
        idempotency_key: &str,
    ) -> Result<()> {
        crate::engine::send_one(
            self.provider.as_ref(),
            destination_id,
            message,
            topic,
            Some(idempotency_key),
        )
        .await
    }

    /// Send many messages in one call — the fan-out counterpart of
    /// [`send`](Self::send), delivered **atomically** on the SQL backends
    /// (one multi-row insert: all messages land, or none do). Each message
    /// carries its own destination, topic, and optional at-most-once
    /// idempotency key ([`SendMessage`]); a repeated non-`None` key within
    /// one call is rejected. From workflow code use
    /// [`DurableContext::send_bulk`], which records the whole batch as one
    /// durable step.
    ///
    /// # Errors
    ///
    /// [`Error::NonExistentWorkflow`] if any destination does not exist (no
    /// message is delivered in that case on the SQL backends).
    pub async fn send_bulk<T: Serialize>(&self, messages: &[SendMessage<T>]) -> Result<()> {
        self.provider
            .insert_notifications(&prepare_bulk(messages)?)
            .await
    }

    /// Read event `key` of a workflow from **outside** any workflow, waiting up
    /// to `timeout` for it to be set. Returns `None` on timeout. From workflow
    /// code use [`DurableContext::get_event`], which is durable.
    pub async fn get_event<T: DeserializeOwned>(
        &self,
        target_workflow_id: &str,
        key: &str,
        timeout: Duration,
    ) -> Result<Option<T>> {
        crate::context::wait_for_event(self.provider.as_ref(), target_workflow_id, key, timeout)
            .await?
            .map(|value| Ok(serde_json::from_value(value)?))
            .transpose()
    }

    /// Get a [`WorkflowHandle`] for an existing workflow. The handle observes the
    /// workflow by polling, so it works regardless of which executor is running
    /// it. Errors if no workflow exists under `id`.
    pub async fn retrieve_workflow<O>(&self, id: &str) -> Result<WorkflowHandle<O>> {
        self.provider
            .get_workflow_status(id)
            .await
            .map_err(crate::execution::observation_error)?
            .ok_or_else(|| Error::UnknownWorkflow(id.to_string()))?;
        Ok(WorkflowHandle::polling(
            id.to_string(),
            self.provider.clone(),
        ))
    }

    /// Delete everything stored in the system database, keeping its schema:
    /// every run, step, message, event, stream, schedule, queue and
    /// application version, this application's and any other's. For clearing
    /// state between tests, in place of a database per test.
    ///
    /// # Errors
    ///
    /// An application error once the engine is launched or while it has
    /// workflows in flight, so a running application cannot reach it by
    /// accident.
    pub async fn reset_system_database(&self) -> Result<()> {
        if self.is_launched() || !self.tasks.is_empty() {
            return Err(Error::app(
                "reset_system_database deletes every workflow in the system database: \
                 call it before launch, with no workflow running",
            ));
        }
        self.provider.reset().await
    }

    /// List workflows matching `filter`.
    pub async fn list_workflows(&self, filter: &ListFilter) -> Result<Vec<WorkflowStatus>> {
        crate::provider::observing(self.provider.list_workflows(filter)).await
    }

    /// Count workflows grouped by one or more `workflow_status` columns and/or a
    /// `created_at` time bucket, after applying `query`'s filters. Returns one
    /// [`WorkflowAggregate`](crate::WorkflowAggregate) per non-empty group.
    ///
    /// Errors if `query` groups by nothing (no `by_*` flag and no
    /// `time_bucket_ms`).
    pub async fn get_workflow_aggregates(
        &self,
        query: &WorkflowAggregateQuery,
    ) -> Result<Vec<WorkflowAggregate>> {
        if query.is_empty() {
            return Err(Error::app(
                "get_workflow_aggregates requires at least one grouping dimension",
            ));
        }
        if query.no_select() {
            return Err(Error::app(
                "get_workflow_aggregates requires at least one selected aggregate",
            ));
        }
        crate::provider::observing(self.provider.get_workflow_aggregates(query)).await
    }

    /// Aggregate step records grouped by function name / derived status and/or a
    /// `completed_at` time bucket, selecting count and/or max duration, after
    /// applying `query`'s filters. Returns one
    /// [`StepAggregate`](crate::StepAggregate) per non-empty group.
    ///
    /// Errors if `query` groups by nothing, or selects no aggregate.
    pub async fn get_step_aggregates(
        &self,
        query: &StepAggregateQuery,
    ) -> Result<Vec<StepAggregate>> {
        if query.no_grouping() {
            return Err(Error::app(
                "get_step_aggregates requires at least one grouping dimension",
            ));
        }
        if query.no_select() {
            return Err(Error::app(
                "get_step_aggregates requires at least one selected aggregate",
            ));
        }
        crate::provider::observing(self.provider.get_step_aggregates(query)).await
    }

    /// List a workflow's recorded operations. Returns each durable step / sleep /
    /// send / child invocation as a [`StepInfo`], ordered by step id. Empty for
    /// an unknown workflow or one that has run no steps.
    pub async fn get_workflow_steps(&self, workflow_id: &str) -> Result<Vec<StepInfo>> {
        crate::provider::observing(self.provider.get_workflow_steps(workflow_id)).await
    }

    /// List a workflow's recorded operations with pagination and output loading
    /// options. The window counts rows in ascending step id order.
    pub async fn get_workflow_steps_with_options(
        &self,
        workflow_id: &str,
        options: StepListOptions,
    ) -> Result<Vec<StepInfo>> {
        crate::provider::observing(
            self.provider
                .get_workflow_steps_with_options(workflow_id, options),
        )
        .await
    }

    /// Re-run a recorded workflow's function against the code in this binary and
    /// report whether it still issues the same durable operations, in the same
    /// order — the pre-deploy check for a workflow whose body has changed.
    ///
    /// A replay serves each durable operation from the record at its position,
    /// so a workflow function is pinned to the sequence of operations it issued
    /// on its first execution. Editing that function is therefore the one change
    /// an ordinary test suite cannot judge: the new code passes its own tests,
    /// and the runs already in flight fail at recovery time, half-finished, on
    /// the first position whose recorded name no longer matches. Point this at
    /// the unfinished (or recently finished) workflows of the version you are
    /// replacing and the answer arrives before the deploy instead of after it:
    ///
    /// ```no_run
    /// # use durare::{DurableEngine, ListFilter, STATUS_PENDING};
    /// # async fn preflight(engine: &DurableEngine) -> durare::Result<()> {
    /// let in_flight = ListFilter {
    ///     status: vec![STATUS_PENDING.to_string()],
    ///     ..Default::default()
    /// };
    /// for wf in engine.list_workflows(&in_flight).await? {
    ///     engine.verify_replay(&wf.id).await?.into_result()?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A workflow that is still running can be verified too, and often should
    /// be — those are the runs a deploy has to carry. Its history is a prefix,
    /// though, so reaching the end of it stops the re-run and is not a
    /// divergence: a [`Mismatch`](crate::Divergence::Mismatch),
    /// [`Missing`](crate::Divergence::Missing) or
    /// [`Failed`](crate::Divergence::Failed) can be reported against one, an
    /// [`Extra`](crate::Divergence::Extra) cannot; see
    /// [`ReplayReport::complete`].
    ///
    /// # It runs nothing
    ///
    /// Verification is read-only. Every durable operation is served from its
    /// record; the first one with nothing recorded at its position stops the run
    /// instead of executing. No step body runs, no child workflow starts, no
    /// message is sent, no checkpoint, status row, or executor id is written. A
    /// recorded timer is read rather than waited out, so a
    /// [`sleep`](DurableContext::sleep) with hours left on it does not hold the
    /// check up. Code *between* the durable operations does run — that is what
    /// issues the operations, and the whole question is which ones it issues.
    ///
    /// # What it does not catch
    ///
    /// It re-runs the function, so what it sees is the sequence of durable
    /// operations. That bounds it in two ways:
    ///
    /// - Non-determinism that does not change the sequence is invisible. A body
    ///   that reads the clock, iterates a `HashMap`, or branches on an
    ///   environment variable passes as long as the operations come out the same
    ///   this time — and a coin-flip that happens to land the recorded way
    ///   passes too. The [determinism guide](crate::determinism) is still the
    ///   rulebook; this is a check, not a proof.
    /// - It judges one recorded history. Another workflow of the same name, down
    ///   a different branch, can still diverge — verify the runs you are about
    ///   to carry across the deploy, not one of them.
    ///
    /// Durable calls from spawned tasks are refused with
    /// [`Error::DurableCallOutsideExecution`], just as in ordinary execution.
    /// The guard runs even when the call would otherwise replay a checkpoint.
    ///
    /// # Errors
    ///
    /// [`Error::UnknownWorkflow`] if `workflow_id` does not exist, or if its
    /// recorded name is not registered on this engine. A panic in the workflow
    /// body is caught and goes into the report: as
    /// [`Failed`](crate::Divergence::Failed) when nothing else diverged, and
    /// otherwise not at all, since a divergence is the better explanation for a
    /// body that panicked on an operation it did not get. A storage interruption
    /// during replay, or a child start this engine's configuration refuses,
    /// returns [`Error::RecoveryRequired`], not a divergence report,
    /// even if the body catches the fault and waits forever. Failures reading
    /// the history before the body starts return [`Error::ObservationFailed`];
    /// neither result is permission to recover the source workflow.
    pub async fn verify_replay(&self, workflow_id: &str) -> Result<ReplayReport> {
        let status = self
            .provider
            .get_workflow_status(workflow_id)
            .await
            .map_err(crate::execution::observation_error)?
            .ok_or_else(|| Error::UnknownWorkflow(workflow_id.to_string()))?;
        let rt = self.runtime();
        let handler = rt
            .workflows
            .get(&registry_key(&status.name, status.config_name.as_deref()))
            .cloned()
            .ok_or_else(|| Error::UnknownWorkflow(status.name.clone()))?;
        // The provider's read, not the listing: a verification cut short by
        // the observability timeout would be worse than a slow one.
        let recorded = self
            .provider
            .get_workflow_steps(workflow_id)
            .await
            .map_err(crate::execution::observation_error)?;

        // A history is complete only if the run reached its own end. `CANCELLED`
        // and `MAX_RECOVERY_ATTEMPTS_EXCEEDED` are terminal for the row but not
        // for the body: it was stopped from the outside, wherever it had got to,
        // so its history ends early exactly like a running workflow's and the
        // operations it does not hold are not the code's fault.
        let complete = matches!(status.status.as_str(), STATUS_SUCCESS | STATUS_ERROR);

        let verification = Arc::new(Verification::new(complete));
        let ctx = DurableContext::new_verifying(
            workflow_id.to_string(),
            rt,
            AuthContext::from_status(&status),
            verification.clone(),
        );
        // Panics are caught the way a real execution catches them, so a body
        // that panics on an operation it was refused is reported rather than
        // taken out on the caller.
        let execution = ctx.execution();
        let outcome = tokio::select! {
            result = AssertUnwindSafe(execution.scope(|| handler(ctx, status.input))).catch_unwind() => result,
            error = execution.failed() => return Err(error),
        };

        execution.check()?;
        if let Ok(Err(error)) = &outcome {
            match error {
                Error::RecoveryRequired(cause) => {
                    return Err(Error::RecoveryRequired(cause.clone()))
                }
                Error::ObservationFailed(cause) => {
                    return Err(Error::ObservationFailed(cause.clone()))
                }
                _ => {}
            }
        }
        Ok(verification.report(
            History {
                id: workflow_id,
                name: &status.name,
                status: &status.status,
                recorded: &recorded,
            },
            outcome,
        ))
    }

    /// All `(key, value)` events a workflow has set (`set_event`), ordered by key.
    pub async fn list_workflow_events(&self, workflow_id: &str) -> Result<Vec<(String, Value)>> {
        crate::provider::observing(self.provider.list_workflow_events(workflow_id)).await
    }

    /// All notifications in a workflow's `send`/`recv` mailbox, oldest first
    /// (including already-consumed ones).
    pub async fn list_workflow_notifications(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<crate::provider::NotificationInfo>> {
        let mut rows = self
            .provider
            .list_workflow_notifications(workflow_id)
            .await?;
        for row in &mut rows {
            row.topic = row.topic.take().and_then(crate::provider::surface_topic);
        }
        Ok(rows)
    }

    /// All of a workflow's streams, grouped by key and ordered by write offset.
    pub async fn list_workflow_streams(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<(String, Vec<Value>)>> {
        self.provider.list_workflow_streams(workflow_id).await
    }

    /// Export a workflow (and, when `export_children`, its transitive children)
    /// into the portable [`ExportedWorkflow`](crate::provider::ExportedWorkflow)
    /// form for transfer to another environment.
    pub async fn export_workflow(
        &self,
        workflow_id: &str,
        export_children: bool,
    ) -> Result<Vec<crate::provider::ExportedWorkflow>> {
        self.provider
            .export_workflow(workflow_id, export_children)
            .await
    }

    /// Import previously exported workflows, re-creating each one's durable state.
    pub async fn import_workflow(
        &self,
        workflows: &[crate::provider::ExportedWorkflow],
    ) -> Result<()> {
        self.provider.import_workflow(workflows).await
    }

    /// Read the durable stream `key` produced by `workflow_id`, blocking until it
    /// is closed (a producer called [`close_stream`](crate::DurableContext::close_stream))
    /// or the producing workflow becomes inactive (no longer `PENDING`/`ENQUEUED`).
    /// Returns every value written, in order, and whether the stream is closed.
    ///
    /// Values are drained as the producer writes them; this polls the backend
    /// until the end condition is met. For a non-blocking read of what is
    /// currently available, use [`read_stream_snapshot`](Self::read_stream_snapshot).
    /// Errors if the workflow does not exist.
    pub async fn read_stream<T: DeserializeOwned>(
        &self,
        workflow_id: &str,
        key: &str,
    ) -> Result<(Vec<T>, bool)> {
        crate::provider::drain_stream(self.provider.as_ref(), workflow_id, key).await
    }

    /// Read the currently-available values of stream `key` on `workflow_id`
    /// starting at `from_offset`, without blocking. Returns the values in order
    /// and whether the close sentinel has been reached. Use this to poll a stream
    /// incrementally; pass the count read so far as the next `from_offset`.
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
    /// which blocks and returns the whole stream at once. The stream ends when the
    /// producer closes it or goes inactive; a decode or backend failure (or a
    /// missing workflow) is the final `Err` item. A live read, not checkpointed.
    /// Consume it with [`StreamExt::next`](futures_util::StreamExt::next).
    pub fn read_stream_values<T: DeserializeOwned + 'static>(
        &self,
        workflow_id: &str,
        key: &str,
    ) -> impl futures_util::Stream<Item = Result<T>> + '_ {
        crate::provider::stream_values(self.provider.as_ref(), workflow_id, key)
    }

    /// Cancel a workflow. A non-terminal workflow is set `CANCELLED` and removed
    /// from its queue; a running workflow stops at its next step (cooperative
    /// cancellation).
    pub async fn cancel_workflow(&self, id: &str) -> Result<()> {
        self.provider.cancel_workflow(id).await
    }

    /// Cancel a workflow, optionally including all its descendants.
    /// Completed workflows keep their outcomes; their unfinished descendants
    /// are still cancelled when `options.cancel_children` is set, even if the
    /// root row was deleted. Cancellation
    /// is cooperative: a running body observes it at a durable boundary or via
    /// [`crate::StepCtx::cancelled`]. Newly created descendants after the
    /// cancellation snapshot are not included.
    pub async fn cancel_workflow_with_options(
        &self,
        id: &str,
        options: CancelOptions,
    ) -> Result<()> {
        self.provider
            .cancel_workflows_with_options(&[id.to_owned()], options)
            .await
    }

    /// Resume a cancelled, parked or unfinished workflow whose previous execution
    /// has stopped. It is re-queued onto the internal queue and re-run from its
    /// checkpoints; the returned handle tracks it by polling. Requires a launched
    /// dispatcher and working storage to make progress. Resuming a `SUCCESS` or
    /// `ERROR` workflow is a no-op: the handle reads its recorded outcome. A missing
    /// id is a typed [`Error::NonExistentWorkflow`].
    ///
    /// This resumes only the named workflow. If a parent returned its child's
    /// parked error and became `ERROR`, resuming the child does not reopen the
    /// parent. Resume resets the recovery counter; stop any in-flight recovery
    /// claims before doing so. See the [durability guide](crate::durability).
    pub async fn resume_workflow<O>(&self, id: &str) -> Result<WorkflowHandle<O>> {
        self.resume_workflow_on(id, INTERNAL_QUEUE).await
    }

    /// Like [`resume_workflow`](Self::resume_workflow) but re-queues onto
    /// `queue` instead of the internal queue, so the resumed run competes under
    /// that queue's concurrency and rate limits.
    pub async fn resume_workflow_on<O>(&self, id: &str, queue: &str) -> Result<WorkflowHandle<O>> {
        if self.provider.resume_workflow(id).await? {
            self.provider.enqueue_existing(id, queue).await?;
        } else if self.provider.get_workflow_status(id).await?.is_none() {
            return Err(Error::nonexistent_workflow(id));
        }
        Ok(WorkflowHandle::polling(
            id.to_string(),
            self.provider.clone(),
        ))
    }

    /// Cancel many workflows in one round-trip. Missing, completed or
    /// already-cancelled ids are skipped; parked workflows may be cancelled.
    /// Each changed row is removed from its queue. An empty slice is a no-op.
    pub async fn cancel_workflows(&self, ids: &[String]) -> Result<()> {
        self.provider.cancel_workflows(ids).await
    }

    /// Cancel a set of workflows with the same descendant option as
    /// [`cancel_workflow_with_options`](Self::cancel_workflow_with_options).
    /// Missing rows are skipped, but their existing descendants are still
    /// followed when requested. An empty set is a no-op.
    pub async fn cancel_workflows_with_options(
        &self,
        ids: &[String],
        options: CancelOptions,
    ) -> Result<()> {
        self.provider
            .cancel_workflows_with_options(ids, options)
            .await
    }

    /// Resume many workflows in one round-trip. Each that exists and is not
    /// `SUCCESS`/`ERROR` is re-queued onto the internal queue for a dispatcher
    /// to re-run. A polling handle is returned for **every id that exists**, in
    /// input order — an already-terminal workflow is a no-op whose handle reads
    /// its recorded outcome; missing ids yield no handle (and no error).
    /// As with [`resume_workflow`](Self::resume_workflow), previous executions
    /// must have stopped. Only the named workflows are resumed, not their parents.
    pub async fn resume_workflows<O>(&self, ids: &[String]) -> Result<Vec<WorkflowHandle<O>>> {
        self.resume_workflows_on(ids, INTERNAL_QUEUE).await
    }

    /// Like [`resume_workflows`](Self::resume_workflows) but re-queues onto
    /// `queue` instead of the internal queue.
    pub async fn resume_workflows_on<O>(
        &self,
        ids: &[String],
        queue: &str,
    ) -> Result<Vec<WorkflowHandle<O>>> {
        let resumed = self.provider.resume_workflows(ids).await?;
        for id in &resumed {
            self.provider.enqueue_existing(id, queue).await?;
        }
        let existing: std::collections::HashSet<String> = self
            .provider
            .list_workflows(&ListFilter {
                workflow_ids: ids.to_vec(),
                ..Default::default()
            })
            .await?
            .into_iter()
            .map(|w| w.id)
            .collect();
        Ok(ids
            .iter()
            .filter(|id| existing.contains(*id))
            .map(|id| WorkflowHandle::polling(id.clone(), self.provider.clone()))
            .collect())
    }

    /// Delete many workflows and their step / event / stream rows, regardless
    /// of state. When `delete_children`, every descendant
    /// by `parent_workflow_id` (transitively) is deleted too. Missing ids are
    /// skipped. An empty slice is a no-op.
    pub async fn delete_workflows(&self, ids: &[String], delete_children: bool) -> Result<()> {
        self.provider.delete_workflows(ids, delete_children).await
    }

    /// **Replace** the custom attributes attached to workflow `id` — arbitrary
    /// user-defined key-value metadata, searchable via
    /// [`ListFilter::attributes`](crate::ListFilter::attributes) containment
    /// on Postgres. Pass `None` (or an empty map) to clear all attributes.
    /// Replace, not merge: the given map becomes the workflow's entire
    /// attribute set.
    ///
    /// # Errors
    ///
    /// [`Error::NonExistentWorkflow`] if the workflow does not exist.
    pub async fn set_workflow_attributes(
        &self,
        id: &str,
        attributes: Option<serde_json::Map<String, serde_json::Value>>,
    ) -> Result<()> {
        self.provider
            .set_workflow_attributes(id, attributes.as_ref())
            .await
    }

    /// Reschedule a `DELAYED` workflow to become eligible `delay` from now. Only
    /// affects a workflow currently `DELAYED` (e.g. enqueued with
    /// [`WorkflowOptions::delay`]); the queue dispatcher promotes it once due.
    /// Returns `false` (no error) if no `DELAYED` row matched. See
    /// [`set_workflow_delay_until`](Self::set_workflow_delay_until) for an
    /// absolute time.
    pub async fn set_workflow_delay(&self, id: &str, delay: Duration) -> Result<bool> {
        let until = chrono::Utc::now().timestamp_millis() + delay.as_millis() as i64;
        self.provider.set_workflow_delay(id, until).await
    }

    /// Reschedule a `DELAYED` workflow to become eligible at the absolute time
    /// `at`. Like [`set_workflow_delay`](Self::set_workflow_delay) but with a
    /// fixed instant rather than an offset from now.
    pub async fn set_workflow_delay_until(
        &self,
        id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool> {
        self.provider
            .set_workflow_delay(id, at.timestamp_millis())
            .await
    }

    /// Fork a workflow from `start_step`. Creates a new workflow that reuses the
    /// original's checkpoints for steps `< start_step` and re-executes from
    /// there. The new id comes from `opts.workflow_id` or is generated; the fork
    /// is enqueued onto `opts.queue` (the internal queue when unset, so it is
    /// always dispatched) with `opts.partition_key`, and the returned handle
    /// tracks it by polling. `opts.app_version` overrides the version stamped on
    /// the fork (e.g. forking onto a new deploy); unset, the fork inherits the
    /// original's, staying runnable by the executors that could run the original.
    /// `opts.timeout` sets an independent execution timeout whose clock starts
    /// when the fork is dequeued. Unset, no timeout or deadline is inherited.
    pub async fn fork_workflow<O>(
        &self,
        original_id: &str,
        start_step: i32,
        opts: WorkflowOptions,
    ) -> Result<WorkflowHandle<O>> {
        let (params, timeout_ms) = fork_params(original_id, start_step, opts, random_id())?;
        self.provider
            .fork_workflow_with_timeout(&params, timeout_ms)
            .await?;
        Ok(WorkflowHandle::polling(
            params.new_id,
            self.provider.clone(),
        ))
    }

    /// Re-dispatch every incomplete workflow of this engine's application
    /// version, resuming each from its checkpoints **on its own background
    /// task**. Recovery returns as soon as the runs are dispatched — the way
    /// the DBOS SDKs hand back handles — so a recovered run parked on `recv`
    /// or a durable timer never stalls the caller or the runs behind it.
    /// Workflows of a different version are left alone (version-gated
    /// recovery), and a workflow recovered more than its cap allows (its own
    /// or the engine's `max_recovery_attempts`) is parked in
    /// `MAX_RECOVERY_ATTEMPTS_EXCEEDED`. Queued workflows
    /// are returned to their queue for re-dispatch.
    ///
    /// This is the primary recovery entry point: call it on startup (or on
    /// demand) to resume unfinished work. [`launch`](Self::launch) can do this
    /// for you when you enable
    /// [`recover_on_launch`](EngineConfig::recover_on_launch).
    ///
    /// # Recovery precondition
    ///
    /// Every selected workflow's previous execution must have stopped. This call
    /// scans all owners of the matching application version; do not use it as an
    /// unfiltered sweep of a live fleet. Prefer
    /// [`recover_pending_for`](Self::recover_pending_for) with confirmed-stopped
    /// executor ids. The ownership CAS arbitrates recovery claimants. On the SQL
    /// providers a claim also takes the run's owner token, which refuses a live
    /// original body's later checkpoints and outcome but cannot stop it or undo
    /// what its steps do meanwhile. `PENDING`, deactivation and a successful
    /// return from [`shutdown`](Self::shutdown) do not establish this precondition.
    ///
    /// Returns the number of workflows re-dispatched; their in-flight runs
    /// drain on [`shutdown`](Self::shutdown) like any other run.
    pub async fn recover(&self) -> Result<usize> {
        Ok(self.recover_pending_for(&[]).await?.len())
    }

    /// Like [`recover`](Self::recover) but limited to workflows owned by the
    /// given executor ids (empty = any executor), returning the id of every
    /// workflow that was recovered. Backs the admin server's
    /// `POST /dbos-workflow-recovery`, which recovers a named set of executors.
    /// The caller must confirm those executions have stopped; the API does not
    /// detect a dead owner. An empty list has the same live-fleet restriction as
    /// [`recover`](Self::recover). A timed-out shutdown is not a safe handoff.
    pub async fn recover_pending_for(&self, executor_ids: &[String]) -> Result<Vec<String>> {
        let cancel = self
            .shutdown_token
            .lock()
            .expect("shutdown token poisoned")
            .clone();
        recover_pending_workflows(&self.runtime(), executor_ids, &cancel).await
    }
}

/// A fresh random workflow id.
pub(crate) fn random_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// What a fork with `opts` asks the provider for, and its execution timeout.
/// The id is `opts.workflow_id`, with an explicit empty id read as none
/// given, or `default_id`. An explicit empty version likewise means
/// "inherit".
pub(crate) fn fork_params(
    original_id: &str,
    start_step: i32,
    opts: WorkflowOptions,
    default_id: String,
) -> Result<(ForkParams, Option<i64>)> {
    if opts.partition_key.is_some() && opts.queue.is_none() {
        return Err(Error::app("a queue partition key requires a queue name"));
    }
    let timeout_ms = opts
        .timeout
        .map(|d| i64::try_from(d.as_millis()))
        .transpose()
        .map_err(|_| Error::app("fork timeout exceeds the supported millisecond range"))?;
    let params = ForkParams {
        original_id: original_id.to_string(),
        new_id: opts
            .workflow_id
            .filter(|s| !s.is_empty())
            .unwrap_or(default_id),
        start_step,
        app_version: opts.app_version.filter(|v| !v.is_empty()),
        queue_name: opts.queue.unwrap_or_else(|| INTERNAL_QUEUE.to_string()),
        partition_key: opts.partition_key,
    };
    Ok((params, timeout_ms))
}

/// Recover this app version's `PENDING` workflows owned by the given executors
/// (empty = any), returning the id of each one recovered. Backs
/// [`DurableEngine::recover_pending_for`] and the background recovery that
/// [`DurableEngine::launch`] spawns. Each recovered workflow resumes on its
/// own task spawned through the runtime's tracker; a workflow that was claimed
/// off a queue goes back on its queue instead.
///
/// Split out as a free function so `launch` can spawn it onto a background task
/// (the engine itself is not `Clone`, but the [`Runtime`] behind it is `Arc`).
pub(crate) async fn recover_pending_workflows(
    rt: &Arc<Runtime>,
    executor_ids: &[String],
    cancel: &CancellationToken,
) -> Result<Vec<String>> {
    let pending = list_pending_workflows(rt, executor_ids).await?;
    dispatch_pending_workflows(rt, pending, cancel).await
}

/// The `PENDING` workflows of this app version owned by the given executors
/// (empty = any). Split from dispatch so [`DurableEngine::launch`] can snapshot
/// the set *synchronously* at launch time — recovering only what a previous run
/// left behind, never a workflow this process creates after launch returns.
pub(crate) async fn list_pending_workflows(
    rt: &Arc<Runtime>,
    executor_ids: &[String],
) -> Result<Vec<WorkflowStatus>> {
    // An empty runtime version means "unset" — `binary_version()` falls back to
    // it when the executable cannot be hashed. Unset is persisted as SQL NULL,
    // which `application_version = ANY(ARRAY[''])` does not match, so filtering
    // on it would silently recover nothing and strand every pending workflow.
    // Drop the predicate instead and recover on executor id alone, the way Go
    // does (`if appVersion != ""`, system_database.go).
    let app_version = if rt.app_version.is_empty() {
        Vec::new()
    } else {
        vec![rt.app_version.clone()]
    };
    let filter = ListFilter {
        status: vec![STATUS_PENDING.to_string()],
        app_version,
        executor_ids: executor_ids.to_vec(),
        ..Default::default()
    };
    rt.provider.list_workflows(&filter).await
}

/// Re-dispatch a snapshot of pending workflows: each is bumped past the recovery
/// cap (parking it if exceeded), re-queued if it was claimed off a queue, or
/// otherwise resumed **on its own task spawned through the runtime's tracker**
/// — so recovered runs drain on shutdown like any other run, and one parked on
/// `recv` or a timer stalls neither its siblings nor the caller.
///
/// Once cancellation is observed, no further workflows are started; the
/// remainder stays `PENDING` for a later recovery. Only shutdown stops the loop
/// — recovery on a [`deactivate`](DurableEngine::deactivate)d engine is
/// deliberate, since the admin recovery endpoint exists to re-dispatch work.
pub(crate) async fn dispatch_pending_workflows(
    rt: &Arc<Runtime>,
    pending: Vec<WorkflowStatus>,
    cancel: &CancellationToken,
) -> Result<Vec<String>> {
    let total = pending.len();
    let mut recovered = Vec::new();
    for (dispatched, record) in pending.into_iter().enumerate() {
        // Checked before each record — and before its recovery-attempt bump, so
        // a workflow this loop never reaches doesn't burn an attempt. The run
        // already in flight is not cut; shutdown waits it out via the caller's
        // drain guard.
        if cancel.is_cancelled() {
            tracing::info!(
                dispatched,
                remaining = total - dispatched,
                "shutdown began during recovery; leaving the remaining pending workflows for a later recovery"
            );
            break;
        }
        // A workflow this process cannot run is left unclaimed — claiming is a
        // real state transition (it burns a recovery attempt), and an executor
        // that does have the handler should get an unspent row. Queued rows
        // skip the lookup: they go back to their queue, and the dispatcher
        // gates on registration at dequeue time.
        let requeue = record.queue_name.is_some();
        let handler = if requeue {
            None
        } else {
            match rt
                .workflows
                .get(&registry_key(&record.name, record.config_name.as_deref()))
                .cloned()
            {
                Some(h) => Some(h),
                None => {
                    tracing::warn!(
                        workflow = %record.name,
                        id = %record.id,
                        "skipping recovery: no handler registered for this workflow name"
                    );
                    continue;
                }
            }
        };

        // The claim is a compare-and-set against the row as this sweep listed
        // it: concurrent sweeps recovering the same executor each observe the
        // same (executor, attempts) pair, exactly one lands the increment, and
        // the rest lose — at most one process dispatches each pending
        // workflow, assuming its old execution stopped. Losing does not prove
        // there is a runner: an earlier claim reply may have been lost.
        let owner = fresh_owner_token();
        let request = RecoveryClaimRequest {
            workflow_id: &record.id,
            expected_executor: &record.executor_id,
            expected_attempts: record.recovery_attempts,
            new_executor: &rt.executor_id,
            max_attempts: rt.recovery_cap(&record.name),
            requeue,
        };
        let claim = claiming(owner.clone(), rt.provider.claim_for_recovery(&request)).await?;
        match claim {
            RecoveryClaim::Lost => {
                tracing::debug!(
                    id = %record.id,
                    "recovery claim lost: expected state changed; no dispatch"
                );
            }
            RecoveryClaim::Parked { attempts } => {
                rt.counters.dead_lettered.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    id = %record.id,
                    attempts,
                    "workflow parked: exceeded max recovery attempts"
                );
            }
            // Back on its queue: the dispatcher (and its concurrency limits)
            // re-runs it, admitting exactly one runner via its own atomic
            // ENQUEUED → PENDING claim.
            RecoveryClaim::Requeued => {
                rt.counters
                    .workflows_recovered
                    .fetch_add(1, Ordering::Relaxed);
                recovered.push(record.id);
            }
            RecoveryClaim::Claimed { attempts } => {
                let handler =
                    handler.expect("only non-queued rows are claimed for direct dispatch");
                let mut claimed = record.clone();
                claimed.executor_id = rt.executor_id.clone();
                claimed.recovery_attempts = attempts;
                rt.spawn_detached(claimed, handler, owner);
                rt.counters
                    .workflows_recovered
                    .fetch_add(1, Ordering::Relaxed);
                recovered.push(record.id);
            }
        }
    }
    Ok(recovered)
}

/// Recover one stopped execution using the ownership generation that ran it.
/// A failed claim retries only the claim, never the body. Bound those retries
/// separately: an unavailable database cannot persist a parking transition.
#[derive(Clone, Copy, Debug)]
enum RecoveryDisposition {
    Retry,
    ParkAfterPanic,
}

async fn recover_interrupted_run(
    rt: Arc<Runtime>,
    mut record: WorkflowStatus,
    handler: WorkflowFn,
    cancel: CancellationToken,
    disposition: RecoveryDisposition,
) {
    const MAX_CLAIM_FAILURES: usize = 8;
    // A workflow panic has no automatic body retry budget. Reuse the atomic
    // parking transition without inventing a business failure.
    let max_attempts = match disposition {
        RecoveryDisposition::Retry => rt.recovery_cap(&record.name),
        RecoveryDisposition::ParkAfterPanic => record.recovery_attempts,
    };
    // Deactivation stops taking work, not settling an execution that stopped.
    // Queue handoff and parking cannot dispatch a body here. A direct claim
    // below its cap would require dispatch, so stop it even before the CAS.
    let requires_dispatch = record.queue_name.is_none() && record.recovery_attempts < max_attempts;
    let mut delay = Duration::from_millis(100)
        .saturating_mul(1u32 << record.recovery_attempts.clamp(0, 6))
        .min(Duration::from_secs(5));
    for failure in 0..MAX_CLAIM_FAILURES {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = rt.automatic_recovery_stop.cancelled(), if requires_dispatch => return,
            _ = tokio::time::sleep(delay) => {}
        }
        let request = RecoveryClaimRequest {
            workflow_id: &record.id,
            expected_executor: &record.executor_id,
            expected_attempts: record.recovery_attempts,
            new_executor: &rt.executor_id,
            max_attempts,
            requeue: record.queue_name.is_some(),
        };
        // A new token for every attempt: a claim whose reply was lost may have
        // landed, and the run then belongs to a token nobody holds.
        let owner = fresh_owner_token();
        let claim = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = rt.automatic_recovery_stop.cancelled(), if requires_dispatch => return,
            result = claiming(owner.clone(), rt.provider.claim_for_recovery(&request)) => result,
        };
        match claim {
            Ok(RecoveryClaim::Requeued) => {
                rt.counters
                    .workflows_recovered
                    .fetch_add(1, Ordering::Relaxed);
                tracing::info!(workflow_id = %record.id, "interrupted workflow returned to its queue");
                return;
            }
            Ok(RecoveryClaim::Claimed { attempts }) => {
                if cancel.is_cancelled() || rt.automatic_recovery_stop.is_cancelled() {
                    tracing::info!(workflow_id = %record.id, "recovery claimed while executor stopped; left for explicit recovery");
                    return;
                }
                rt.counters
                    .workflows_recovered
                    .fetch_add(1, Ordering::Relaxed);
                record.executor_id = rt.executor_id.clone();
                record.recovery_attempts = attempts;
                rt.spawn_detached(record, handler, owner);
                return;
            }
            Ok(RecoveryClaim::Parked { attempts }) => {
                rt.counters.dead_lettered.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(workflow_id = %record.id, attempts, ?disposition, "workflow parked; explicit resume required");
                return;
            }
            Ok(RecoveryClaim::Lost) => {
                // Includes a claim that committed but whose response was lost.
                // Dispatch without proof of ownership would duplicate execution.
                tracing::warn!(workflow_id = %record.id,
                    "recovery generation changed; no dispatch; an unfinished unowned row requires explicit recovery");
                return;
            }
            Err(error) if failure + 1 == MAX_CLAIM_FAILURES => {
                tracing::error!(workflow_id = %record.id, %error,
                    "recovery claim retries exhausted; unfinished row requires explicit recovery after storage repair");
            }
            Err(error) => {
                tracing::warn!(workflow_id = %record.id, %error, "recovery claim failed; retrying the same ownership generation");
                delay = (delay * 2).min(Duration::from_secs(5));
            }
        }
    }
}

/// Shared queue registry and active consumption policy. No registry snapshot
/// is taken when the first workflow initializes Runtime.
struct QueueConfig {
    queues: HashMap<String, Arc<WorkflowQueue>>,
    listen_filter: Option<HashSet<String>>,
}

impl QueueConfig {
    fn is_producer_only(&self, queue: &str) -> bool {
        queue != INTERNAL_QUEUE
            && self
                .listen_filter
                .as_ref()
                .is_some_and(|listen| !listen.contains(queue))
    }
}

/// The shared execution core: everything needed to create and run a workflow.
///
/// Reachable both from [`DurableEngine`] methods and from inside a running
/// workflow through [`DurableContext`], so a workflow can start child workflows
/// using the same registry, queues, and identity as the engine. Held behind an
/// `Arc`; see [`DurableEngine::runtime`].
pub(crate) struct Runtime {
    provider: Arc<dyn StateProvider>,
    workflows: HashMap<String, WorkflowFn>,
    queue_config: Arc<std::sync::RwLock<QueueConfig>>,
    /// Required-roles declarations keyed by workflow name; enforced before a
    /// body runs, on every execution path. See [`DurableEngine::require_roles`].
    required_roles: HashMap<String, Vec<String>>,
    /// Per-workflow recovery-attempt caps; see [`Runtime::recovery_cap`].
    recovery_caps: Arc<std::sync::RwLock<HashMap<String, i32>>>,
    executor_id: String,
    app_version: String,
    tasks: TaskTracker,
    pub(crate) counters: EngineCounters,
    shutdown_token: Arc<std::sync::Mutex<CancellationToken>>,
    max_recovery_attempts: i32,
    automatic_recovery_stop: CancellationToken,
}

/// Process-lifetime event counters behind [`DurableEngine::metrics`].
/// Monotonic; `Relaxed` everywhere — pure tallies that publish no other memory.
#[derive(Default)]
pub(crate) struct EngineCounters {
    pub(crate) workflows_recovered: AtomicU64,
    pub(crate) step_retries: AtomicU64,
    pub(crate) dead_lettered: AtomicU64,
    pub(crate) dequeue_errors: AtomicU64,
    pub(crate) workflows_collected: AtomicU64,
}

impl Runtime {
    /// The recovery-attempt cap for runs of workflow `name`: its own, or the
    /// engine's default.
    fn recovery_cap(&self, name: &str) -> i32 {
        self.recovery_caps
            .read()
            .expect("recovery caps poisoned")
            .get(name)
            .copied()
            .unwrap_or(self.max_recovery_attempts)
    }

    fn is_producer_only(&self, queue: &str) -> bool {
        self.queue_config
            .read()
            .expect("queue configuration lock poisoned")
            .is_producer_only(queue)
    }

    pub(crate) fn provider(&self) -> &Arc<dyn StateProvider> {
        &self.provider
    }

    /// This process's executor id, stamped on rows it claims and refreshed on
    /// step checkpoints it wins.
    pub(crate) fn executor_id(&self) -> &str {
        &self.executor_id
    }

    /// The span covering one workflow execution, carrying the DBOS trace
    /// attributes (see the [`observability`](crate::observability) guide).
    /// Created at the call site so a run started from inside another traced
    /// context — a child workflow, an instrumented HTTP handler — parents
    /// under it contextually.
    fn workflow_span(&self, status: &WorkflowStatus) -> tracing::Span {
        let auth = AuthContext::from_status(status);
        let (id, name, queue) = (&status.id, &status.name, status.queue_name.as_deref());
        // Roles are recorded as a JSON array string, matching what the other
        // DBOS SDKs emit for this attribute.
        let roles = if auth.authenticated_roles.is_empty() {
            None
        } else {
            serde_json::to_string(&auth.authenticated_roles).ok()
        };
        let span = tracing::info_span!(
            "workflow",
            otel.name = %name,
            dbos.operation.type = "workflow",
            dbos.operation.workflow_id = %id,
            dbos.application.version = %self.app_version,
            dbos.executor.id = %self.executor_id,
            dbos.queue.name = queue,
            dbos.user.name = auth.authenticated_user.as_deref(),
            dbos.user.assumed_role = auth.assumed_role.as_deref(),
            dbos.user.roles = roles.as_deref(),
            dbos.workflow.status = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        );
        // A persisted trace context outranks the live one: the run joins the
        // trace that started it, wherever it happens to execute.
        #[cfg(feature = "otel")]
        crate::otel::parent_span(&span, status.attributes.as_ref());
        span
    }

    /// Build a new run's status row from `opts`, including parent and identity.
    /// Top-level runs persist it directly; child runs atomically persist it
    /// alongside their parent's checkpoint.
    fn build_run(
        &self,
        id: &str,
        name: &str,
        input_json: Value,
        opts: &WorkflowOptions,
        parent_id: Option<&str>,
        auth: &AuthContext,
    ) -> Result<(WorkflowStatus, bool)> {
        opts.validate_deduplication(opts.queue.as_deref())?;
        let queued = opts.queue.is_some();
        if let Some(q) = &opts.queue {
            if !self
                .queue_config
                .read()
                .expect("queue configuration lock poisoned")
                .queues
                .contains_key(q)
            {
                return Err(Error::UnknownQueue(q.clone()));
            }
        }
        if opts.delay.is_some() && !queued {
            return Err(Error::app(
                "WorkflowOptions.delay requires a queue; direct runs start immediately",
            ));
        }

        let now_ms = chrono::Utc::now().timestamp_millis();
        let status = match (queued, opts.delay) {
            (false, _) => STATUS_PENDING,
            (true, None) => STATUS_ENQUEUED,
            (true, Some(_)) => STATUS_DELAYED,
        };
        // A queued row is unowned until a dispatcher claims it.
        let executor = if queued {
            ""
        } else {
            self.executor_id.as_str()
        };

        let app_version = opts.app_version.as_deref().unwrap_or(&self.app_version);
        let mut row = WorkflowStatus::new(id, name, input_json, status, executor, app_version);
        row.queue_name = opts.queue.clone();
        row.priority = opts.priority;
        row.queue_partition_key = opts.partition_key.clone();
        row.dedup_id = opts.dedup_id.clone();
        row.parent_workflow_id = parent_id.map(|s| s.to_string());
        row.authenticated_user = auth.authenticated_user.clone();
        row.assumed_role = auth.assumed_role.clone();
        row.authenticated_roles = auth.authenticated_roles.clone();
        row.class_name = opts.class_name.clone();
        row.config_name = opts.config_name.clone();
        row.attributes = attributes_for_row(opts);
        row.timeout_ms = opts.timeout.map(|d| d.as_millis() as i64);
        row.delay_until_ms = opts.delay.map(|d| now_ms + d.as_millis() as i64);
        if !queued {
            // Direct runs start the instant they are created, so the deadline is
            // fixed here (queued runs get theirs when a dispatcher claims them).
            // Derive both from the row's own `created_at` rather than the separate,
            // earlier `now_ms` read: otherwise `started_at` can land a millisecond
            // before `created_at`, making queue-wait (`started_at - created_at`)
            // spuriously negative — a row that "started before it was created".
            let created_ms = row.created_at.timestamp_millis();
            row.started_at_ms = Some(created_ms);
            row.deadline_ms = row.timeout_ms.map(|t| created_ms + t);
        }

        Ok((row, queued))
    }

    async fn insert_run(
        &self,
        id: &str,
        name: &str,
        input_json: Value,
        opts: &WorkflowOptions,
        parent_id: Option<&str>,
        auth: &AuthContext,
    ) -> Result<(WorkflowStatus, bool, bool)> {
        let (row, queued) = self.build_run(id, name, input_json, opts, parent_id, auth)?;
        let (canonical, created) = self.insert_row(row).await?;
        Ok((canonical, queued, created))
    }

    /// Persist a built row idempotently: the canonical row and whether this
    /// call created it.
    async fn insert_row(&self, row: WorkflowStatus) -> Result<(WorkflowStatus, bool)> {
        self.provider
            .insert_workflow_status(row)
            .await
            .map_err(crate::execution::observation_error)
    }

    /// Spawn a run on a task this caller owns (for a local [`WorkflowHandle`]).
    /// Spawned through the [`TaskTracker`] so [`DurableEngine::shutdown`] waits it
    /// out — the task is counted from the moment it is created.
    fn spawn_owned(
        self: &Arc<Self>,
        record: WorkflowStatus,
        handler: WorkflowFn,
        owner: OwnerToken,
    ) -> JoinHandle<Result<Value>> {
        let span = self.workflow_span(&record);
        self.tasks.spawn(run_to_completion(
            self.clone(),
            handler,
            record,
            owner,
            span,
        ))
    }

    /// Detached runs use exactly the same execution and recovery owner as local
    /// handles. Dropping the handle does not remove them from the task tracker.
    fn spawn_detached(
        self: &Arc<Self>,
        record: WorkflowStatus,
        handler: WorkflowFn,
        owner: OwnerToken,
    ) {
        drop(self.spawn_owned(record, handler, owner));
    }

    /// Persist one scheduled tick at `instant` under the deterministic
    /// `sched-{name}-{time}` id (idempotent, so the tick is created at most once
    /// across executors). Returns the canonical row, whether it is queued,
    /// whether this call created it, and the id. Pairs with
    /// [`launch_scheduled_tick`](Self::launch_scheduled_tick).
    async fn persist_scheduled_tick(
        &self,
        schedule: &WorkflowSchedule,
        instant: DateTime<Utc>,
    ) -> Result<(WorkflowStatus, bool, bool, String)> {
        let wf_id = format!("sched-{}-{}", schedule.schedule_name, instant.to_rfc3339());
        let (canonical, queued, created) = self
            .persist_scheduled_run(schedule, &wf_id, instant)
            .await?;
        Ok((canonical, queued, created, wf_id))
    }

    /// Persist a run of `schedule` for `instant` under `wf_id`: the tick input,
    /// the schedule's queue, and the schedule's name on the row, which is the
    /// only place a run gets one. Every run the scheduler creates, a cron tick,
    /// a backfilled tick or a trigger, comes through here.
    async fn persist_scheduled_run(
        &self,
        schedule: &WorkflowSchedule,
        wf_id: &str,
        instant: DateTime<Utc>,
    ) -> Result<(WorkflowStatus, bool, bool)> {
        let opts = WorkflowOptions {
            workflow_id: Some(wf_id.to_string()),
            queue: schedule.queue_name.clone(),
            ..Default::default()
        };
        let input = serde_json::to_value(schedule.tick_input(instant))?;
        self.insert_stamped_run(&schedule.workflow_name, input, &opts, |row| {
            row.schedule_name = Some(schedule.schedule_name.clone());
        })
        .await
    }

    /// Build a top-level run of `name` from `opts`, let `stamp` set what
    /// options cannot carry (the schedule that created the run, a debounce
    /// marker), and persist it idempotently. Returns the canonical row,
    /// whether it is queued, and whether this call created it.
    pub(crate) async fn insert_stamped_run(
        &self,
        name: &str,
        input: Value,
        opts: &WorkflowOptions,
        stamp: impl FnOnce(&mut WorkflowStatus),
    ) -> Result<(WorkflowStatus, bool, bool)> {
        let id = opts.id_or_fresh();
        let auth = AuthContext::from_options(opts);
        let (mut row, queued) = self.build_run(&id, name, input, opts, None, &auth)?;
        stamp(&mut row);
        let (canonical, created) = self.insert_row(row).await?;
        check_workflow_target(&canonical, name, opts)?;
        Ok((canonical, queued, created))
    }

    /// Run a freshly-persisted tick now if this executor's insert created it
    /// (won the cross-executor race) and it is a direct (unqueued) run that has
    /// not finished. A queued tick is left for a dispatcher to claim. The
    /// arbiter is the idempotent insert itself, NOT executor-id equality —
    /// executor ids are not unique across processes (every local process
    /// defaults to `"local"`), so id equality would double-fire the tick.
    fn launch_scheduled_tick(
        self: &Arc<Self>,
        schedule: &WorkflowSchedule,
        canonical: WorkflowStatus,
        queued: bool,
        created: bool,
        owner: OwnerToken,
    ) {
        if queued || !created || is_terminal(&canonical.status) {
            return;
        }
        if let Some(handler) = self.workflows.get(&schedule.workflow_name).cloned() {
            self.spawn_detached(canonical, handler, owner);
        }
    }

    /// Refuse a child call whose arguments this engine can never accept: an
    /// empty name or queue, invalid deduplication options, or a delay without a
    /// queue. These depend only on the call, so they return as ordinary errors
    /// the body may handle; a replay makes the same refusal.
    pub(crate) fn validate_child_arguments(
        &self,
        name: &str,
        opts: &WorkflowOptions,
    ) -> Result<()> {
        if name.is_empty() {
            return Err(Error::app("workflow name is required"));
        }
        if opts.queue.as_deref() == Some("") {
            return Err(Error::app("queue name is required"));
        }
        opts.validate_deduplication(opts.queue.as_deref())?;
        if opts.delay.is_some() && opts.queue.is_none() {
            return Err(Error::app(
                "WorkflowOptions.delay requires a queue; direct runs start immediately",
            ));
        }
        Ok(())
    }

    /// Refuse a child start this process is not configured to perform: an
    /// unregistered inline target or queue, a remote target without a version,
    /// or unsafe same-version routing. The errors are returned plain; the
    /// context interrupts the execution with them rather than handing them to
    /// the body, because a body that branched on this process's configuration
    /// would diverge from a replay on one configured differently. Nothing is
    /// recorded and the workflow stays pending; settlement retries it with
    /// backoff up to the recovery-attempt cap, so a deployment that fixes the
    /// configuration completes it, and a persistent fault parks it.
    pub(crate) fn validate_child_configuration(
        &self,
        name: &str,
        opts: &WorkflowOptions,
    ) -> Result<()> {
        let handler = self
            .workflows
            .get(&registry_key(name, opts.config_name.as_deref()));
        let Some(queue) = opts.queue.as_deref() else {
            return match handler {
                Some(_) => Ok(()),
                None => Err(Error::UnknownWorkflow(name.to_owned())),
            };
        };
        let config = self
            .queue_config
            .read()
            .expect("queue configuration lock poisoned");
        if !config.queues.contains_key(queue) {
            return Err(Error::UnknownQueue(queue.to_owned()));
        }
        if handler.is_some() {
            return Ok(());
        }
        if opts.app_version.as_deref().is_none_or(str::is_empty) {
            return Err(Error::app(
                "remote child requires an explicit nonempty app_version naming its worker version",
            ));
        }
        // A foreign version cannot be claimed by this producer. A same-version
        // remote target still needs a producer-only queue.
        if opts.app_version.as_deref() == Some(self.app_version.as_str())
            && !config.is_producer_only(queue)
        {
            return Err(Error::app(
                "same-version remote child queues must be excluded from local dispatch using listen_queues",
            ));
        }
        Ok(())
    }

    /// Start a child workflow under the deterministic `child_id`, stamping the
    /// parent link and the inherited identity. Only the insert winner may
    /// dispatch a direct child. Existing children are observed, including PENDING
    /// ones: a missing parent relationship record is not proof the child stopped.
    pub(crate) async fn spawn_child(
        self: &Arc<Self>,
        child_id: &str,
        name: &str,
        input_json: Value,
        opts: WorkflowOptions,
        parent: (&str, i32),
        auth: AuthContext,
    ) -> Result<String> {
        let (parent_id, seq) = parent;
        let handler = self
            .workflows
            .get(&registry_key(name, opts.config_name.as_deref()))
            .cloned();
        let (row, queued) =
            self.build_run(child_id, name, input_json, &opts, Some(parent_id), &auth)?;
        // The child's own token. The parent's, which the same call checks
        // before it inserts the child, is the calling execution's.
        let owner = fresh_owner_token();
        let insert = self.provider.insert_child_workflow(
            row.clone(),
            parent_id,
            seq,
            opts.dedup_policy == DeduplicationPolicy::ReturnExisting,
        );
        let atomic = claiming(owner.clone(), insert)
            .await
            .map_err(crate::execution::observation_error)?;
        let needs_checkpoint = atomic.is_none();
        let (canonical, created) = match atomic {
            Some(crate::provider::ChildInsert::Replayed(id)) => return Ok(id),
            Some(crate::provider::ChildInsert::Resolved { child, created }) => (child, created),
            None => {
                // Custom providers may retain the legacy deterministic-ID
                // path, but never fall back for a dedup adoption decision.
                if opts.dedup_policy == DeduplicationPolicy::ReturnExisting {
                    return Err(crate::execution::recovery_error(Error::app(
                        "provider must implement atomic child deduplication",
                    )));
                }
                let run = claiming(owner.clone(), self.provider.insert_workflow_status(row))
                    .await
                    .map_err(crate::execution::observation_error)?;
                check_workflow_target(&run.0, name, &opts)?;
                run
            }
        };
        let id = canonical.id.clone();
        if created && !queued && !is_terminal(&canonical.status) {
            let handler = handler.expect("inline child has a handler");
            self.spawn_detached(canonical, handler, owner);
        }
        if needs_checkpoint {
            self.provider
                .record_child_workflow(parent_id, seq, name, &id)
                .await
                .map_err(crate::execution::observation_error)?;
        }
        Ok(id)
    }

    /// Bound the insert/lookup race when a deduplication slot is freed between
    /// calls. Exhaustion is an observation failure, never a business outcome.
    async fn insert_run_with_dedup(
        &self,
        child_id: &str,
        name: &str,
        input_json: Value,
        opts: &WorkflowOptions,
        parent_id: Option<&str>,
        auth: &AuthContext,
    ) -> Result<(WorkflowStatus, bool, bool)> {
        retry_dedup(|| async {
            let run = match self
                .insert_run(child_id, name, input_json.clone(), opts, parent_id, auth)
                .await
            {
                Ok(run) => {
                    check_workflow_target(&run.0, name, opts)?;
                    Some(run)
                }
                Err(error)
                    if opts.dedup_policy == DeduplicationPolicy::ReturnExisting
                        && error.code() == ErrorCode::QueueDeduplicated =>
                {
                    let queue = opts.queue.as_deref().expect("validated queue");
                    find_dedup_target(self.provider.as_ref(), queue, name, opts)
                        .await?
                        .map(|row| (row, true, false))
                }
                Err(error) => return Err(error),
            };
            Ok(run)
        })
        .await
    }
}

pub(crate) fn check_workflow_target(
    row: &WorkflowStatus,
    name: &str,
    opts: &WorkflowOptions,
) -> Result<()> {
    crate::provider::check_target(
        row,
        name,
        opts.class_name.as_deref(),
        opts.config_name.as_deref(),
    )
}

pub(crate) async fn find_dedup_target(
    provider: &dyn StateProvider,
    queue: &str,
    name: &str,
    opts: &WorkflowOptions,
) -> Result<Option<WorkflowStatus>> {
    let key = opts
        .dedup_id
        .as_deref()
        .expect("validated deduplication key");
    let Some(id) = provider
        .get_deduplicated_workflow(queue, key)
        .await
        .map_err(crate::execution::observation_error)?
    else {
        return Ok(None);
    };
    let Some(row) = provider
        .get_workflow_status(&id)
        .await
        .map_err(crate::execution::observation_error)?
    else {
        return Ok(None);
    };
    if is_terminal(&row.status)
        || row.dedup_id.as_deref() != Some(key)
        || row.queue_name.as_deref() != Some(queue)
    {
        return Ok(None);
    }
    check_workflow_target(&row, name, opts)?;
    Ok(Some(row))
}

/// Retry only a raced-away deduplication slot, yielding between attempts so
/// cancellation remains possible. Keep this budget independent of body retries.
pub(crate) async fn retry_dedup<T, F, Fut>(mut attempt: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<T>>>,
{
    const MAX_DEDUP_ATTEMPTS: usize = 8;
    for index in 0..MAX_DEDUP_ATTEMPTS {
        if let Some(value) = attempt().await? {
            return Ok(value);
        }
        if index + 1 < MAX_DEDUP_ATTEMPTS {
            tokio::task::yield_now().await;
        }
    }
    Err(Error::ObservationFailed(Arc::new(Error::app(
        "enqueue deduplication race retry limit exceeded",
    ))))
}

#[cfg(test)]
mod child_enqueue_retry_tests {
    use super::*;

    #[tokio::test]
    async fn dedup_race_budget_is_bounded() {
        let calls = AtomicUsize::new(0);
        let result = retry_dedup(|| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok::<Option<()>, Error>(None) }
        })
        .await;
        assert!(matches!(result, Err(Error::ObservationFailed(_))));
        assert_eq!(calls.load(Ordering::SeqCst), 8);
    }

    #[tokio::test]
    async fn freed_slot_can_succeed_on_retry() -> Result<()> {
        let calls = AtomicUsize::new(0);
        let value = retry_dedup(|| {
            let number = calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok::<_, Error>((number == 2).then_some(42)) }
        })
        .await?;
        assert_eq!(value, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        Ok(())
    }
}

/// Releases a per-partition worker-concurrency slot when a queued run finishes,
/// even if it panics. (Shutdown-drain is handled separately by the engine's
/// [`TaskTracker`]; this only bounds how many runs a queue starts at once.)
struct RunningGuard(Arc<AtomicUsize>);
impl Drop for RunningGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Per-queue dispatcher: polls for due work and runs claimed workflows.
///
/// Each polling iteration first transitions due `DELAYED` rows, then claims up
/// to a worker-concurrency-adjusted batch (global concurrency and rate limits
/// are enforced inside [`StateProvider::dequeue_workflows`]), and spawns each
/// claim. The polling
/// interval backs off exponentially on dequeue errors, scales back toward the
/// base on success, and is jittered so multiple executors don't poll in step.
///
/// For a partitioned queue, each iteration claims from every active partition
/// independently — worker concurrency is tracked per partition, and the DB-side
/// global/rate limits are scoped to the partition (see [`DequeueRequest`]).
async fn queue_dispatch_loop(
    queue: Arc<WorkflowQueue>,
    rt: Arc<Runtime>,
    cancel: CancellationToken,
) {
    let provider = rt.provider.clone();
    let executor_id = rt.executor_id.clone();
    let app_version = rt.app_version.clone();
    // Local running count per partition key (`""` for a non-partitioned queue).
    let local_running: std::sync::Mutex<HashMap<String, Arc<AtomicUsize>>> = Default::default();
    let mut interval = queue.base_polling_interval;

    loop {
        if cancel.is_cancelled() {
            return;
        }

        let now_ms = chrono::Utc::now().timestamp_millis();
        if let Err(e) = provider.transition_delayed_workflows(now_ms).await {
            tracing::warn!(queue = %queue.name, error = %e, "failed to transition delayed workflows");
        }

        let mut had_error = false;

        // The partitions to claim from this iteration: each active key for a
        // partitioned queue, or a single unscoped pass otherwise.
        let partition_keys: Vec<Option<String>> = if queue.partitioned {
            match provider.queue_partitions(&queue.name).await {
                Ok(keys) => keys.into_iter().map(Some).collect(),
                Err(e) => {
                    had_error = true;
                    tracing::warn!(queue = %queue.name, error = %e, "listing partitions failed; backing off");
                    Vec::new()
                }
            }
        } else {
            vec![None]
        };

        for pkey in partition_keys {
            // Worker concurrency is enforced here, against this process's running
            // count for the partition; the DB-side checks handle cross-executor
            // limits.
            let counter = {
                let mut map = local_running.lock().expect("local running lock poisoned");
                map.entry(pkey.clone().unwrap_or_default())
                    .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
                    .clone()
            };
            let local = counter.load(Ordering::Relaxed);
            let max_tasks = (match queue.worker_concurrency {
                Some(wc) => wc.saturating_sub(local),
                None => queue.max_tasks_per_iteration,
            })
            .min(queue.max_tasks_per_iteration) as i64;

            if max_tasks <= 0 {
                continue;
            }
            let req = DequeueRequest {
                queue_name: queue.name.clone(),
                executor_id: executor_id.clone(),
                app_version: app_version.clone(),
                partition_key: pkey.clone(),
                max_tasks,
                global_concurrency: queue.global_concurrency,
                rate_limit_max: queue.rate_limit.as_ref().map(|r| r.limit),
                rate_limit_period_ms: queue
                    .rate_limit
                    .as_ref()
                    .map(|r| r.period.as_millis() as i64),
            };
            // One token for the poll, as the reference SDKs mint it.
            let owner = fresh_owner_token();
            match claiming(owner.clone(), provider.dequeue_workflows(&req)).await {
                Ok(claimed) => {
                    for wf in claimed {
                        let Some(handler) = rt
                            .workflows
                            .get(&registry_key(&wf.name, wf.config_name.as_deref()))
                            .cloned()
                        else {
                            // Release the claim instead of stranding the row
                            // PENDING under an executor that can never run it,
                            // so an executor that does have the handler can
                            // claim it on its next poll. (Go logs and abandons
                            // the row here — a deliberate improvement.)
                            tracing::error!(
                                workflow = %wf.name,
                                id = %wf.id,
                                "dequeued workflow has no registered handler; releasing the claim"
                            );
                            let _ = provider
                                .set_workflow_status(&wf.id, STATUS_ENQUEUED, None, None)
                                .await;
                            continue;
                        };
                        counter.fetch_add(1, Ordering::Relaxed);
                        let run_rt = rt.clone();
                        let local_guard = RunningGuard(counter.clone());
                        let span = rt.workflow_span(&wf);
                        let owner = owner.clone();
                        rt.tasks.spawn(async move {
                            let _ = run_to_completion(run_rt, handler, wf, owner, span).await;
                            drop(local_guard);
                        });
                    }
                }
                Err(e) => {
                    had_error = true;
                    rt.counters.dequeue_errors.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(queue = %queue.name, error = %e, "dequeue failed; backing off");
                }
            }
        }

        interval = if had_error {
            (interval * 2).min(queue.max_polling_interval)
        } else {
            interval.mul_f64(0.9).max(queue.base_polling_interval)
        };
        // Cheap 0.95–1.05 jitter from the clock; no rand dependency needed.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0);
        let jitter = 0.95 + (nanos % 1000) as f64 / 10_000.0;
        // Wake immediately on shutdown rather than sleeping out the poll interval.
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(interval.mul_f64(jitter)) => {}
        }
    }
}

/// Run a workflow handler to completion and record its terminal state.
///
/// Free function (not a method) so it can run inside a spawned task without
/// borrowing the engine. Carries the [`Runtime`] so the workflow can start child
/// workflows through its [`DurableContext`].
/// Check a run's identity against a workflow's required roles: the first
/// required role the caller holds becomes the run's assumed role; no
/// authentication information, or no matching role, is a typed denial. The
/// reference semantics (Python/TS `required_roles`), Rust-shaped.
fn check_required_roles(name: &str, required: &[String], auth: &AuthContext) -> Result<String> {
    if auth.authenticated_roles.is_empty() {
        return Err(Error::NotAuthorized(format!(
            "workflow `{name}` requires a role, but was invoked without authentication information"
        )));
    }
    required
        .iter()
        .find(|r| auth.authenticated_roles.contains(r))
        .cloned()
        .ok_or_else(|| {
            Error::NotAuthorized(format!(
                "workflow `{name}` has required roles, but the caller is not authenticated for any of them"
            ))
        })
}

fn run_to_completion(
    rt: Arc<Runtime>,
    handler: WorkflowFn,
    record: WorkflowStatus,
    owner: OwnerToken,
    span: tracing::Span,
) -> Pin<Box<dyn Future<Output = Result<Value>> + Send>> {
    // Boxing breaks the spawn/recovery future-type cycle. The stored record
    // carries the original ownership generation through every execution entry.
    Box::pin(async move {
        let (name, id, input, deadline_ms) = (
            record.name.clone(),
            record.id.clone(),
            record.input.clone(),
            record.deadline_ms,
        );
        let auth = AuthContext::from_status(&record);
        let cancel = rt
            .shutdown_token
            .lock()
            .expect("shutdown token poisoned")
            .clone();
        // The span covers the whole execution, terminal status write included;
        // `recorder` sets the outcome fields declared `Empty` at creation.
        let recorder = span.clone();
        let diagnostics = span.clone();
        let mut disposition = RecoveryDisposition::Retry;
        let result = async {
    let provider = rt.provider().clone();
    // Required-roles enforcement, before the body runs — the single gate every
    // execution path (direct, queued, scheduled, child, recovery) flows
    // through. On a match the role is assumed for the run; a denial is routed
    // through the ordinary returned-error path below, finalizing the row
    // ERROR: the persisted auth context can never satisfy the check on a
    // retry, so leaving the row PENDING would redequeue it forever.
    let mut auth = auth;
    let denial = match rt.required_roles.get(&name) {
        Some(required) => match check_required_roles(&name, required, &auth) {
            Ok(role) => {
                auth.assumed_role = Some(role);
                None
            }
            Err(e) => Some(e),
        },
        None => None,
    };
    let ctx = DurableContext::new(id.clone(), rt.clone(), auth, Some(owner));
    // Catch a panic in the workflow body so it can't unwind past the status
    // write below — which would strand the row PENDING with observers waiting
    // forever (finding F1). Steps catch their own panics (subject to retry);
    // this handles a panic in the workflow body itself.
    let execution = ctx.execution();
    let run = AssertUnwindSafe(execution.scope(|| handler.clone()(ctx, input))).catch_unwind();
    let run = async {
        tokio::select! {
            result = run => result,
            error = execution.failed() => Ok(Err(error)),
        }
    };

    // Enforce a workflow deadline if one was set: when it elapses, the run
    // future is dropped (cancelled at its next await) and the workflow is
    // marked CANCELLED. `caught` is `Ok(returned)` if the body finished (returned
    // Ok or Err) or `Err(panic)` if it panicked.
    let caught = if let Some(e) = denial {
        drop(run); // the body never starts on a denial
        Ok(Err(e))
    } else {
        match deadline_ms {
        Some(dl) => {
            let remaining = (dl - chrono::Utc::now().timestamp_millis()).max(0) as u64;
            match tokio::time::timeout(Duration::from_millis(remaining), run).await {
                Ok(caught) => caught,
                Err(_elapsed) => {
                    if execution.superseded() {
                        return adopt_recorded_outcome(&provider, &id, &recorder).await;
                    }
                    execution.check()?;
                    let landed = write_terminal_status(&provider, &execution, &id, STATUS_CANCELLED, None, Some("deadline exceeded")).await?;
                    if !landed {
                        // The row completed (or was moved) before the deadline
                        // write landed; the recorded outcome wins.
                        return adopt_recorded_outcome(&provider, &id, &recorder).await;
                    }
                    recorder.record("dbos.workflow.status", STATUS_CANCELLED);
                    recorder.record("otel.status_code", "ERROR");
                    return Err(Error::Timeout);
                }
            }
        }
            None => run.await,
        }
    };

    // A workflow panic is parked for explicit resume. Repeatedly rerunning a
    // deterministic panic could repeat effects that have no checkpoint.
    // A handled error is still a failed execution: no terminal status may be
    // invented after a checkpoint read/write or decoding failure.
    let result = match caught {
        Ok(returned) => returned.map_err(|error| execution.body_error(error)),
        Err(payload) => {
            let msg = panic_message(&*payload);
            disposition = RecoveryDisposition::ParkAfterPanic;
            tracing::error!(id = %id, panic = %msg, "workflow panicked; parking without automatic body retries");
            // No `dbos.workflow.status`: the row keeps its non-terminal state.
            recorder.record("otel.status_code", "ERROR");
            // A body that panicked on a refused write has no run to park.
            if execution.superseded() {
                return adopt_recorded_outcome(&provider, &id, &recorder).await;
            }
            execution.check()?;
            return Err(crate::execution::recovery_error(Error::app(format!("workflow panicked: {msg}"))));
        }
    };

    // Whatever a superseded body returned, the run's outcome is its new
    // owner's to record.
    if execution.superseded() {
        return adopt_recorded_outcome(&provider, &id, &recorder).await;
    }
    execution.check()?;
    match result {
        Ok(output) => {
            let landed = write_terminal_status(&provider, &execution, &id, STATUS_SUCCESS, Some(&output), None).await?;
            if !landed {
                return adopt_recorded_outcome(&provider, &id, &recorder).await;
            }
            recorder.record("dbos.workflow.status", STATUS_SUCCESS);
            recorder.record("otel.status_code", "OK");
            Ok(output)
        }
        // Lost a step-checkpoint race: another live execution owns this
        // workflow's checkpoints. This run's computed state diverged from the
        // durable truth the moment it lost, so it records nothing — not even
        // an error — and waits for the winner's outcome.
        Err(Error::WorkflowConflict(_)) => {
            adopt_recorded_outcome(&provider, &id, &recorder).await
        }
        Err(e) if e.is_cancellation_for(&id) => {
            // The workflow stopped because it was cancelled; reflect that
            // terminal state rather than ERROR.
            let landed = write_terminal_status(&provider, &execution, &id, STATUS_CANCELLED, None, Some("cancelled")).await?;
            if !landed {
                return adopt_recorded_outcome(&provider, &id, &recorder).await;
            }
            recorder.record("dbos.workflow.status", STATUS_CANCELLED);
            recorder.record("otel.status_code", "ERROR");
            Err(Error::Cancelled(id.clone()))
        }
        Err(e) => {
            // Encode once and return the same representation a polling handle
            // or recovered execution will read, rather than the live error.
            let stored = crate::serialize::encode_error(&provider.serializer(), &e)
                .map_err(crate::execution::recovery_error)?;
            let landed = write_terminal_status(&provider, &execution, &id, STATUS_ERROR, None, Some(&stored)).await?;
            if !landed {
                return adopt_recorded_outcome(&provider, &id, &recorder).await;
            }
            recorder.record("dbos.workflow.status", STATUS_ERROR);
            recorder.record("otel.status_code", "ERROR");
            Err(crate::serialize::restore_error(
                Some(provider.serializer().name()),
                &stored,
            ))
        }
    }
    }
    .instrument(span)
    .await;
        // Every entry path uses this boundary, including detached queue, schedule,
        // child and recovered runs whose Result has no owning caller.
        if let Err(Error::RecoveryRequired(cause)) = &result {
            diagnostics.record("otel.status_code", "ERROR");
            tracing::error!(
                parent: &diagnostics,
                workflow_id = %id,
                workflow = %name,
                error = %cause,
                recovery_required = true,
                ?disposition,
                "workflow execution stopped without finalizing; settlement scheduled"
            );
            // Every interrupted execution, queued or not, gets the same settlement.
            // Ordinary recorded business failures never schedule a no-op claim.
            rt.tasks.spawn(recover_interrupted_run(
                rt.clone(),
                record,
                handler,
                cancel,
                disposition,
            ));
        } else if let Err(Error::ObservationFailed(cause)) = &result {
            tracing::error!(parent: &diagnostics, workflow_id = %id, error = %cause,
                observation_failed = true, "could not observe the authoritative outcome; no recovery scheduled");
        }
        result
    })
}

/// Write `execution`'s outcome for its run. Made inside the execution's
/// scope, so a provider that fences on the owner token refuses the write once
/// the run has been taken from it.
async fn write_terminal_status(
    provider: &Arc<dyn StateProvider>,
    execution: &crate::execution::Execution,
    id: &str,
    status: &str,
    output: Option<&Value>,
    error: Option<&str>,
) -> Result<bool> {
    match execution
        .scope(|| provider.set_workflow_status(id, status, output, error))
        .await
    {
        Ok(landed) => Ok(landed),
        Err(error) if !crate::execution::is_storage_failure(&error) => Err(error),
        Err(error) => {
            // The commit may have succeeded. A terminal readback is evidence;
            // an unavailable/nonterminal read is not permission to finalize.
            if let Ok(Some(recorded)) = provider.get_workflow_status(id).await {
                if is_terminal(&recorded.status) {
                    return Ok(false); // the caller adopts the stored outcome
                }
            }
            Err(crate::execution::recovery_error(error))
        }
    }
}

/// Park a losing execution on the recorded outcome: poll the status row until
/// it is terminal and return *that* result — never this execution's own.
///
/// Reached when a run no longer owns its workflow — its terminal write was
/// guarded off (the row was cancelled, parked past the recovery cap, handed
/// back to a queue by a resume, or completed by a rival execution first), or
/// it lost a step-checkpoint race outright. The DBOS SDKs park exactly here;
/// parking is unbounded and relies on the outcome being eventually settled. A
/// missing row fails fast instead: this run once observed the row, so a
/// vanished one was deleted, and no outcome is coming.
async fn adopt_recorded_outcome(
    provider: &Arc<dyn StateProvider>,
    id: &str,
    recorder: &tracing::Span,
) -> Result<Value> {
    tracing::warn!(
        id = %id,
        "workflow outcome was not recorded: this execution no longer owns the workflow; waiting for the recorded outcome"
    );
    loop {
        let Some(status) = provider
            .get_workflow_status(id)
            .await
            .map_err(crate::execution::observation_error)?
        else {
            return Err(Error::NonExistentWorkflow(id.to_string()));
        };
        if is_terminal(&status.status) {
            recorder.record("dbos.workflow.status", status.status.as_str());
            recorder.record(
                "otel.status_code",
                if status.status == STATUS_SUCCESS {
                    "OK"
                } else {
                    "ERROR"
                },
            );
            return crate::handle::terminal_outcome(status)
                .map_err(crate::execution::observation_error)?;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A firing loop the reconciler has installed for one schedule.
struct InstalledSchedule {
    /// Definition when installed; runtime cursor advances do not restart loops.
    definition: WorkflowSchedule,
    /// Set to stop the firing loop (schedule paused, deleted, or recreated).
    stop: Arc<AtomicBool>,
}

/// Parse a 6-field (second-precision) cron spec, mapping the parse error to an
/// application error.
pub(crate) fn parse_cron(spec: &str) -> Result<cron::Schedule> {
    cron::Schedule::from_str(spec)
        .map_err(|e| Error::app(format!("invalid cron schedule `{spec}`: {e}")))
}

/// Validate an IANA timezone name (e.g. `America/New_York`).
pub(crate) fn parse_timezone(tz: &str) -> Result<chrono_tz::Tz> {
    tz.parse::<chrono_tz::Tz>()
        .map_err(|_| Error::app(format!("invalid cron timezone `{tz}`")))
}

/// The next cron instant strictly after `after`, interpreting the spec in `tz`
/// (an IANA name; `None` is UTC) but always returned in UTC. `None` if the
/// schedule has no further ticks or the timezone is invalid.
fn next_cron_instant(
    cron: &cron::Schedule,
    tz: Option<&str>,
    after: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    match tz {
        Some(name) => {
            let zone = name.parse::<chrono_tz::Tz>().ok()?;
            cron.after(&after.with_timezone(&zone))
                .next()
                .map(|t| t.with_timezone(&Utc))
        }
        None => cron.after(&after).next(),
    }
}

/// Every cron instant in `(start, end)` (start exclusive, end exclusive), in UTC.
pub(crate) fn cron_ticks_between(
    cron: &cron::Schedule,
    tz: Option<&str>,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Vec<DateTime<Utc>> {
    let mut out = Vec::new();
    let mut cursor = start;
    while let Some(next) = next_cron_instant(cron, tz, cursor) {
        if next >= end {
            break;
        }
        out.push(next);
        cursor = next;
    }
    out
}

/// Fire every cron tick of `schedule` in `(start, end)` under the deterministic
/// per-tick id; an already-persisted tick is skipped (the idempotent insert
/// dedups). Returns the id of every tick in the range, in order.
async fn backfill_ticks(
    rt: &Arc<Runtime>,
    schedule: &WorkflowSchedule,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<Vec<String>> {
    let cron = parse_cron(&schedule.schedule)?;
    let mut ids = Vec::new();
    for instant in cron_ticks_between(&cron, schedule.cron_timezone.as_deref(), start, end) {
        let owner = fresh_owner_token();
        let tick = rt.persist_scheduled_tick(schedule, instant);
        let (canonical, queued, created, id) = claiming(owner.clone(), tick).await?;
        rt.launch_scheduled_tick(schedule, canonical, queued, created, owner);
        ids.push(id);
    }
    Ok(ids)
}

/// A deterministic per-executor interval multiplier in `[0.9, 1.1)`, so a
/// fleet's periodic sweeps spread out instead of hitting the database in
/// lockstep. Derived from the executor id: stable across restarts, no RNG.
fn jitter_factor(executor_id: &str) -> f64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    executor_id.hash(&mut h);
    0.9 + 0.2 * ((h.finish() % 1000) as f64 / 1000.0)
}

/// Background task: enforce the [`RetentionPolicy`] every `interval` — resolve
/// the policy's age bound against the current clock and run the provider's
/// garbage collection. The first sweep runs one interval after launch (not
/// immediately, so startup cost stays flat); a failed sweep logs and waits for
/// the next tick. Exits when `cancel` fires.
async fn retention_sweep_loop(
    policy: RetentionPolicy,
    interval: Duration,
    rt: Arc<Runtime>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tokio::time::sleep(interval) => {}
        }
        let cutoff = policy
            .period
            .map(|p| chrono::Utc::now().timestamp_millis() - p.as_millis() as i64);
        match rt.provider().garbage_collect(cutoff, policy.max_rows).await {
            Ok(0) => {}
            Ok(deleted) => {
                rt.counters
                    .workflows_collected
                    .fetch_add(deleted, Ordering::Relaxed);
                tracing::info!(deleted, "retention sweep collected workflow history");
            }
            Err(e) => tracing::warn!(error = %e, "retention sweep failed"),
        }
    }
}

/// Reconciles the desired set of schedules with running firing loops. Each pass
/// the desired set is the persisted `ACTIVE` schedules plus the in-memory
/// `macro_schedules` (the `#[workflow(schedule)]` ones, re-seeded every launch),
/// with a persisted schedule shadowing a macro one of the same name. It installs
/// a [`schedule_fire_loop`] for any newly desired schedule and retires loops
/// whose schedule was paused, deleted, recreated, or (for a macro) removed from
/// the code.
async fn schedule_reconciler(
    rt: Arc<Runtime>,
    cancel: CancellationToken,
    macro_schedules: Vec<WorkflowSchedule>,
) {
    let mut installed: HashMap<String, InstalledSchedule> = HashMap::new();

    loop {
        if cancel.is_cancelled() {
            for entry in installed.values() {
                entry.stop.store(true, Ordering::Relaxed);
            }
            return;
        }

        let mut desired = match rt
            .provider
            .list_schedules(&ScheduleFilter {
                statuses: vec![ScheduleStatus::Active],
                ..Default::default()
            })
            .await
        {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "schedule reconciler: failed to list schedules");
                sleep_until_or_shutdown(SCHEDULE_RECONCILE_INTERVAL, &cancel).await;
                continue;
            }
        };

        // Add macro schedules not shadowed by a persisted one of the same name.
        let persisted: std::collections::HashSet<&str> =
            desired.iter().map(|s| s.schedule_name.as_str()).collect();
        let extra: Vec<WorkflowSchedule> = macro_schedules
            .iter()
            .filter(|m| !persisted.contains(m.schedule_name.as_str()))
            .cloned()
            .collect();
        desired.extend(extra);

        // Retire loops for removed, paused, recreated, or updated definitions.
        installed.retain(|name, entry| {
            let keep = desired
                .iter()
                .any(|s| s.schedule_name == *name && s.same_definition(&entry.definition));
            if !keep {
                entry.stop.store(true, Ordering::Relaxed);
            }
            keep
        });

        // Install loops for newly desired schedules.
        for schedule in desired {
            if installed.contains_key(&schedule.schedule_name) {
                continue;
            }
            // Catch up missed ticks before this loop starts firing live: from
            // just after the last fired tick to now. Opt-in per schedule.
            if schedule.automatic_backfill {
                if let Some(last) = schedule.last_fired_at {
                    let start = last + chrono::Duration::seconds(1);
                    let end = Utc::now();
                    if start < end {
                        if let Err(e) = backfill_ticks(&rt, &schedule, start, end).await {
                            tracing::error!(
                                schedule = %schedule.schedule_name, error = %e,
                                "automatic backfill failed"
                            );
                        }
                    }
                }
            }
            let stop = Arc::new(AtomicBool::new(false));
            installed.insert(
                schedule.schedule_name.clone(),
                InstalledSchedule {
                    definition: schedule.clone(),
                    stop: stop.clone(),
                },
            );
            tokio::spawn(schedule_fire_loop(
                schedule,
                rt.clone(),
                stop,
                cancel.clone(),
            ));
        }

        sleep_until_or_shutdown(SCHEDULE_RECONCILE_INTERVAL, &cancel).await;
    }
}

/// Per-schedule cron loop: at each tick, start the workflow under a
/// deterministic id derived from the tick time, so the run happens exactly once
/// even across multiple executors (the idempotent status insert is the
/// arbiter). The per-tick id has the form `sched-{name}-{time}`. Exits when the
/// reconciler sets `stop` or the engine is shutting down.
async fn schedule_fire_loop(
    schedule: WorkflowSchedule,
    rt: Arc<Runtime>,
    stop: Arc<AtomicBool>,
    cancel: CancellationToken,
) {
    let cron = match parse_cron(&schedule.schedule) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(
                schedule = %schedule.schedule_name, spec = %schedule.schedule, error = %e,
                "invalid cron schedule; not firing"
            );
            return;
        }
    };
    let tz = schedule.cron_timezone.as_deref();

    loop {
        if stop.load(Ordering::Relaxed) || cancel.is_cancelled() {
            return;
        }
        let Some(next) = next_cron_instant(&cron, tz, Utc::now()) else {
            return;
        };
        let wait = (next - Utc::now()).to_std().unwrap_or(Duration::ZERO);
        if !sleep_until_or_stop(wait, &stop, &cancel).await {
            return;
        }

        let owner = fresh_owner_token();
        match claiming(owner.clone(), rt.persist_scheduled_tick(&schedule, next)).await {
            Ok((canonical, queued, created, _)) => {
                // Test hook: simulate an abrupt failure of the scheduling
                // process right after the tick is persisted but before it runs
                // (and before `last_fired_at` is stamped). Recovery must then
                // complete the orphaned PENDING tick exactly once. A no-op unless
                // armed via the `fail` registry. See `tests/schedule_failpoint.rs`.
                fail::fail_point!("schedule_tick_after_persist", |_| {});

                rt.launch_scheduled_tick(&schedule, canonical, queued, created, owner);
            }
            Err(e) => {
                tracing::warn!(
                    schedule = %schedule.schedule_name, error = %e,
                    "failed to persist scheduled tick"
                );
            }
        }

        // Test hook: simulate the scheduling process dying after the tick was
        // dispatched but before `last_fired_at` is recorded. The dispatched run
        // still completes; only the bookkeeping write is skipped. A no-op unless
        // armed via the `fail` registry. See `tests/schedule_failpoint.rs`.
        fail::fail_point!("schedule_tick_before_reschedule", |_| {});

        let _ = rt
            .provider
            .set_schedule_last_fired(&schedule.schedule_name, next.timestamp_millis())
            .await;
    }
}

/// Sleep up to `dur`, waking immediately if the engine starts shutting down.
/// Used by the reconciler between passes.
async fn sleep_until_or_shutdown(dur: Duration, cancel: &CancellationToken) {
    tokio::select! {
        _ = cancel.cancelled() => {}
        _ = tokio::time::sleep(dur) => {}
    }
}

/// Sleep up to `dur`, returning `false` early if `stop` is set (polled in short
/// slices, since it is not awaitable) or the engine starts shutting down
/// (immediate). Returns `true` if the full duration elapsed.
async fn sleep_until_or_stop(dur: Duration, stop: &AtomicBool, cancel: &CancellationToken) -> bool {
    let deadline = std::time::Instant::now() + dur;
    loop {
        if stop.load(Ordering::Relaxed) {
            return false;
        }
        let now = std::time::Instant::now();
        if now >= deadline {
            return true;
        }
        let slice = (deadline - now).min(Duration::from_millis(100));
        tokio::select! {
            _ = cancel.cancelled() => return false,
            _ = tokio::time::sleep(slice) => {}
        }
    }
}

#[cfg(test)]
mod config_tests {
    use super::*;

    /// Env-mutating tests share the process environment; serialize them.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// RAII guard restoring an env var on drop, so a panicking assert can't
    /// leak state into the other tests.
    struct EnvVar(&'static str, Option<String>);
    impl EnvVar {
        fn set(key: &'static str, value: &str) -> Self {
            let prior = std::env::var(key).ok();
            std::env::set_var(key, value);
            EnvVar(key, prior)
        }
    }
    impl Drop for EnvVar {
        fn drop(&mut self) {
            match &self.1 {
                Some(v) => std::env::set_var(self.0, v),
                None => std::env::remove_var(self.0),
            }
        }
    }

    #[test]
    fn defaults_are_binary_hash_and_local() {
        let _g = ENV_LOCK.lock().unwrap();
        let cfg = EngineConfig::default();
        let ver = cfg.resolve_app_version();
        assert_eq!(ver.len(), 64, "sha-256 hex of the executable: {ver}");
        assert!(ver.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(cfg.resolve_executor_id(), "local");
    }

    #[test]
    fn explicit_config_wins_over_defaults() {
        let _g = ENV_LOCK.lock().unwrap();
        let cfg = EngineConfig::default()
            .app_version("9.9.9")
            .executor_id("exec-7");
        assert_eq!(cfg.resolve_app_version(), "9.9.9");
        assert_eq!(cfg.resolve_executor_id(), "exec-7");
    }

    #[test]
    fn env_overrides_explicit_config() {
        let _g = ENV_LOCK.lock().unwrap();
        let _v = EnvVar::set("DBOS__APPVERSION", "env-ver");
        let _e = EnvVar::set("DBOS__VMID", "env-vm");
        let cfg = EngineConfig::default()
            .app_version("9.9.9")
            .executor_id("exec-7");
        assert_eq!(cfg.resolve_app_version(), "env-ver");
        assert_eq!(cfg.resolve_executor_id(), "env-vm");
    }

    #[test]
    fn empty_env_is_ignored() {
        let _g = ENV_LOCK.lock().unwrap();
        let _v = EnvVar::set("DBOS__APPVERSION", "");
        let _e = EnvVar::set("DBOS__VMID", "");
        let cfg = EngineConfig::default().app_version("9.9.9");
        assert_eq!(cfg.resolve_app_version(), "9.9.9");
        assert_eq!(cfg.resolve_executor_id(), "local");
    }
}
