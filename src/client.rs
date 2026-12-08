//! Out-of-process [`Client`]: a control-plane handle over a [`StateProvider`]
//! that enqueues work and observes it **without** registering or running any
//! workflows. Use it from an API server, a CLI, or any process that produces
//! work for a separate fleet of executors (running [`DurableEngine`]s) to pick
//! up and run.
//!
//! [`DurableEngine`]: crate::DurableEngine

use crate::engine::{
    check_workflow_target, cron_ticks_between, find_dedup_target, parse_cron, parse_timezone,
    retry_dedup, DeduplicationPolicy, WorkflowOptions, INTERNAL_QUEUE,
};
use crate::error::{Error, ErrorCode, Result};
use crate::handle::WorkflowHandle;
use crate::provider::{
    CancelOptions, ForkParams, ListFilter, StateProvider, StepInfo, StepListOptions, VersionInfo,
    WorkflowStatus, STATUS_DELAYED, STATUS_ENQUEUED,
};
use crate::schedule::{
    ApplySchedule, ScheduleFilter, ScheduleOptions, ScheduleStatus, ScheduleUpdate,
    WorkflowSchedule,
};
use chrono::{DateTime, Utc};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;
use std::time::Duration;

/// A registry-less, out-of-process handle over the system database.
///
/// Unlike [`DurableEngine`](crate::DurableEngine), a `Client` holds no workflow
/// registry and runs nothing: it [`enqueue`](Self::enqueue)s workflows for
/// executors to claim, [`send`](Self::send)s messages, reads events, and queries
/// workflow state. It is the producer/observer half of the split between
/// enqueueing work and executing it.
///
/// ```no_run
/// use durare::{Client, PostgresProvider, WorkflowOptions};
/// use std::sync::Arc;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> durare::Result<()> {
/// let provider = Arc::new(PostgresProvider::connect("postgres://localhost/app").await?);
/// let client = Client::new(provider);
///
/// // Enqueue for an executor fleet elsewhere to run; observe from here.
/// let handle = client
///     .enqueue::<_, String>("orders", "process_order", "1001".to_string(), WorkflowOptions::default())
///     .await?;
/// println!("state: {}", handle.get_status().await?.status);
/// # Ok(())
/// # }
/// ```
pub struct Client {
    provider: Arc<dyn StateProvider>,
    app_version: String,
}

impl Client {
    /// Build a client over an existing [`StateProvider`] (e.g. a
    /// [`PostgresProvider`](crate::PostgresProvider) connected to the system
    /// database). The database must already be initialized by the application. A
    /// client never calls `init`: to check the schema version first, call it on
    /// a provider built with `skip_migrations`.
    ///
    /// Enqueued work has an empty application version by default, so only
    /// workers on the latest registered application version can claim it. Use
    /// [`with_app_version`](Self::with_app_version) to gate it to one version.
    pub fn new(provider: Arc<dyn StateProvider>) -> Self {
        Self {
            provider,
            app_version: String::new(),
        }
    }

    /// Stamp enqueued workflows with this application version, so only an
    /// executor of the same version claims them (version-gated dispatch).
    pub fn with_app_version(mut self, version: impl Into<String>) -> Self {
        self.app_version = version.into();
        self
    }

    /// The underlying state provider.
    pub fn provider(&self) -> &Arc<dyn StateProvider> {
        &self.provider
    }

    /// Debounce a target workflow from out of process — coalesce rapid repeated
    /// triggers (grouped by key) into a single delayed run with the latest input.
    /// A launched engine elsewhere, with the target registered and dispatching
    /// the queue the run waits on, executes the coalesced run.
    pub fn debouncer(&self, target_workflow: &str) -> crate::debounce::DebouncerClient<'_> {
        crate::debounce::DebouncerClient::new(self, target_workflow)
    }

    /// Enqueue `workflow_name` on `queue_name` for an executor to claim and run.
    /// The workflow need not be registered in this process. Returns a polling
    /// [`WorkflowHandle`] over the result.
    ///
    /// The row is persisted `ENQUEUED` (or `DELAYED` when `opts.delay` is set);
    /// `opts.queue` is ignored — the queue is the first argument.
    ///
    /// # Errors
    ///
    /// [`Error::QueueDeduplicated`] if `opts.dedup_id` collides with an active
    /// workflow on the queue (under the default `Reject` policy); an
    /// application error for an empty queue or workflow name, a partition key
    /// combined with a deduplication id, or a deduplication policy without a
    /// deduplication id.
    ///
    /// Reusing an ID or adopting a deduplication key belonging to a different
    /// workflow name, class, or configured instance returns
    /// [`crate::ErrorCode::WorkflowTargetConflict`] through [`Error::Portable`].
    pub async fn enqueue<I, O>(
        &self,
        queue_name: &str,
        workflow_name: &str,
        input: I,
        opts: WorkflowOptions,
    ) -> Result<WorkflowHandle<O>>
    where
        I: Serialize,
    {
        self.enqueue_with(queue_name, workflow_name, input, opts, |_| {})
            .await
    }

    /// [`enqueue`](Self::enqueue), letting `stamp` set on the row what options
    /// cannot carry: the schedule that created the run, a debounce marker.
    pub(crate) async fn enqueue_with<I, O>(
        &self,
        queue_name: &str,
        workflow_name: &str,
        input: I,
        opts: WorkflowOptions,
        stamp: impl FnOnce(&mut WorkflowStatus),
    ) -> Result<WorkflowHandle<O>>
    where
        I: Serialize,
    {
        if queue_name.is_empty() {
            return Err(Error::app("queue name is required"));
        }
        if workflow_name.is_empty() {
            return Err(Error::app("workflow name is required"));
        }
        opts.validate_deduplication(Some(queue_name))?;

        let id = opts.id_or_fresh();
        let now_ms = Utc::now().timestamp_millis();
        let status = if opts.delay.is_some() {
            STATUS_DELAYED
        } else {
            STATUS_ENQUEUED
        };
        // A per-enqueue version override, else the client default (empty ⇒
        // workers on the latest registered version may claim it).
        let app_version = opts.app_version.as_deref().unwrap_or(&self.app_version);

        // Unowned (empty executor) until a dispatcher claims it.
        let mut row = WorkflowStatus::new(
            &id,
            workflow_name,
            serde_json::to_value(input)?,
            status,
            "",
            app_version,
        );
        row.queue_name = Some(queue_name.to_string());
        row.priority = opts.priority;
        row.queue_partition_key = opts.partition_key.clone();
        row.dedup_id = opts.dedup_id.clone();
        row.authenticated_user = opts.authenticated_user.clone();
        row.assumed_role = opts.assumed_role.clone();
        row.authenticated_roles = opts.authenticated_roles.clone();
        row.class_name = opts.class_name.clone();
        row.config_name = opts.config_name.clone();
        row.attributes = crate::engine::attributes_for_row(&opts);
        row.timeout_ms = opts.timeout.map(|d| d.as_millis() as i64);
        row.delay_until_ms = opts.delay.map(|d| now_ms + d.as_millis() as i64);
        stamp(&mut row);

        let canonical = retry_dedup(|| async {
            match self.provider.insert_workflow_status(row.clone()).await {
                Ok((canonical, _)) => {
                    check_workflow_target(&canonical, workflow_name, &opts)?;
                    Ok(Some(canonical))
                }
                Err(error)
                    if opts.dedup_policy == DeduplicationPolicy::ReturnExisting
                        && error.code() == ErrorCode::QueueDeduplicated =>
                {
                    find_dedup_target(self.provider.as_ref(), queue_name, workflow_name, &opts)
                        .await
                }
                Err(error) => Err(crate::execution::observation_error(error)),
            }
        })
        .await?;
        Ok(WorkflowHandle::polling(canonical.id, self.provider.clone()))
    }

    /// Send a message to a workflow (e.g. to nudge one waiting in
    /// [`DurableContext::recv`](crate::DurableContext::recv)). Not durable —
    /// there is no calling workflow to checkpoint into.
    pub async fn send<T: Serialize>(
        &self,
        destination_id: &str,
        message: T,
        topic: &str,
    ) -> Result<()> {
        crate::engine::send_one(self.provider.as_ref(), destination_id, message, topic, None).await
    }

    /// Like [`send`](Self::send) but idempotent: the message is delivered **at
    /// most once** for a given `idempotency_key` and destination, so an
    /// out-of-process producer that retries after a transient failure never
    /// double-delivers. Distinct keys each deliver.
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
    /// [`send`](Self::send), delivered atomically on the SQL backends. See
    /// [`SendMessage`](crate::SendMessage) for per-message fields and
    /// [`DurableEngine::send_bulk`](crate::DurableEngine::send_bulk) for the
    /// in-process form.
    pub async fn send_bulk<T: Serialize>(&self, messages: &[crate::SendMessage<T>]) -> Result<()> {
        self.provider
            .insert_notifications(&crate::engine::prepare_bulk(messages)?)
            .await
    }

    /// Read event `key` of a workflow, waiting up to `timeout` for it to be set.
    /// Returns `None` on timeout.
    pub async fn get_event<T: DeserializeOwned>(
        &self,
        target_workflow_id: &str,
        key: &str,
        timeout: Duration,
    ) -> Result<Option<T>> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(value) = self
                .provider
                .get_event_value(target_workflow_id, key)
                .await?
            {
                return Ok(Some(serde_json::from_value(value)?));
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Ok(None);
            }
            tokio::time::sleep((deadline - now).min(Duration::from_millis(25))).await;
        }
    }

    /// A polling [`WorkflowHandle`] for an existing workflow. Errors if no
    /// workflow exists under `id`.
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

    /// List workflows matching `filter`.
    pub async fn list_workflows(&self, filter: &ListFilter) -> Result<Vec<WorkflowStatus>> {
        self.provider.list_workflows(filter).await
    }

    /// The recorded steps of a workflow, ordered by step id.
    pub async fn get_workflow_steps(&self, workflow_id: &str) -> Result<Vec<StepInfo>> {
        self.provider.get_workflow_steps(workflow_id).await
    }

    /// List a workflow's recorded operations with pagination and output loading
    /// options. The window counts rows in ascending step id order.
    pub async fn get_workflow_steps_with_options(
        &self,
        workflow_id: &str,
        options: StepListOptions,
    ) -> Result<Vec<StepInfo>> {
        self.provider
            .get_workflow_steps_with_options(workflow_id, options)
            .await
    }

    /// Cancel a workflow: a non-terminal one is set `CANCELLED` and removed from
    /// its queue; a running workflow stops at its next step.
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

    /// Cancel many workflows in one round-trip. Missing, completed or
    /// already-cancelled ids are skipped; parked workflows may be cancelled.
    /// An empty slice is a no-op.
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

    /// Delete many workflows and their step / event / stream rows. When `delete_children`, every descendant by
    /// `parent_workflow_id` is removed too. Missing ids are skipped.
    pub async fn delete_workflows(&self, ids: &[String], delete_children: bool) -> Result<()> {
        self.provider.delete_workflows(ids, delete_children).await
    }

    /// Resume a cancelled (or otherwise non-terminal) workflow: re-queue it onto
    /// the internal queue so a dispatcher on a live engine re-runs it from its
    /// checkpoints. Returns a polling handle. Resuming an already-completed
    /// workflow is a no-op: the handle simply reads its recorded outcome. A
    /// missing id is a typed [`Error::NonExistentWorkflow`].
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

    /// Resume many workflows in one round-trip onto the internal queue. A
    /// polling handle is returned for **every id that exists**, in input order —
    /// an already-terminal workflow is a no-op whose handle reads its recorded
    /// outcome; missing ids yield no handle (and no error).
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

    /// Fork a workflow from `start_step`: a new workflow reuses the original's
    /// checkpoints for steps `< start_step` and re-executes from there. Enqueued
    /// onto `opts.queue` (the internal queue when unset) with
    /// `opts.partition_key` for a dispatcher on a live engine to run; returns a
    /// polling handle. The new id comes from `opts.workflow_id` or is generated.
    /// `opts.app_version` overrides the version stamped on the fork; unset, the
    /// fork inherits the original's, staying runnable by the executors that
    /// could run the original.
    /// `opts.timeout` sets an independent execution timeout whose clock starts
    /// when the fork is dequeued. Unset, no timeout or deadline is inherited.
    pub async fn fork_workflow<O>(
        &self,
        original_id: &str,
        start_step: i32,
        opts: WorkflowOptions,
    ) -> Result<WorkflowHandle<O>> {
        if opts.partition_key.is_some() && opts.queue.is_none() {
            return Err(Error::app("a queue partition key requires a queue name"));
        }
        let timeout_ms = opts
            .timeout
            .map(|d| i64::try_from(d.as_millis()))
            .transpose()
            .map_err(|_| Error::app("fork timeout exceeds the supported millisecond range"))?;
        let new_id = opts
            .workflow_id
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        self.provider
            .fork_workflow_with_timeout(
                &ForkParams {
                    original_id: original_id.to_string(),
                    new_id: new_id.clone(),
                    start_step,
                    app_version: opts.app_version.filter(|v| !v.is_empty()),
                    queue_name: opts.queue.unwrap_or_else(|| INTERNAL_QUEUE.to_string()),
                    partition_key: opts.partition_key,
                },
                timeout_ms,
            )
            .await?;
        Ok(WorkflowHandle::polling(new_id, self.provider.clone()))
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

    /// Reschedule a `DELAYED` workflow to become eligible `delay` from now. A
    /// running executor's dispatcher promotes it once due. Returns `false` (no
    /// error) if no `DELAYED` row matched.
    pub async fn set_workflow_delay(&self, id: &str, delay: Duration) -> Result<bool> {
        let until = Utc::now().timestamp_millis() + delay.as_millis() as i64;
        self.provider.set_workflow_delay(id, until).await
    }

    /// Like [`set_workflow_delay`](Self::set_workflow_delay) but with an absolute
    /// instant rather than an offset from now.
    pub async fn set_workflow_delay_until(&self, id: &str, at: DateTime<Utc>) -> Result<bool> {
        self.provider
            .set_workflow_delay(id, at.timestamp_millis())
            .await
    }

    /// Read a workflow's stream `key` in order, blocking until the stream closes
    /// or the producing workflow goes inactive. Returns the values and whether
    /// the stream is closed.
    pub async fn read_stream<T: DeserializeOwned>(
        &self,
        workflow_id: &str,
        key: &str,
    ) -> Result<(Vec<T>, bool)> {
        crate::provider::drain_stream(self.provider.as_ref(), workflow_id, key).await
    }

    /// Read the currently-available values of stream `key` from `from_offset`
    /// without blocking. Returns the values in order and whether the stream is
    /// closed. Pass the count read so far as the next `from_offset` to poll.
    pub async fn read_stream_snapshot<T: DeserializeOwned>(
        &self,
        workflow_id: &str,
        key: &str,
        from_offset: i32,
    ) -> Result<(Vec<T>, bool)> {
        crate::provider::snapshot_stream(self.provider.as_ref(), workflow_id, key, from_offset)
            .await
    }

    /// Read a workflow's stream `key` as an asynchronous
    /// [`Stream`](futures_util::Stream), yielding each value in order as it is
    /// committed — the incremental counterpart to [`read_stream`](Self::read_stream),
    /// which blocks and returns the whole stream at once. The stream ends when the
    /// producer closes it or goes inactive; a decode or backend failure (or a
    /// missing workflow) is the final `Err` item. Consume it with
    /// [`StreamExt::next`](futures_util::StreamExt::next).
    pub fn read_stream_values<T: DeserializeOwned + 'static>(
        &self,
        workflow_id: &str,
        key: &str,
    ) -> impl futures_util::Stream<Item = Result<T>> + '_ {
        crate::provider::stream_values(self.provider.as_ref(), workflow_id, key)
    }

    /// Every registered application version, newest first.
    pub async fn list_application_versions(&self) -> Result<Vec<VersionInfo>> {
        self.provider.list_application_versions().await
    }

    /// The latest registered application version, or `None` if none are
    /// registered.
    pub async fn get_latest_application_version(&self) -> Result<Option<VersionInfo>> {
        self.provider.get_latest_application_version().await
    }

    /// Mark a registered version as latest (bumps its `version_timestamp`).
    /// Returns whether a matching version existed; rejects an empty name.
    pub async fn set_latest_application_version(&self, version_name: &str) -> Result<bool> {
        if version_name.is_empty() {
            return Err(Error::app("version_name is required"));
        }
        self.provider
            .set_latest_application_version(version_name)
            .await
    }

    /// Create a durable cron schedule firing `workflow_name` on each tick of
    /// `cron`. Validates the cron and timezone, but — unlike the engine — does
    /// not require the workflow to be registered here: the executor that runs the
    /// schedule owns that. Errors on an invalid spec or a duplicate name.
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

    /// Create or replace each schedule by name, in one call (validated whole
    /// before any write). Like [`create_schedule`](Self::create_schedule), the
    /// workflow need not be registered here.
    pub async fn apply_schedules(&self, schedules: Vec<ApplySchedule>) -> Result<()> {
        for req in &schedules {
            if req.schedule_name.is_empty() {
                return Err(Error::app("schedule_name is required"));
            }
            parse_cron(&req.schedule)?;
            if let Some(tz) = &req.options.cron_timezone {
                parse_timezone(tz)?;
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
    /// schedule), ordered by name.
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

    /// Fire a schedule's workflow once, immediately, for an engine to run.
    /// Returns a polling [`WorkflowHandle`] over the run. The tick uses a
    /// distinct `sched-{name}-trigger-{time}` id, so it never collides with or
    /// replaces a regular cron tick.
    ///
    /// A schedule with a queue routes the run there; a direct (queue-less)
    /// schedule routes to the internal queue — the client runs nothing, so a
    /// live engine's always-on internal dispatcher executes it.
    pub async fn trigger_schedule<O>(&self, schedule_name: &str) -> Result<WorkflowHandle<O>> {
        let schedule = self
            .get_schedule(schedule_name)
            .await?
            .ok_or_else(|| Error::app(format!("schedule not found: {schedule_name}")))?;
        let now = Utc::now();
        let stamp = now.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        let id = format!("sched-{schedule_name}-trigger-{stamp}");
        let queue = schedule.queue_name.as_deref().unwrap_or(INTERNAL_QUEUE);
        self.enqueue_with(
            queue,
            &schedule.workflow_name,
            schedule.tick_input(now),
            WorkflowOptions::with_id(id),
            |row| row.schedule_name = Some(schedule_name.to_string()),
        )
        .await
    }

    /// Enqueue a schedule's ticks for every cron instant in `(start, end)` (both
    /// bounds exclusive) for an engine to run, under the same deterministic
    /// per-tick ids the live loop uses — so a tick that already ran is skipped,
    /// not duplicated. Returns the id of every tick in the range, in order
    /// (including skipped ones).
    ///
    /// Like [`trigger_schedule`](Self::trigger_schedule), a direct (queue-less)
    /// schedule routes its ticks to the internal queue.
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
        let cron = parse_cron(&schedule.schedule)?;
        let queue = schedule.queue_name.as_deref().unwrap_or(INTERNAL_QUEUE);
        let mut ids = Vec::new();
        for instant in cron_ticks_between(&cron, schedule.cron_timezone.as_deref(), start, end) {
            let id = format!("sched-{schedule_name}-{}", instant.to_rfc3339());
            self.enqueue_with::<_, serde_json::Value>(
                queue,
                &schedule.workflow_name,
                schedule.tick_input(instant),
                WorkflowOptions::with_id(id.clone()),
                |row| row.schedule_name = Some(schedule_name.to_string()),
            )
            .await?;
            ids.push(id);
        }
        Ok(ids)
    }
}
