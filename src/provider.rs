use crate::error::{Error, Result};
use crate::schedule::{ScheduleFilter, ScheduleStatus, ScheduleUpdate, WorkflowSchedule};
use crate::tx::{TransactionOptions, TxBody};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::sync::Arc;
use std::time::Duration;

/// Map a `workflow_status` insert failure to a typed deduplication error when it
/// is a unique-constraint violation — the queue-scoped dedup index. A primary
/// key conflict never reaches here; the inserts use `ON CONFLICT DO NOTHING`.
pub(crate) fn dedup_or(e: sqlx::Error, s: &WorkflowStatus) -> Error {
    let err = Error::from(e);
    if err.is_unique_violation() {
        return Error::queue_deduplicated(
            s.queue_name.clone().unwrap_or_default(),
            s.dedup_id.clone().unwrap_or_default(),
        );
    }
    err
}

/// A deduplication key must not silently adopt another workflow's output.
pub(crate) fn check_child_target(row: &WorkflowStatus, requested: &WorkflowStatus) -> Result<()> {
    check_target(
        row,
        &requested.name,
        requested.class_name.as_deref(),
        requested.config_name.as_deref(),
    )
}

pub(crate) fn check_target(
    row: &WorkflowStatus,
    name: &str,
    class_name: Option<&str>,
    config_name: Option<&str>,
) -> Result<()> {
    if row.name != name
        || row.class_name.as_deref().filter(|s| !s.is_empty())
            != class_name.filter(|s| !s.is_empty())
        || row.config_name.as_deref().filter(|s| !s.is_empty())
            != config_name.filter(|s| !s.is_empty())
    {
        return Err(Error::workflow_target_conflict(&row.id));
    }
    Ok(())
}

/// Map a notification insert failure to a typed "no such workflow" error when
/// the destination foreign key is violated.
pub(crate) fn nonexistent_or(e: sqlx::Error, destination_id: &str) -> Error {
    let err = Error::from(e);
    if err.is_foreign_key_violation() {
        return Error::nonexistent_workflow(destination_id);
    }
    err
}

/// Encode the authenticated-roles list for storage in the single nullable
/// `authenticated_roles` text column: a JSON array, or `NULL` when empty. This
/// is the cross-SDK on-disk shape, so workers in other languages read it back.
pub(crate) fn encode_roles(roles: &[String]) -> Option<String> {
    if roles.is_empty() {
        None
    } else {
        serde_json::to_string(roles).ok()
    }
}

/// Decode the `authenticated_roles` column written by [`encode_roles`] (or by
/// another SDK): a JSON array of strings, with `NULL`/unparseable → empty.
pub(crate) fn decode_roles(stored: Option<&str>) -> Vec<String> {
    stored
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default()
}

// The workflow lifecycle states stored in the `status` column. These string
// constants are the on-disk values, shared verbatim with the other DBOS SDKs.

/// Enqueued and waiting to be claimed by a dispatcher.
pub const STATUS_ENQUEUED: &str = "ENQUEUED";
/// Enqueued with a delay; transitions to [`STATUS_ENQUEUED`] once it is due.
pub const STATUS_DELAYED: &str = "DELAYED";
/// Claimed by an executor and currently running.
pub const STATUS_PENDING: &str = "PENDING";
/// Parked in the database by another DBOS SDK while it waits, for a message
/// or a timer, and re-enqueued by that SDK when the wait is over. durare never
/// parks a run; it treats one as active, and its sends wake a parked receiver.
pub const STATUS_SUSPENDED: &str = "SUSPENDED";
/// Terminal: the workflow completed and its output is recorded.
pub const STATUS_SUCCESS: &str = "SUCCESS";
/// Terminal: the workflow failed and its error is recorded.
pub const STATUS_ERROR: &str = "ERROR";
/// Terminated by an operator; replay is refused.
pub const STATUS_CANCELLED: &str = "CANCELLED";
/// Recovered too many times; parked until manually resumed.
pub const STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED: &str = "MAX_RECOVERY_ATTEMPTS_EXCEEDED";

/// Value written into a stream's `value` column to mark it closed. Stored
/// verbatim (no serialization), so a reader in any language recognizes the
/// close the same way — a shared on-disk identifier, like the `DBOS.*` step
/// names. User values are serializer-encoded, so they never collide with it.
pub(crate) const STREAM_CLOSED_SENTINEL: &str = "__DBOS_STREAM_CLOSED__";

/// What every DBOS SDK stores in `topic` for a message sent with no topic.
/// durare spells "no topic" as the empty string and maps it here, so the
/// mailbox is shared with the other SDKs.
pub(crate) const NULL_TOPIC: &str = "__null__topic__";

/// The topic as the `notifications` table stores it.
pub(crate) fn wire_topic(topic: &str) -> &str {
    if topic.is_empty() {
        NULL_TOPIC
    } else {
        topic
    }
}

/// A stored topic as the API surfaces it: the sentinel reads back as no topic.
pub(crate) fn surface_topic(topic: String) -> Option<String> {
    (topic != NULL_TOPIC).then_some(topic)
}

/// `LISTEN`/`NOTIFY` channel a new `notifications` row is announced on (the
/// `dbos_notifications_trigger` payload is `destination_uuid::topic`). Shared
/// verbatim with the other SDKs and the schema trigger.
#[cfg(feature = "postgres")]
pub(crate) const NOTIFICATIONS_CHANNEL: &str = "dbos_notifications_channel";
/// `LISTEN`/`NOTIFY` channel a new `workflow_events` row is announced on (the
/// `dbos_workflow_events_trigger` payload is `workflow_uuid::key`).
#[cfg(feature = "postgres")]
pub(crate) const WORKFLOW_EVENTS_CHANNEL: &str = "dbos_workflow_events_channel";

/// A condition a blocked `recv`/`get_event` wants to be nudged about, so it can
/// re-check the database promptly instead of waiting out its poll interval. A
/// backend with push signalling (Postgres `LISTEN`/`NOTIFY`) maps each variant to
/// its channel + payload; others ignore it and leave the caller to poll.
#[derive(Clone, Copy, Debug)]
pub enum ChangeWait<'a> {
    /// A notification delivered to `workflow_id`'s mailbox on `topic`.
    Notification {
        /// Recipient workflow whose mailbox is being watched.
        workflow_id: &'a str,
        /// Topic the awaited message is sent on.
        topic: &'a str,
    },
    /// Event `key` set on `workflow_id`.
    Event {
        /// Workflow whose event is being watched.
        workflow_id: &'a str,
        /// Event key being awaited.
        key: &'a str,
    },
}

impl ChangeWait<'_> {
    /// The `LISTEN`/`NOTIFY` channel this condition is announced on.
    #[cfg(feature = "postgres")]
    pub(crate) fn channel(&self) -> &'static str {
        match self {
            ChangeWait::Notification { .. } => NOTIFICATIONS_CHANNEL,
            ChangeWait::Event { .. } => WORKFLOW_EVENTS_CHANNEL,
        }
    }

    /// The `NOTIFY` payload for this condition, `workflow_uuid::topic` or
    /// `workflow_uuid::key`: what the notifications trigger emits and what the
    /// events notifier pushes, the one wire form every SDK's listener keys
    /// its waiters by.
    #[cfg(feature = "postgres")]
    pub(crate) fn payload(&self) -> String {
        match self {
            ChangeWait::Notification { workflow_id, topic } => format!("{workflow_id}::{topic}"),
            ChangeWait::Event { workflow_id, key } => format!("{workflow_id}::{key}"),
        }
    }
}

/// A registered interest in a [`ChangeWait`] condition, taken with
/// [`StateProvider::watch_change`]. Resolves once the condition is signalled.
pub type ChangeWatch = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// The outcome `(workflow_id, seq)` already holds under `step_name`, for the
/// default compositions on [`StateProvider`]; a different name there is a
/// divergent replay.
async fn recorded_step<P: StateProvider + ?Sized>(
    provider: &P,
    workflow_id: &str,
    seq: i32,
    step_name: &str,
) -> Result<Option<StepOutcome>> {
    match provider.get_step_result(workflow_id, seq).await? {
        None => Ok(None),
        Some(step) if step.name == step_name => Ok(Some(step.outcome)),
        Some(step) => Err(Error::unexpected_step(
            workflow_id,
            seq,
            step_name,
            step.name,
        )),
    }
}

/// Whether `(workflow_id, seq)` already holds `step_name`'s checkpoint.
async fn step_already_recorded<P: StateProvider + ?Sized>(
    provider: &P,
    workflow_id: &str,
    seq: i32,
    step_name: &str,
) -> Result<bool> {
    Ok(recorded_step(provider, workflow_id, seq, step_name)
        .await?
        .is_some())
}

/// The `(function_name, output, error, serialization)` columns of one
/// `operation_outputs` row, as the SQL backends read them back.
pub(crate) type RecordedColumns = (String, Option<String>, Option<String>, Option<String>);

/// Group ordered `(key, value, serialization)` stream rows — sorted by key then
/// offset — into one `(key, decoded values)` entry per key, decoding each value
/// and dropping the close sentinel (a key present only via its sentinel still
/// appears, with an empty value list). Shared by the SQL backends'
/// `list_workflow_streams`.
pub(crate) fn group_stream_rows(
    serializer: &crate::serialize::Serializer,
    rows: Vec<(String, String, Option<String>)>,
) -> Result<Vec<(String, Vec<Value>)>> {
    let mut out: Vec<(String, Vec<Value>)> = Vec::new();
    for (key, value, fmt) in rows {
        if value == STREAM_CLOSED_SENTINEL {
            if out.last().map(|(k, _)| k != &key).unwrap_or(true) {
                out.push((key, Vec::new()));
            }
            continue;
        }
        let decoded = crate::serialize::decode(serializer, fmt.as_deref(), &value)?;
        match out.last_mut() {
            Some((k, vals)) if *k == key => vals.push(decoded),
            _ => out.push((key, vec![decoded])),
        }
    }
    Ok(out)
}

/// How often [`drain_stream`] re-polls the backend for new stream values while
/// the producer is still active.
const STREAM_POLL_INTERVAL: Duration = Duration::from_millis(25);

tokio::task_local! {
    /// Set while a caller-facing listing runs (see [`observing`]).
    static OBSERVING: ();
}

/// Run a read-only listing made on a caller's behalf: workflow and step
/// listings, events, aggregates, application versions. A backend that can
/// bound a statement bounds the ones made inside, so a scan over a large
/// history cannot hold a connection for as long as the database will run it.
/// The same queries made by the engine for its own work (recovery, retention,
/// cancelling children) run outside and are never cut short.
pub(crate) async fn observing<F: std::future::Future>(listing: F) -> F::Output {
    OBSERVING.scope((), listing).await
}

/// Whether the current task is inside [`observing`].
#[cfg(feature = "postgres")]
pub(crate) fn is_observing() -> bool {
    OBSERVING.try_with(|_| ()).is_ok()
}

/// The token of one execution: the value a provider on the DBOS schema writes
/// to `workflow_status.owner_xid` when the execution takes a run, and requires
/// there before it lets the execution write for it.
pub(crate) type OwnerToken = Arc<str>;

/// A token no execution has held before.
pub(crate) fn fresh_owner_token() -> OwnerToken {
    uuid::Uuid::new_v4().to_string().into()
}

tokio::task_local! {
    /// Set while the engine takes a run for an execution (see [`claiming`]).
    static CLAIMING: OwnerToken;
}

/// Take a run for the execution that will hold `token`: an insert of a
/// `PENDING` run, a dequeue, or a recovery claim made inside `claim` writes
/// `token` as the run's owner. The token travels beside the call and not in
/// it, so a provider written before tokens existed keeps its signatures; it
/// simply fences nothing.
pub(crate) async fn claiming<F: std::future::Future>(token: OwnerToken, claim: F) -> F::Output {
    CLAIMING.scope(token, claim).await
}

/// The token a claim made now gives its run: the one [`claiming`] set, or a
/// fresh one for a claim made outside it, which nobody will hold.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub(crate) fn claim_token() -> OwnerToken {
    CLAIMING
        .try_with(Clone::clone)
        .unwrap_or_else(|_| fresh_owner_token())
}

/// Refuses a write the calling execution makes for `workflow_id` once the
/// run's token, read as `held` under a lock, is no longer the execution's. A
/// missing row passes: the write that follows reports it.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub(crate) fn still_owned(workflow_id: &str, held: Option<Option<String>>) -> Result<()> {
    match (crate::execution::owner_of(workflow_id), held) {
        (Some(mine), Some(held)) if held.as_deref() != Some(&*mine) => {
            Err(Error::WorkflowConflict(workflow_id.to_owned()))
        }
        _ => Ok(()),
    }
}

/// How many workflows one garbage-collection `DELETE` may remove: collection
/// over a large backlog runs as a sequence of short transactions of this size,
/// so vacuum keeps up and the hot `workflow_status` table is never pinned by
/// one long delete.
pub(crate) const GC_BATCH: i64 = 10_000;

/// Whether a workflow's stored `attributes` contain every key-value pair of
/// `filter` — the in-memory equivalent of Postgres JSONB `@>` containment at
/// the top level: each filter key must exist with an equal value (equality is
/// deep for nested values, matching how `@>` treats a filter whose values are
/// scalars or exact sub-objects).
pub(crate) fn attributes_contain(stored: Option<&Value>, filter: &Map<String, Value>) -> bool {
    let Some(Value::Object(stored)) = stored else {
        return filter.is_empty();
    };
    filter
        .iter()
        .all(|(k, v)| stored.get(k).is_some_and(|s| contains_value(s, v)))
}

/// JSONB `@>` containment between two values: objects contain a subset of
/// keys (recursively), arrays contain every element of the filter array, and
/// scalars compare by equality.
fn contains_value(stored: &Value, filter: &Value) -> bool {
    match (stored, filter) {
        (Value::Object(s), Value::Object(f)) => f
            .iter()
            .all(|(k, v)| s.get(k).is_some_and(|sv| contains_value(sv, v))),
        (Value::Array(s), Value::Array(f)) => {
            f.iter().all(|fv| s.iter().any(|sv| contains_value(sv, fv)))
        }
        (s, f) => s == f,
    }
}

/// Resolve the effective garbage-collection cutoff from the two bounds — the
/// newer of the absolute `cutoff_epoch_ms` and the `completed_at` of the
/// `rows_threshold`-th-newest completed workflow. `None` means nothing to
/// collect (no bound given, or fewer than `rows_threshold` completed workflows
/// exist and no absolute cutoff). Validates `rows_threshold > 0`. Shared by the
/// trait's default [`garbage_collect`](StateProvider::garbage_collect) and the
/// SQL overrides.
///
/// Both bounds are instants on the `completed_at` axis, so they are directly
/// comparable and the returned cutoff means one thing throughout: collect
/// workflows that *finished* before it.
pub(crate) async fn resolve_gc_cutoff<P: StateProvider + ?Sized>(
    provider: &P,
    cutoff_epoch_ms: Option<i64>,
    rows_threshold: Option<i64>,
) -> Result<Option<i64>> {
    if let Some(t) = rows_threshold {
        if t <= 0 {
            return Err(Error::app(format!(
                "rows_threshold must be positive, got {t}"
            )));
        }
    }
    let mut cutoff = cutoff_epoch_ms;
    if let Some(threshold) = rows_threshold {
        if let Some(rows_cutoff) = provider.nth_newest_completed_at(threshold).await? {
            // The more restrictive (newer) bound wins.
            if cutoff.is_none_or(|c| rows_cutoff > c) {
                cutoff = Some(rows_cutoff);
            }
        }
    }
    Ok(cutoff)
}

/// Read stream `key` on `workflow_id` in order, blocking until it is closed (a
/// producer called `close_stream`) or the producing workflow goes inactive (no
/// longer `PENDING`/`ENQUEUED`) — after which no more values can arrive. Returns
/// every value written, in order, and whether the stream is closed. Polls the
/// backend at [`STREAM_POLL_INTERVAL`]; errors if the workflow does not exist.
///
/// This is a *live* read, not a durable step — it is never checkpointed, so a
/// reader (the engine, the client, or a workflow via `ctx.read_stream`) re-reads
/// from the start on replay. Shared by all three.
pub(crate) async fn drain_stream<T: DeserializeOwned>(
    provider: &dyn StateProvider,
    workflow_id: &str,
    key: &str,
) -> Result<(Vec<T>, bool)> {
    drain_stream_from(provider, workflow_id, key).await
}

/// The two backend reads [`drain_stream`] performs, factored into a narrow seam
/// so the drain loop — including the subtle drain-on-inactive ordering — can be
/// unit-tested against a scripted backend without standing up a whole
/// [`StateProvider`]. Blanket-implemented for every provider, so the public
/// entry point and its callers pass their `&dyn StateProvider` unchanged.
#[async_trait]
trait StreamBackend {
    /// Stream `(workflow_id, key)` entries at `from_offset`, and whether the
    /// close sentinel has been reached.
    async fn stream_entries(
        &self,
        workflow_id: &str,
        key: &str,
        from_offset: i32,
    ) -> Result<(Vec<Value>, bool)>;

    /// The producing workflow's current status, or `None` if it does not exist.
    async fn producer_status(&self, workflow_id: &str) -> Result<Option<String>>;
}

#[async_trait]
impl<T: StateProvider + ?Sized> StreamBackend for T {
    async fn stream_entries(
        &self,
        workflow_id: &str,
        key: &str,
        from_offset: i32,
    ) -> Result<(Vec<Value>, bool)> {
        self.read_stream(workflow_id, key, from_offset)
            .await
            .map_err(crate::execution::observation_error)
    }

    async fn producer_status(&self, workflow_id: &str) -> Result<Option<String>> {
        Ok(self
            .get_workflow_status(workflow_id)
            .await
            .map_err(crate::execution::observation_error)?
            .map(|s| s.status))
    }
}

/// The drain loop itself, generic over the [`StreamBackend`] seam.
async fn drain_stream_from<T: DeserializeOwned, S: StreamBackend + ?Sized>(
    source: &S,
    workflow_id: &str,
    key: &str,
) -> Result<(Vec<T>, bool)> {
    let mut all = Vec::new();
    let mut offset = 0_i32;
    // Set once the producer is observed inactive; the loop then makes one more
    // read pass to drain anything it committed just before terminating, and only
    // then closes the stream.
    let mut final_read = false;
    loop {
        let (values, closed) = source.stream_entries(workflow_id, key, offset).await?;
        offset += values.len() as i32;
        for v in values {
            all.push(serde_json::from_value(v)?);
        }
        if closed {
            return Ok((all, true));
        }
        // A previous pass saw the producer inactive; this pass has now drained
        // whatever it committed in the meantime, so the stream is complete.
        if final_read {
            return Ok((all, true));
        }
        // No close sentinel yet: keep reading only while the producer is still
        // active.
        match source.producer_status(workflow_id).await? {
            None => return Err(Error::nonexistent_workflow(workflow_id)),
            Some(s) if s != STATUS_PENDING && s != STATUS_ENQUEUED => {
                // The producer is inactive, but it may have committed values
                // between the read above and this status check. Once it is
                // terminal all of its writes are committed, so make one more read
                // pass to drain to the end of the stream before closing, rather
                // than dropping a value written just before completion.
                final_read = true;
                continue;
            }
            _ => {}
        }
        tokio::time::sleep(STREAM_POLL_INTERVAL).await;
    }
}

/// Read the currently-available values of stream `key` on `workflow_id` from
/// `from_offset`, without blocking. Returns the values in order and whether the
/// close sentinel has been reached. Pass the count read so far as the next
/// `from_offset` to poll incrementally.
pub(crate) async fn snapshot_stream<T: DeserializeOwned>(
    provider: &dyn StateProvider,
    workflow_id: &str,
    key: &str,
    from_offset: i32,
) -> Result<(Vec<T>, bool)> {
    let (values, closed) = provider
        .read_stream(workflow_id, key, from_offset)
        .await
        .map_err(crate::execution::observation_error)?;
    let out = values
        .into_iter()
        .map(serde_json::from_value)
        .collect::<std::result::Result<Vec<T>, _>>()?;
    Ok((out, closed))
}

/// Read stream `key` on `workflow_id` as an asynchronous [`Stream`], yielding
/// each value in order as it is committed — the incremental counterpart to
/// [`drain_stream`], which instead blocks and returns the whole stream at once.
/// The stream ends (`None`) when the producer closes the stream or goes inactive
/// (the same termination [`drain_stream`] uses, including the final drain pass);
/// a decode failure, a backend error, or a missing workflow is yielded as a
/// single terminal `Err`, after which the stream ends.
///
/// Like [`drain_stream`] this is a *live* read, never checkpointed: a workflow
/// reader re-reads from the start on replay. The returned stream borrows
/// `source`, and is lazy — it polls the backend only as the consumer pulls.
pub(crate) fn stream_values<'a, T>(
    source: &'a dyn StateProvider,
    workflow_id: &str,
    key: &str,
) -> std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<T>> + 'a>>
where
    T: DeserializeOwned + 'a,
{
    /// Drives the incremental drain across `unfold` steps. `buffer` holds values
    /// read but not yet yielded; `final_read` mirrors [`drain_stream`]'s
    /// one-more-pass after the producer is seen inactive; `done` latches the end
    /// after a terminal `Err`. The backend is reached through the blanket
    /// [`StreamBackend`] impl on `dyn StateProvider`.
    struct State<'a> {
        source: &'a dyn StateProvider,
        workflow_id: String,
        key: String,
        offset: i32,
        buffer: std::collections::VecDeque<Value>,
        final_read: bool,
        done: bool,
    }

    let init = State {
        source,
        workflow_id: workflow_id.to_string(),
        key: key.to_string(),
        offset: 0,
        buffer: std::collections::VecDeque::new(),
        final_read: false,
        done: false,
    };

    Box::pin(futures_util::stream::unfold(init, |mut st| async move {
        if st.done {
            return None;
        }
        loop {
            // Emit anything already read before touching the backend again.
            if let Some(v) = st.buffer.pop_front() {
                return match serde_json::from_value::<T>(v) {
                    Ok(t) => Some((Ok(t), st)),
                    Err(e) => {
                        st.done = true;
                        Some((Err(Error::from(e)), st))
                    }
                };
            }
            // Buffer drained: read the next batch from the current offset.
            let (values, closed) = match st
                .source
                .stream_entries(&st.workflow_id, &st.key, st.offset)
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    st.done = true;
                    return Some((Err(e), st));
                }
            };
            st.offset += values.len() as i32;
            st.buffer.extend(values);
            if !st.buffer.is_empty() {
                continue; // hand the freshly-read values to the buffer arm above
            }
            if closed || st.final_read {
                return None;
            }
            // No values and no close yet: keep going only while the producer is
            // active, with a final drain pass once it is observed inactive.
            match st.source.producer_status(&st.workflow_id).await {
                Err(e) => {
                    st.done = true;
                    return Some((Err(e), st));
                }
                Ok(None) => {
                    st.done = true;
                    return Some((Err(Error::nonexistent_workflow(&st.workflow_id)), st));
                }
                Ok(Some(s)) if s != STATUS_PENDING && s != STATUS_ENQUEUED => {
                    st.final_read = true;
                    continue;
                }
                Ok(_) => {}
            }
            tokio::time::sleep(STREAM_POLL_INTERVAL).await;
        }
    }))
}

/// The statuses [`is_terminal`] accepts.
pub(crate) const TERMINAL_STATUSES: [&str; 4] = [
    STATUS_SUCCESS,
    STATUS_ERROR,
    STATUS_CANCELLED,
    STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED,
];

/// `true` if `status` is terminal (no further execution will occur).
pub fn is_terminal(status: &str) -> bool {
    TERMINAL_STATUSES.contains(&status)
}

/// A persisted workflow instance.
///
/// Carries everything the engine, queues, and management APIs need. Fields for
/// features that are not implemented yet are present anyway so the storage
/// schema stays stable as those features land.
///
/// Its serialized form is persisted: a workflow that reads another's status
/// records it in its own history. A field added later must be an `Option` or
/// carry `#[serde(default)]`, and none may be renamed, or the records already
/// written stop replaying.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkflowStatus {
    /// Unique workflow id (the `workflow_uuid` primary key).
    pub id: String,
    /// Registered name of the workflow function.
    pub name: String,
    /// Current lifecycle state — one of the `STATUS_*` constants.
    pub status: String,
    /// The workflow's input, serialized as stored.
    pub input: Value,
    /// Present once the workflow reaches `SUCCESS`.
    pub output: Option<Value>,
    /// Present once the workflow reaches `ERROR`: the human-readable message.
    /// For a structured record this is the envelope's `message` field.
    pub error: Option<String>,
    /// The stored structured error: a portable envelope or a versioned durare
    /// error record, including in the default format. `None` for legacy bare
    /// text or a workflow that did not fail. Result readers reconstruct the
    /// error from this envelope; its `data` may contain SDK record metadata.
    pub error_info: Option<crate::PortableWorkflowError>,
    /// The executor (process) that owns this run; empty until claimed.
    pub executor_id: String,
    /// Application version that produced this row — recovery is version-gated.
    /// Empty means "unset", and is persisted as SQL NULL, never as `''`: every
    /// SDK's dequeue gate admits an unversioned row with
    /// `application_version = $n OR application_version IS NULL`, which an
    /// empty string would not match.
    pub app_version: String,
    /// Queue this workflow was enqueued on, if any.
    pub queue_name: Option<String>,
    /// Partition key within a partitioned queue, if any.
    pub queue_partition_key: Option<String>,
    /// Dispatch priority within a queue; lower runs first.
    pub priority: i32,
    /// Deduplication key, unique per queue among active workflows.
    pub dedup_id: Option<String>,
    /// How many times recovery has re-dispatched this workflow. Incremented on
    /// each recovery pass; once it exceeds the engine's `max_recovery_attempts`
    /// the workflow is parked in `MAX_RECOVERY_ATTEMPTS_EXCEEDED`.
    pub recovery_attempts: i32,
    /// Parent workflow id (reserved for child workflows; not yet populated).
    pub parent_workflow_id: Option<String>,
    /// Wall-clock timeout for the whole workflow, if one was requested.
    /// For queued workflows the deadline is computed from this at claim time.
    pub timeout_ms: Option<i64>,
    /// Absolute deadline in epoch millis, fixed once the workflow starts.
    pub deadline_ms: Option<i64>,
    /// When the workflow was claimed and started (ENQUEUED→PENDING), epoch ms.
    pub started_at_ms: Option<i64>,
    /// `true` when dequeued from a rate-limited queue, so the rate limiter only
    /// counts starts it governs.
    pub rate_limited: bool,
    /// For `DELAYED` workflows: when to transition to `ENQUEUED`, epoch ms.
    pub delay_until_ms: Option<i64>,
    /// When the workflow reached a terminal state, epoch ms.
    pub completed_at_ms: Option<i64>,
    /// On a forked workflow, the id it was forked from.
    pub forked_from: Option<String>,
    /// User on whose behalf the workflow was started, if any.
    pub authenticated_user: Option<String>,
    /// Role the workflow assumed for this run, if any.
    pub assumed_role: Option<String>,
    /// Full set of roles available to the authenticated user.
    pub authenticated_roles: Vec<String>,
    /// Class / namespace name (e.g. a Python class whose method is the workflow).
    /// Passive metadata in Rust — persisted and round-tripped for cross-SDK
    /// compatibility, not itself used to route dispatch.
    pub class_name: Option<String>,
    /// Config / instance name: selects among multiple handlers registered under
    /// the *same* workflow name (one per configured instance), and is durably
    /// recorded so recovery re-dispatches to the same instance.
    pub config_name: Option<String>,
    /// The schedule that enqueued this run, if a schedule did: the scheduler
    /// stamps every tick, trigger and backfill with its schedule's name, and
    /// nothing else sets it. Served by [`ListFilter::schedule_name`].
    pub schedule_name: Option<String>,
    /// For a debounced run, the latest instant a bounce may push
    /// `delay_until_ms` to, epoch ms; `None` when uncapped or not debounced.
    pub debounce_deadline_ms: Option<i64>,
    /// Whether a debounce created this run: its `dedup_id` is then the debounce
    /// key, held only while `DELAYED` and cleared when the run becomes
    /// `ENQUEUED`, so a later debounce under the same key starts a fresh run.
    pub is_debounced: bool,
    /// When the row was first created.
    pub created_at: DateTime<Utc>,
    /// When the row was last modified.
    pub updated_at: DateTime<Utc>,
    /// Custom user-defined attributes attached to this workflow (a JSON
    /// object), searchable via [`ListFilter::attributes`] containment on
    /// Postgres. `None` when no attributes are set.
    pub attributes: Option<Value>,
}

impl WorkflowStatus {
    /// The application version as it must be **persisted**: `None` when unset,
    /// so the column holds SQL NULL rather than `''`.
    ///
    /// Every SDK's dequeue gate admits an unversioned row with
    /// `application_version = $n OR application_version IS NULL`. An empty
    /// string satisfies neither predicate, so a row written as `''` is
    /// invisible to Go, Python, and TypeScript executors and sits `ENQUEUED`
    /// forever. Normalizing here keeps that impossible to reintroduce at any
    /// single call site.
    pub(crate) fn app_version_opt(&self) -> Option<&str> {
        Some(self.app_version.as_str()).filter(|v| !v.is_empty())
    }

    /// A fresh row for `id`/`name`/`input` in the given non-terminal `status`,
    /// stamped with the owning executor and app version. Optional fields default
    /// to empty; callers set queue/priority/etc. as needed.
    pub fn new(
        id: impl Into<String>,
        name: impl Into<String>,
        input: Value,
        status: impl Into<String>,
        executor_id: impl Into<String>,
        app_version: impl Into<String>,
    ) -> Self {
        let now = Utc::now();
        Self {
            id: id.into(),
            name: name.into(),
            status: status.into(),
            input,
            output: None,
            error: None,
            error_info: None,
            executor_id: executor_id.into(),
            app_version: app_version.into(),
            queue_name: None,
            queue_partition_key: None,
            priority: 0,
            dedup_id: None,
            recovery_attempts: 0,
            parent_workflow_id: None,
            timeout_ms: None,
            deadline_ms: None,
            started_at_ms: None,
            rate_limited: false,
            delay_until_ms: None,
            completed_at_ms: None,
            forked_from: None,
            authenticated_user: None,
            assumed_role: None,
            authenticated_roles: Vec::new(),
            class_name: None,
            config_name: None,
            schedule_name: None,
            debounce_deadline_ms: None,
            is_debounced: false,
            created_at: now,
            updated_at: now,
            attributes: None,
        }
    }
}

/// Filter for [`StateProvider::list_workflows`]. All fields are ANDed;
/// empty/`None` fields are ignored. Times are epoch milliseconds.
///
/// `start_time_ms`/`end_time_ms` bound `created_at`; the dedicated
/// `completed_*`/`dequeued_*` bounds match `completed_at`/`started_at`.
#[derive(Clone)]
pub struct ListFilter {
    /// Match any of these exact workflow ids (OR).
    pub workflow_ids: Vec<String>,
    /// Match any workflow whose id starts with one of these prefixes (OR).
    pub workflow_id_prefix: Vec<String>,
    /// Match any of these workflow names (OR).
    pub name: Vec<String>,
    /// Match any of these statuses.
    pub status: Vec<String>,
    /// Match any of these queue names (OR).
    pub queue_name: Vec<String>,
    /// Match any of these application versions (OR).
    pub app_version: Vec<String>,
    /// Match any of these executor ids (OR).
    pub executor_ids: Vec<String>,
    /// Match any of these authenticated users (OR).
    pub authenticated_users: Vec<String>,
    /// Match any workflow forked from one of these source ids (OR).
    pub forked_from: Vec<String>,
    /// Match any workflow whose parent is one of these ids (OR).
    pub parent_workflow_ids: Vec<String>,
    /// Match any workflow enqueued by one of these schedules (OR); only runs a
    /// schedule created match.
    pub schedule_name: Vec<String>,
    /// `Some(true)` keeps only runs a debounce created; `Some(false)` only the
    /// others; `None` does not filter on it.
    pub is_debounced: Option<bool>,
    /// `Some(true)` keeps only workflows that were themselves created by a fork;
    /// `Some(false)` only those that were not; `None` does not filter on it.
    pub was_forked_from: Option<bool>,
    /// Lower bound (inclusive) on `created_at`, epoch ms.
    pub start_time_ms: Option<i64>,
    /// Upper bound (inclusive) on `created_at`, epoch ms.
    pub end_time_ms: Option<i64>,
    /// Lower bound on `completed_at` (epoch ms).
    pub completed_after_ms: Option<i64>,
    /// Upper bound on `completed_at` (epoch ms).
    pub completed_before_ms: Option<i64>,
    /// Lower bound on `started_at` — when the workflow was dequeued/started
    /// (epoch ms).
    pub dequeued_after_ms: Option<i64>,
    /// Upper bound on `started_at` — when the workflow was dequeued/started
    /// (epoch ms).
    pub dequeued_before_ms: Option<i64>,
    /// `Some(true)` keeps only workflows that have a parent; `Some(false)` only
    /// those that don't; `None` does not filter on parentage.
    pub has_parent: Option<bool>,
    /// Keep only workflows whose attributes **contain** all of these key-value
    /// pairs (JSONB `@>` containment, served by a GIN index). Requires a
    /// Postgres backend: SQLite errors on an attribute filter, matching the
    /// reference SDKs; the in-memory backend emulates containment.
    pub attributes: Option<Map<String, Value>>,
    /// Maximum number of rows to return; `None` for no limit.
    pub limit: Option<i64>,
    /// Number of matching rows to skip before returning (for pagination).
    pub offset: Option<i64>,
    /// Sort by `created_at` descending instead of ascending.
    pub sort_desc: bool,
    /// Return only workflows that are (or were) on a queue — those with a
    /// non-null `queue_name`.
    pub queues_only: bool,
    /// When `false`, the `input` field is omitted from results (returned as
    /// `Null`) and not read from the database. Defaults to `true`.
    pub load_input: bool,
    /// When `false`, the `output` field is omitted from results (returned as
    /// `None`) and not read from the database. Defaults to `true`.
    pub load_output: bool,
}

impl Default for ListFilter {
    fn default() -> Self {
        Self {
            workflow_ids: Vec::new(),
            workflow_id_prefix: Vec::new(),
            name: Vec::new(),
            status: Vec::new(),
            queue_name: Vec::new(),
            app_version: Vec::new(),
            executor_ids: Vec::new(),
            authenticated_users: Vec::new(),
            forked_from: Vec::new(),
            parent_workflow_ids: Vec::new(),
            schedule_name: Vec::new(),
            is_debounced: None,
            was_forked_from: None,
            start_time_ms: None,
            end_time_ms: None,
            completed_after_ms: None,
            completed_before_ms: None,
            dequeued_after_ms: None,
            dequeued_before_ms: None,
            has_parent: None,
            attributes: None,
            limit: None,
            offset: None,
            sort_desc: false,
            queues_only: false,
            // Loading input/output is the default; callers opt out for cheaper scans.
            load_input: true,
            load_output: true,
        }
    }
}

/// Grouping and filters for [`StateProvider::get_workflow_aggregates`]: count
/// workflows grouped by one or more `workflow_status` columns and/or a
/// `created_at` time bucket.
///
/// At least one `by_*` flag must be set, or `time_bucket_ms` must be `Some`;
/// the filter fields narrow which workflows are counted before grouping.
#[derive(Clone, Default)]
pub struct WorkflowAggregateQuery {
    /// Group by workflow `status`.
    pub by_status: bool,
    /// Group by workflow `name`.
    pub by_name: bool,
    /// Group by `queue_name`.
    pub by_queue_name: bool,
    /// Group by `executor_id`.
    pub by_executor_id: bool,
    /// Group by `application_version`.
    pub by_app_version: bool,
    /// Select the per-group row count.
    pub select_count: bool,
    /// Select the earliest `created_at` in the group (epoch ms).
    pub select_min_created_at: bool,
    /// Select the longest queue wait in the group: `MAX(started_at - created_at)`
    /// in ms. Workflows that never started (no `started_at`) are ignored.
    pub select_max_queue_wait_ms: bool,
    /// Select the longest end-to-end latency in the group:
    /// `MAX(completed_at - created_at)` in ms. Unfinished workflows are ignored.
    pub select_max_total_latency_ms: bool,
    /// Also group by `created_at` bucket of this size in milliseconds.
    pub time_bucket_ms: Option<i64>,
    // Filters (all ANDed; empty/`None` ignored).
    /// Keep only these statuses.
    pub status: Vec<String>,
    /// Keep only these workflow names.
    pub name: Vec<String>,
    /// Keep only these application versions.
    pub app_version: Vec<String>,
    /// Keep only these executor ids.
    pub executor_ids: Vec<String>,
    /// Keep only these queue names.
    pub queue_names: Vec<String>,
    /// Keep only workflows whose id starts with this prefix.
    pub workflow_id_prefix: Option<String>,
    /// Lower bound on `created_at` (epoch ms).
    pub start_time_ms: Option<i64>,
    /// Upper bound on `created_at` (epoch ms).
    pub end_time_ms: Option<i64>,
    /// Lower bound on `completed_at` (epoch ms).
    pub completed_after_ms: Option<i64>,
    /// Upper bound on `completed_at` (epoch ms).
    pub completed_before_ms: Option<i64>,
    /// Lower bound on `started_at` — when the workflow was dequeued/started
    /// (epoch ms).
    pub dequeued_after_ms: Option<i64>,
    /// Upper bound on `started_at` — when the workflow was dequeued/started
    /// (epoch ms).
    pub dequeued_before_ms: Option<i64>,
    /// Cap on the number of group rows returned.
    pub limit: Option<i64>,
}

/// The grouping-dimension keys used in [`WorkflowAggregate::group`], in a stable
/// order. Shared identifiers, matching the `workflow_status` column names.
pub(crate) const AGG_DIMENSIONS: &[(&str, &str)] = &[
    ("status", "status"),
    ("name", "name"),
    ("queue_name", "queue_name"),
    ("executor_id", "executor_id"),
    ("application_version", "application_version"),
];

impl WorkflowAggregateQuery {
    /// The enabled grouping dimensions as `(group_key, column)` pairs, in stable
    /// order; the `time_bucket` dimension (if any) is handled separately by each
    /// backend since it is a computed expression.
    pub(crate) fn enabled_columns(&self) -> Vec<(&'static str, &'static str)> {
        let flags = [
            self.by_status,
            self.by_name,
            self.by_queue_name,
            self.by_executor_id,
            self.by_app_version,
        ];
        AGG_DIMENSIONS
            .iter()
            .zip(flags)
            .filter(|(_, on)| *on)
            .map(|(d, _)| *d)
            .collect()
    }

    /// `true` when nothing to group by — an invalid query.
    pub fn is_empty(&self) -> bool {
        self.enabled_columns().is_empty() && self.time_bucket_ms.is_none()
    }

    /// `true` when no aggregate is selected — an invalid query.
    pub fn no_select(&self) -> bool {
        !self.select_count
            && !self.select_min_created_at
            && !self.select_max_queue_wait_ms
            && !self.select_max_total_latency_ms
    }
}

/// The selected aggregate expressions for `get_workflow_aggregates`, each as
/// `EXPR AS alias`, in a stable order (the aliases are read back by the SQL
/// backends' `row_to_aggregate`). The engine guarantees at least one is selected.
/// The column names are identical on SQLite and Postgres, so this is shared.
pub(crate) fn workflow_agg_selects(q: &WorkflowAggregateQuery) -> Vec<&'static str> {
    let mut sel = Vec::new();
    if q.select_count {
        sel.push("COUNT(*) AS cnt");
    }
    if q.select_min_created_at {
        sel.push("MIN(created_at) AS min_created_at");
    }
    if q.select_max_queue_wait_ms {
        sel.push("MAX(started_at_epoch_ms - created_at) AS max_queue_wait_ms");
    }
    if q.select_max_total_latency_ms {
        sel.push("MAX(completed_at - created_at) AS max_total_latency_ms");
    }
    sel
}

/// One aggregate group from [`StateProvider::get_workflow_aggregates`]. Each
/// aggregate is `Some` only when the query selected it (an unselected aggregate
/// is `None`, serialized as `null`, matching the other SDKs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowAggregate {
    /// Each enabled grouping dimension → its value for this group. `None` is a
    /// NULL grouped value (e.g. a workflow with no `queue_name`). The
    /// `time_bucket` value, when present, is the bucket's start in epoch ms.
    pub group: std::collections::BTreeMap<String, Option<String>>,
    /// How many workflows fell into this group.
    pub count: Option<i64>,
    /// Earliest `created_at` in the group (epoch ms).
    pub min_created_at: Option<i64>,
    /// Longest queue wait in the group: `MAX(started_at - created_at)` in ms.
    pub max_queue_wait_ms: Option<i64>,
    /// Longest end-to-end latency in the group: `MAX(completed_at - created_at)`
    /// in ms.
    pub max_total_latency_ms: Option<i64>,
}

/// A step's status derived from `operation_outputs`: a NULL `error` means the
/// step succeeded, otherwise it errored. There is no explicit status column, so
/// this SQL expression stands in for one wherever step status is grouped or
/// filtered.
pub(crate) const STEP_STATUS_EXPR: &str =
    "(CASE WHEN error IS NULL THEN 'SUCCESS' ELSE 'ERROR' END)";

/// Grouping, selected aggregates, and filters for
/// [`StateProvider::get_step_aggregates`]: aggregate `operation_outputs` rows
/// grouped by function name and/or derived status and/or a `completed_at` time
/// bucket.
///
/// At least one `by_*` flag must be set or `time_bucket_ms` must be `Some`, and
/// at least one `select_*` flag must be set.
#[derive(Clone, Default)]
pub struct StepAggregateQuery {
    /// Group by step `function_name`.
    pub by_function_name: bool,
    /// Group by derived step status: `SUCCESS` when the step's `error` is null,
    /// else `ERROR`.
    pub by_status: bool,
    /// Select the per-group row count.
    pub select_count: bool,
    /// Select the per-group maximum step duration (`completed_at - started_at`).
    /// Rows with no recorded timing (instantaneous markers) are ignored.
    pub select_max_duration_ms: bool,
    /// Also group by `completed_at` bucket of this size in milliseconds.
    pub time_bucket_ms: Option<i64>,
    // Filters (all ANDed; empty/`None` ignored).
    /// Keep only these derived statuses (`SUCCESS`/`ERROR`).
    pub status: Vec<String>,
    /// Keep only these step function names.
    pub function_name: Vec<String>,
    /// Keep only steps of workflows whose id starts with this prefix.
    pub workflow_id_prefix: Option<String>,
    /// Lower bound on `completed_at` (epoch ms).
    pub completed_after_ms: Option<i64>,
    /// Upper bound on `completed_at` (epoch ms).
    pub completed_before_ms: Option<i64>,
    /// Cap on the number of group rows returned.
    pub limit: Option<i64>,
}

impl StepAggregateQuery {
    /// The enabled grouping dimensions as `(group_key, sql_expr)` pairs, in
    /// stable order. `status` maps to [`STEP_STATUS_EXPR`] rather than a column;
    /// `time_bucket` is a computed expression handled separately per backend.
    pub(crate) fn group_exprs(&self) -> Vec<(&'static str, &'static str)> {
        let mut v = Vec::new();
        if self.by_function_name {
            v.push(("function_name", "function_name"));
        }
        if self.by_status {
            v.push(("status", STEP_STATUS_EXPR));
        }
        v
    }

    /// `true` when nothing to group by — an invalid query.
    pub fn no_grouping(&self) -> bool {
        !self.by_function_name && !self.by_status && self.time_bucket_ms.is_none()
    }

    /// `true` when no aggregate is selected — an invalid query.
    pub fn no_select(&self) -> bool {
        !self.select_count && !self.select_max_duration_ms
    }
}

/// One aggregate group from [`StateProvider::get_step_aggregates`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepAggregate {
    /// Each enabled grouping dimension → its value (`function_name`, `status`,
    /// and/or `time_bucket` as the bucket start in epoch ms).
    pub group: std::collections::BTreeMap<String, Option<String>>,
    /// Row count for this group, if `select_count` was set.
    pub count: Option<i64>,
    /// Maximum step duration in ms for this group, if `select_max_duration_ms`
    /// was set; `None` when no row in the group had recorded timing.
    pub max_duration_ms: Option<i64>,
}

/// One notification in a workflow's `send`/`recv` mailbox, surfaced by
/// [`StateProvider::list_workflow_notifications`].
#[derive(Clone, Debug)]
pub struct NotificationInfo {
    /// The topic it was sent on, or `None` when sent without one. Providers
    /// return the stored column value; [`DurableEngine::list_workflow_notifications`](crate::DurableEngine::list_workflow_notifications)
    /// maps the cross-SDK no-topic sentinel to `None`.
    pub topic: Option<String>,
    /// The decoded message payload.
    pub message: Value,
    /// When it was enqueued, epoch ms.
    pub created_at_ms: i64,
    /// Whether a `recv` has already consumed it.
    pub consumed: bool,
}

/// One prepared notification row for
/// [`StateProvider::insert_notifications`] — the provider-level form of a
/// bulk-send message, with the payload already serialized to JSON.
#[derive(Clone, Debug)]
pub struct NotificationInsert {
    /// Destination workflow id.
    pub destination_id: String,
    /// Topic the destination's `recv` listens on.
    pub topic: String,
    /// The serialized message payload.
    pub message: Value,
    /// Optional at-most-once key, scoped per destination (see
    /// [`StateProvider::insert_notification`]).
    pub idempotency_key: Option<String>,
}

impl NotificationInsert {
    /// A row for `message` to `destination_id` on `topic` as the API spells it,
    /// an empty topic being the shared topic-less mailbox.
    pub(crate) fn new(
        destination_id: &str,
        topic: &str,
        message: Value,
        idempotency_key: Option<&str>,
    ) -> Self {
        Self::stored(destination_id, wire_topic(topic), message, idempotency_key)
    }

    /// A row whose `topic` is already what the `notifications` table stores.
    pub(crate) fn stored(
        destination_id: &str,
        topic: &str,
        message: Value,
        idempotency_key: Option<&str>,
    ) -> Self {
        Self {
            destination_id: destination_id.to_owned(),
            topic: topic.to_owned(),
            message,
            idempotency_key: idempotency_key.map(str::to_owned),
        }
    }
}

/// Options for listing a workflow's recorded operations in ascending step order.
#[derive(Clone, Copy, Debug)]
pub struct StepListOptions {
    /// Maximum number of rows. `None` or a negative value means no limit;
    /// zero returns no rows.
    pub limit: Option<i64>,
    /// Number of rows to skip, rather than a step id. Negative values mean zero.
    pub offset: Option<i64>,
    /// Whether to load and decode outputs. Errors and other metadata are always
    /// returned. Defaults to `true`, matching the original listing API.
    pub load_output: bool,
}

impl Default for StepListOptions {
    fn default() -> Self {
        Self {
            limit: None,
            offset: None,
            load_output: true,
        }
    }
}

/// One recorded operation of a workflow.
///
/// Materialized from an `operation_outputs` row by
/// [`StateProvider::get_workflow_steps`]; durable steps, sleeps, sends, and
/// child-workflow invocations all surface here, ordered by [`step_id`](Self::step_id).
///
/// Its serialized form is persisted, under the same rule as
/// [`WorkflowStatus`]'s.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StepInfo {
    /// Sequence index of the operation within the workflow (its `function_id`).
    pub step_id: i32,
    /// The step's recorded name (e.g. a step name, or `DBOS.sleep`/`DBOS.send`).
    pub name: String,
    /// The decoded output, if any (`None` for operations that record no value
    /// or when [`StepListOptions::load_output`] is disabled).
    pub output: Option<Value>,
    /// The recorded error string, if the operation failed.
    pub error: Option<String>,
    /// The child workflow this operation started, if it was a child-workflow call.
    pub child_workflow_id: Option<String>,
    /// When the operation started, if step timing was recorded.
    pub started_at: Option<DateTime<Utc>>,
    /// When the operation completed, if step timing was recorded.
    pub completed_at: Option<DateTime<Utc>>,
}

/// The recorded outcome of a durable step: a successful output value, or a
/// failure. A step's outcome is checkpointed exactly once — on replay it is
/// returned without re-running, so a step that failed stays failed (and a
/// non-deterministic step does not silently succeed on a later attempt).
#[derive(Clone, Debug)]
pub enum StepOutcome {
    /// The step succeeded; carries its decoded output.
    Output(Value),
    /// The step failed; carries the human message and any structured envelope,
    /// mirroring [`WorkflowStatus::error`]/`error_info`.
    Failure {
        /// Human-readable error message.
        message: String,
        /// Structured error, present for portable or versioned error records.
        info: Option<crate::PortableWorkflowError>,
    },
}

impl StepOutcome {
    /// Rebuild a recorded outcome from a step row's columns.
    ///
    /// The arguments map directly to the `operation_outputs` table: `format` is
    /// the `serialization` column, `output` the successful value, and `error`
    /// the failure text. A non-null `error` is decoded as a failure; otherwise
    /// `output` is the success value. Both null (an impossible row) yields
    /// `None`.
    ///
    /// External [`StateProvider`] implementations can use this to decode step
    /// rows exactly like the built-in SQL backends.
    pub fn from_columns(
        serializer: &crate::serialize::Serializer,
        format: Option<&str>,
        output: Option<&str>,
        error: Option<&str>,
    ) -> Result<Option<Self>> {
        if let Some(err) = error {
            let (message, info) = crate::serialize::decode_error(format, err);
            return Ok(Some(StepOutcome::Failure { message, info }));
        }
        match output {
            Some(o) => Ok(Some(StepOutcome::Output(crate::serialize::decode(
                serializer, format, o,
            )?))),
            None => Ok(None),
        }
    }

    /// The value this outcome represents: a recorded `Output` is returned as
    /// `Ok`, a recorded `Failure` as the reconstructed `Err`. Versioned records
    /// restore built-in variants; legacy text remains an application error.
    pub(crate) fn into_value_result(self) -> Result<Value> {
        match self {
            StepOutcome::Output(v) => Ok(v),
            StepOutcome::Failure { message, info } => {
                Err(crate::recorded_error::from_parts(message, info))
            }
        }
    }
}

/// A previously checkpointed step as read back on replay: the recorded
/// function name plus its outcome. The name lets the replayer detect a
/// non-deterministic workflow — a different operation recorded at this step
/// position than the one now executing (see [`Error::UnexpectedStep`]).
#[derive(Clone, Debug)]
pub struct RecordedStep {
    /// The operation name recorded by the original execution.
    pub name: String,
    /// The recorded outcome (output or failure).
    pub outcome: StepOutcome,
}

/// A registered application version (a row of `application_versions`). The
/// "latest" version is the one with the most recent [`version_timestamp`](Self::version_timestamp).
#[derive(Clone, Debug)]
pub struct VersionInfo {
    /// Stable unique id for this version row.
    pub version_id: String,
    /// The application version string (e.g. `0.1.0`).
    pub version_name: String,
    /// Recency marker; bumped by `set_latest_application_version` so the version
    /// sorts to the top. Versions are ordered newest-first by this.
    pub version_timestamp: DateTime<Utc>,
    /// When the version was first registered.
    pub created_at: DateTime<Utc>,
}

/// One workflow's full durable state in a portable, backend-agnostic form: the
/// `workflow_status` row plus every dependent `operation_outputs`,
/// `workflow_events`, `workflow_events_history`, and `streams` row, each kept as
/// a column-keyed JSON object. Produced by [`StateProvider::export_workflow`] and
/// consumed by [`StateProvider::import_workflow`]; the conductor ships it between
/// environments as gzipped, base64-encoded JSON. The keys match the other DBOS
/// SDKs' portable schema, so a workflow exported by one can be imported by
/// another.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ExportedWorkflow {
    /// The `workflow_status` row as a column-keyed JSON object.
    #[serde(default)]
    pub workflow_status: Map<String, Value>,
    /// The workflow's `operation_outputs` (step checkpoint) rows.
    #[serde(default, deserialize_with = "null_seq")]
    pub operation_outputs: Vec<Map<String, Value>>,
    /// The workflow's current `workflow_events` rows.
    #[serde(default, deserialize_with = "null_seq")]
    pub workflow_events: Vec<Map<String, Value>>,
    /// The workflow's `workflow_events_history` rows.
    #[serde(default, deserialize_with = "null_seq")]
    pub workflow_events_history: Vec<Map<String, Value>>,
    /// The workflow's `streams` rows.
    #[serde(default, deserialize_with = "null_seq")]
    pub streams: Vec<Map<String, Value>>,
}

/// Deserialize a JSON array that the producer may have rendered as `null` (some
/// SDKs marshal an empty list as null rather than `[]`) into an empty `Vec`.
fn null_seq<'de, D, T>(d: D) -> std::result::Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(d)?.unwrap_or_default())
}

/// The text columns carried in an exported `workflow_status` row — the cross-SDK
/// portable set. String and integer columns are listed separately so each is read
/// (and re-bound) with the right type. Together with [`EXPORT_STATUS_BIGINT_COLS`]
/// these are exactly the columns the other SDKs export.
pub(crate) const EXPORT_STATUS_STR_COLS: &[&str] = &[
    "workflow_uuid",
    "status",
    "name",
    "authenticated_user",
    "assumed_role",
    "authenticated_roles",
    "output",
    "error",
    "executor_id",
    "application_version",
    "application_id",
    "class_name",
    "config_name",
    "queue_name",
    "deduplication_id",
    "inputs",
    "queue_partition_key",
    "forked_from",
    "parent_workflow_id",
    "serialization",
    "schedule_name",
];
/// The 64-bit integer columns of an exported `workflow_status` row (see
/// [`EXPORT_STATUS_STR_COLS`]). Shared by both SQL backends so a column added
/// to the portable format cannot reach one export path and miss the other —
/// which is exactly how `completed_at` came to be dropped from exports.
///
/// `priority` is deliberately absent: it is `INTEGER` on Postgres and `BIGINT`
/// on SQLite, so each backend reads it with its own width.
///
/// Every column here must also round-trip through **import**, or a reimported
/// workflow silently loses it. `completed_at` is the one with teeth: retention
/// collects on it, so a row that loses it is uncollectable forever.
#[cfg(any(feature = "sqlite", feature = "postgres"))]
pub(crate) const EXPORT_STATUS_BIGINT_COLS: &[&str] = &[
    "created_at",
    "updated_at",
    "recovery_attempts",
    "workflow_timeout_ms",
    "workflow_deadline_epoch_ms",
    "started_at_epoch_ms",
    "delay_until_epoch_ms",
    "completed_at",
    "debounce_deadline_epoch_ms",
];
/// The boolean columns of an exported `workflow_status` row (see
/// [`EXPORT_STATUS_STR_COLS`]). `was_forked_from` marks a fork *source* and
/// rides along so the flag round-trips the way Python's portable format does.
pub(crate) const EXPORT_STATUS_BOOL_COLS: &[&str] = &["was_forked_from", "is_debounced"];

/// A column's value pulled from an exported row as an owned `String` (`None` for
/// JSON null or a missing/non-string key). Shared by the SQL providers' import.
pub(crate) fn col_str(m: &Map<String, Value>, key: &str) -> Option<String> {
    m.get(key).and_then(|v| v.as_str()).map(str::to_string)
}

/// A column's value pulled from an exported row as an `i64` (`None` for JSON null
/// or a missing/non-integer key). Shared by the SQL providers' import.
pub(crate) fn col_i64(m: &Map<String, Value>, key: &str) -> Option<i64> {
    m.get(key).and_then(Value::as_i64)
}

/// A column's value pulled from an exported row as a `bool` (`None` for JSON null
/// or a missing/non-bool key). Shared by the SQL providers' import.
pub(crate) fn col_bool(m: &Map<String, Value>, key: &str) -> Option<bool> {
    m.get(key).and_then(Value::as_bool)
}

/// Options for cancelling one or more workflows.
#[derive(Clone, Copy, Debug, Default)]
pub struct CancelOptions {
    /// Also cancel all existing descendants linked by `parent_workflow_id`.
    /// Completed ancestors are traversed without changing their outcome.
    /// Workflows created after the provider's traversal are not included.
    pub cancel_children: bool,
}

/// Parameters for [`StateProvider::fork_workflow`]. The fork is created
/// directly `ENQUEUED` on `queue_name`, in the same transaction that copies the
/// original's checkpoints, so a fork is never observable half-made.
#[derive(Clone, Debug)]
pub struct ForkParams {
    /// The workflow being forked.
    pub original_id: String,
    /// Id of the fork.
    pub new_id: String,
    /// First step to re-execute; checkpoints below it are copied over.
    pub start_step: i32,
    /// Version to stamp on the fork; `None` inherits the original's (so the
    /// fork stays runnable by the executors that could run the original).
    pub app_version: Option<String>,
    /// Queue the fork is enqueued on.
    pub queue_name: String,
    /// Partition key when `queue_name` is a partitioned queue.
    pub partition_key: Option<String>,
}

/// A change a workflow makes to other workflows as one of its own steps, for
/// [`StateProvider::manage_from_workflow`]. Each variant names the provider
/// method it follows and the value the step records.
#[derive(Clone, Debug)]
pub enum ManagementCall {
    /// [`cancel_workflows_with_options`](StateProvider::cancel_workflows_with_options).
    /// Records nothing.
    Cancel {
        /// The workflows to cancel.
        ids: Vec<String>,
        /// Whether their descendants are cancelled with them.
        options: CancelOptions,
    },
    /// [`resume_workflows`](StateProvider::resume_workflows), then
    /// [`enqueue_existing`](StateProvider::enqueue_existing) on `queue` for
    /// each workflow that was resumed. Records the ids that exist, in the
    /// order given, whether or not they were resumed.
    Resume {
        /// The workflows to resume.
        ids: Vec<String>,
        /// The queue the resumed workflows go on.
        queue: String,
    },
    /// [`fork_workflow_with_timeout`](StateProvider::fork_workflow_with_timeout).
    /// Records the fork's id. A missing original and an id already taken are
    /// errors, with nothing recorded.
    Fork {
        /// The fork to make.
        params: ForkParams,
        /// The fork's own execution timeout.
        timeout_ms: Option<i64>,
    },
    /// [`delete_workflows`](StateProvider::delete_workflows). Records nothing.
    Delete {
        /// The workflows to delete.
        ids: Vec<String>,
        /// Whether their descendants are deleted with them.
        delete_children: bool,
    },
    /// [`set_workflow_delay`](StateProvider::set_workflow_delay). Records
    /// whether a `DELAYED` row was changed.
    SetDelay {
        /// The workflow to reschedule.
        id: String,
        /// When it becomes due, in epoch milliseconds.
        delay_until_ms: i64,
    },
}

impl ManagementCall {
    /// What a [`Resume`](Self::Resume) records: those of `ids` that are among
    /// `existing`, in the order given.
    pub(crate) fn found(ids: &[String], existing: &[String]) -> Value {
        ids.iter()
            .filter(|id| existing.contains(id))
            .cloned()
            .map(Value::String)
            .collect()
    }
}

/// One bounce of a debounced workflow: push back the `DELAYED` run holding
/// `dedup_id` on `queue_name`, if there is one and it is a debounced run of
/// `workflow_name`, and give it `input`.
#[derive(Clone, Debug)]
pub struct DebounceRequest<'a> {
    /// The debounced workflow's registered name; a run of another workflow
    /// holding the same key is a collision, never extended.
    pub workflow_name: &'a str,
    /// The target class; empty and absent names are equivalent.
    pub class_name: Option<&'a str>,
    /// The configured target instance; empty and absent names are equivalent.
    pub config_name: Option<&'a str>,
    /// The queue the debounced run waits on.
    pub queue_name: &'a str,
    /// The debounce key as stored: the run's deduplication id.
    pub dedup_id: &'a str,
    /// The new wake instant, epoch ms; a stored `debounce_deadline_epoch_ms`
    /// below it wins.
    pub delay_until_ms: i64,
    /// The input the run will start with.
    pub input: &'a Value,
}

/// What a [`DebounceRequest`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DebounceOutcome {
    /// The debounced run with this id was pushed back and given the input.
    Bounced(String),
    /// Nothing holds the key: the caller enqueues a fresh debounced run.
    Unheld,
    /// Another run holds the key and was not extended: one that is not
    /// debounced, one of another workflow, or one that already left `DELAYED`.
    Held {
        /// The holder's workflow name.
        workflow_name: String,
        /// The holder's target class.
        class_name: Option<String>,
        /// The holder's configured instance.
        config_name: Option<String>,
        /// Whether the holder is itself a debounced run.
        is_debounced: bool,
    },
}

/// The outcome for the key's holder, if the bounce extended nothing: the row
/// the SQL backends read with its target identity.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
type DebounceHolder = (String, bool, Option<String>, Option<String>);

#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub(crate) fn holder_outcome(holder: Option<DebounceHolder>) -> DebounceOutcome {
    match holder {
        Some((workflow_name, is_debounced, class_name, config_name)) => DebounceOutcome::Held {
            workflow_name,
            class_name,
            config_name,
            is_debounced,
        },
        None => DebounceOutcome::Unheld,
    }
}

/// SQL listing the distinct partition keys with `ENQUEUED` work on the queue
/// bound as `$1`, each key once.
///
/// A loose index scan: each step seeks the partition dequeue index for the
/// smallest key above the previous one, where `SELECT DISTINCT` would read
/// every enqueued row of the queue.
///
/// The status is a literal, and the index's own predicate is repeated, because
/// a partial index is only chosen when the planner can prove the query implies
/// its predicate: SQLite matches the terms textually, and Postgres cannot prove
/// it from a bind parameter once a statement runs on a generic plan.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
pub(crate) fn queue_partitions_sql(workflow_status: &str) -> String {
    let enqueued = format!(
        "queue_name = $1 AND status = '{STATUS_ENQUEUED}' \
         AND status IN ('{STATUS_ENQUEUED}', '{STATUS_PENDING}') \
         AND queue_partition_key IS NOT NULL"
    );
    format!(
        "WITH RECURSIVE partitions(pk) AS (
             SELECT MIN(queue_partition_key) FROM {workflow_status} WHERE {enqueued}
             UNION ALL
             SELECT (SELECT MIN(queue_partition_key) FROM {workflow_status}
                     WHERE {enqueued} AND queue_partition_key > partitions.pk)
             FROM partitions WHERE partitions.pk IS NOT NULL
         )
         SELECT pk FROM partitions WHERE pk IS NOT NULL"
    )
}

/// Parameters for one dequeue iteration, computed by the engine's dispatcher
/// from a [`crate::WorkflowQueue`]'s configuration. Plain scalars so the storage
/// layer stays decoupled from the queue type.
#[derive(Clone, Debug)]
pub struct DequeueRequest {
    /// Queue to claim workflows from.
    pub queue_name: String,
    /// Executor claiming the workflows.
    pub executor_id: String,
    /// Only workflows of this application version (or none) are claimed.
    pub app_version: String,
    /// For a partitioned queue, restrict the claim to this partition and scope
    /// the concurrency / rate-limit counts to it. `None` for a non-partitioned
    /// queue (matches the queue's rows regardless of partition key).
    pub partition_key: Option<String>,
    /// Upper bound for this iteration, already adjusted for worker concurrency
    /// (`worker_concurrency - locally running`).
    pub max_tasks: i64,
    /// If set, cap claims so queue-wide PENDING never exceeds this.
    pub global_concurrency: Option<i64>,
    /// If set with `rate_limit_period_ms`: cap claims so the number of
    /// rate-limited starts within the trailing period stays under this.
    pub rate_limit_max: Option<i64>,
    /// Trailing window (epoch ms) the `rate_limit_max` cap is measured over.
    pub rate_limit_period_ms: Option<i64>,
}

/// The pluggable durable-state backend.
///
/// This is the single seam that decouples the runtime from storage. v0.1 ships a
/// An opaque identity for one provider *instance*: two handles match only if
/// they were cloned from the same original. Compared by pointer, so a match is
/// unforgeable — there is no way to construct an identity equal to another's.
///
/// Used to bind a system data source (`system_datasource`) to the provider
/// that minted it, so
/// [`transaction_on`](crate::DurableContext::transaction_on) takes its
/// single-commit fast path only against that provider's own database and
/// rejects a system data source from a different engine.
#[derive(Clone)]
pub struct ProviderIdentity(Arc<IdentityMarker>);

/// INVARIANT: this must stay behind an `Arc`. Identity is the address of the
/// per-instance `ArcInner` allocation — `Arc::new` allocates one even for a
/// zero-sized value, so every identity is distinct and clones compare equal.
/// A `Box`/`Rc`-of-static "simplification" would give every zero-sized
/// instance the same dangling address and make ALL identities match.
struct IdentityMarker;

// No `Default`: `default()` conventionally yields one canonical value, but a
// fresh identity is unique by design — two `default()` calls would not match.
#[allow(clippy::new_without_default)]
impl ProviderIdentity {
    /// A fresh identity, equal only to its own clones.
    pub fn new() -> Self {
        Self(Arc::new(IdentityMarker))
    }

    /// Whether `other` was cloned from the same original as `self`.
    pub fn matches(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl std::fmt::Debug for ProviderIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ProviderIdentity({:p})", Arc::as_ptr(&self.0))
    }
}

/// One recovery sweep's atomic claim on one `PENDING` workflow row, expressed
/// as a compare-and-set against the row as the sweep observed it. See
/// [`StateProvider::claim_for_recovery`].
#[derive(Clone, Copy, Debug)]
pub struct RecoveryClaimRequest<'a> {
    /// The workflow to claim.
    pub workflow_id: &'a str,
    /// `executor_id` as observed when the sweep listed the row — the executor
    /// being declared dead.
    pub expected_executor: &'a str,
    /// `recovery_attempts` as observed when the sweep listed the row. Doubles
    /// as the fencing counter: every claim increments it, so a rival sweep's
    /// claim (even one recovering the *same* executor id) invalidates this
    /// request.
    pub expected_attempts: i32,
    /// The claiming executor, stamped on the row when the claim succeeds.
    pub new_executor: &'a str,
    /// The recovery-attempt cap; a claim that would exceed it parks the row.
    pub max_attempts: i32,
    /// `true` for a workflow that was claimed off a queue before the crash:
    /// release it back to `ENQUEUED` (the queue dispatcher re-runs it under its
    /// concurrency limits) instead of claiming it for direct re-dispatch.
    pub requeue: bool,
}

/// The outcome of [`StateProvider::claim_for_recovery`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryClaim {
    /// This sweep owns the run: the row is `PENDING` under the claimant's
    /// executor id at the returned attempt count. Dispatch it.
    Claimed {
        /// `recovery_attempts` after the claim's increment.
        attempts: i32,
    },
    /// The row went back to its queue as `ENQUEUED`; the queue's own atomic
    /// claim will admit exactly one runner. Nothing to dispatch here.
    Requeued,
    /// The claim would have exceeded the attempt cap; the row is now parked in
    /// `MAX_RECOVERY_ATTEMPTS_EXCEEDED`. Nothing to dispatch.
    Parked {
        /// `recovery_attempts` after the parking increment.
        attempts: i32,
    },
    /// The row no longer matches the expected state. It may have completed,
    /// been cancelled/resumed, or been claimed by a rival or by an earlier call
    /// whose reply was lost. This is not permission to dispatch, and does not
    /// prove that any process is running the workflow. An unfinished direct run
    /// may require explicit recovery once its previous execution has stopped.
    Lost,
}

/// What [`StateProvider::insert_child_workflow`] settled on when it commits the
/// child decision and the parent checkpoint together.
// `Resolved` is the common outcome and is moved straight into dispatch; boxing
// it would add an allocation to every child start to slim the rare `Replayed`.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum ChildInsert {
    /// The parent's position already held a checkpoint for this child; only
    /// the recorded id is returned. The checkpoint is authoritative even after
    /// retention removed the child's own status row, so replay never reads it.
    Replayed(String),
    /// A child was created (`created`) or an existing deduplication target
    /// adopted (`!created`), and the parent checkpoint committed with it. Only
    /// the insert winner may dispatch inline.
    Resolved {
        /// The canonical child row as stored.
        child: WorkflowStatus,
        /// Whether this call created the row.
        created: bool,
    },
}

/// Postgres implementation and an in-memory one; a DynamoDB / Aurora DSQL
/// implementation can be added later **without touching the engine**.
///
/// Every method must be **idempotent** with respect to its keys, because the
/// engine may re-run a workflow after a crash and replay completed steps.
///
/// # Error contract
///
/// At this boundary, return [`Error::Db`], [`Error::Migrate`], [`Error::Serde`]
/// or [`Error::Serialization`] for storage/record-encoding failures. A provider
/// with another storage error type can wrap its cause in [`Error::RecoveryRequired`].
/// The engine stops the affected execution without recording a business outcome.
/// Return semantic rejections (such as [`Error::NonExistentWorkflow`] or
/// [`Error::App`] for a closed stream) as ordinary errors; callers may handle them.
/// Do not flatten storage failures to an application message. Recorded user
/// failures are outcomes, not live storage errors; transaction callers reconcile
/// ambiguous failures against the stored step before deciding how to proceed.
#[async_trait]
pub trait StateProvider: Send + Sync {
    /// Bring the backend up: create and migrate its schema, or only verify it
    /// for a provider configured not to migrate.
    async fn init(&self) -> Result<()>;

    /// Delete every row of the system tables this version uses, keeping the
    /// schema and the version it records: every run, step, message, event,
    /// stream, schedule, queue and application version any process has stored.
    /// Application tables are left alone, wherever they live, and so are
    /// `external_objects`, which points at objects another SDK stored, and
    /// `durable_object_state`, another SDK's durable objects. For clearing
    /// state between tests. Nothing guards it: a process that is running
    /// against the database loses its work. Prefer
    /// [`DurableEngine::reset_system_database`](crate::DurableEngine::reset_system_database),
    /// which refuses once the engine is launched.
    ///
    /// The default refuses, for a backend that does not implement it.
    async fn reset(&self) -> Result<()> {
        Err(Error::app("this backend does not support `reset`"))
    }

    /// Probe the backend for a readiness check: is it reachable, and is its
    /// system schema present and at least as new as this binary expects? One
    /// cheap round trip — suitable for a load-balancer probe interval. The
    /// default is unconditionally healthy (right for the in-memory provider,
    /// which cannot lose its own state); the SQL providers verify their
    /// applied migrations. Surfaced through
    /// [`DurableEngine::health`](crate::DurableEngine::health).
    async fn ping(&self) -> Result<()> {
        Ok(())
    }

    /// The serialization format this provider stores values in. The engine reads
    /// it to encode a failed workflow's error in that same format — errors are
    /// encoded at the engine because they carry a structured type the
    /// [`set_workflow_status`](Self::set_workflow_status) `&str` channel cannot —
    /// so a portable provider writes the cross-language error envelope. Defaults
    /// to [`Serializer::Json`](crate::Serializer::Json); the SQL providers return
    /// their configured serializer.
    fn serializer(&self) -> crate::serialize::Serializer {
        crate::serialize::Serializer::Json
    }

    /// This provider instance's [`ProviderIdentity`], if it issues one. Used to
    /// verify that a system data source was minted by *this* provider before
    /// the single-commit fast path is taken. The default (`None`) is fail-safe:
    /// a provider without an identity never matches, so the fast path is never
    /// wrongly taken against it.
    fn provider_identity(&self) -> Option<&ProviderIdentity> {
        None
    }

    /// Whether this backend pushes change signals (Postgres `LISTEN`/`NOTIFY`),
    /// so a blocked `recv`/`get_event` is woken as soon as the row it waits for
    /// is written rather than only by polling. Callers that get `true` can wait
    /// on a long backstop interval and rely on [`watch_change`](Self::watch_change)
    /// for promptness; `false` means they must poll at a short interval.
    fn supports_listen_notify(&self) -> bool {
        false
    }

    /// Register interest in `wait`'s condition, returning a future that resolves
    /// once a matching change is signalled. Take the watch **before** checking
    /// the database and await it only after the check comes back empty: a
    /// signal that lands in between is kept. The wake is only a hint — the
    /// caller re-checks the database and bounds every wait by its poll
    /// interval. A backend without push signalling returns a future that never
    /// resolves.
    fn watch_change(&self, wait: ChangeWait<'_>) -> ChangeWatch {
        let _ = wait;
        Box::pin(std::future::pending())
    }

    /// Wait up to `within` for `wait`'s condition to be signalled. Superseded by
    /// [`watch_change`](Self::watch_change).
    #[deprecated(
        since = "0.6.0",
        note = "take `watch_change` before checking the database"
    )]
    async fn await_change(&self, wait: ChangeWait<'_>, within: std::time::Duration) {
        let _ = tokio::time::timeout(within, self.watch_change(wait)).await;
    }

    /// Idempotently insert a workflow row. If `status.id` already exists, the
    /// existing row is returned unchanged (so a re-submitted id is a no-op, not a
    /// duplicate). This is the single creation path for both direct runs and
    /// enqueues.
    ///
    /// The returned flag is `true` iff **this call** created the row — the
    /// atomic arbiter for "who runs it" when several executors race the same
    /// deterministic id (e.g. a scheduled tick). Executor ids cannot serve as
    /// that arbiter: they are not unique across processes (`"local"` is the
    /// default for every process not told otherwise).
    async fn insert_workflow_status(
        &self,
        status: WorkflowStatus,
    ) -> Result<(WorkflowStatus, bool)>;

    /// The id of the workflow currently holding the deduplication slot
    /// `(queue_name, dedup_id)`, if any. Backs
    /// [`DeduplicationPolicy::ReturnExisting`](crate::DeduplicationPolicy::ReturnExisting):
    /// on a dedup collision the enqueue returns a handle to this workflow.
    async fn get_deduplicated_workflow(
        &self,
        queue_name: &str,
        dedup_id: &str,
    ) -> Result<Option<String>>;

    /// Push back the debounced `DELAYED` run holding `req.dedup_id` on
    /// `req.queue_name`, in one atomic step: its `delay_until_ms` becomes
    /// `req.delay_until_ms`, capped at its `debounce_deadline_ms`, and its input
    /// is replaced. Only a run with the same workflow name, class and config
    /// that is debounced and still `DELAYED` is extended; otherwise the outcome reports the holder,
    /// or that the key is free. Backs [`Debouncer`](crate::Debouncer).
    ///
    /// The default refuses: a provider that cannot do this atomically cannot
    /// debounce, since a bounce racing a promotion must either extend the run
    /// or see it gone, never update a run already committed to starting.
    async fn debounce_delayed_workflow(
        &self,
        req: &DebounceRequest<'_>,
    ) -> Result<DebounceOutcome> {
        let _ = req;
        Err(Error::app(
            "this state provider does not support debouncing",
        ))
    }

    /// Fetch a workflow row by id, if it exists.
    async fn get_workflow_status(&self, id: &str) -> Result<Option<WorkflowStatus>>;

    /// Transition a workflow to a new status, optionally writing its terminal
    /// `output` or `error`. Bumps `updated_at`. Returns whether the write
    /// landed.
    ///
    /// Terminal targets are guarded — a run owns its workflow's outcome exactly
    /// as long as the row says that run is what the workflow is doing:
    ///
    /// - `SUCCESS` / `ERROR` apply only to a `PENDING` row. `false` means the
    ///   row was cancelled, parked past its recovery cap, already terminal,
    ///   handed to another execution (e.g. `ENQUEUED` by a concurrent resume),
    ///   or gone entirely — the caller must adopt the recorded outcome instead
    ///   of reporting its own.
    /// - `CANCELLED` applies to any row not already `SUCCESS`, `ERROR`, or
    ///   `CANCELLED` (a completed workflow cannot be retroactively cancelled).
    /// - `MAX_RECOVERY_ATTEMPTS_EXCEEDED` applies only to a `PENDING` row.
    ///
    /// Non-terminal targets are unguarded and return `true` iff the row exists.
    ///
    /// (This mirrors the DBOS SDKs' outcome guard; note it does not detect two
    /// live executions both at `PENDING` — the step-checkpoint conflict in
    /// [`record_step_result`](Self::record_step_result) covers that window.)
    async fn set_workflow_status(
        &self,
        id: &str,
        status: &str,
        output: Option<&Value>,
        error: Option<&str>,
    ) -> Result<bool>;

    /// Return a previously checkpointed step — its recorded name plus outcome
    /// (output or recorded failure) — or `None` if the step has not run. The
    /// name lets the replayer detect a non-deterministic workflow (a different
    /// operation recorded at this position than the one now executing).
    async fn get_step_result(&self, workflow_id: &str, seq: i32) -> Result<Option<RecordedStep>>;

    /// Idempotently record a step's outcome keyed by `(workflow_id, seq)`: its
    /// success `value`, or — when `error` is set — its already-encoded failure
    /// (stored in the `error` column, output left null). A step records exactly
    /// one of the two.
    ///
    /// A step belongs to a run: when `workflow_id` has no status row, because
    /// the run was deleted, nothing is written and the call fails with
    /// [`Error::NonExistentWorkflow`](crate::Error::NonExistentWorkflow). This
    /// holds for every method that writes a step row, and an implementation
    /// must enforce it itself: the system schema has no foreign key from steps
    /// to runs (shared migration 112 dropped it). A method that pairs a step with
    /// another write (a send, an event, a stream entry) must refuse both; the
    /// default bodies of those methods write the other row first and so leave
    /// it behind, which is one reason to override them.
    ///
    /// Returns the **canonical** stored outcome. If a row is already recorded
    /// at this position, what happens depends on how it compares to this write:
    ///
    /// - **Identical** (same name, same output/error, same `started_at_ms`):
    ///   this is a replay or a retry of the same logical write — the stored
    ///   outcome is returned, so every caller observes the same result.
    /// - **Different name**: the workflow function is non-deterministic —
    ///   [`Error::UnexpectedStep`](crate::Error::UnexpectedStep).
    /// - **Same name, different content or start time**: another *live*
    ///   execution of this workflow checkpointed the step first —
    ///   [`Error::WorkflowConflict`](crate::Error::WorkflowConflict). The
    ///   caller must stop executing and adopt the recorded workflow outcome;
    ///   continuing would double every remaining step's side effects.
    ///
    /// When this call **wins** the checkpoint (its insert lands) and
    /// `executor_id` is set, the workflow row's `executor_id` is refreshed to
    /// it, best-effort — checkpointing proves this executor is the one actually
    /// running the workflow, and the row should report that. The refresh grants
    /// no exclusivity and never fails the checkpoint.
    ///
    /// `started_at_ms` is when the step's work began (epoch ms); the
    /// implementation stamps `completed_at` itself as the time of the write
    /// (see [`record_timed_step_result`](Self::record_timed_step_result) for
    /// a given instant).
    /// `None` records no start time — used for instantaneous operations (sends,
    /// event sets) that have no duration; such rows are excluded
    /// from step duration aggregates. (With no start time, the conflict
    /// comparison above falls back to name + content alone: identical
    /// instantaneous writes converge rather than conflict.)
    ///
    /// Durable sleep is built on this too: the wake instant is recorded as an
    /// ordinary step (`DBOS.sleep`) in `operation_outputs`, with the wake
    /// instant as its completion — there is no separate timers table.
    #[allow(clippy::too_many_arguments)] // one argument per checkpoint column
    async fn record_step_result(
        &self,
        workflow_id: &str,
        seq: i32,
        name: &str,
        value: Value,
        error: Option<&str>,
        started_at_ms: Option<i64>,
        executor_id: Option<&str>,
    ) -> Result<StepOutcome>;

    /// [`record_step_result`](Self::record_step_result) with the completion
    /// instant given rather than taken at the write: a durable sleep records
    /// its wake instant there, so the row's duration is the sleep, not the
    /// checkpoint. `None` means the time of the write. The built-in providers
    /// store the instant; the default records no start time for a timed row
    /// instead, keeping it out of duration aggregates rather than recording a
    /// duration of nothing.
    #[allow(clippy::too_many_arguments)] // one argument per checkpoint column
    async fn record_timed_step_result(
        &self,
        workflow_id: &str,
        seq: i32,
        name: &str,
        value: Value,
        error: Option<&str>,
        started_at_ms: Option<i64>,
        completed_at_ms: Option<i64>,
        executor_id: Option<&str>,
    ) -> Result<StepOutcome> {
        // Without the instant the row would span only the write, so a timed
        // row degrades to the untimed one it was before: no start recorded,
        // excluded from duration aggregates.
        let started_at_ms = if completed_at_ms.is_some() {
            None
        } else {
            started_at_ms
        };
        self.record_step_result(
            workflow_id,
            seq,
            name,
            value,
            error,
            started_at_ms,
            executor_id,
        )
        .await
    }

    /// Run a transactional step: `body`'s SQL writes and this step's
    /// `operation_outputs` checkpoint commit in **one** database transaction, so
    /// the writes happen exactly once. Returns the step's recorded outcome — its
    /// output as `Ok` (`body`'s on the first run, the stored one on replay), or a
    /// recorded failure as `Err`.
    ///
    /// On a `body` error the body's writes **roll back** (the step stays atomic),
    /// but the error is then recorded *outside* the aborted transaction, so the
    /// failed step is durable: a replay returns the recorded error without
    /// re-running `body` (like an ordinary step). A transaction-level conflict
    /// (serialization failure / deadlock) is *not* recorded — it restarts the
    /// whole transaction on a fresh one, re-running `body`. SQL backends only; the
    /// in-memory provider returns an error.
    ///
    /// Only failures returned by `body` enter the application retry policy and
    /// become recorded failures. Non-transient errors from transaction setup,
    /// checkpoint encoding/insertion, commit or rollback must be returned as
    /// storage errors without recording a step outcome. Preserve their source
    /// even when both body and infrastructure use the same `Error` variant.
    async fn run_transaction_step(
        &self,
        workflow_id: &str,
        seq: i32,
        started_at_ms: i64,
        opts: &TransactionOptions,
        body: TxBody<'_>,
    ) -> Result<Value>;

    /// Atomically claim up to `req.max_tasks` `ENQUEUED` workflows from a queue,
    /// transitioning them to `PENDING` stamped with the claiming executor, the
    /// app version, and `started_at`. Candidates are ordered by
    /// `(priority, created_at)`. Honors `global_concurrency` (queue-wide PENDING
    /// cap) and the rate-limit window if set; for workflows with a stored
    /// `timeout_ms`, the absolute deadline is fixed at claim time.
    ///
    /// Must be safe under concurrent dispatchers: a workflow is claimed by
    /// exactly one caller (Postgres uses `FOR UPDATE SKIP LOCKED` / `NOWAIT`).
    async fn dequeue_workflows(&self, req: &DequeueRequest) -> Result<Vec<WorkflowStatus>>;

    /// Transition every `DELAYED` workflow whose `delay_until_ms <= now_ms` to
    /// `ENQUEUED`. Returns how many were transitioned. Called by the dispatcher
    /// at the top of each polling iteration.
    async fn transition_delayed_workflows(&self, now_ms: i64) -> Result<u64>;

    /// Distinct non-null partition keys among the `ENQUEUED` workflows on
    /// `queue_name`, each key once. The dispatcher of a partitioned queue
    /// iterates these and dequeues each partition independently.
    async fn queue_partitions(&self, queue_name: &str) -> Result<Vec<String>>;

    /// Append a message for `destination_id` on `topic`, the stored form: the
    /// engine and client map a topic-less send to the cross-SDK sentinel before
    /// calling. Errors if the destination workflow does not exist (FK violation
    /// in the SQL backends).
    ///
    /// When `idempotency_key` is `Some`, the row's primary key is derived from it
    /// (`{key}::{destination_id}`) and a repeated insert is a silent no-op, so a
    /// caller that retries the send delivers the message **at most once**; `None`
    /// assigns a fresh id, so every send delivers.
    ///
    /// A provider over a database shared with other DBOS SDKs also wakes a
    /// receiver one of them parked: in the same transaction, a run in
    /// [`STATUS_SUSPENDED`] whose `suspend_key` is this topic gets
    /// `delay_until_epoch_ms = 0`. The same holds for every method that
    /// delivers messages.
    async fn insert_notification(
        &self,
        destination_id: &str,
        topic: &str,
        message: Value,
        idempotency_key: Option<&str>,
    ) -> Result<()>;

    /// Append many messages in one operation — the bulk counterpart of
    /// [`insert_notification`](Self::insert_notification), with the same
    /// per-row semantics (FK-checked destinations; a keyed row's id derives
    /// from `{key}::{destination_id}`, so a repeat is a silent no-op).
    ///
    /// The SQL backends deliver the whole batch **atomically** in one
    /// transaction: one nonexistent destination rejects the entire
    /// batch and nothing is delivered. The default implementation inserts
    /// sequentially — same per-row semantics but no all-or-nothing guarantee;
    /// providers that can should override atomically. An empty slice is a
    /// no-op.
    async fn insert_notifications(&self, rows: &[NotificationInsert]) -> Result<()> {
        for r in rows {
            self.insert_notification(
                &r.destination_id,
                &r.topic,
                r.message.clone(),
                r.idempotency_key.as_deref(),
            )
            .await?;
        }
        Ok(())
    }

    /// Deliver `rows` as step `(seq, step_name)` of `workflow_id`: the batch and
    /// its checkpoint commit together or not at all. A position already
    /// recorded delivers nothing (another execution or an earlier attempt got
    /// there first); a different step name recorded there is
    /// [`Error::UnexpectedStep`](crate::Error::UnexpectedStep). Delivery itself
    /// follows [`insert_notifications`](Self::insert_notifications), and the
    /// checkpoint does not refresh the workflow's executor id.
    ///
    /// The default composes the non-transactional primitives, which leaves a
    /// double-run free to deliver twice between its read and its checkpoint;
    /// the built-in providers override it with one transaction.
    async fn send_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        rows: &[NotificationInsert],
    ) -> Result<()> {
        if step_already_recorded(self, workflow_id, seq, step_name).await? {
            return Ok(());
        }
        self.insert_notifications(rows).await?;
        self.record_step_result(workflow_id, seq, step_name, Value::Null, None, None, None)
            .await
            .map(|_| ())
    }

    /// Atomically claim the **oldest unconsumed** message for
    /// `(workflow_id, topic)` and record it as the step checkpoint
    /// `(workflow_id, seq)` in the same transaction — if claiming and
    /// checkpointing were separate, a crash between them would lose the
    /// message. Returns the message, or `None` when the mailbox is empty
    /// (nothing is recorded in that case).
    ///
    /// A provider over the shared schema also stamps `seq` on the message as
    /// `consumed_by_function_id`: another DBOS SDK rewinding this workflow
    /// deletes the messages its discarded steps consumed by that column.
    ///
    /// An outcome already recorded at `(workflow_id, seq)` wins: another
    /// execution of this workflow took delivery at this position, or an
    /// earlier attempt committed. Nothing further is consumed and that output
    /// is returned, `Value::Null` for a recorded timeout. Serving it is exactly
    /// a replay: unlike a step body, a claim that lost to a rival's checkpoint
    /// is rolled back, so no side effect escapes and there is nothing to
    /// conflict over. A different step name recorded there is a divergent
    /// replay, [`Error::UnexpectedStep`](crate::Error::UnexpectedStep).
    async fn consume_notification(
        &self,
        workflow_id: &str,
        topic: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<Option<Value>>;

    /// Set (or overwrite) the value of event `key` on `workflow_id`. A
    /// workflow body sets through
    /// [`set_event_from_workflow`](Self::set_event_from_workflow), which
    /// checkpoints the step in the same transaction.
    async fn upsert_event(&self, workflow_id: &str, key: &str, value: Value) -> Result<()>;

    /// Set event `key` on `workflow_id` as step `(seq, step_name)` of
    /// `workflow_id`: the value and its checkpoint commit together or not at
    /// all. A position already recorded sets nothing, so an execution lagging
    /// behind another cannot put back a value a later position has already
    /// replaced; a different step name recorded there is
    /// [`Error::UnexpectedStep`](crate::Error::UnexpectedStep). The write
    /// itself follows [`upsert_event`](Self::upsert_event), and the checkpoint
    /// does not refresh the workflow's executor id. Default and override as
    /// for [`send_from_workflow`](Self::send_from_workflow).
    async fn set_event_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        key: &str,
        value: Value,
    ) -> Result<()> {
        if step_already_recorded(self, workflow_id, seq, step_name).await? {
            return Ok(());
        }
        self.upsert_event(workflow_id, key, value).await?;
        self.record_step_result(workflow_id, seq, step_name, Value::Null, None, None, None)
            .await
            .map(|_| ())
    }

    /// Read the current value of event `key` on `workflow_id`, if set.
    async fn get_event_value(&self, workflow_id: &str, key: &str) -> Result<Option<Value>>;

    /// List workflows matching `filter`, newest- or oldest-first per
    /// `filter.sort_desc`.
    async fn list_workflows(&self, filter: &ListFilter) -> Result<Vec<WorkflowStatus>>;

    /// Count workflows grouped per `query` (one [`WorkflowAggregate`] per
    /// non-empty group). The engine validates that the query groups by at least
    /// one dimension before calling this.
    async fn get_workflow_aggregates(
        &self,
        query: &WorkflowAggregateQuery,
    ) -> Result<Vec<WorkflowAggregate>>;

    /// Aggregate step (`operation_outputs`) rows grouped per `query`, selecting
    /// count and/or max duration. The engine validates that the query groups by
    /// at least one dimension and selects at least one aggregate before calling.
    async fn get_step_aggregates(&self, query: &StepAggregateQuery) -> Result<Vec<StepAggregate>>;

    /// Set a workflow `CANCELLED`, stamp `completed_at`, and clear its queue
    /// assignment / dedup. `SUCCESS`, `ERROR` and already `CANCELLED` rows are
    /// skipped; parked workflows may be cancelled. A running workflow stops
    /// cooperatively at its next step.
    async fn cancel_workflow(&self, id: &str) -> Result<()>;

    /// Resume a `CANCELLED` (or otherwise non-terminal) workflow by returning it
    /// to `PENDING`, resetting `recovery_attempts` and clearing deadline / dedup
    /// / started / completed. Returns `true` if a row was actually transitioned
    /// (i.e. it existed and was not already `SUCCESS`/`ERROR`). The caller
    /// re-dispatches it.
    async fn resume_workflow(&self, id: &str) -> Result<bool>;

    /// Route an existing row to a queue: set it `ENQUEUED` on `queue`, clearing
    /// the owning executor and start time so a dispatcher claims it fresh. Used
    /// to re-execute a resumed workflow on a running engine without
    /// re-running it locally. A no-op if the id is gone.
    async fn enqueue_existing(&self, id: &str, queue: &str) -> Result<()>;

    /// Cancel many workflows in one round-trip. Each existing id other than
    /// `SUCCESS`, `ERROR` or `CANCELLED` is set `CANCELLED`, with the same effect
    /// as [`cancel_workflow`](Self::cancel_workflow). Missing, completed or
    /// already-cancelled ids are skipped (no error). An empty slice is a no-op.
    async fn cancel_workflows(&self, ids: &[String]) -> Result<()>;

    /// Cancel workflows, optionally including their transitive descendants.
    /// `SUCCESS`, `ERROR` and `CANCELLED` rows keep their recorded outcomes;
    /// traversal still follows their children, including children whose root
    /// row has been deleted. Missing rows themselves are skipped; empty input
    /// is a no-op. A parked workflow may be cancelled.
    ///
    /// Built-in providers collect descendants and update them in one SQL
    /// statement or under one memory lock. This compatibility default discovers
    /// descendants through reads before calling `cancel_workflows`; custom
    /// providers may override it to provide an atomic snapshot/update.
    async fn cancel_workflows_with_options(
        &self,
        ids: &[String],
        options: CancelOptions,
    ) -> Result<()> {
        if !options.cancel_children || ids.is_empty() {
            return self.cancel_workflows(ids).await;
        }
        let mut targets: std::collections::HashSet<String> = ids.iter().cloned().collect();
        let mut frontier: Vec<String> = targets.iter().cloned().collect();
        while !frontier.is_empty() {
            let children = self
                .list_workflows(&ListFilter {
                    parent_workflow_ids: frontier,
                    load_input: false,
                    load_output: false,
                    ..Default::default()
                })
                .await?;
            frontier = children
                .into_iter()
                .filter_map(|row| targets.insert(row.id.clone()).then_some(row.id))
                .collect();
        }
        self.cancel_workflows(&targets.into_iter().collect::<Vec<_>>())
            .await
    }

    /// Resume many workflows in one round-trip. Each existing id that is not
    /// `SUCCESS`/`ERROR` returns to `PENDING` (same effect as
    /// [`resume_workflow`](Self::resume_workflow)). Returns the ids actually
    /// transitioned, so the caller can re-dispatch exactly those. An empty slice
    /// returns an empty vec.
    async fn resume_workflows(&self, ids: &[String]) -> Result<Vec<String>>;

    /// Delete workflows and their step / event / stream rows, regardless of
    /// state. When `delete_children`, every descendant by
    /// `parent_workflow_id` (transitively) is deleted too. A missing id has no
    /// run to delete, and any steps left behind under it are removed. An empty
    /// slice is a no-op. A step write in flight for a deleted run is waited
    /// for and deleted with it.
    async fn delete_workflows(&self, ids: &[String], delete_children: bool) -> Result<()>;

    /// The `completed_at` (epoch ms) of the `threshold`-th newest **completed**
    /// workflow, or `None` when fewer than `threshold` of them exist.
    ///
    /// This is the row-count half of the retention bound: "keep the newest N"
    /// means "collect everything that finished before this instant". Ordering is
    /// by `completed_at`, so a workflow created long ago but finished recently
    /// counts among the newest — in-flight rows have no `completed_at` and are
    /// not counted at all.
    ///
    /// `threshold` is expected to be positive; the only caller
    /// (`resolve_gc_cutoff`) rejects anything else before getting here, and this
    /// default returns `None` rather than underflowing if it ever changes.
    ///
    /// The SQL backends override this with a single
    /// `ORDER BY completed_at DESC ... LIMIT 1 OFFSET n-1`, served by the
    /// partial index on `completed_at`. **A provider backed by a real database
    /// should do the same.** The default below cannot: `ListFilter` orders only
    /// by `created_at`, so the limit is not pushable and it must rank every
    /// terminal row client-side. That is fine for an in-memory store and costs a
    /// full scan on anything larger.
    async fn nth_newest_completed_at(&self, threshold: i64) -> Result<Option<i64>> {
        if threshold <= 0 {
            return Ok(None);
        }
        let mut completed: Vec<i64> = self
            .list_workflows(&ListFilter {
                // Excludes in-flight rows in the backend rather than below, so
                // an unfinished backlog costs nothing to rank.
                status: vec![
                    STATUS_SUCCESS.to_string(),
                    STATUS_ERROR.to_string(),
                    STATUS_CANCELLED.to_string(),
                    STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED.to_string(),
                ],
                load_input: false,
                load_output: false,
                ..Default::default()
            })
            .await?
            .into_iter()
            .filter_map(|w| w.completed_at_ms)
            .collect();
        let Some(idx) = (threshold as usize).checked_sub(1) else {
            return Ok(None);
        };
        if idx >= completed.len() {
            return Ok(None);
        }
        // Only the element at `idx` needs to be in its final position, so this
        // partitions in O(n) instead of fully sorting. Descending, so `idx` is
        // the Nth newest.
        let (_, nth, _) = completed.select_nth_unstable_by(idx, |a, b| b.cmp(a));
        Ok(Some(*nth))
    }

    /// Garbage-collect workflow history: delete every workflow that **finished**
    /// strictly before a cutoff, along with its step / event / stream rows.
    /// Returns how many workflows were deleted.
    ///
    /// The cutoff is the more restrictive (newer) of the two bounds, matching
    /// the other DBOS SDKs:
    ///
    /// - `cutoff_epoch_ms` — an absolute epoch-milliseconds threshold;
    /// - `rows_threshold` — keep (at most) the newest N completed workflows: the
    ///   `completed_at` of the Nth-newest becomes the cutoff. Must be positive.
    ///
    /// With both `None` the call is a no-op returning `0`. In-flight work is
    /// never collected: a `PENDING`/`ENQUEUED`/`DELAYED` row has no
    /// `completed_at`, so no cutoff can select it.
    ///
    /// Collection is keyed on `completed_at`, not `created_at`: a workflow
    /// created long ago that finished yesterday has only one day of history to
    /// retain, which is what an operator means by "keep 90 days". `completed_at`
    /// is set on every terminal transition and cleared on resume, so a resumed
    /// workflow correctly stops being collectable.
    ///
    /// Deletion happens in bounded batches (10,000 rows at a time), so a
    /// first sweep over a large backlog is many short transactions instead of
    /// one long one — a long-running delete would pin the MVCC horizon and
    /// bloat the hottest table in the system. The default implementation
    /// composes [`list_workflows`](Self::list_workflows) and
    /// [`delete_workflows`](Self::delete_workflows); the SQL backends override
    /// it with a direct batched `DELETE`.
    async fn garbage_collect(
        &self,
        cutoff_epoch_ms: Option<i64>,
        rows_threshold: Option<i64>,
    ) -> Result<u64> {
        let Some(cutoff) = resolve_gc_cutoff(self, cutoff_epoch_ms, rows_threshold).await? else {
            return Ok(0);
        };
        let filter = ListFilter {
            status: vec![
                STATUS_SUCCESS.to_string(),
                STATUS_ERROR.to_string(),
                STATUS_CANCELLED.to_string(),
                STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED.to_string(),
            ],
            // The delete bound is *strictly* before the cutoff; the filter's
            // bound is inclusive, so step one millisecond back. A workflow that
            // has not completed has no `completed_at`, which this bound excludes
            // on every backend — so in-flight work is spared by the bound itself,
            // and the status list above is belt-and-braces.
            completed_before_ms: Some(cutoff - 1),
            limit: Some(GC_BATCH),
            load_input: false,
            load_output: false,
            ..Default::default()
        };
        let mut total = 0u64;
        loop {
            let ids: Vec<String> = self
                .list_workflows(&filter)
                .await?
                .into_iter()
                .map(|w| w.id)
                .collect();
            let batch = ids.len() as u64;
            self.delete_workflows(&ids, false).await?;
            total += batch;
            if batch < GC_BATCH as u64 {
                return Ok(total);
            }
        }
    }

    /// Reschedule a `DELAYED` workflow: set its `delay_until` to
    /// `delay_until_ms`. Only affects a row currently in `DELAYED` (a queue
    /// dispatcher promotes it to `ENQUEUED` once due); anything else is a no-op.
    /// Returns whether a row was updated.
    async fn set_workflow_delay(&self, id: &str, delay_until_ms: i64) -> Result<bool>;

    /// **Replace** the custom attributes attached to workflow `id` (`None` or
    /// an empty map clears them) and bump `updated_at`. Errors with
    /// [`Error::NonExistentWorkflow`](crate::Error::NonExistentWorkflow) if
    /// the workflow does not exist.
    async fn set_workflow_attributes(
        &self,
        id: &str,
        attributes: Option<&Map<String, Value>>,
    ) -> Result<()>;

    /// Replace the attributes of workflow `id` as step `(seq, step_name)` of
    /// `workflow_id`: the replacement and its checkpoint commit together or
    /// not at all. A position already recorded replaces nothing; a different
    /// step name recorded there is
    /// [`Error::UnexpectedStep`](crate::Error::UnexpectedStep). The
    /// replacement itself follows
    /// [`set_workflow_attributes`](Self::set_workflow_attributes), so a
    /// missing `id` fails and leaves no checkpoint; the checkpoint does not
    /// refresh the workflow's executor id. Default and override as for
    /// [`send_from_workflow`](Self::send_from_workflow).
    async fn set_workflow_attributes_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        id: &str,
        attributes: Option<&Map<String, Value>>,
    ) -> Result<()> {
        if step_already_recorded(self, workflow_id, seq, step_name).await? {
            return Ok(());
        }
        self.set_workflow_attributes(id, attributes).await?;
        self.record_step_result(workflow_id, seq, step_name, Value::Null, None, None, None)
            .await
            .map(|_| ())
    }

    /// Make `call` as step `(seq, step_name)` of `workflow_id` and return what
    /// the step recorded: the change and its checkpoint commit together or
    /// not at all, so a recovery never makes the change twice. A position
    /// already recorded changes nothing and returns its record; a different
    /// step name recorded there is
    /// [`Error::UnexpectedStep`](crate::Error::UnexpectedStep). The
    /// checkpoint does not refresh the workflow's executor id.
    ///
    /// The default composes the non-transactional primitives: a crash between
    /// the change and its checkpoint repeats the change on recovery. That is
    /// harmless for every call but a fork, which the default recognises by
    /// the fork it left behind. The built-in providers override it with one
    /// transaction.
    async fn manage_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        call: &ManagementCall,
    ) -> Result<Value> {
        if let Some(recorded) = recorded_step(self, workflow_id, seq, step_name).await? {
            return recorded.into_value_result();
        }
        let output = match call {
            ManagementCall::Cancel { ids, options } => {
                self.cancel_workflows_with_options(ids, *options).await?;
                Value::Null
            }
            ManagementCall::Resume { ids, queue } => {
                for id in self.resume_workflows(ids).await? {
                    self.enqueue_existing(&id, queue).await?;
                }
                let existing: Vec<String> = self
                    .list_workflows(&ListFilter {
                        workflow_ids: ids.clone(),
                        load_input: false,
                        load_output: false,
                        ..Default::default()
                    })
                    .await?
                    .into_iter()
                    .map(|row| row.id)
                    .collect();
                ManagementCall::found(ids, &existing)
            }
            ManagementCall::Fork { params, timeout_ms } => {
                if let Err(error) = self.fork_workflow_with_timeout(params, *timeout_ms).await {
                    // An attempt that forked and did not get to record it.
                    let left = self.get_workflow_status(&params.new_id).await?;
                    if left.and_then(|row| row.forked_from).as_ref() != Some(&params.original_id) {
                        return Err(error);
                    }
                }
                Value::String(params.new_id.clone())
            }
            ManagementCall::Delete {
                ids,
                delete_children,
            } => {
                self.delete_workflows(ids, *delete_children).await?;
                Value::Null
            }
            ManagementCall::SetDelay { id, delay_until_ms } => {
                Value::Bool(self.set_workflow_delay(id, *delay_until_ms).await?)
            }
        };
        self.record_step_result(workflow_id, seq, step_name, output, None, None, None)
            .await?
            .into_value_result()
    }

    /// Create `params.new_id` as a fork of `params.original_id`: a fresh
    /// `ENQUEUED` workflow on `params.queue_name` with the same
    /// name/input/auth/class/config/app-id, `forked_from = original_id`, and the
    /// original's step checkpoints with `seq < start_step` copied in so
    /// execution resumes from that step. Marks the original `was_forked_from`.
    /// Errors if the original does not exist, and with
    /// [`ErrorCode::WorkflowTargetConflict`](crate::ErrorCode::WorkflowTargetConflict)
    /// if `params.new_id` is already a workflow, which is left as it is.
    async fn fork_workflow(&self, params: &ForkParams) -> Result<()>;

    /// Fork with an independent execution timeout, armed when dequeued.
    /// `None` disables the timeout; zero expires immediately. The source's
    /// timeout and deadline are never inherited. Negative values are invalid.
    /// The compatibility default delegates untimed forks to the original
    /// method and rejects timed forks until a custom provider implements this.
    async fn fork_workflow_with_timeout(
        &self,
        params: &ForkParams,
        timeout_ms: Option<i64>,
    ) -> Result<()> {
        if timeout_ms.is_some() {
            return Err(crate::Error::app(
                "this provider does not support fork timeouts",
            ));
        }
        self.fork_workflow(params).await
    }

    /// Atomically claim one `PENDING` workflow for a recovery sweep — or report
    /// that another process got there first.
    ///
    /// The claim is a compare-and-set against the row *as the sweep observed
    /// it*: it applies only while the row is still `PENDING`, still owned by
    /// [`expected_executor`](RecoveryClaimRequest::expected_executor), and still
    /// at [`expected_attempts`](RecoveryClaimRequest::expected_attempts). Any
    /// change to those fields makes the predicate miss, returning
    /// [`RecoveryClaim::Lost`]. With a stopped old execution and no concurrent
    /// counter reset, only one claimant can dispatch that generation. A lost
    /// reply can leave a successful claim without a runner, so Lost does not
    /// establish that another process is executing it.
    ///
    /// One caveat: a resume *resets* the attempt counter, so a cancel-then-
    /// resume can reconstruct the exact triple a sweep observed before either
    /// happened, and a claim that stayed in flight across both would land on
    /// the resumed run. Stop in-flight recovery claims before resetting the
    /// counter. Terminal-write and checkpoint conflict checks preserve recorded
    /// outcomes but cannot undo effects already performed by a duplicate body.
    ///
    /// A successful claim increments `recovery_attempts` and, depending on the
    /// request, either re-stamps `executor_id` with the claimant
    /// ([`RecoveryClaim::Claimed`] — the caller re-runs the workflow), or
    /// releases the row back to its queue as `ENQUEUED`
    /// ([`RecoveryClaim::Requeued`] — the queue's own atomic
    /// `ENQUEUED → PENDING` claim admits exactly one runner). A claim that
    /// would push the attempt count past
    /// [`max_attempts`](RecoveryClaimRequest::max_attempts) instead parks the
    /// row in `MAX_RECOVERY_ATTEMPTS_EXCEEDED` ([`RecoveryClaim::Parked`]),
    /// stamping `completed_at` and clearing the start time: a parked run is
    /// finished as far as retention and the completion filters go.
    ///
    /// A provider on the DBOS schema also moves `workflow_status.owner_xid`,
    /// the token the other DBOS SDKs fence their writes on, wherever a run
    /// leaves its execution: cleared by cancel, resume,
    /// [`enqueue_existing`](Self::enqueue_existing), a parking or re-enqueueing
    /// claim and [`set_workflow_status`](Self::set_workflow_status) to anything
    /// but `PENDING`; replaced by a claim that keeps the run and by
    /// [`dequeue_workflows`](Self::dequeue_workflows). The built-in SQL
    /// providers also write the token of the execution a claim is made for,
    /// and refuse a step or outcome write that execution makes once the row
    /// holds another. They learn which execution is calling from task-local
    /// state, so a provider that wraps one of them must poll the inner call
    /// on the calling task: moved to another task, a claim writes a token no
    /// execution holds and the run never completes.
    async fn claim_for_recovery(&self, req: &RecoveryClaimRequest<'_>) -> Result<RecoveryClaim>;

    /// Create or adopt a child and checkpoint its canonical ID at the parent's
    /// position. Built-in providers commit the deduplication decision, child
    /// insert, and parent checkpoint atomically. A position that already holds
    /// a child checkpoint replays as [`ChildInsert::Replayed`], even after the
    /// child's deduplication slot was released or its row removed by retention.
    ///
    /// `return_existing` adopts an active matching queue/deduplication target.
    /// A different name, class, or configured instance is rejected.
    /// [`ChildInsert::Resolved`] identifies the insert winner, which alone may
    /// dispatch inline.
    /// `Some` means the checkpoint committed atomically. `None` means unsupported
    /// and MUST leave storage untouched: the engine falls back to its existing
    /// deterministic-ID insert, dispatch, then checkpoint sequence. Implementations
    /// must return an error rather than `None` when `return_existing` is true.
    ///
    /// Custom providers retain the deterministic-ID path by default, but must
    /// override this method to support atomic `return_existing`. The default
    /// refuses that mode before any writes with a recoverable interruption.
    async fn insert_child_workflow(
        &self,
        _child: WorkflowStatus,
        _parent_id: &str,
        _seq: i32,
        return_existing: bool,
    ) -> Result<Option<ChildInsert>> {
        if return_existing {
            return Err(crate::execution::recovery_error(Error::app(
                "provider must implement atomic child deduplication",
            )));
        }
        Ok(None)
    }

    /// Idempotently record that `parent_id`'s step `seq` started child workflow
    /// `child_id`. Stored as an `operation_outputs` checkpoint carrying the child
    /// id, so a replay of the parent re-attaches to the same child instead of
    /// starting a new one. A second record for the same `(parent_id, seq)` is a
    /// no-op.
    /// This legacy path records no start time for the child; the built-in
    /// providers' atomic insert does.
    async fn record_child_workflow(
        &self,
        parent_id: &str,
        seq: i32,
        name: &str,
        child_id: &str,
    ) -> Result<()>;

    /// Return `(child_id, recorded_name)` for the child workflow `parent_id`
    /// started at step `seq`, if one was recorded by
    /// [`record_child_workflow`](Self::record_child_workflow). The recorded
    /// name lets the replayer detect a non-deterministic parent (a different
    /// child recorded at this position than the one now being started).
    async fn check_child_workflow(
        &self,
        parent_id: &str,
        seq: i32,
    ) -> Result<Option<(String, String)>>;

    /// List a workflow's recorded operations (its `operation_outputs` rows) as
    /// [`StepInfo`], ordered by `step_id`. Outputs are decoded per each row's
    /// recorded serialization format. Returns an empty list for an unknown
    /// workflow or one that has run no steps.
    async fn get_workflow_steps(&self, workflow_id: &str) -> Result<Vec<StepInfo>>;

    /// List a window of recorded operations, optionally without outputs.
    /// Built-in providers apply pagination before loading rows and skip output
    /// decoding when disabled. The compatibility default for custom providers
    /// loads all steps using the original method, then applies these options.
    async fn get_workflow_steps_with_options(
        &self,
        workflow_id: &str,
        options: StepListOptions,
    ) -> Result<Vec<StepInfo>> {
        let steps = self.get_workflow_steps(workflow_id).await?;
        let offset = usize::try_from(options.offset.unwrap_or(0).max(0)).unwrap_or(usize::MAX);
        let limit = options
            .limit
            .filter(|n| *n >= 0)
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(usize::MAX);
        Ok(steps
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|mut step| {
                if !options.load_output {
                    step.output = None;
                }
                step
            })
            .collect())
    }

    /// The `function_name` recorded at `(workflow_id, seq)`, if a row exists.
    /// Used by the patch system to tell a marker from a pre-patch step.
    async fn get_step_name(&self, workflow_id: &str, seq: i32) -> Result<Option<String>>;

    /// Idempotently record a name-only marker row at `(workflow_id, seq)` (no
    /// output) — the checkpoint the patch system writes so a replay observes the
    /// same patch decision. A second record for the same key is a no-op.
    async fn record_patch(&self, workflow_id: &str, seq: i32, name: &str) -> Result<()>;

    /// Append one entry to the append-only stream `(workflow_id, key)` at the
    /// next offset (`MAX(offset) + 1`, starting at 0), stamped with the producing
    /// step's `function_id`. `value` is the user value to encode and store;
    /// `None` writes the close sentinel instead, which seals the stream. Errors
    /// if the stream is already closed. The destination workflow's existence is
    /// enforced by the streams foreign key. A workflow body writes through
    /// [`write_stream_from_workflow`](Self::write_stream_from_workflow), which
    /// checkpoints the step in the same transaction; a step body writes
    /// through this method directly.
    async fn write_stream(
        &self,
        workflow_id: &str,
        key: &str,
        value: Option<Value>,
        function_id: i32,
    ) -> Result<()>;

    /// Append to (or, with `None`, close) stream `(workflow_id, key)` as step
    /// `(seq, step_name)` of `workflow_id`: the entry and its checkpoint commit
    /// together or not at all. A position already recorded appends nothing, so
    /// a second execution closing an already closed stream converges instead
    /// of failing; a different step name recorded there is
    /// [`Error::UnexpectedStep`](crate::Error::UnexpectedStep). The entry itself
    /// follows [`write_stream`](Self::write_stream). Default and override as
    /// for [`send_from_workflow`](Self::send_from_workflow).
    async fn write_stream_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        key: &str,
        value: Option<Value>,
    ) -> Result<()> {
        if step_already_recorded(self, workflow_id, seq, step_name).await? {
            return Ok(());
        }
        self.write_stream(workflow_id, key, value, seq).await?;
        self.record_step_result(workflow_id, seq, step_name, Value::Null, None, None, None)
            .await
            .map(|_| ())
    }

    /// Read stream `(workflow_id, key)` entries with `offset >= from_offset` in
    /// order, decoding each per its stored serialization. Returns the decoded
    /// values and whether the close sentinel was reached (the sentinel itself is
    /// not included). Reading never blocks — the caller polls.
    async fn read_stream(
        &self,
        workflow_id: &str,
        key: &str,
        from_offset: i32,
    ) -> Result<(Vec<Value>, bool)>;

    /// All `(key, value)` events set on a workflow (`set_event`), decoded per
    /// their stored serialization, ordered by key. For observability/control
    /// planes that surface a workflow's events.
    async fn list_workflow_events(&self, workflow_id: &str) -> Result<Vec<(String, Value)>>;

    /// All notifications sent to a workflow (its `send`/`recv` mailbox), oldest
    /// first, with each message decoded. Includes already-consumed entries.
    async fn list_workflow_notifications(&self, workflow_id: &str)
        -> Result<Vec<NotificationInfo>>;

    /// All of a workflow's streams, grouped by key and ordered by write offset,
    /// with values decoded and the close sentinel excluded.
    async fn list_workflow_streams(&self, workflow_id: &str) -> Result<Vec<(String, Vec<Value>)>>;

    /// Insert a schedule row. The `schedule_name` is unique, so creating one that
    /// already exists is a unique violation, including when a durable object's
    /// schedule holds the name and [`list_schedules`](Self::list_schedules)
    /// does not show it.
    async fn create_schedule(&self, schedule: &WorkflowSchedule) -> Result<()>;

    /// Atomically update the supplied definition fields without changing runtime
    /// state. Errors for a missing schedule, including for an empty update.
    /// Custom providers must override this to support in-place updates; the
    /// default returns an unsupported error without mutating the schedule.
    async fn update_schedule(&self, _name: &str, _update: &ScheduleUpdate) -> Result<()> {
        Err(Error::app(
            "this provider does not support schedule updates",
        ))
    }

    /// Atomically replace each named schedule (delete-by-name then insert) in a
    /// single transaction, so the whole batch is all-or-nothing: a failure on
    /// any entry leaves every prior entry — and any pre-existing rows the batch
    /// would have replaced — untouched. The caller validates the entries and
    /// mints a fresh `schedule_id` for each beforehand. A name held by a
    /// durable object's schedule fails the batch.
    async fn apply_schedules(&self, schedules: &[WorkflowSchedule]) -> Result<()>;

    /// All schedules matching `filter` (empty filter returns every schedule),
    /// ordered by `schedule_name`. A row another SDK put on a durable object
    /// (`object_name` set) is left out, and no schedule write by name matches
    /// one.
    async fn list_schedules(&self, filter: &ScheduleFilter) -> Result<Vec<WorkflowSchedule>>;

    /// Set a schedule's status. Returns whether a row matched.
    async fn set_schedule_status(&self, name: &str, status: ScheduleStatus) -> Result<bool>;

    /// Stamp `last_fired_at` (epoch ms) on a schedule. A no-op if it is gone.
    async fn set_schedule_last_fired(&self, name: &str, at_ms: i64) -> Result<()>;

    /// Delete a schedule by name. Returns whether a row was removed.
    async fn delete_schedule(&self, name: &str) -> Result<bool>;

    /// Register an application version, idempotently (no-op if `version_name`
    /// already exists). Stamps both timestamps with now.
    async fn create_application_version(&self, version_name: &str) -> Result<()>;

    /// All registered application versions, newest `version_timestamp` first.
    async fn list_application_versions(&self) -> Result<Vec<VersionInfo>>;

    /// The version with the most recent `version_timestamp`, or `None` if none
    /// are registered.
    async fn get_latest_application_version(&self) -> Result<Option<VersionInfo>>;

    /// Mark a version as latest by bumping its `version_timestamp` to now.
    /// Returns whether a row matched (no-op if the name is unknown).
    async fn set_latest_application_version(&self, version_name: &str) -> Result<bool>;

    /// Persist a queue's configuration into the `queues` table — the
    /// database-backed registry the conductor reads fleet-wide, distinct from the
    /// engine's in-process registry. Keyed by `name`: a first write inserts;
    /// a name collision does nothing unless `update_existing`, which overwrites
    /// the stored configuration. Called once per registered queue on `launch`.
    async fn upsert_queue(&self, queue: &crate::WorkflowQueue, update_existing: bool)
        -> Result<()>;

    /// Every queue persisted in the `queues` table, sorted by name — the
    /// database-backed (fleet-wide) counterpart to the engine's in-process
    /// `list_registered_queues`. Fields not stored in the table
    /// (`max_tasks_per_iteration`, `max_polling_interval`) come back at their
    /// defaults.
    async fn list_queues(&self) -> Result<Vec<crate::WorkflowQueue>>;

    /// Export a workflow and (when `export_children`) all of its transitive
    /// children into the portable [`ExportedWorkflow`] form. The root workflow is
    /// first in the returned list, followed by descendants discovered through
    /// `parent_workflow_id`. Errors if the root workflow does not exist.
    async fn export_workflow(
        &self,
        workflow_id: &str,
        export_children: bool,
    ) -> Result<Vec<ExportedWorkflow>>;

    /// Import previously [`export_workflow`](Self::export_workflow)ed workflows,
    /// re-inserting each one's `workflow_status` row and dependent rows. Atomic:
    /// either every workflow is imported or none is. A workflow whose id already
    /// exists is an error (import does not overwrite).
    async fn import_workflow(&self, workflows: &[ExportedWorkflow]) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::{
        check_target, decode_roles, drain_stream_from, encode_roles, StreamBackend, WorkflowStatus,
        STATUS_PENDING, STATUS_SUCCESS,
    };
    use crate::error::Result;
    use async_trait::async_trait;
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A backend that scripts the lost-value interleaving: the producer's final
    /// value is invisible on the first stream read but committed by the second,
    /// while the status is already terminal. With the drain-on-inactive fix the
    /// loop makes that second read pass; without it the value is dropped.
    struct ScriptedStream {
        reads: AtomicUsize,
    }

    #[async_trait]
    impl StreamBackend for ScriptedStream {
        async fn stream_entries(
            &self,
            _workflow_id: &str,
            _key: &str,
            _from_offset: i32,
        ) -> Result<(Vec<Value>, bool)> {
            if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
                // First read: the producer commits its final value in the window
                // between here and the status check below, so it is not visible.
                Ok((vec![], false))
            } else {
                // The post-inactive read pass drains the value the producer
                // committed just before completing. Still no close sentinel — the
                // producer finished without calling `close_stream`.
                Ok((vec![json!("final")], false))
            }
        }

        async fn producer_status(&self, _workflow_id: &str) -> Result<Option<String>> {
            // Terminal: every write the producer made is committed by now.
            Ok(Some(STATUS_SUCCESS.to_string()))
        }
    }

    #[tokio::test]
    async fn drain_stream_drains_value_committed_before_producer_inactive() {
        let source = ScriptedStream {
            reads: AtomicUsize::new(0),
        };
        let (values, closed): (Vec<String>, bool) =
            drain_stream_from(&source, "wf", "stream").await.unwrap();

        assert!(
            closed,
            "stream is reported closed once the producer is terminal"
        );
        assert_eq!(
            values,
            vec!["final".to_string()],
            "the value committed just before the producer went inactive must not be dropped",
        );
    }

    #[test]
    fn target_identity_normalizes_only_absent_fields() {
        for class in [None, Some("")] {
            for config in [None, Some("")] {
                let mut row = WorkflowStatus::new(
                    "id",
                    "name",
                    serde_json::json!(null),
                    STATUS_PENDING,
                    "",
                    "",
                );
                row.class_name = class.map(str::to_owned);
                row.config_name = config.map(str::to_owned);
                for requested_class in [None, Some("")] {
                    for requested_config in [None, Some("")] {
                        assert!(
                            check_target(&row, "name", requested_class, requested_config).is_ok()
                        );
                    }
                }
                assert!(check_target(&row, "other", None, None).is_err());
                assert!(check_target(&row, "name", Some("Orders"), None).is_err());
                assert!(check_target(&row, "name", None, Some("instance")).is_err());
                assert!(check_target(&row, "name", Some(" "), None).is_err());
            }
        }
    }

    #[test]
    fn roles_round_trip_as_json_array() {
        // Empty maps to NULL (no column value) and back to an empty list.
        assert_eq!(encode_roles(&[]), None);
        assert!(decode_roles(None).is_empty());

        // A populated list is stored as a JSON array string — the shared on-disk
        // shape other SDKs read — and decodes back unchanged.
        let roles = vec!["admin".to_string(), "user".to_string()];
        let stored = encode_roles(&roles).expect("non-empty roles encode to Some");
        assert_eq!(stored, r#"["admin","user"]"#);
        assert_eq!(decode_roles(Some(&stored)), roles);
    }

    #[test]
    fn decode_roles_tolerates_garbage() {
        // A malformed column never panics; it degrades to no roles.
        assert!(decode_roles(Some("not json")).is_empty());
    }
}
