use crate::error::{Error, Result};
use crate::provider::{
    col_bool, col_i64, col_str, decode_roles, dedup_or, encode_roles, group_stream_rows,
    holder_outcome, is_terminal, nonexistent_or, queue_partitions_sql, workflow_agg_selects,
    CancelOptions, ChangeWait, ChangeWatch, DebounceOutcome, DebounceRequest, DequeueRequest,
    ExportedWorkflow, ForkParams, ListFilter, ManagementCall, NotificationInfo, NotificationInsert,
    RecordedColumns, RecordedStep, RecoveryClaim, RecoveryClaimRequest, StateProvider,
    StepAggregate, StepAggregateQuery, StepInfo, StepListOptions, StepOutcome, VersionInfo,
    WorkflowAggregate, WorkflowAggregateQuery, WorkflowStatus, EXPORT_STATUS_BIGINT_COLS,
    EXPORT_STATUS_BOOL_COLS, EXPORT_STATUS_STR_COLS, NOTIFICATIONS_CHANNEL, STATUS_CANCELLED,
    STATUS_DELAYED, STATUS_ENQUEUED, STATUS_ERROR, STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED,
    STATUS_PENDING, STATUS_SUCCESS, STATUS_SUSPENDED, STEP_STATUS_EXPR, STREAM_CLOSED_SENTINEL,
    WORKFLOW_EVENTS_CHANNEL,
};
use crate::schedule::{
    object_schedule_conflict, ScheduleFilter, ScheduleStatus, ScheduleUpdate, WorkflowSchedule,
    ORDINARY_SCHEDULE,
};
use crate::serialize::{self, Serializer};
use crate::tx::{IsolationLevel, TransactionOptions, Tx, TxBody};
use crate::{RateLimiter, WorkflowQueue};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{json, Map, Value};
use sqlx::postgres::{PgListener, PgPool, PgPoolOptions, Postgres};
use sqlx::{Connection as _, Executor as _, QueryBuilder, Row};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Columns selected when materializing a [`WorkflowStatus`] from `workflow_status`,
/// after the three payload columns [`SystemTables::status_cols`] puts first.
/// `serialization` drives how `inputs`/`output` are decoded (see [`crate::Serializer`]).
const STATUS_COLS: &str = "workflow_uuid, name, status, executor_id, \
     application_version, queue_name, queue_partition_key, priority, deduplication_id, recovery_attempts, \
     parent_workflow_id, workflow_timeout_ms, workflow_deadline_epoch_ms, \
     started_at_epoch_ms, rate_limited, delay_until_epoch_ms, completed_at, forked_from, \
     authenticated_user, assumed_role, authenticated_roles, class_name, config_name, \
     serialization, created_at, updated_at, attributes, schedule_name, \
     debounce_deadline_epoch_ms, is_debounced";

/// Routes inbound `LISTEN`/`NOTIFY` notifications to the `recv`/`get_event`
/// waiters parked on the matching payload. Waiters subscribe by payload; the
/// listener task wakes them when a `NOTIFY` for that payload arrives.
#[derive(Default)]
struct NotifyHub {
    waiters: Mutex<HashMap<String, Vec<Arc<Notify>>>>,
}

/// An active subscription on one payload; deregisters on drop. Each
/// subscription owns its [`Notify`] and is woken with `notify_one`, which stores
/// a permit when nothing is awaiting yet: a signal that lands between taking
/// the subscription and awaiting it is kept rather than lost.
struct Subscription {
    hub: Arc<NotifyHub>,
    payload: String,
    notify: Arc<Notify>,
}

impl NotifyHub {
    /// Register interest in `payload`, returning a [`Subscription`] whose
    /// `notify` fires when the listener sees a matching `NOTIFY` (or a reconnect).
    fn subscribe(self: &Arc<Self>, payload: String) -> Subscription {
        let notify = Arc::new(Notify::new());
        self.waiters
            .lock()
            .unwrap()
            .entry(payload.clone())
            .or_default()
            .push(Arc::clone(&notify));
        Subscription {
            hub: Arc::clone(self),
            payload,
            notify,
        }
    }

    /// Wake everyone waiting on exactly `payload`.
    fn signal(&self, payload: &str) {
        if let Some(waiters) = self.waiters.lock().unwrap().get(payload) {
            for notify in waiters {
                notify.notify_one();
            }
        }
    }

    /// Wake every waiter — used after a listener reconnect, when a notification
    /// may have been missed and all waiters should re-check the database.
    fn signal_all(&self) {
        for notify in self.waiters.lock().unwrap().values().flatten() {
            notify.notify_one();
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        let mut waiters = self.hub.waiters.lock().unwrap();
        if let Some(entries) = waiters.get_mut(&self.payload) {
            entries.retain(|notify| !Arc::ptr_eq(notify, &self.notify));
            if entries.is_empty() {
                waiters.remove(&self.payload);
            }
        }
    }
}

/// The schema every DBOS SDK keeps its system tables in by default. Sharing it
/// means a Rust engine pointed at a Go/Python system database reads the same
/// tables they write.
const DEFAULT_SCHEMA: &str = "dbos";

/// The system schema's migrations, embedded at compile time.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations/postgres");

/// Pool size when the URL names none.
const DEFAULT_POOL_SIZE: u32 = 8;

/// Take `pool_max_conns`, the pool-size parameter the Go SDK's driver reads,
/// out of a connection URL: sqlx does not know it and would warn and drop it.
/// Other `pool_*` parameters are not applied, as in the Go SDK, which sets
/// them itself; build the pool and use [`PostgresProvider::from_pool`] to
/// control them.
fn take_pool_max_conns(database_url: &str) -> Result<(String, Option<u32>)> {
    const KEY: &str = "pool_max_conns";
    let Some((base, query)) = database_url.split_once('?') else {
        return Ok((database_url.to_owned(), None));
    };
    let mut size = None;
    let mut kept = Vec::new();
    for pair in query.split('&') {
        match pair.split_once('=') {
            Some((key, value)) if key == KEY => {
                // The LISTEN/NOTIFY listener holds one connection for the
                // provider's lifetime, so one alone would starve every query.
                size = Some(match value.parse::<u32>() {
                    Ok(n) if n >= 2 => n,
                    _ => {
                        return Err(Error::app(format!(
                            "invalid {KEY}={value:?} in the database URL: expected an \
                             integer of at least 2, one connection being held by the \
                             notification listener"
                        )))
                    }
                });
            }
            _ => kept.push(pair),
        }
    }
    let url = if kept.is_empty() {
        base.to_owned()
    } else {
        format!("{base}?{}", kept.join("&"))
    };
    Ok((url, size))
}

/// A schema name safe to interpolate into `CREATE SCHEMA` and `search_path`
/// without quoting games: `[A-Za-z_][A-Za-z0-9_]*`.
pub(crate) fn is_plain_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// PostgreSQL's reserved keywords (the fully-reserved set plus the
/// type/function-name set): none can appear unquoted where a schema name goes,
/// so a schema called `user` or `select` would sail through shape validation
/// and then fail `CREATE SCHEMA` at `init` with a bare syntax error that says
/// nothing about the cause. Checked only on the unquoted path
/// ([`connect_with_schema`](PostgresProvider::connect_with_schema)); quoted
/// identifiers may use any name. (List from the PostgreSQL keyword table; an
/// unlisted keyword still fails at `CREATE SCHEMA`, just less clearly.)
pub(crate) fn is_reserved_sql_keyword(s: &str) -> bool {
    const RESERVED: &[&str] = &[
        "all",
        "analyse",
        "analyze",
        "and",
        "any",
        "array",
        "as",
        "asc",
        "asymmetric",
        "authorization",
        "binary",
        "both",
        "case",
        "cast",
        "check",
        "collate",
        "collation",
        "column",
        "concurrently",
        "constraint",
        "create",
        "cross",
        "current_catalog",
        "current_date",
        "current_role",
        "current_schema",
        "current_time",
        "current_timestamp",
        "current_user",
        "default",
        "deferrable",
        "desc",
        "distinct",
        "do",
        "else",
        "end",
        "except",
        "false",
        "fetch",
        "for",
        "foreign",
        "freeze",
        "from",
        "full",
        "grant",
        "group",
        "having",
        "ilike",
        "in",
        "initially",
        "inner",
        "intersect",
        "into",
        "is",
        "isnull",
        "join",
        "lateral",
        "leading",
        "left",
        "like",
        "limit",
        "localtime",
        "localtimestamp",
        "natural",
        "not",
        "notnull",
        "null",
        "offset",
        "on",
        "only",
        "or",
        "order",
        "outer",
        "overlaps",
        "placing",
        "primary",
        "references",
        "returning",
        "right",
        "select",
        "session_user",
        "similar",
        "some",
        "symmetric",
        "table",
        "tablesample",
        "then",
        "to",
        "trailing",
        "true",
        "union",
        "unique",
        "user",
        "using",
        "variadic",
        "verbose",
        "when",
        "where",
        "window",
        "with",
    ];
    RESERVED
        .binary_search(&s.to_ascii_lowercase().as_str())
        .is_ok()
}

/// Schema-qualified system-table names, computed once at construction. Every
/// query names its table through these instead of relying on the connection's
/// `search_path` — mutable session state that SQL in a transactional step can
/// change out from under a pooled connection. An empty schema
/// ([`from_pool`](PostgresProvider::from_pool)) leaves the names unqualified:
/// the caller's pool decides where they resolve.
///
/// The schema is interpolated *unquoted*, deliberately: `CREATE SCHEMA` and
/// `search_path` see it unquoted too, so all three case-fold the same way.
struct SystemTables {
    workflow_status: String,
    operation_outputs: String,
    /// Run inputs, where the reference SDKs write them since shared migration 109.
    workflow_input: String,
    /// Run outcomes, likewise.
    workflow_output: String,
    notifications: String,
    workflow_events: String,
    workflow_events_history: String,
    streams: String,
    workflow_schedules: String,
    application_versions: String,
    queues: String,
    /// The shared migration ledger (`dbos_migrations`).
    dbos_migrations: String,
    /// sqlx's migration ledger from before durare kept the shared one.
    sqlx_migrations: String,
}

/// `table` as a query names it under `schema`; bare when the schema is empty.
fn qualified(schema: &str, table: &str) -> String {
    if schema.is_empty() {
        table.to_string()
    } else {
        format!("{schema}.{table}")
    }
}

impl SystemTables {
    fn new(schema: &str) -> Self {
        let name = |table: &str| qualified(schema, table);
        Self {
            workflow_status: name("workflow_status"),
            operation_outputs: name("operation_outputs"),
            workflow_input: name("workflow_input"),
            workflow_output: name("workflow_output"),
            notifications: name("notifications"),
            workflow_events: name("workflow_events"),
            workflow_events_history: name("workflow_events_history"),
            streams: name("streams"),
            workflow_schedules: name("workflow_schedules"),
            application_versions: name("application_versions"),
            queues: name("queues"),
            dbos_migrations: name(crate::migrate::LEDGER),
            sqlx_migrations: name(crate::migrate::LEGACY_LEDGER),
        }
    }

    /// A run's payload column: the row in the payload table when there is
    /// one, and the `workflow_status` column otherwise.
    fn payload_col(&self, table: &str, col: &str) -> String {
        format!(
            "COALESCE((SELECT p.{col} FROM {table} p WHERE p.workflow_uuid = {ws}.workflow_uuid), \
             {ws}.{col}) AS {col}",
            ws = self.workflow_status
        )
    }

    /// The columns [`row_to_status`] reads, for a statement whose target is
    /// `workflow_status` under its own name. A payload the caller does not
    /// want is selected as `NULL`, so it is never read.
    fn status_cols(&self, load_input: bool, load_output: bool) -> String {
        let null = |col: &str| format!("NULL AS {col}");
        let inputs = if load_input {
            self.payload_col(&self.workflow_input, "inputs")
        } else {
            null("inputs")
        };
        let output = if load_output {
            self.payload_col(&self.workflow_output, "output")
        } else {
            null("output")
        };
        let error = self.payload_col(&self.workflow_output, "error");
        format!("{inputs}, {output}, {error}, {STATUS_COLS}")
    }

    /// [`insert_step`] over this schema's tables.
    fn insert_step(&self, columns: &str, refresh: bool) -> String {
        insert_step(
            &self.workflow_status,
            &self.operation_outputs,
            columns,
            refresh,
        )
    }
}

/// A step insert into `columns` of `operation_outputs` for the run `$1`, which
/// must still exist in `workflow_status`; the values are `$1` onwards, one per
/// column. The run's row is locked against deletion until the insert commits,
/// as the foreign key did before migration 112 dropped it, so a delete either sees the
/// step or stops it. With `refresh`, an insert that lands also sets the run's
/// `executor_id` to the parameter after the values. The last parameter is the
/// token of the execution making the write, or NULL for a write no execution
/// makes: with a token, the insert lands only while the run's `owner_xid` is
/// that token. The row is read `FOR SHARE`: a hand-off's update of the token
/// waits for the insert to commit, or the insert sees the hand-off, while the
/// steps one workflow writes at once do not wait for each other. (The
/// reference SDKs take `FOR NO KEY UPDATE` here, which would queue them.)
/// Run the statement with [`land_step`], which supplies the token.
pub(crate) fn insert_step(
    workflow_status: &str,
    operation_outputs: &str,
    columns: &str,
    refresh: bool,
) -> String {
    let count = columns.split(',').count();
    let values: Vec<String> = (1..=count).map(|n| format!("${n}")).collect();
    let refresh = if refresh {
        format!(
            ", refresh AS (
                 UPDATE {workflow_status} SET executor_id = ${executor}
                 WHERE workflow_uuid = $1 AND EXISTS (SELECT 1 FROM ins)
                   AND executor_id IS DISTINCT FROM ${executor}
             )",
            executor = count + 1
        )
    } else {
        String::new()
    };
    let owner = count + 1 + usize::from(!refresh.is_empty());
    format!(
        "WITH run AS (
             SELECT (${owner}::text IS NULL OR owner_xid IS NOT DISTINCT FROM ${owner}) AS owned
             FROM {workflow_status} WHERE workflow_uuid = $1 FOR SHARE
         ),
         ins AS (
             INSERT INTO {operation_outputs} ({columns})
             SELECT {values} FROM run WHERE owned
             ON CONFLICT (workflow_uuid, function_id) DO NOTHING
             RETURNING 1
         ){refresh}
         SELECT (SELECT CASE WHEN NOT owned THEN {NOT_OWNER}
                             WHEN EXISTS (SELECT 1 FROM ins) THEN {LANDED}
                             ELSE {HELD} END
                 FROM run)",
        values = values.join(", "),
    )
}

/// How many times a transaction the database rolled back to break a deadlock
/// is attempted.
const DEADLOCK_ATTEMPTS: u32 = 5;

/// Run `transaction` again when the database rolled it back as a deadlock
/// victim. For a step that holds its own run's row and then changes other
/// runs' rows: two such steps, or one and a cancel of both rows, can take
/// them in opposite orders. Nothing of a rolled-back attempt remains, so it
/// is safe to make again.
async fn retry_deadlock<T, F, Fut>(mut transaction: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    for _ in 1..DEADLOCK_ATTEMPTS {
        match transaction().await {
            Err(error) if error.is_tx_conflict() => {}
            settled => return settled,
        }
    }
    transaction().await
}

/// What an [`insert_step`] statement reports besides NULL.
const LANDED: i32 = 1;
const HELD: i32 = 0;
const NOT_OWNER: i32 = -1;

/// Run an [`insert_step`] statement whose values are bound, as a write for
/// `workflow_id`, and report whether the insert landed; `false` means a row
/// already holds the position. This binds the statement's last parameter, the
/// token of the calling execution, so every step insert is fenced the same
/// way and none can leave it out. A run that no longer exists is
/// [`Error::NonExistentWorkflow`], and one the calling execution no longer
/// owns is [`Error::WorkflowConflict`].
pub(crate) async fn land_step<'q, 'e, E>(
    insert: sqlx::query::QueryScalar<'q, Postgres, Option<i32>, sqlx::postgres::PgArguments>,
    executor: E,
    workflow_id: &str,
) -> Result<bool>
where
    E: sqlx::PgExecutor<'e>,
{
    let owner = crate::execution::owner_of(workflow_id).map(|token| token.to_string());
    match insert.bind(owner).fetch_one(executor).await? {
        None => Err(Error::nonexistent_workflow(workflow_id)),
        Some(NOT_OWNER) => Err(Error::WorkflowConflict(workflow_id.to_owned())),
        Some(won) => Ok(won == LANDED),
    }
}

/// `timeout` as Postgres can hold it: whole milliseconds in an `int`, where
/// zero means no limit, so a shorter one is kept from becoming none.
fn whole_millis(timeout: Duration) -> Duration {
    if timeout.is_zero() {
        return timeout;
    }
    timeout.clamp(
        Duration::from_millis(1),
        Duration::from_millis(i32::MAX as u64),
    )
}

/// Opens a transaction whose second statement must see what committed while
/// the first waited on a row: the delete of runs (see
/// [`delete_dependents`](PostgresProvider::delete_dependents)) and the send
/// (see [`insert_notifications_on`](PostgresProvider::insert_notifications_on)).
/// A server defaulting to a stricter level would not give it that.
const READ_COMMITTED_BEGIN: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

/// The migrations that hold `LISTEN`/`NOTIFY` DDL, each with the text that DDL
/// starts at and runs to the end from: the triggers of 1, the two trigger
/// functions 20 alters. 39 is nothing else.
const LISTEN_NOTIFY_DDL: [(i64, Option<&str>); 3] = [
    (1, Some("-- LISTEN/NOTIFY triggers")),
    (20, Some("ALTER FUNCTION notifications_function()")),
    (39, None),
];
/// The default for [`PostgresProvider::observability_query_timeout`], the one
/// the Python SDK uses.
const OBSERVABILITY_QUERY_TIMEOUT: Duration = Duration::from_secs(30);
/// The default for [`PostgresProvider::migration_lock_timeout`].
const MIGRATION_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
/// How many times a migration rolled back by a lock timeout or a deadlock is
/// attempted, and the pause between attempts.
const MIGRATION_ATTEMPTS: u32 = 5;
const MIGRATION_RETRY_PAUSE: Duration = Duration::from_secs(1);

/// Postgres-backed [`StateProvider`], built on sqlx and the canonical DBOS
/// schema (`workflow_status` / `operation_outputs`).
pub struct PostgresProvider {
    pool: PgPool,
    /// System-tables schema this provider owns; created (if missing) and
    /// migrated on `init`. Empty for [`from_pool`](Self::from_pool), where the
    /// caller's pool controls the search path.
    schema: String,
    /// Format used when *encoding* stored values. Decoding always follows each
    /// row's recorded format, so this only sets what new rows are written as.
    serializer: Serializer,
    /// Wakes parked `recv`/`get_event` calls from the `LISTEN`/`NOTIFY` listener,
    /// and queues the events this process writes for the notifier to push.
    /// Note: the listener (started in `init`) holds one pool connection for its
    /// lifetime, so the app effectively has `max_connections - 1` available.
    notify_hub: Arc<NotifyHub>,
    /// Pushes the events this process writes to the other processes.
    notifier: Arc<EventNotifier>,
    /// Cancels the background listener and notifier tasks when the provider is
    /// dropped.
    listener_token: CancellationToken,
    /// This instance's identity; binds system data sources to it.
    identity: crate::provider::ProviderIdentity,
    /// Qualified system-table names (see [`SystemTables`]).
    tables: SystemTables,
    /// Ensures the listener task is spawned at most once (on the first `init`).
    listener_started: AtomicBool,
    /// Whether `init` verifies the schema instead of creating and migrating it.
    skip_migrations: bool,
    /// How long a migration waits for a table lock before the attempt is
    /// abandoned; zero waits without bound.
    migration_lock_timeout: Duration,
    /// How long a caller-facing listing may run; zero runs without bound.
    observability_query_timeout: Duration,
    /// Whether this provider creates the notification trigger and listens.
    listen_notify: bool,
    /// Whether the listener holds a connection that is listening right now.
    listening: Arc<AtomicBool>,
}

impl PostgresProvider {
    async fn insert_status_on(
        &self,
        connection: &mut sqlx::PgConnection,
        s: &WorkflowStatus,
        adopt: bool,
    ) -> Result<Option<(WorkflowStatus, bool)>> {
        let conflict = if adopt {
            "ON CONFLICT DO NOTHING"
        } else {
            "ON CONFLICT (workflow_uuid) DO NOTHING"
        };
        // Idempotent create: an existing id is left untouched.
        //
        // The token of this insert is the run's `creator_xid`, and its
        // `owner_xid` too when the run starts out `PENDING`: the execution the
        // caller starts for it then holds the token (docs/schema.md). A run
        // inserted on a queue has no owner until a dequeue claims it. Whether
        // this call created the row is the returned `created` flag.
        let created = sqlx::query(&format!(
            "INSERT INTO {workflow_status}
                 (workflow_uuid, name, inputs, status, executor_id, application_version,
                  queue_name, queue_partition_key, priority, deduplication_id, parent_workflow_id,
                  workflow_timeout_ms, workflow_deadline_epoch_ms, delay_until_epoch_ms,
                  authenticated_user, assumed_role, authenticated_roles, class_name, config_name,
                  serialization, created_at, updated_at, attributes, schedule_name,
                  debounce_deadline_epoch_ms, is_debounced, creator_xid, owner_xid)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
                     $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27,
                     CASE WHEN $4 = 'PENDING' THEN $27 END)
             {conflict}",
            workflow_status = self.tables.workflow_status
        ))
        .bind(&s.id)
        .bind(&s.name)
        .bind(serialize::encode_input(&self.serializer, &s.input)?)
        .bind(&s.status)
        .bind(&s.executor_id)
        .bind(s.app_version_opt())
        .bind(&s.queue_name)
        .bind(&s.queue_partition_key)
        .bind(s.priority)
        .bind(&s.dedup_id)
        .bind(&s.parent_workflow_id)
        .bind(s.timeout_ms)
        .bind(s.deadline_ms)
        .bind(s.delay_until_ms)
        .bind(&s.authenticated_user)
        .bind(&s.assumed_role)
        .bind(encode_roles(&s.authenticated_roles))
        .bind(&s.class_name)
        .bind(&s.config_name)
        .bind(self.serializer.name())
        .bind(s.created_at.timestamp_millis())
        .bind(s.updated_at.timestamp_millis())
        .bind(&s.attributes)
        .bind(&s.schedule_name)
        .bind(s.debounce_deadline_ms)
        .bind(s.is_debounced)
        .bind(&*crate::provider::claim_token())
        .execute(&mut *connection)
        .await
        .map_err(|e| dedup_or(e, s))?
        // `ON CONFLICT DO NOTHING`: 1 row iff this call created it.
        .rows_affected()
            == 1;

        let row = sqlx::query(&format!(
            "SELECT {cols} FROM {workflow_status} WHERE workflow_uuid = $1",
            cols = self.tables.status_cols(true, true),
            workflow_status = self.tables.workflow_status
        ))
        .bind(&s.id)
        .fetch_optional(&mut *connection)
        .await?;
        Ok(row.map(|row| (row_to_status(&self.serializer, &row), created)))
    }

    /// Connect to Postgres using a standard connection URL, e.g.
    /// `postgres://user:pass@localhost:5432/durare`.
    ///
    /// System tables live in the `dbos` schema — the same one every DBOS SDK
    /// defaults to, so a database shared with Go/Python workers just works. Use
    /// [`connect_with_schema`](Self::connect_with_schema) to isolate a tenant
    /// under a different schema.
    pub async fn connect(database_url: &str) -> Result<Self> {
        Self::connect_with_schema(database_url, DEFAULT_SCHEMA).await
    }

    /// Like [`connect`](Self::connect) but with an explicit system-tables
    /// `schema` — e.g. one schema per tenant sharing a database. The schema is
    /// created if missing and migrated independently on `init` (each schema has
    /// its own migration history). The name must be a plain identifier
    /// (`[A-Za-z_][A-Za-z0-9_]*`).
    ///
    /// Implementation: the provider's own queries name the schema explicitly
    /// (`<schema>.workflow_status`), so they cannot be redirected by anything
    /// that changes a pooled connection's `search_path`. Every pooled
    /// connection additionally starts with `search_path` set to the schema, so
    /// a transactional step's *user* SQL also resolves inside it by default.
    /// One caveat: `LISTEN`/`NOTIFY` channel names are shared database-wide,
    /// so tenants in one database may wake each other spuriously; wakeups are
    /// only hints (the state is always re-read), so this affects latency
    /// noise, not correctness.
    pub async fn connect_with_schema(database_url: &str, schema: &str) -> Result<Self> {
        if !is_plain_identifier(schema) {
            return Err(Error::app(format!(
                "invalid schema name {schema:?}: use letters, digits, and underscores, \
                 not starting with a digit"
            )));
        }
        if is_reserved_sql_keyword(schema) {
            return Err(Error::app(format!(
                "invalid schema name {schema:?}: a reserved SQL keyword cannot be used \
                 unquoted as a schema name"
            )));
        }
        use std::str::FromStr as _;
        let (database_url, max_connections) = take_pool_max_conns(database_url)?;
        let opts = sqlx::postgres::PgConnectOptions::from_str(&database_url)?
            .options([("search_path", schema)]);
        // One of these is held by the LISTEN/NOTIFY listener for its lifetime
        // (see `notify_hub`), leaving the rest for workflow/app queries.
        let max_connections = max_connections.unwrap_or(DEFAULT_POOL_SIZE);
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect_with(opts)
            .await?;
        tracing::info!(max_connections, schema, "opened the system database pool");
        let mut provider = Self::from_pool(pool);
        provider.schema = schema.to_string();
        provider.tables = SystemTables::new(schema);
        Ok(provider)
    }

    /// Like [`from_pool`](Self::from_pool), but with system tables under
    /// `schema` — created on `init` if missing, exactly as
    /// [`connect_with_schema`](Self::connect_with_schema) does. Every system
    /// query names the schema explicitly, so nothing that changes the pool's
    /// `search_path` can redirect them.
    ///
    /// One difference from `connect_with_schema`: the caller owns the pool, so
    /// its connections' `search_path` is left untouched — a transactional
    /// step's *user* SQL resolves unqualified names wherever the pool's own
    /// configuration says, not in `schema`.
    pub fn from_pool_with_schema(pool: PgPool, schema: &str) -> Result<Self> {
        if !is_plain_identifier(schema) {
            return Err(Error::app(format!(
                "invalid schema name {schema:?}: use letters, digits, and underscores, \
                 not starting with a digit"
            )));
        }
        if is_reserved_sql_keyword(schema) {
            return Err(Error::app(format!(
                "invalid schema name {schema:?}: a reserved SQL keyword cannot be used \
                 unquoted as a schema name"
            )));
        }
        let mut provider = Self::from_pool(pool);
        provider.schema = schema.to_string();
        provider.tables = SystemTables::new(schema);
        Ok(provider)
    }

    /// Build a provider from an existing pool (useful if your app already owns
    /// one). The pool's own configuration controls the search path, so system
    /// tables live wherever it resolves unqualified names (no schema is created
    /// on `init`). To pin the system tables to a schema instead, use
    /// [`from_pool_with_schema`](Self::from_pool_with_schema).
    pub fn from_pool(pool: PgPool) -> Self {
        let notify_hub = Arc::new(NotifyHub::default());
        Self {
            pool,
            schema: String::new(),
            serializer: Serializer::default(),
            notify_hub: Arc::clone(&notify_hub),
            notifier: Arc::new(EventNotifier::new(notify_hub)),
            listener_token: CancellationToken::new(),
            listener_started: AtomicBool::new(false),
            identity: crate::provider::ProviderIdentity::new(),
            tables: SystemTables::new(""),
            skip_migrations: false,
            migration_lock_timeout: MIGRATION_LOCK_TIMEOUT,
            observability_query_timeout: OBSERVABILITY_QUERY_TIMEOUT,
            listen_notify: true,
            listening: Arc::default(),
        }
    }

    /// The underlying connection pool (e.g. for application queries that should
    /// share the provider's connections and search path).
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// A [`PgDataSource`](crate::PgDataSource) over this provider's own pool,
    /// for application tables that live **in the system database**.
    ///
    /// Because the pool is known to be the system database's,
    /// [`transaction_on`](crate::DurableContext::transaction_on) takes a
    /// **single-commit fast path**: the body's writes and the step checkpoint
    /// commit in one transaction — the same guarantee as
    /// [`transaction`](crate::DurableContext::transaction), but the body gets
    /// the native `&mut sqlx::PgConnection` (full Postgres type support:
    /// `jsonb`, arrays, `uuid`, …) instead of the `Param`-limited [`Tx`]
    /// wrapper. No completion table is used or created.
    ///
    /// A **durare extension**.
    ///
    /// # Trust note
    ///
    /// The connection handed to a transaction body is unrestricted by design:
    /// it can address the system tables, because the application owns the
    /// database and the credential — not the SDK — is the real protection
    /// boundary (the same is true of [`Tx`], whose SQL text is equally
    /// unfiltered). What *is* guarded is the silent accident: a stray
    /// `COMMIT`/`ROLLBACK` in the body is detected and fails the step. Also
    /// note these connections start with `search_path` set to the system
    /// schema, so **unqualified** DDL in a body (`CREATE TABLE orders …`)
    /// lands in that schema next to the system tables — qualify your table
    /// names if you care where they live.
    ///
    /// [`Tx`]: crate::Tx
    pub fn system_datasource(&self) -> crate::PgDataSource {
        crate::PgDataSource::system(self.pool.clone(), self.identity.clone(), &self.schema)
    }

    /// Choose the format new values are encoded with. Use [`Serializer::Portable`]
    /// when this database is shared with DBOS workers in other languages.
    pub fn with_serializer(mut self, serializer: Serializer) -> Self {
        self.serializer = serializer;
        self
    }

    /// Verify the system schema on `init` instead of creating and migrating
    /// it, for a process whose database role may not change the schema.
    ///
    /// `init` then creates nothing: it reads the recorded schema version and
    /// fails if the schema is missing or older than this binary needs. A schema
    /// newer than this binary passes, as it does when migrating. Migrate out of
    /// band by calling `init` on a provider without this option, from a role
    /// that owns the schema, before the application processes start.
    ///
    /// A [`Client`](crate::Client) never calls `init`; a client-only process
    /// that wants this check calls it on the provider itself.
    pub fn skip_migrations(mut self) -> Self {
        self.skip_migrations = true;
        self
    }

    /// How long a migration waits for the system tables before giving up the
    /// attempt. Defaults to five seconds; `Duration::ZERO` waits without bound.
    ///
    /// A migration needs exclusive locks, which queue behind every open
    /// transaction that has touched a system table, while every later query
    /// on that table queues behind the migration. It takes all its locks
    /// before changing anything, and the timeout bounds the wait for each: the
    /// attempt is rolled back, which lets the queued queries through, and is
    /// made again a second later, five times in all before `init` fails. Once
    /// it holds the locks the migration runs to the end, however long its
    /// index builds take. The wait for another durare process that is itself
    /// migrating is not bounded by this.
    pub fn migration_lock_timeout(mut self, timeout: Duration) -> Self {
        self.migration_lock_timeout = whole_millis(timeout);
        self
    }

    /// Whether this provider uses `LISTEN`/`NOTIFY`. On by default; turn it off
    /// for a database or a pooler that does not support it.
    ///
    /// Off, the provider holds no listening connection and sends no
    /// notifications: waits for a message or an event poll the database
    /// instead. A schema it creates gets no notification trigger, and it leaves
    /// one a peer created in place. The setting takes part in the migrations,
    /// so choose it before the database is first created and give every
    /// process the same one: a listening process on a schema without the
    /// trigger waits five seconds for a message, not 25 milliseconds.
    pub fn listen_notify(mut self, enabled: bool) -> Self {
        self.listen_notify = enabled;
        self
    }

    /// Start listening for notifications, so waits on this provider are woken
    /// as the row they wait for is written. `init` does this; call it on a
    /// provider that is never initialised, such as one behind a
    /// [`Client`](crate::Client), to have the client's `get_event` woken
    /// instead of polling. Holds one pooled connection for the provider's
    /// lifetime. Does nothing a second time, or with
    /// [`listen_notify`](Self::listen_notify) off. Must be called from within
    /// a Tokio runtime.
    ///
    /// Only worth doing against a database whose writers notify. A wait that
    /// believes it will be woken re-checks every five seconds, not every 25
    /// milliseconds, so against a schema created without the notification
    /// trigger, or writers running with `listen_notify` off, it is slower than
    /// polling.
    pub fn listen(&self) {
        // `Relaxed` suffices: this is purely a spawn-once guard. The tasks'
        // inputs are moved in via `spawn`, which carries its own
        // happens-before, so the flag publishes no other memory.
        if !self.listen_notify || self.listener_started.swap(true, Ordering::Relaxed) {
            return;
        }
        tokio::spawn(run_listener(
            self.pool.clone(),
            self.notify_hub.clone(),
            self.listener_token.clone(),
            self.listening.clone(),
        ));
        self.notifier.enable();
        tokio::spawn(
            Arc::clone(&self.notifier).run(self.pool.clone(), self.listener_token.clone()),
        );
    }

    /// The text of `migration` as this provider applies it, or `None` to
    /// record it without running it. With `listen_notify` off, the migrations
    /// that end in trigger DDL stop before it and 39, which is nothing else, is
    /// skipped, as the Python SDK does.
    fn migration_sql<'m>(&self, migration: &'m sqlx::migrate::Migration) -> Option<&'m str> {
        let sql: &str = &migration.sql;
        if self.listen_notify {
            return Some(sql);
        }
        match LISTEN_NOTIFY_DDL
            .iter()
            .find(|(version, _)| *version == migration.version)
        {
            Some((_, Some(marker))) => Some(sql.split_once(marker).map_or(sql, |(kept, _)| kept)),
            Some((_, None)) => None,
            None => Some(sql),
        }
    }

    /// How long a listing made through the engine or a client may run before
    /// the database cancels it with [`Error::QueryTimeout`]. Defaults to 30
    /// seconds; `Duration::ZERO` runs without bound.
    ///
    /// It covers the read-only calls that can scan a large history: workflow
    /// listings other than by id, a workflow's steps and events, and the
    /// aggregates, including the ones behind the engine's metrics. The limit
    /// counts time spent waiting for a lock as well as running. Writes are
    /// never capped, and neither are the same queries when the engine makes
    /// them for its own work.
    pub fn observability_query_timeout(mut self, timeout: Duration) -> Self {
        self.observability_query_timeout = whole_millis(timeout);
        self
    }

    /// Run a read-only query, under the observability timeout when it is made
    /// on a caller's behalf (see [`crate::provider::observing`]) and `capped`.
    /// The limit is `SET LOCAL` in the query's own transaction: a session-level
    /// setting would ride the pooled connection into unrelated queries, or
    /// leak through a transaction-pooling proxy.
    async fn read<T>(
        &self,
        capped: bool,
        query: impl AsyncFnOnce(&mut sqlx::PgConnection) -> sqlx::Result<T>,
    ) -> Result<T> {
        let timeout = self.observability_query_timeout;
        if !capped || timeout.is_zero() || !crate::provider::is_observing() {
            let mut conn = self.pool.acquire().await?;
            return Ok(query(&mut conn).await?);
        }
        // The limit rides the statement that opens the transaction: one
        // round trip for both.
        let begin = format!(
            "BEGIN; SET LOCAL statement_timeout = {}",
            timeout.as_millis()
        );
        let mut tx = self.pool.begin_with(begin).await?;
        let asked = std::time::Instant::now();
        match query(&mut tx).await {
            // query_canceled is how the statement timeout ends a query, and
            // how an operator's cancel does: only one that ran or waited the
            // limit out is the timeout.
            Err(sqlx::Error::Database(db))
                if db.code().as_deref() == Some("57014") && asked.elapsed() >= timeout =>
            {
                Err(Error::QueryTimeout(timeout))
            }
            read => Ok(read?),
        }
    }

    /// Warn if the database still holds workflows whose `application_version` is
    /// the legacy empty string.
    ///
    /// durare once persisted an unset version as `''`; it now writes NULL, and
    /// the dequeue gate matches only `= $n OR IS NULL` (as every other SDK's
    /// does). A leftover `''` row is therefore claimable by nobody and would sit
    /// `ENQUEUED` forever — silently, which is the exact failure this change
    /// exists to remove. Best-effort and never fatal: a warning is strictly
    /// better than the silence, and a failed count must not block startup.
    async fn warn_on_legacy_empty_app_version(&self) {
        let sql = format!(
            "SELECT count(*) FROM {workflow_status}
             WHERE application_version = '' AND status IN ($1, $2, $3)",
            workflow_status = self.tables.workflow_status
        );
        let stranded: std::result::Result<i64, sqlx::Error> = sqlx::query_scalar(&sql)
            .bind(STATUS_ENQUEUED)
            .bind(STATUS_PENDING)
            .bind(STATUS_DELAYED)
            .fetch_one(&self.pool)
            .await;
        if let Ok(n) = stranded {
            if n > 0 {
                tracing::warn!(
                    workflows = n,
                    "found {n} unfinished workflow(s) with the legacy \
                     `application_version = ''`. durare now stores an unset version \
                     as NULL, and no executor — durare's or any other SDK's — will \
                     claim an `''` row. Back them off with: \
                     UPDATE {table} SET application_version = NULL \
                     WHERE application_version = '';",
                    n = n,
                    table = self.tables.workflow_status,
                );
            }
        }
    }

    /// Make sure the system-tables schema exists before migrating into it.
    /// `from_pool` leaves `schema` empty and skips this: the caller's pool
    /// decides where names resolve.
    async fn create_schema(&self) -> Result<()> {
        if self.schema.is_empty() {
            return Ok(());
        }
        match sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS {}", self.schema))
            .execute(&self.pool)
            .await
        {
            Ok(_) => Ok(()),
            // `IF NOT EXISTS` is not race-safe: two concurrent creators can
            // both pass the existence check, and the loser fails on the
            // catalog's unique constraint (23505) or `duplicate_schema`
            // (42P06). Either way the schema exists now.
            Err(sqlx::Error::Database(db))
                if matches!(db.code().as_deref(), Some("23505") | Some("42P06")) =>
            {
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Bring the system schema to the version this binary embeds, recording it
    /// in the shared `dbos_migrations` ledger (see [`crate::migrate`]). The
    /// migrations' DDL is unqualified and lands where the connection's
    /// `search_path` points, so that is pinned on the one connection that runs
    /// them.
    async fn run_migrations(&self) -> Result<()> {
        let mut conn = self.pool.acquire().await?;
        if !self.schema.is_empty() {
            sqlx::query(&format!("SET search_path TO {}", self.schema))
                .execute(&mut *conn)
                .await?;
        }
        let latest = crate::migrate::latest(&MIGRATOR);
        // The common case, a database already at this version, costs one read.
        if self
            .ledger_version(&mut conn)
            .await?
            .is_some_and(|version| version >= latest)
        {
            return Ok(());
        }
        // An attempt that could not take the table locks in time, or lost a
        // deadlock to a live writer, rolled back before it changed anything:
        // make it again.
        let timed_out = |e: &Error| {
            // lock_not_available
            matches!(e, Error::Db(sqlx::Error::Database(db)) if db.code().as_deref() == Some("55P03"))
        };
        for attempt in 1..MIGRATION_ATTEMPTS {
            match self.migrate_once(&mut conn, latest).await {
                Ok(()) => return Ok(()),
                Err(e) if timed_out(&e) || e.is_tx_conflict() => {
                    tracing::warn!(
                        attempt,
                        error = %e,
                        "system schema migration was rolled back; trying again"
                    );
                    tokio::time::sleep(MIGRATION_RETRY_PAUSE).await;
                }
                Err(e) => return Err(e),
            }
        }
        self.migrate_once(&mut conn, latest).await.map_err(|e| {
            if !timed_out(&e) {
                return e;
            }
            Error::app_source(
                format!(
                    "system schema migration could not lock the system tables within {:?} \
                     in {MIGRATION_ATTEMPTS} attempts: another transaction is holding one \
                     open. End that transaction and start again, or raise \
                     `migration_lock_timeout`",
                    self.migration_lock_timeout
                ),
                e,
            )
        })
    }

    /// One attempt at applying every pending migration: one transaction under
    /// an advisory lock, so two durare processes starting together apply the
    /// pending set once, and no peer sees a migration half-applied.
    async fn migrate_once(&self, conn: &mut sqlx::PgConnection, latest: i64) -> Result<()> {
        let mut tx = conn.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(crate::migrate::lock_key(&self.schema))
            .execute(&mut *tx)
            .await?;
        // Set after the advisory lock, which another durare process may
        // rightly hold for as long as its own migrations take.
        sqlx::query("SELECT set_config('lock_timeout', $1, true)")
            .bind(self.migration_lock_timeout.as_millis().to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {ledger} (version BIGINT NOT NULL PRIMARY KEY)",
            ledger = self.tables.dbos_migrations
        ))
        .execute(&mut *tx)
        .await?;
        let recorded = self.ledger_version(&mut tx).await?;
        let applied = match recorded {
            Some(version) => version,
            None => {
                // A database durare migrated before it kept the shared ledger
                // records its version in sqlx's; adopt that once.
                let legacy = self.legacy_ledger_version(&mut tx).await?.unwrap_or(0);
                if legacy > 0 {
                    tracing::info!(
                        version = legacy,
                        "adopted the schema version from durare's legacy `_sqlx_migrations` ledger"
                    );
                }
                legacy
            }
        };
        if applied > latest {
            tracing::info!(applied, latest, "system schema is ahead of this binary");
        }
        if applied == 0 {
            // Tables without a ledger: a schema something else created and
            // left unrecorded. Migration 1 would fail on them less clearly.
            let occupied: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                .bind(&self.tables.workflow_status)
                .fetch_one(&mut *tx)
                .await?;
            if occupied {
                return Err(Error::app(crate::migrate::UNRECORDED_SCHEMA));
            }
        }
        if applied < latest {
            // Every lock the migrations need, taken before the first of them
            // runs: a timeout or a deadlock then costs nothing but the wait,
            // where one met halfway would throw away the indexes built so far.
            let existing: Vec<String> = sqlx::query_scalar(
                "SELECT t FROM unnest($1::text[]) WITH ORDINALITY AS u(t, n)
                 WHERE to_regclass(t) IS NOT NULL ORDER BY n",
            )
            .bind(&crate::migrate::SYSTEM_TABLES[..])
            .fetch_all(&mut *tx)
            .await?;
            if !existing.is_empty() {
                let lock = format!(
                    "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
                    existing.join(", ")
                );
                (&mut *tx).execute(lock.as_str()).await?;
            }
        }
        for migration in crate::migrate::pending(&MIGRATOR, applied) {
            if migration.no_tx {
                return Err(Error::app(format!(
                    "migration {} is marked no-transaction, which this runner does not support",
                    migration.version
                )));
            }
            if let Some(sql) = self.migration_sql(migration) {
                (&mut *tx).execute(sql).await?;
            }
            tracing::info!(
                version = migration.version,
                "applied system schema migration"
            );
        }
        let reached = applied.max(latest);
        if recorded != Some(reached) {
            self.record_schema_version(&mut tx, reached).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// The version the shared ledger records; `None` before it exists or has
    /// its row. Outside a transaction only, when the ledger may be missing: a
    /// failed statement would abort one.
    async fn ledger_version(&self, conn: &mut sqlx::PgConnection) -> Result<Option<i64>> {
        let read = sqlx::query_scalar(&format!(
            "SELECT version FROM {ledger} LIMIT 1",
            ledger = self.tables.dbos_migrations
        ))
        .fetch_optional(conn)
        .await;
        match read {
            Ok(version) => Ok(version),
            // undefined_table: no ledger yet.
            Err(sqlx::Error::Database(db)) if db.code().as_deref() == Some("42P01") => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The newest version durare's legacy sqlx ledger applied, if that table
    /// exists.
    async fn legacy_ledger_version(&self, conn: &mut sqlx::PgConnection) -> Result<Option<i64>> {
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(&self.tables.sqlx_migrations)
            .fetch_one(&mut *conn)
            .await?;
        if !exists {
            return Ok(None);
        }
        Ok(sqlx::query_scalar(&format!(
            "SELECT max(version) FROM {legacy} WHERE success",
            legacy = self.tables.sqlx_migrations
        ))
        .fetch_one(conn)
        .await?)
    }

    /// The schema version this database is at: the shared ledger, or the legacy
    /// one for a durare database no new binary has initialised yet.
    async fn recorded_schema_version(&self, conn: &mut sqlx::PgConnection) -> Result<Option<i64>> {
        match self.ledger_version(conn).await? {
            Some(version) => Ok(Some(version)),
            None => self.legacy_ledger_version(conn).await,
        }
    }

    /// Move the ledger's single row to `version`, creating it on first use, the
    /// way the other SDKs write it.
    async fn record_schema_version(
        &self,
        conn: &mut sqlx::PgConnection,
        version: i64,
    ) -> Result<()> {
        let updated = sqlx::query(&format!(
            "UPDATE {ledger} SET version = $1",
            ledger = self.tables.dbos_migrations
        ))
        .bind(version)
        .execute(&mut *conn)
        .await?
        .rows_affected();
        if updated == 0 {
            sqlx::query(&format!(
                "INSERT INTO {ledger} (version) VALUES ($1)",
                ledger = self.tables.dbos_migrations
            ))
            .bind(version)
            .execute(conn)
            .await?;
        }
        Ok(())
    }

    /// After a transactional checkpoint insert lost the `(workflow, seq)` race
    /// — the body's transaction has already been rolled back — classify the
    /// stored row. An identical write (same name, content, and start instant)
    /// is a replay or retry of this same logical write and converges (`Ok`). A
    /// different name is non-determinism
    /// ([`UnexpectedStep`](Error::UnexpectedStep)); anything else is a live
    /// rival execution ([`WorkflowConflict`](Error::WorkflowConflict)) — the
    /// caller must stop executing and adopt the recorded workflow outcome.
    async fn classify_lost_txn_checkpoint(
        &self,
        workflow_id: &str,
        seq: i32,
        name: &str,
        output_col: Option<&str>,
        error_col: Option<&str>,
        started_at_ms: i64,
    ) -> Result<()> {
        let row = sqlx::query(&format!(
            "SELECT function_name, output, error, started_at_epoch_ms
             FROM {operation_outputs}
             WHERE workflow_uuid = $1 AND function_id = $2",
            operation_outputs = self.tables.operation_outputs
        ))
        .bind(workflow_id)
        .bind(seq)
        .fetch_optional(&self.pool)
        .await?;
        // A vanished row (deleted between the losing insert and this read,
        // e.g. by garbage collection) still proves a rival existed.
        let Some(row) = row else {
            return Err(Error::WorkflowConflict(workflow_id.to_string()));
        };
        let stored_name: String = row.get("function_name");
        if stored_name != name {
            return Err(Error::unexpected_step(workflow_id, seq, name, stored_name));
        }
        let same_write = row.get::<Option<String>, _>("output").as_deref() == output_col
            && row.get::<Option<String>, _>("error").as_deref() == error_col
            && row.get::<Option<i64>, _>("started_at_epoch_ms") == Some(started_at_ms);
        if !same_write {
            return Err(Error::WorkflowConflict(workflow_id.to_string()));
        }
        Ok(())
    }

    /// Back off before the next attempt of the unbounded transaction-conflict
    /// retry loop, unless the workflow has been cancelled — in which case return
    /// [`Error::Cancelled`] so an operator can stop a transaction wedged on a
    /// conflict (the loop is otherwise unbounded, matching Go/Python). The backoff
    /// is exponential, capped at 1s. A failure to read the status (e.g. the
    /// database is momentarily unreachable) is treated as not-cancelled so a
    /// transient outage keeps being retried until it clears or the workflow is
    /// actually cancelled.
    async fn conflict_retry_wait(&self, workflow_id: &str, attempt: u32) -> Result<()> {
        let status: std::result::Result<Option<String>, _> = sqlx::query_scalar(&format!(
            "SELECT status FROM {workflow_status} WHERE workflow_uuid = $1",
            workflow_status = self.tables.workflow_status
        ))
        .bind(workflow_id)
        .fetch_optional(&self.pool)
        .await;
        if matches!(status, Ok(Some(s)) if s == STATUS_CANCELLED) {
            return Err(Error::Cancelled(workflow_id.to_string()));
        }
        let ms = (1u64 << attempt.min(10)).min(1000);
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        Ok(())
    }
}

impl Drop for PostgresProvider {
    fn drop(&mut self) {
        // Stop the background listener task (it holds a pooled connection).
        self.listener_token.cancel();
    }
}

/// Initial (and post-recovery) delay between failed listener (re)connect/recv
/// attempts; doubles up to [`LISTENER_BACKOFF_MAX`].
const LISTENER_BACKOFF_MIN: Duration = Duration::from_millis(100);
/// Ceiling on the listener reconnect backoff.
const LISTENER_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Background task: hold a dedicated connection `LISTEN`ing on the notification
/// and event channels, and wake the matching waiters as notifications arrive.
/// Reconnects on failure (waking all waiters to re-poll, in case one was missed),
/// and exits when `token` is cancelled (provider dropped).
async fn run_listener(
    pool: PgPool,
    hub: Arc<NotifyHub>,
    token: CancellationToken,
    listening: Arc<AtomicBool>,
) {
    let mut backoff = LISTENER_BACKOFF_MIN;
    loop {
        // Not listening until the connection below is: waits poll meanwhile.
        listening.store(false, Ordering::Relaxed);
        if token.is_cancelled() {
            return;
        }
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(e) => {
                tracing::debug!(error = %e, "notification listener: connect failed");
                if !sleep_or_cancel(backoff, &token).await {
                    return;
                }
                backoff = (backoff * 2).min(LISTENER_BACKOFF_MAX);
                continue;
            }
        };
        if let Err(e) = listener
            .listen_all([NOTIFICATIONS_CHANNEL, WORKFLOW_EVENTS_CHANNEL])
            .await
        {
            tracing::debug!(error = %e, "notification listener: LISTEN failed");
            if !sleep_or_cancel(backoff, &token).await {
                return;
            }
            backoff = (backoff * 2).min(LISTENER_BACKOFF_MAX);
            continue;
        }
        // Freshly (re)connected: a notification may have been missed while
        // disconnected, so nudge every waiter to re-check the database.
        listening.store(true, Ordering::Relaxed);
        hub.signal_all();

        loop {
            tokio::select! {
                _ = token.cancelled() => return,
                res = listener.try_recv() => match res {
                    // A notification: wake exactly the channel+payload's waiters.
                    // Receiving anything proves the link works, so relax the backoff.
                    Ok(Some(n)) => {
                        backoff = LISTENER_BACKOFF_MIN;
                        hub.signal(&hub_key(n.channel(), n.payload()));
                    }
                    // try_recv returns None when it had to reconnect; re-poll all.
                    Ok(None) => {
                        backoff = LISTENER_BACKOFF_MIN;
                        hub.signal_all();
                    }
                    // Hard error: back off before rebuilding so a recv that keeps
                    // failing while connect succeeds can't spin (matches Go's loop,
                    // which sleeps on a notification error rather than retrying hot).
                    Err(e) => {
                        tracing::debug!(error = %e, "notification listener: recv failed");
                        if !sleep_or_cancel(backoff, &token).await {
                            return;
                        }
                        backoff = (backoff * 2).min(LISTENER_BACKOFF_MAX);
                        break; // rebuild the listener
                    }
                }
            }
        }
    }
}

/// Hub key for one waiter: the channel and payload joined by a NUL (so a
/// notification payload never collides with an identical-looking event payload).
fn hub_key(channel: &str, payload: &str) -> String {
    format!("{channel}\u{0}{payload}")
}

/// How long a payload waits for company before it is pushed. A push per write
/// would be one notifying transaction per write, the cost the dropped trigger
/// had; ten milliseconds turns a burst of writes into one statement and bounds
/// the rate of notifying commits however fast the application writes. Go's
/// `DefaultNotificationCoalesceInterval` and Python's `notification_coalesce_sec`.
const NOTIFY_COALESCE_INTERVAL: Duration = Duration::from_millis(10);
/// Bounds the flush made after the provider is dropped, so a hung database
/// cannot keep the detached task and its pool clone alive indefinitely.
const NOTIFIER_FINAL_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
/// One statement per flush, however many payloads the batch holds: the SQL text
/// is the same for one payload and a thousand, and one round trip takes the
/// async-notify queue lock once. The statement every reference SDK runs.
const PUSH_BATCH: &str = "SELECT pg_notify($1, p) FROM unnest($2::text[]) AS p";

/// The writer's half of the events wake-up path: what this process wrote,
/// told to everyone else. Migration 44 dropped the trigger that notified from
/// inside the writing transaction, taking the async-notify queue lock before
/// every commit; pushing from here moves that lock off the write path and
/// lets a burst of writes cost one notifying statement. Nothing here is
/// load-bearing: every wait re-checks the database on its own interval, so
/// without a push the same values are delivered, later.
///
/// `send` needs nothing from this type: the notifications trigger stays, so a
/// message can be sent from a process with no notifier to flush it.
struct EventNotifier {
    hub: Arc<NotifyHub>,
    /// Whether payloads are queued for other processes at all: off until the
    /// flush loop runs, since nothing drains a queue no loop reads. The local
    /// wake is not gated on this.
    pushing: AtomicBool,
    /// Distinct payloads written since the last flush: repeated writes to one
    /// key within a window are one thing to look at, not one each.
    pending: Mutex<HashSet<String>>,
    /// Wakes the flush loop for the payload that opens a batch.
    woken: Notify,
}

impl EventNotifier {
    fn new(hub: Arc<NotifyHub>) -> Self {
        Self {
            hub,
            pushing: AtomicBool::new(false),
            pending: Mutex::default(),
            woken: Notify::new(),
        }
    }

    /// Start queueing payloads for the other processes; paired with spawning
    /// [`run`](Self::run), one without the other is a leak or a silence.
    fn enable(&self) {
        self.pushing.store(true, Ordering::Relaxed);
    }

    /// An event this process just wrote. Call it after the write commits: a
    /// waiter woken by this looks at the database, and one that looks before
    /// the row is visible finds nothing and waits out its interval. Local
    /// waiters are woken at once, with no round trip; the payload, the wire
    /// form every SDK's listener keys its waiters by, is queued for a push.
    fn signal(&self, workflow_id: &str, key: &str) {
        let wait = ChangeWait::Event { workflow_id, key };
        let payload = wait.payload();
        self.hub.signal(&hub_key(wait.channel(), &payload));
        if !self.pushing.load(Ordering::Relaxed) {
            return;
        }
        let opens_batch = {
            let mut pending = self.pending.lock().unwrap();
            pending.insert(payload);
            pending.len() == 1
        };
        // Only the payload that opens a batch wakes the loop; the rest ride
        // along on the flush it already scheduled.
        if opens_batch {
            self.woken.notify_one();
        }
    }

    /// Flush what has been signalled until `token` is cancelled, then once
    /// more, so a value written just before the provider went away still
    /// wakes readers elsewhere. Idle costs nothing: the loop sleeps until a
    /// payload opens a batch, then holds the coalescing window and flushes,
    /// which coalesces the same writes a periodic tick would, measured from
    /// the first write.
    async fn run(self: Arc<Self>, pool: PgPool, token: CancellationToken) {
        loop {
            tokio::select! {
                _ = token.cancelled() => break,
                _ = self.woken.notified() => {}
            }
            if !sleep_or_cancel(NOTIFY_COALESCE_INTERVAL, &token).await {
                break;
            }
            self.flush(&pool).await;
        }
        let _ = tokio::time::timeout(NOTIFIER_FINAL_FLUSH_TIMEOUT, self.flush(&pool)).await;
    }

    /// One notifying statement for everything queued since the last flush. A
    /// failure drops the batch rather than requeuing it: waiters elsewhere
    /// make progress on their database re-check, and a database that is down
    /// will not take a growing backlog later.
    async fn flush(&self, pool: &PgPool) {
        let payloads: Vec<String> = self.pending.lock().unwrap().drain().collect();
        if payloads.is_empty() {
            return;
        }
        if let Err(e) = sqlx::query(PUSH_BATCH)
            .bind(WORKFLOW_EVENTS_CHANNEL)
            .bind(&payloads)
            .execute(pool)
            .await
        {
            tracing::warn!(error = %e, count = payloads.len(), "failed to push event notifications");
        }
    }
}

#[cfg(test)]
mod notifier_tests {
    use super::*;

    /// A signal wakes a local waiter at once and, once pushing, queues one
    /// payload per distinct key for the flush; before that it queues nothing.
    #[tokio::test]
    async fn signal_wakes_locally_and_queues_once_pushing() {
        let hub = Arc::new(NotifyHub::default());
        let notifier = EventNotifier::new(Arc::clone(&hub));
        let waiter = hub.subscribe(hub_key(WORKFLOW_EVENTS_CHANNEL, "wf::key"));

        notifier.signal("wf", "key");
        tokio::time::timeout(Duration::from_secs(1), waiter.notify.notified())
            .await
            .expect("woken without a round trip");
        assert!(
            notifier.pending.lock().unwrap().is_empty(),
            "nothing drains yet"
        );

        notifier.enable();
        notifier.signal("wf", "key");
        notifier.signal("wf", "key");
        notifier.signal("wf", "other");
        let pending = notifier.pending.lock().unwrap();
        assert_eq!(pending.len(), 2, "one payload per distinct key");
        assert!(pending.contains("wf::key") && pending.contains("wf::other"));
    }
}

/// Sleep for `dur`, returning `false` if cancelled first.
async fn sleep_or_cancel(dur: Duration, token: &CancellationToken) -> bool {
    tokio::select! {
        _ = token.cancelled() => false,
        _ = tokio::time::sleep(dur) => true,
    }
}

/// Epoch-millis (as stored) → `DateTime<Utc>`.
fn ms_to_dt(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or_else(Utc::now)
}

/// Map a `workflow_status` row to a [`WorkflowStatus`], decoding `inputs` and
/// `output` per the row's recorded serialization format.
fn row_to_status(serializer: &Serializer, row: &sqlx::postgres::PgRow) -> WorkflowStatus {
    let fmt: Option<String> = row.try_get("serialization").ok().flatten();
    let fmt = fmt.as_deref();
    let inputs: Option<String> = row.try_get("inputs").ok().flatten();
    let output: Option<String> = row.try_get("output").ok().flatten();
    let stored_error: Option<String> = row.try_get("error").ok().flatten();
    let (error, error_info) = serialize::decode_error_opt(fmt, stored_error.as_deref());
    WorkflowStatus {
        id: row.get("workflow_uuid"),
        name: row
            .try_get::<Option<String>, _>("name")
            .ok()
            .flatten()
            .unwrap_or_default(),
        status: row
            .try_get::<Option<String>, _>("status")
            .ok()
            .flatten()
            .unwrap_or_default(),
        input: serialize::decode_input_opt(serializer, fmt, inputs.as_deref())
            .ok()
            .flatten()
            .unwrap_or(Value::Null),
        output: serialize::decode_opt(serializer, fmt, output.as_deref())
            .ok()
            .flatten(),
        error,
        error_info,
        // Nullable in the schema, and genuinely NULL on rows a foreign client
        // wrote: the shared `enqueue_workflow()` SQL function does not list
        // `executor_id` in its INSERT at all. Decoding it as a bare `String`
        // panics on those rows, so treat NULL as "unclaimed" instead.
        executor_id: row
            .try_get::<Option<String>, _>("executor_id")
            .ok()
            .flatten()
            .unwrap_or_default(),
        // NULL is the stored form of "unset" (see `WorkflowStatus::app_version_opt`),
        // and rows written by another SDK use it too.
        app_version: row
            .try_get::<Option<String>, _>("application_version")
            .ok()
            .flatten()
            .unwrap_or_default(),
        queue_name: row.try_get("queue_name").ok().flatten(),
        attributes: row.try_get("attributes").ok().flatten(),
        queue_partition_key: row.try_get("queue_partition_key").ok().flatten(),
        priority: row.get("priority"),
        dedup_id: row.try_get("deduplication_id").ok().flatten(),
        // `recovery_attempts BIGINT DEFAULT 0` is nullable, unlike the four
        // genuinely `NOT NULL` columns read with `get` above and below, so a
        // writer that omits it leaves SQL NULL and a plain `get` panics. Unset
        // means no recovery has been attempted: zero.
        recovery_attempts: row
            .try_get::<Option<i64>, _>("recovery_attempts")
            .ok()
            .flatten()
            .unwrap_or(0) as i32,
        parent_workflow_id: row.try_get("parent_workflow_id").ok().flatten(),
        timeout_ms: row.try_get("workflow_timeout_ms").ok().flatten(),
        deadline_ms: row.try_get("workflow_deadline_epoch_ms").ok().flatten(),
        started_at_ms: row.try_get("started_at_epoch_ms").ok().flatten(),
        rate_limited: row.get("rate_limited"),
        delay_until_ms: row.try_get("delay_until_epoch_ms").ok().flatten(),
        completed_at_ms: row.try_get("completed_at").ok().flatten(),
        forked_from: row.try_get("forked_from").ok().flatten(),
        authenticated_user: row.try_get("authenticated_user").ok().flatten(),
        assumed_role: row.try_get("assumed_role").ok().flatten(),
        authenticated_roles: decode_roles(
            row.try_get::<Option<String>, _>("authenticated_roles")
                .ok()
                .flatten()
                .as_deref(),
        ),
        class_name: row.try_get("class_name").ok().flatten(),
        config_name: row.try_get("config_name").ok().flatten(),
        schedule_name: row.try_get("schedule_name").ok().flatten(),
        debounce_deadline_ms: row.try_get("debounce_deadline_epoch_ms").ok().flatten(),
        is_debounced: row.try_get("is_debounced").unwrap_or(false),
        created_at: ms_to_dt(row.get("created_at")),
        updated_at: ms_to_dt(row.get("updated_at")),
    }
}

impl PostgresProvider {
    /// Delete what hangs off the deleted runs `ids` without a foreign key,
    /// their steps and payload rows, in the transaction that deleted their
    /// status rows. Events and streams cascade. The status rows go first and
    /// in a statement of their own: that delete waits out a step write holding
    /// a run's row, and this one, taking its snapshot afterwards as a
    /// `READ COMMITTED` statement does, then sees the step.
    async fn delete_dependents(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        ids: &[String],
    ) -> Result<()> {
        sqlx::query(&format!(
            "WITH steps AS (DELETE FROM {} WHERE workflow_uuid = ANY($1)),
                  inputs AS (DELETE FROM {} WHERE workflow_uuid = ANY($1))
             DELETE FROM {} WHERE workflow_uuid = ANY($1)",
            self.tables.operation_outputs, self.tables.workflow_input, self.tables.workflow_output
        ))
        .bind(ids)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// The outcome already recorded at `(workflow_id, seq)`, read on
    /// `executor`: what a `recv` there serves instead of consuming (a recorded
    /// timeout is `Value::Null`), and how a lost checkpoint is classified. A
    /// different step name at the position is a divergent replay.
    async fn recorded_output_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<Option<Value>> {
        let row: Option<RecordedColumns> = sqlx::query_as(&format!(
            "SELECT function_name, output, error, serialization FROM {operation_outputs}
                 WHERE workflow_uuid = $1 AND function_id = $2",
            operation_outputs = self.tables.operation_outputs
        ))
        .bind(workflow_id)
        .bind(seq)
        .fetch_optional(executor)
        .await?;
        let Some((stored_name, output, error, fmt)) = row else {
            return Ok(None);
        };
        if stored_name != step_name {
            return Err(Error::unexpected_step(
                workflow_id,
                seq,
                step_name,
                stored_name,
            ));
        }
        StepOutcome::from_columns(
            &self.serializer,
            fmt.as_deref(),
            output.as_deref(),
            error.as_deref(),
        )?
        .unwrap_or(StepOutcome::Output(Value::Null))
        .into_value_result()
        .map(Some)
    }
    /// Record `step_name` at `(workflow_id, seq)` on `executor` with the given
    /// encoded output, reporting whether this call wrote it; `false` means a
    /// rival already holds the position.
    async fn checkpoint_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        output: &str,
        serialization: Option<&str>,
    ) -> Result<bool> {
        let won = land_step(
            sqlx::query_scalar(&self.tables.insert_step(
                "workflow_uuid, function_id, function_name, output, serialization,
             completed_at_epoch_ms",
                false,
            ))
            .bind(workflow_id)
            .bind(seq)
            .bind(step_name)
            .bind(output)
            .bind(serialization)
            .bind(Utc::now().timestamp_millis()),
            executor,
            workflow_id,
        )
        .await?;
        Ok(won)
    }

    /// [`checkpoint_on`](Self::checkpoint_on) with a null output: the record a
    /// send or stream write leaves. It does not refresh the workflow's
    /// executor id.
    async fn checkpoint_null_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<bool> {
        let output = self.serializer.encode(&Value::Null)?;
        self.checkpoint_on(
            executor,
            workflow_id,
            seq,
            step_name,
            &output,
            Some(self.serializer.name()),
        )
        .await
    }

    /// Write step `(seq, step_name)` of `workflow_id`'s null checkpoint on
    /// `tx` before anything else, so the side effect the caller adds next
    /// commits with it or not at all. A position a rival already holds hands
    /// back `None`: the transaction is rolled back, the recorded name checked,
    /// and the caller has nothing left to do.
    async fn claim_step<'c>(
        &self,
        tx: sqlx::Transaction<'c, Postgres>,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<Option<sqlx::Transaction<'c, Postgres>>> {
        Ok(self
            .claim_step_or_recorded(tx, workflow_id, seq, step_name)
            .await?
            .ok())
    }

    /// [`claim_step`](Self::claim_step), handing back what the rival
    /// recorded when the position is already held.
    async fn claim_step_or_recorded<'c>(
        &self,
        mut tx: sqlx::Transaction<'c, Postgres>,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<std::result::Result<sqlx::Transaction<'c, Postgres>, Value>> {
        if self
            .checkpoint_null_on(&mut *tx, workflow_id, seq, step_name)
            .await?
        {
            return Ok(Ok(tx));
        }
        tx.rollback().await?;
        let recorded = self
            .recorded_output_on(&self.pool, workflow_id, seq, step_name)
            .await?;
        Ok(Err(recorded.unwrap_or(Value::Null)))
    }

    /// Serialize appends to `workflow_id`'s streams on its status row: the next
    /// offset is `MAX + 1`, and two writers computing it from one snapshot
    /// would collide on the primary key. `NO KEY` leaves the foreign-key
    /// checks of concurrent sends and checkpoints unblocked. A missing row is
    /// left for the append to report through its foreign key.
    async fn lock_streams_on(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_id: &str,
    ) -> Result<()> {
        let held: Option<Option<String>> = sqlx::query_scalar(&format!(
            "SELECT owner_xid FROM {workflow_status} WHERE workflow_uuid = $1 FOR NO KEY UPDATE",
            workflow_status = self.tables.workflow_status
        ))
        .bind(workflow_id)
        .fetch_optional(&mut *conn)
        .await?;
        crate::provider::still_owned(workflow_id, held)
    }

    /// [`StateProvider::insert_notifications`] in the transaction on `conn`,
    /// so a workflow send can share the one that checkpoints it. The messages
    /// go in first, and then every receiver another SDK parked on one of
    /// their topics is made due, for that SDK to re-enqueue. The order and
    /// the separate statements matter: a receiver parking while the insert
    /// waits on its row has committed by the time the wake takes its snapshot.
    async fn insert_notifications_on(
        &self,
        conn: &mut sqlx::PgConnection,
        rows: &[NotificationInsert],
    ) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        // Serialize up front (fallible), then build one multi-row INSERT — the
        // whole batch commits or fails together, and each keyed row's id is
        // `{key}::{destination}`, so a repeat conflicts and is dropped.
        let mut prepared = Vec::with_capacity(rows.len());
        for r in rows {
            let message_uuid = match &r.idempotency_key {
                Some(k) => format!("{k}::{}", r.destination_id),
                None => uuid::Uuid::new_v4().to_string(),
            };
            prepared.push((message_uuid, self.serializer.encode(&r.message)?));
        }
        let now = Utc::now().timestamp_millis();
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "INSERT INTO {notifications}
                 (message_uuid, destination_uuid, topic, message, serialization, created_at_epoch_ms) ",
            notifications = self.tables.notifications
        ));
        qb.push_values(rows.iter().zip(prepared), |mut b, (r, (uuid, encoded))| {
            b.push_bind(uuid)
                .push_bind(&r.destination_id)
                .push_bind(&r.topic)
                .push_bind(encoded)
                .push_bind(self.serializer.name())
                .push_bind(now);
        });
        qb.push(" ON CONFLICT (message_uuid) DO NOTHING");
        let mut dests: Vec<&str> = rows.iter().map(|r| r.destination_id.as_str()).collect();
        dests.sort_unstable();
        dests.dedup();
        qb.build()
            .execute(&mut *conn)
            .await
            .map_err(|e| nonexistent_or(e, &dests.join(", ")))?;
        // Destinations and topics are matched as two sets, so a batch can wake
        // a receiver for a topic only another destination was sent; it finds
        // no message and parks again. The status is tested in SET, as the
        // reference SDKs do: the row is then re-read when a park commits under
        // this statement, and the planner is kept off the suspended index.
        let topics: Vec<&str> = rows.iter().map(|r| r.topic.as_str()).collect();
        sqlx::query(&format!(
            "UPDATE {workflow_status}
             SET delay_until_epoch_ms =
                 CASE WHEN status = $3 THEN 0 ELSE delay_until_epoch_ms END
             WHERE workflow_uuid = ANY($1) AND suspend_key = ANY($2)",
            workflow_status = self.tables.workflow_status
        ))
        .bind(&dests)
        .bind(&topics)
        .bind(STATUS_SUSPENDED)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// [`StateProvider::write_stream`] on `conn`, so a workflow write can share
    /// the transaction that checkpoints it.
    async fn write_stream_on(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_id: &str,
        key: &str,
        value: Option<Value>,
        function_id: i32,
    ) -> Result<()> {
        // A closed entry stores the sentinel verbatim with no serialization;
        // user values are encoded and tagged with the serializer name.
        let (stored, ser): (String, Option<String>) = match value {
            Some(v) => (
                self.serializer.encode(&v)?,
                Some(self.serializer.name().to_string()),
            ),
            None => (STREAM_CLOSED_SENTINEL.to_string(), None),
        };

        let closed: Option<i32> = sqlx::query_scalar(&format!(
            "SELECT 1 FROM {streams} WHERE workflow_uuid = $1 AND key = $2 AND value = $3 LIMIT 1",
            streams = self.tables.streams
        ))
        .bind(workflow_id)
        .bind(key)
        .bind(STREAM_CLOSED_SENTINEL)
        .fetch_optional(&mut *conn)
        .await?;
        if closed.is_some() {
            return Err(crate::error::Error::app(format!(
                "stream `{key}` is already closed"
            )));
        }

        sqlx::query(&format!("INSERT INTO {streams} (workflow_uuid, key, value, \"offset\", function_id, serialization)
             SELECT $1, $2, $3, COALESCE(
                 (SELECT MAX(\"offset\") FROM {streams} WHERE workflow_uuid = $1 AND key = $2), -1
             ) + 1, $4, $5", streams = self.tables.streams),
        )
        .bind(workflow_id)
        .bind(key)
        .bind(&stored)
        .bind(function_id)
        .bind(&ser)
        .execute(&mut *conn)
        .await
        .map_err(|e| nonexistent_or(e, workflow_id))?;

        Ok(())
    }

    /// [`StateProvider::upsert_event`] on `executor`, so a workflow set can
    /// share the transaction that checkpoints it.
    async fn upsert_event_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        workflow_id: &str,
        key: &str,
        value: Value,
    ) -> Result<()> {
        sqlx::query(&format!(
            "INSERT INTO {workflow_events} (workflow_uuid, key, value, serialization)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (workflow_uuid, key)
             DO UPDATE SET value = EXCLUDED.value, serialization = EXCLUDED.serialization",
            workflow_events = self.tables.workflow_events
        ))
        .bind(workflow_id)
        .bind(key)
        .bind(self.serializer.encode(&value)?)
        .bind(self.serializer.name())
        .execute(executor)
        .await?;
        Ok(())
    }

    /// [`StateProvider::set_workflow_attributes`] on `executor`, so a workflow
    /// replacement can share the transaction that checkpoints it.
    async fn set_workflow_attributes_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        id: &str,
        attributes: Option<&serde_json::Map<String, Value>>,
    ) -> Result<()> {
        // Replace-not-merge; an empty map clears to NULL (the reference shape).
        let value = attributes
            .filter(|m| !m.is_empty())
            .map(|m| Value::Object(m.clone()));
        let res = sqlx::query(&format!(
            "UPDATE {workflow_status} SET attributes = $2, updated_at = $3
             WHERE workflow_uuid = $1",
            workflow_status = self.tables.workflow_status
        ))
        .bind(id)
        .bind(value)
        .bind(Utc::now().timestamp_millis())
        .execute(executor)
        .await?;
        if res.rows_affected() == 0 {
            return Err(Error::nonexistent_workflow(id));
        }
        Ok(())
    }
}

/// The writes a workflow can make to other workflows, on an executor the
/// caller chooses, so a workflow's call can share the transaction that
/// checkpoints it.
impl PostgresProvider {
    /// [`StateProvider::cancel_workflows_with_options`] on `executor`.
    async fn cancel_workflows_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        ids: &[String],
        options: CancelOptions,
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let targets = if options.cancel_children {
            format!(
                "WITH RECURSIVE targets AS (
                SELECT workflow_uuid FROM {table}
                    WHERE workflow_uuid = ANY($1) OR parent_workflow_id = ANY($1)
                UNION
                SELECT w.workflow_uuid FROM {table} w
                    JOIN targets t ON w.parent_workflow_id = t.workflow_uuid
            ) ",
                table = self.tables.workflow_status
            )
        } else {
            String::new()
        };
        let predicate = if options.cancel_children {
            "workflow_uuid IN (SELECT workflow_uuid FROM targets)"
        } else {
            "workflow_uuid = ANY($1)"
        };
        sqlx::query(&format!(
            "{targets}UPDATE {workflow_status}
             SET status = $2, completed_at = $3, started_at_epoch_ms = NULL,
                 queue_name = NULL, deduplication_id = NULL, owner_xid = NULL, updated_at = $3
             WHERE {predicate} AND status NOT IN ($4, $5, $6)",
            workflow_status = self.tables.workflow_status
        ))
        .bind(ids)
        .bind(STATUS_CANCELLED)
        .bind(Utc::now().timestamp_millis())
        .bind(STATUS_SUCCESS)
        .bind(STATUS_ERROR)
        .bind(STATUS_CANCELLED)
        .execute(executor)
        .await?;
        Ok(())
    }

    /// [`StateProvider::resume_workflows`] on `executor`.
    async fn resume_workflows_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        ids: &[String],
    ) -> Result<Vec<String>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let resumed: Vec<String> = sqlx::query_scalar(&format!(
            "UPDATE {workflow_status}
             SET status = $2, recovery_attempts = 0, workflow_deadline_epoch_ms = NULL,
                 deduplication_id = NULL, started_at_epoch_ms = NULL, completed_at = NULL,
                 owner_xid = NULL,
                 updated_at = $3
             WHERE workflow_uuid = ANY($1) AND status NOT IN ($4, $5)
             RETURNING workflow_uuid",
            workflow_status = self.tables.workflow_status
        ))
        .bind(ids)
        .bind(STATUS_PENDING)
        .bind(Utc::now().timestamp_millis())
        .bind(STATUS_SUCCESS)
        .bind(STATUS_ERROR)
        .fetch_all(executor)
        .await?;
        Ok(resumed)
    }

    /// [`StateProvider::enqueue_existing`] on `executor`.
    async fn enqueue_existing_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        id: &str,
        queue: &str,
    ) -> Result<()> {
        sqlx::query(&format!(
            "UPDATE {workflow_status}
             SET status = $2, queue_name = $3, executor_id = '', owner_xid = NULL,
                 started_at_epoch_ms = NULL, updated_at = $4
             WHERE workflow_uuid = $1",
            workflow_status = self.tables.workflow_status
        ))
        .bind(id)
        .bind(STATUS_ENQUEUED)
        .bind(queue)
        .bind(Utc::now().timestamp_millis())
        .execute(executor)
        .await?;
        Ok(())
    }

    /// [`StateProvider::set_workflow_delay`] on `executor`.
    async fn set_workflow_delay_on<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        executor: E,
        id: &str,
        delay_until_ms: i64,
    ) -> Result<bool> {
        let res = sqlx::query(&format!(
            "UPDATE {workflow_status} SET delay_until_epoch_ms = $2, updated_at = $3
             WHERE workflow_uuid = $1 AND status = $4",
            workflow_status = self.tables.workflow_status
        ))
        .bind(id)
        .bind(delay_until_ms)
        .bind(Utc::now().timestamp_millis())
        .bind(STATUS_DELAYED)
        .execute(executor)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// [`StateProvider::delete_workflows`] in the transaction `tx`.
    async fn delete_workflows_on(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        ids: &[String],
        delete_children: bool,
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let sql = if delete_children {
            format!(
                "WITH RECURSIVE targets AS (
                     SELECT workflow_uuid FROM {workflow_status} WHERE workflow_uuid = ANY($1)
                     UNION
                     SELECT w.workflow_uuid FROM {workflow_status} w
                       JOIN targets t ON w.parent_workflow_id = t.workflow_uuid
                 )
                 DELETE FROM {workflow_status}
                 WHERE workflow_uuid IN (SELECT workflow_uuid FROM targets)
                 RETURNING workflow_uuid",
                workflow_status = self.tables.workflow_status
            )
        } else {
            format!(
                "DELETE FROM {workflow_status} WHERE workflow_uuid = ANY($1)
                 RETURNING workflow_uuid",
                workflow_status = self.tables.workflow_status
            )
        };
        let mut gone: Vec<String> = sqlx::query_scalar(&sql)
            .bind(ids)
            .fetch_all(&mut **tx)
            .await?;
        // The ids asked for go too, so a run already gone leaves nothing.
        gone.extend_from_slice(ids);
        self.delete_dependents(tx, &gone).await
    }

    /// [`StateProvider::fork_workflow_with_timeout`] in the transaction `tx`.
    async fn fork_workflow_on(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        params: &ForkParams,
        timeout_ms: Option<i64>,
    ) -> Result<()> {
        if timeout_ms.is_some_and(|timeout| timeout < 0) {
            return Err(crate::error::Error::app("fork timeout cannot be negative"));
        }
        let original_id = params.original_id.as_str();
        let new_id = params.new_id.as_str();
        let start_step = params.start_step;
        let now = Utc::now().timestamp_millis();

        let inserted = sqlx::query(&format!(
            "INSERT INTO {workflow_status}
                 (workflow_uuid, status, name, inputs, serialization, executor_id,
                  application_version, application_id, forked_from, recovery_attempts,
                  authenticated_user, assumed_role, authenticated_roles,
                  class_name, config_name, queue_name, queue_partition_key,
                  attributes, created_at, updated_at, workflow_timeout_ms)
             SELECT $1, $2, name, {inputs}, serialization, '',
                    COALESCE($3, application_version), application_id, $4, 0,
                    authenticated_user, assumed_role, authenticated_roles,
                    class_name, config_name, $5, $6, attributes, $7, $7, $8
             FROM {workflow_status} WHERE workflow_uuid = $4
             ON CONFLICT (workflow_uuid) DO NOTHING",
            inputs = self
                .tables
                .payload_col(&self.tables.workflow_input, "inputs"),
            workflow_status = self.tables.workflow_status
        ))
        .bind(new_id)
        .bind(STATUS_ENQUEUED)
        // Same normalization as `WorkflowStatus::app_version_opt`: an explicitly
        // empty override means "unset" and must persist as NULL.
        .bind(params.app_version.as_deref().filter(|v| !v.is_empty()))
        .bind(original_id)
        .bind(&params.queue_name)
        .bind(params.partition_key.as_deref())
        .bind(now)
        .bind(timeout_ms)
        .execute(&mut **tx)
        .await?;
        if inserted.rows_affected() == 0 {
            // Either there was nothing to fork, or the id is taken.
            let taken: Option<i32> = sqlx::query_scalar(&format!(
                "SELECT 1 FROM {workflow_status} WHERE workflow_uuid = $1",
                workflow_status = self.tables.workflow_status
            ))
            .bind(new_id)
            .fetch_optional(&mut **tx)
            .await?;
            return Err(match taken {
                Some(_) => Error::workflow_target_conflict(new_id),
                None => Error::nonexistent_workflow(original_id),
            });
        }

        sqlx::query(&format!(
            "UPDATE {workflow_status} SET was_forked_from = TRUE WHERE workflow_uuid = $1",
            workflow_status = self.tables.workflow_status
        ))
        .bind(original_id)
        .execute(&mut **tx)
        .await?;

        if start_step > 0 {
            sqlx::query(&format!(
                "INSERT INTO {operation_outputs}
                     (workflow_uuid, function_id, function_name, output, error,
                      child_workflow_id, serialization)
                 SELECT $1, function_id, function_name, output, error,
                        child_workflow_id, serialization
                 FROM {operation_outputs} WHERE workflow_uuid = $2 AND function_id < $3",
                operation_outputs = self.tables.operation_outputs
            ))
            .bind(new_id)
            .bind(original_id)
            .bind(start_step)
            .execute(&mut **tx)
            .await?;
        }

        Ok(())
    }
}

#[async_trait]
impl StateProvider for PostgresProvider {
    fn provider_identity(&self) -> Option<&crate::provider::ProviderIdentity> {
        Some(&self.identity)
    }

    async fn ping(&self) -> Result<()> {
        // One round trip proves reachability and that the system schema is at
        // least the version this binary embeds; a database no new binary has
        // initialised yet is read from its legacy ledger instead.
        let mut conn = self.pool.acquire().await?;
        let recorded = self.recorded_schema_version(&mut conn).await?;
        crate::migrate::check_current(recorded, crate::migrate::latest(&MIGRATOR))
    }

    async fn reset(&self) -> Result<()> {
        // One statement list is one implicit transaction and one round trip.
        // The runs go first and take their dependents with them; small tables
        // are the case this serves, where DELETE beats TRUNCATE.
        let deletes: String = crate::migrate::SYSTEM_TABLES
            .iter()
            .map(|table| format!("DELETE FROM {};", qualified(&self.schema, table)))
            .collect();
        sqlx::raw_sql(&deletes).execute(&self.pool).await?;
        Ok(())
    }

    async fn init(&self) -> Result<()> {
        if self.skip_migrations {
            self.ping().await.map_err(crate::migrate::not_migrating)?;
        } else {
            self.create_schema().await?;
            // Apply what the shared ledger says is still pending; safe on every
            // startup, and it upgrades an existing database in place.
            self.run_migrations().await?;
        }
        self.warn_on_legacy_empty_app_version().await;
        // The listener powers `watch_change`; it runs only for a provider that
        // has been brought up, and is cancelled when the provider is dropped.
        self.listen();
        Ok(())
    }

    fn supports_listen_notify(&self) -> bool {
        // Only a connected listener wakes anything: without one the caller
        // must poll at the short interval.
        self.listening.load(Ordering::Relaxed)
    }

    fn serializer(&self) -> serialize::Serializer {
        self.serializer.clone()
    }

    fn watch_change(&self, wait: ChangeWait<'_>) -> ChangeWatch {
        let sub = self
            .notify_hub
            .subscribe(hub_key(wait.channel(), &wait.payload()));
        Box::pin(async move { sub.notify.notified().await })
    }

    async fn insert_workflow_status(&self, s: WorkflowStatus) -> Result<(WorkflowStatus, bool)> {
        let mut connection = self.pool.acquire().await?;
        self.insert_status_on(&mut connection, &s, false)
            .await?
            .ok_or_else(|| {
                crate::execution::recovery_error(Error::app("inserted workflow is missing"))
            })
    }

    async fn get_deduplicated_workflow(
        &self,
        queue_name: &str,
        dedup_id: &str,
    ) -> Result<Option<String>> {
        let row = sqlx::query(&format!(
            "SELECT workflow_uuid FROM {workflow_status} \
             WHERE queue_name = $1 AND deduplication_id = $2 LIMIT 1",
            workflow_status = self.tables.workflow_status
        ))
        .bind(queue_name)
        .bind(dedup_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| r.get("workflow_uuid")))
    }

    async fn get_workflow_status(&self, id: &str) -> Result<Option<WorkflowStatus>> {
        let row = sqlx::query(&format!(
            "SELECT {cols} FROM {workflow_status} WHERE workflow_uuid = $1",
            cols = self.tables.status_cols(true, true),
            workflow_status = self.tables.workflow_status
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| row_to_status(&self.serializer, &r)))
    }

    async fn set_workflow_status(
        &self,
        id: &str,
        status: &str,
        output: Option<&Value>,
        error: Option<&str>,
    ) -> Result<bool> {
        let output_str = output.map(|v| self.serializer.encode(v)).transpose()?;
        // The error column is stored verbatim: the engine has already encoded a
        // failed workflow's error (as the portable envelope when portable), since
        // only it sees the structured error type. Cancellation/timeout reasons
        // arrive here as the plain strings their call sites pass.
        let now = Utc::now().timestamp_millis();
        let terminal = is_terminal(status);
        let completed = terminal.then_some(now);
        // Terminal writes are guarded (see the trait doc): an outcome or a
        // recovery parking lands only on a PENDING row, and a cancellation
        // never overwrites a completed one. The guard is expressed as the set
        // of prior states the target status may transition from.
        let guard = match status {
            STATUS_SUCCESS | STATUS_ERROR | STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED => {
                " AND status = 'PENDING'"
            }
            STATUS_CANCELLED => " AND status NOT IN ('SUCCESS', 'ERROR', 'CANCELLED')",
            _ => "",
        };
        // Reaching a terminal state frees the queue-scoped deduplication slot so
        // the same deduplication id can be enqueued again.
        //
        // An outcome recorded here lives in the status columns. A payload row
        // an earlier execution by a peer left for the run would be read in
        // its place, so it goes in the same statement.
        let updated: i64 = sqlx::query_scalar(&format!(
            "WITH updated AS (
                 UPDATE {workflow_status}
                 SET status = $2,
                     output = COALESCE($3, output),
                     error  = COALESCE($4, error),
                     completed_at = COALESCE($5, completed_at),
                     deduplication_id = CASE WHEN $7 THEN NULL ELSE deduplication_id END,
                     owner_xid = CASE WHEN $2 = 'PENDING' THEN owner_xid ELSE NULL END,
                     updated_at = $6
                 WHERE workflow_uuid = $1{guard}
                   AND ($8::text IS NULL OR owner_xid = $8)
                 RETURNING workflow_uuid
             ),
             superseded AS (
                 DELETE FROM {workflow_output}
                 WHERE ($3::text IS NOT NULL OR $4::text IS NOT NULL)
                   AND workflow_uuid IN (SELECT workflow_uuid FROM updated)
             )
             SELECT count(*) FROM updated",
            workflow_output = self.tables.workflow_output,
            workflow_status = self.tables.workflow_status
        ))
        .bind(id)
        .bind(status)
        .bind(output_str)
        .bind(error)
        .bind(completed)
        .bind(now)
        .bind(terminal)
        // The execution writing its own outcome must still own the run.
        .bind(crate::execution::owner_of(id).as_deref())
        .fetch_one(&self.pool)
        .await?;
        Ok(updated > 0)
    }

    async fn get_step_result(&self, workflow_id: &str, seq: i32) -> Result<Option<RecordedStep>> {
        let row = sqlx::query(&format!(
            "SELECT function_name, output, error, serialization FROM {operation_outputs}
             WHERE workflow_uuid = $1 AND function_id = $2",
            operation_outputs = self.tables.operation_outputs
        ))
        .bind(workflow_id)
        .bind(seq)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some(r) => Ok(StepOutcome::from_columns(
                &self.serializer,
                r.get::<Option<String>, _>("serialization").as_deref(),
                r.get::<Option<String>, _>("output").as_deref(),
                r.get::<Option<String>, _>("error").as_deref(),
            )?
            .map(|outcome| RecordedStep {
                name: r.get::<String, _>("function_name"),
                outcome,
            })),
            None => Ok(None),
        }
    }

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
    ) -> Result<StepOutcome> {
        self.record_timed_step_result(
            workflow_id,
            seq,
            name,
            value,
            error,
            started_at_ms,
            None,
            executor_id,
        )
        .await
    }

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
        let completed_at_ms = completed_at_ms.unwrap_or_else(|| Utc::now().timestamp_millis());
        // A failure records its (already-encoded) error with a null output; a
        // success records the encoded output with a null error.
        let (output_col, error_col) = match error {
            Some(e) => (None, Some(e.to_string())),
            None => (Some(self.serializer.encode(&value)?), None),
        };
        // One round trip covers the whole common case: the checkpoint insert
        // and, for a caller that names its executor, the executor refresh,
        // since winning the checkpoint proves this executor is the one
        // actually running the workflow. The refresh is gated on the insert
        // through the CTE (a data-modifying CTE's RETURNING is visible to its
        // siblings even though the table change is not), grants no
        // exclusivity, and updates zero rows when the insert lost or the id
        // already matches.
        let sql = self.tables.insert_step(
            "workflow_uuid, function_id, function_name, output, error, serialization,
             started_at_epoch_ms, completed_at_epoch_ms",
            executor_id.is_some(),
        );
        let mut insert = sqlx::query_scalar(&sql)
            .bind(workflow_id)
            .bind(seq)
            .bind(name)
            .bind(&output_col)
            .bind(&error_col)
            .bind(self.serializer.name())
            .bind(started_at_ms)
            .bind(completed_at_ms);
        if let Some(executor) = executor_id {
            insert = insert.bind(executor);
        }
        let won = land_step(insert, &self.pool, workflow_id).await?;

        // Winning means the stored row is exactly this write — no read-back.
        if won {
            return Ok(StepOutcome::from_columns(
                &self.serializer,
                Some(self.serializer.name()),
                output_col.as_deref(),
                error_col.as_deref(),
            )?
            .unwrap_or(StepOutcome::Output(Value::Null)));
        }

        // Someone else's row is already at this position: read it to classify.
        // Identical content and start instant means a replay or a retry of
        // this same logical write — adopt it. Anything else is a live rival
        // execution (or a non-deterministic function, when the name differs).
        let row = sqlx::query(&format!(
            "SELECT function_name, output, error, serialization, started_at_epoch_ms
             FROM {operation_outputs}
             WHERE workflow_uuid = $1 AND function_id = $2",
            operation_outputs = self.tables.operation_outputs
        ))
        .bind(workflow_id)
        .bind(seq)
        .fetch_one(&self.pool)
        .await?;
        let stored_name: String = row.get("function_name");
        if stored_name != name {
            return Err(Error::unexpected_step(workflow_id, seq, name, stored_name));
        }
        let same_write = row.get::<Option<String>, _>("output") == output_col
            && row.get::<Option<String>, _>("error") == error_col
            && row.get::<Option<i64>, _>("started_at_epoch_ms") == started_at_ms;
        if !same_write {
            return Err(Error::WorkflowConflict(workflow_id.to_string()));
        }
        Ok(StepOutcome::from_columns(
            &self.serializer,
            row.get::<Option<String>, _>("serialization").as_deref(),
            row.get::<Option<String>, _>("output").as_deref(),
            row.get::<Option<String>, _>("error").as_deref(),
        )?
        .unwrap_or(StepOutcome::Output(Value::Null)))
    }

    async fn run_transaction_step(
        &self,
        workflow_id: &str,
        seq: i32,
        started_at_ms: i64,
        opts: &TransactionOptions,
        body: TxBody<'_>,
    ) -> Result<Value> {
        use crate::tx::TransactionAttempt;
        let name = opts.name.as_str();
        // Replay: a previously recorded outcome — a committed success or a durable
        // failure written by an earlier exhausted run — is returned immediately,
        // without running the body or re-evaluating the retry policy. This must
        // sit *ahead* of the retry loops: a recorded failure is terminal, not a
        // fresh error to be retried (otherwise a replay would spin the user-retry
        // loop, sleeping through its whole backoff, before returning it). The
        // `ON CONFLICT DO NOTHING` inserts below guard the write side; there is a
        // single writer per (workflow_id, seq).
        if let Some(r) = sqlx::query(&format!(
            "SELECT function_name, output, error, serialization FROM {operation_outputs}
             WHERE workflow_uuid = $1 AND function_id = $2",
            operation_outputs = self.tables.operation_outputs
        ))
        .bind(workflow_id)
        .bind(seq)
        .fetch_optional(&self.pool)
        .await?
        {
            let fmt: Option<String> = r.get("serialization");
            if let Some(so) = StepOutcome::from_columns(
                &self.serializer,
                fmt.as_deref(),
                r.get::<Option<String>, _>("output").as_deref(),
                r.get::<Option<String>, _>("error").as_deref(),
            )? {
                // A different operation recorded at this position means the
                // workflow is non-deterministic — replaying the stored outcome
                // would return the wrong step's result.
                let recorded: String = r.get("function_name");
                if recorded != name {
                    return Err(crate::error::Error::unexpected_step(
                        workflow_id,
                        seq,
                        name,
                        recorded,
                    ));
                }
                tracing::Span::current().record("dbos.step.replayed", true);
                return so.into_value_result();
            }
        }
        // OUTER loop: the user-facing retry policy for application errors. A body
        // error is retried up to `opts.max_retries` (gated by `retry_if`), the
        // whole body re-running on a fresh transaction. Conflicts are handled by
        // the inner loop and don't count against this budget.
        let mut user_attempt: u32 = 0;
        loop {
            let mut conflict_attempt: u32 = 0;
            // INNER loop: one committed success, or an application error surfaced
            // to the outer loop. A serialization/deadlock conflict or transient DB
            // error aborts the tx and retries on a fresh one — unbounded (until it
            // clears or the workflow is cancelled), matching Go/Python. Nothing is
            // recorded on a conflict.
            let body_err = 'conflict: loop {
                let outcome = async {
                    let mut tx = self.pool.begin().await?;
                    // `SET TRANSACTION` must come before any query in the tx.
                    if opts.isolation != IsolationLevel::ReadCommitted || opts.read_only {
                        let mut stmt = format!(
                            "SET TRANSACTION ISOLATION LEVEL {}",
                            opts.isolation.pg_sql()
                        );
                        if opts.read_only {
                            stmt.push_str(" READ ONLY");
                        }
                        sqlx::query(&stmt).execute(&mut *tx).await?;
                    }
                    // Run the user's body against this transaction. (Replay is
                    // handled up front, before the retry loops.)
                    let body_result = {
                        let mut h = Tx::postgres(&mut tx);
                        body(&mut h).await
                    };
                    match body_result {
                        // Success. A read-only body has nothing to make atomic
                        // with its checkpoint — Postgres would reject the
                        // in-transaction insert outright (25006). Commit the
                        // read (releasing its snapshot), then checkpoint
                        // ordinary-step-style: at-least-once is harmless for a
                        // pure read, and `record_step_result` classifies any
                        // rival row exactly like a plain step's.
                        Ok(value) if opts.read_only => {
                            tx.commit().await?;
                            let outcome = self
                                .record_step_result(
                                    workflow_id,
                                    seq,
                                    name,
                                    value,
                                    None,
                                    Some(started_at_ms),
                                    None,
                                )
                                .await?;
                            outcome.into_value_result().map(TransactionAttempt::Committed)
                        }
                        // Success: checkpoint the output in the same transaction, so
                        // the body's writes and the checkpoint commit atomically.
                        Ok(value) => {
                            let encoded = self.serializer.encode(&value)?;
                            let won = land_step(sqlx::query_scalar(&self.tables.insert_step(
                                "workflow_uuid, function_id, function_name, output, serialization,
                                 started_at_epoch_ms, completed_at_epoch_ms",
                                false,
                            ))
                            .bind(workflow_id)
                            .bind(seq)
                            .bind(name)
                            .bind(&encoded)
                            .bind(self.serializer.name())
                            .bind(started_at_ms)
                            .bind(Utc::now().timestamp_millis()), &mut *tx, workflow_id).await?;
                            if !won {
                                // Another execution checkpointed this step while
                                // this transaction was open. Committing would
                                // apply the body's writes a second time: roll
                                // back, then classify against the stored row —
                                // an identical write converges, anything else
                                // errors.
                                if let Err(error) = tx.rollback().await {
                                    tracing::warn!(%error, "rollback after duplicate checkpoint failed; reading the committed outcome");
                                }
                                self.classify_lost_txn_checkpoint(
                                    workflow_id,
                                    seq,
                                    name,
                                    Some(&encoded),
                                    None,
                                    started_at_ms,
                                )
                                .await?;
                                return Ok(TransactionAttempt::Committed(value));
                            }
                            tx.commit().await?;
                            Ok(TransactionAttempt::Committed(value))
                        }
                        // Any error rolls back the body's writes (dropping `tx` on a
                        // conflict/transient error, an explicit rollback otherwise) so
                        // the step stays atomic. Nothing is recorded here: a conflict
                        // or transient DB error retries on a fresh tx, and an
                        // application error is left for the outer user-retry loop,
                        // which records it only once the budget is exhausted.
                        Err(e) if e.should_retry_live_transaction() => Err(e),
                        Err(e) => {
                            tx.rollback().await?;
                            Ok(TransactionAttempt::BodyFailed(e))
                        }
                    }
                }
                .await;

                match outcome {
                    Ok(TransactionAttempt::Committed(v)) => return Ok(v),
                    Ok(TransactionAttempt::BodyFailed(e)) => break 'conflict e,
                    // A transaction conflict or transient DB error: retry on a fresh
                    // transaction, unbounded, backing off and bailing if the workflow
                    // is cancelled. Matches Go/Python, which retry these until they
                    // clear rather than surfacing a spurious failure under contention.
                    Err(e) if e.should_retry_live_transaction() => {
                        self.conflict_retry_wait(workflow_id, conflict_attempt)
                            .await?;
                        conflict_attempt = conflict_attempt.saturating_add(1);
                    }
                    // A begin, encode, checkpoint or commit failure is not a
                    // business outcome, even when it is not transient.
                    Err(e) => return Err(e),
                }
            };

            // A lost checkpoint race is a final classification, not an
            // application error: it must never re-run the body, whatever the
            // user's retry predicate says.
            if matches!(
                body_err,
                Error::WorkflowConflict(_) | Error::UnexpectedStep { .. }
            ) {
                return Err(body_err);
            }
            // A body error reached the user-retry policy. Retry the whole body if
            // the budget allows and the predicate accepts; otherwise record the
            // failure durably (outside any transaction) so a replay returns it
            // without re-running, and surface the same recorded error.
            if opts.should_user_retry(&body_err, user_attempt) {
                let delay = opts.user_retry_backoff(user_attempt);
                tracing::warn!(
                    step = %name,
                    attempt = user_attempt + 1,
                    error = %body_err,
                    "transaction failed; retrying after backoff"
                );
                tokio::time::sleep(delay).await;
                user_attempt += 1;
                continue;
            }
            let encoded_err = serialize::encode_error(&self.serializer, &body_err)?;
            let won = land_step(
                sqlx::query_scalar(&self.tables.insert_step(
                    "workflow_uuid, function_id, function_name, error, serialization,
                 started_at_epoch_ms, completed_at_epoch_ms",
                    false,
                ))
                .bind(workflow_id)
                .bind(seq)
                .bind(name)
                .bind(&encoded_err)
                .bind(self.serializer.name())
                .bind(started_at_ms)
                .bind(Utc::now().timestamp_millis()),
                &self.pool,
                workflow_id,
            )
            .await?;
            if !won {
                // Another execution recorded this step first — commonly its
                // success. An identical recorded failure still surfaces
                // `body_err`; anything else is the rival's outcome, and this
                // execution must stop rather than report its own result.
                self.classify_lost_txn_checkpoint(
                    workflow_id,
                    seq,
                    name,
                    None,
                    Some(&encoded_err),
                    started_at_ms,
                )
                .await?;
            }
            return Err(serialize::restore_error(
                Some(self.serializer.name()),
                &encoded_err,
            ));
        }
    }

    async fn dequeue_workflows(&self, req: &DequeueRequest) -> Result<Vec<WorkflowStatus>> {
        let now_ms = Utc::now().timestamp_millis();
        let mut tx = self.pool.begin().await?;

        // Snapshot isolation is only required for global concurrency or rate
        // limiting, where the COUNT and the candidate scan must see a consistent
        // view across concurrent dispatchers; worker concurrency alone is
        // enforced in-process, so READ COMMITTED suffices. This must run before
        // any query in the transaction. (Mirrors Go's QueueDequeueIsolation.)
        if req.global_concurrency.is_some() || req.rate_limit_max.is_some() {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut *tx)
                .await?;
        }

        let mut max_tasks = req.max_tasks;

        // A partitioned queue scopes every count and the candidate scan to one
        // partition key; a non-partitioned queue (`None`) leaves them unscoped.
        let part = req.partition_key.as_deref();

        if let (Some(limit), Some(period_ms)) = (req.rate_limit_max, req.rate_limit_period_ms) {
            let part_clause = if part.is_some() {
                " AND queue_partition_key = $5"
            } else {
                ""
            };
            let sql = format!(
                "SELECT COUNT(*) FROM {workflow_status}
                 WHERE queue_name = $1 AND rate_limited = TRUE
                   AND status NOT IN ($2, $3) AND started_at_epoch_ms > $4{part_clause}",
                workflow_status = self.tables.workflow_status
            );
            let mut q = sqlx::query_scalar(&sql)
                .bind(&req.queue_name)
                .bind(STATUS_ENQUEUED)
                .bind(STATUS_DELAYED)
                .bind(now_ms - period_ms);
            if let Some(p) = part {
                q = q.bind(p);
            }
            let recent: i64 = q.fetch_one(&mut *tx).await?;
            max_tasks = max_tasks.min((limit - recent).max(0));
        }

        if let Some(global) = req.global_concurrency {
            let part_clause = if part.is_some() {
                " AND queue_partition_key = $3"
            } else {
                ""
            };
            let sql = format!(
                "SELECT COUNT(*) FROM {workflow_status} WHERE queue_name = $1 AND status = $2{part_clause}",
                workflow_status = self.tables.workflow_status
            );
            let mut q = sqlx::query_scalar(&sql)
                .bind(&req.queue_name)
                .bind(STATUS_PENDING);
            if let Some(p) = part {
                q = q.bind(p);
            }
            let pending: i64 = q.fetch_one(&mut *tx).await?;
            max_tasks = max_tasks.min((global - pending).max(0));
        }

        if max_tasks <= 0 {
            return Ok(Vec::new());
        }

        // SKIP LOCKED lets concurrent dispatchers claim disjoint sets without
        // blocking; with a global concurrency cap, NOWAIT instead surfaces
        // contention so the counts above stay consistent.
        let lock = if req.global_concurrency.is_none() {
            "FOR UPDATE SKIP LOCKED"
        } else {
            "FOR UPDATE NOWAIT"
        };
        // With a partition key the clause takes $4 and LIMIT moves to $5.
        let (part_clause, limit_ph) = if part.is_some() {
            (" AND queue_partition_key = $4", "$5")
        } else {
            ("", "$4")
        };
        // A row's version must match this executor's exactly; unversioned rows
        // (NULL, e.g. client-enqueued) are claimable only by the fleet
        // running the LATEST registered application version — otherwise a
        // stale-version executor could claim work whose handlers it no longer
        // has. No registered versions ⇒ treat this executor as latest.
        let is_latest = sqlx::query_scalar::<_, String>(&format!(
            "SELECT version_name FROM {application_versions}
             ORDER BY version_timestamp DESC LIMIT 1",
            application_versions = self.tables.application_versions
        ))
        .fetch_optional(&mut *tx)
        .await?
        .is_none_or(|latest| latest == req.app_version);
        // Byte-identical to Go/Python/TypeScript's gate. An unversioned row is
        // NULL, never `''` — admitting `''` here would let durare claim rows no
        // other SDK's executor can see.
        let version_clause = if is_latest {
            "(application_version = $3 OR application_version IS NULL)"
        } else {
            "application_version = $3"
        };
        let sql = format!(
            "SELECT workflow_uuid FROM {workflow_status}
             WHERE queue_name = $1 AND status = $2
               AND {version_clause}{part_clause}
             ORDER BY priority ASC, created_at ASC
             {lock} LIMIT {limit_ph}",
            workflow_status = self.tables.workflow_status
        );
        let mut q = sqlx::query_scalar(&sql)
            .bind(&req.queue_name)
            .bind(STATUS_ENQUEUED)
            .bind(&req.app_version);
        if let Some(p) = part {
            q = q.bind(p);
        }
        let ids: Vec<String> = q.bind(max_tasks).fetch_all(&mut *tx).await?;

        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let rows = sqlx::query(&format!(
            "UPDATE {workflow_status}
             SET status = $1, executor_id = $2, application_version = $3,
                 started_at_epoch_ms = $4, rate_limited = $5, updated_at = $4,
                 owner_xid = $8,
                 workflow_deadline_epoch_ms = CASE
                     WHEN workflow_timeout_ms IS NOT NULL AND workflow_deadline_epoch_ms IS NULL
                     THEN $4 + workflow_timeout_ms
                     ELSE workflow_deadline_epoch_ms
                 END
             WHERE workflow_uuid = ANY($6) AND status = $7
             RETURNING {cols}",
            cols = self.tables.status_cols(true, true),
            workflow_status = self.tables.workflow_status
        ))
        .bind(STATUS_PENDING)
        .bind(&req.executor_id)
        // Same normalization as `WorkflowStatus::app_version_opt`: an
        // empty-version executor must not stamp `''` onto a row it claims.
        .bind(Some(req.app_version.as_str()).filter(|v| !v.is_empty()))
        .bind(now_ms)
        .bind(req.rate_limit_max.is_some())
        .bind(&ids)
        .bind(STATUS_ENQUEUED)
        .bind(&*crate::provider::claim_token())
        .fetch_all(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(rows
            .iter()
            .map(|r| row_to_status(&self.serializer, r))
            .collect())
    }

    async fn transition_delayed_workflows(&self, now_ms: i64) -> Result<u64> {
        let res = sqlx::query(&format!(
            "UPDATE {workflow_status}
             SET status = $1, delay_until_epoch_ms = NULL, updated_at = $2,
                 deduplication_id = CASE WHEN is_debounced THEN NULL ELSE deduplication_id END
             WHERE status = $3 AND delay_until_epoch_ms <= $2",
            workflow_status = self.tables.workflow_status
        ))
        .bind(STATUS_ENQUEUED)
        .bind(now_ms)
        .bind(STATUS_DELAYED)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    async fn queue_partitions(&self, queue_name: &str) -> Result<Vec<String>> {
        let keys: Vec<String> =
            sqlx::query_scalar(&queue_partitions_sql(&self.tables.workflow_status))
                .bind(queue_name)
                .fetch_all(&self.pool)
                .await?;
        Ok(keys)
    }

    async fn insert_notification(
        &self,
        destination_id: &str,
        topic: &str,
        message: Value,
        idempotency_key: Option<&str>,
    ) -> Result<()> {
        self.insert_notifications(&[NotificationInsert::stored(
            destination_id,
            topic,
            message,
            idempotency_key,
        )])
        .await
    }

    async fn insert_notifications(&self, rows: &[NotificationInsert]) -> Result<()> {
        let mut tx = self.pool.begin_with(READ_COMMITTED_BEGIN).await?;
        self.insert_notifications_on(&mut tx, rows).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn send_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        rows: &[NotificationInsert],
    ) -> Result<()> {
        retry_deadlock(|| async move {
            let tx = self.pool.begin_with(READ_COMMITTED_BEGIN).await?;
            let Some(mut tx) = self.claim_step(tx, workflow_id, seq, step_name).await? else {
                return Ok(());
            };
            self.insert_notifications_on(&mut tx, rows).await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    async fn consume_notification(
        &self,
        workflow_id: &str,
        topic: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<Option<Value>> {
        // Claim and checkpoint in one transaction: a crash between them would
        // otherwise lose the message. message_uuid pins exactly one row even
        // when several messages share a created_at millisecond.
        let mut tx = self.pool.begin().await?;

        // A rival may already have settled this position; serve that instead.
        if let Some(recorded) = self
            .recorded_output_on(&mut *tx, workflow_id, seq, step_name)
            .await?
        {
            return Ok(Some(recorded));
        }

        // `consumed = FALSE` is restated on the row itself: when a rival took
        // the same oldest message and commits first, this UPDATE re-evaluates
        // against the committed row and matches nothing, instead of handing
        // the same message out twice.
        let claimed: Option<(String, Option<String>)> = sqlx::query_as(&format!(
            "WITH oldest_entry AS (
                 SELECT message_uuid FROM {notifications}
                 WHERE destination_uuid = $1 AND topic = $2 AND consumed = FALSE
                 ORDER BY created_at_epoch_ms ASC
                 LIMIT 1
             )
             UPDATE {notifications} SET consumed = TRUE, consumed_by_function_id = $3
             WHERE message_uuid = (SELECT message_uuid FROM oldest_entry)
               AND consumed = FALSE
             RETURNING message, serialization",
            notifications = self.tables.notifications
        ))
        .bind(workflow_id)
        .bind(topic)
        .bind(seq)
        .fetch_optional(&mut *tx)
        .await?;

        let Some((message, fmt)) = claimed else {
            // Empty now — unless a rival settled the position since the read
            // above, in which case its outcome is served, not an empty mailbox.
            return self
                .recorded_output_on(&mut *tx, workflow_id, seq, step_name)
                .await;
        };

        // Checkpoint the consumed message verbatim, keeping its format so a
        // replay decodes it the same way.
        let inserted = self
            .checkpoint_on(
                &mut *tx,
                workflow_id,
                seq,
                step_name,
                &message,
                fmt.as_deref(),
            )
            .await?;
        if !inserted {
            // A rival checkpointed this position after the read above: give
            // the message back and serve the rival's outcome.
            tx.rollback().await?;
            return self
                .recorded_output_on(&self.pool, workflow_id, seq, step_name)
                .await;
        }

        tx.commit().await?;
        Ok(Some(serialize::decode(
            &self.serializer,
            fmt.as_deref(),
            &message,
        )?))
    }

    async fn upsert_event(&self, workflow_id: &str, key: &str, value: Value) -> Result<()> {
        self.upsert_event_on(&self.pool, workflow_id, key, value)
            .await?;
        self.notifier.signal(workflow_id, key);
        Ok(())
    }

    async fn set_event_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        key: &str,
        value: Value,
    ) -> Result<()> {
        let tx = self.pool.begin().await?;
        let Some(mut tx) = self.claim_step(tx, workflow_id, seq, step_name).await? else {
            return Ok(());
        };
        self.upsert_event_on(&mut *tx, workflow_id, key, value)
            .await?;
        tx.commit().await?;
        self.notifier.signal(workflow_id, key);
        Ok(())
    }

    async fn get_event_value(&self, workflow_id: &str, key: &str) -> Result<Option<Value>> {
        let row: Option<(String, Option<String>)> = sqlx::query_as(&format!(
            "SELECT value, serialization FROM {workflow_events}
             WHERE workflow_uuid = $1 AND key = $2",
            workflow_events = self.tables.workflow_events
        ))
        .bind(workflow_id)
        .bind(key)
        .fetch_optional(&self.pool)
        .await?;
        match row {
            Some((value, fmt)) => Ok(Some(serialize::decode(
                &self.serializer,
                fmt.as_deref(),
                &value,
            )?)),
            None => Ok(None),
        }
    }

    async fn list_workflows(&self, filter: &ListFilter) -> Result<Vec<WorkflowStatus>> {
        let cols = self
            .tables
            .status_cols(filter.load_input, filter.load_output);
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "SELECT {cols} FROM {workflow_status}",
            workflow_status = self.tables.workflow_status
        ));
        push_list_filters(&mut qb, filter);
        qb.push(if filter.sort_desc {
            " ORDER BY created_at DESC"
        } else {
            " ORDER BY created_at ASC"
        });
        if let Some(lim) = filter.limit {
            qb.push(" LIMIT ").push_bind(lim);
        }
        if let Some(off) = filter.offset {
            qb.push(" OFFSET ").push_bind(off);
        }
        // A listing by id is bounded by the primary key.
        let capped = filter.workflow_ids.is_empty();
        let rows = self
            .read(capped, async |conn| qb.build().fetch_all(conn).await)
            .await?;
        Ok(rows
            .iter()
            .map(|r| row_to_status(&self.serializer, r))
            .collect())
    }

    async fn get_workflow_aggregates(
        &self,
        query: &WorkflowAggregateQuery,
    ) -> Result<Vec<WorkflowAggregate>> {
        let cols = query.enabled_columns();
        let bucket = query.time_bucket_ms.filter(|b| *b > 0);

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new("SELECT ");
        for (_, col) in &cols {
            qb.push(*col).push(", ");
        }
        if let Some(b) = bucket {
            qb.push("(created_at / ")
                .push_bind(b)
                .push(") * ")
                .push_bind(b)
                .push(" AS time_bucket, ");
        }
        // At least one select is guaranteed by the engine; emit a stable order.
        qb.push(workflow_agg_selects(query).join(", "));
        qb.push(format!(" FROM {}", self.tables.workflow_status));
        push_agg_filters(&mut qb, query);
        qb.push(" GROUP BY ");
        let mut first = true;
        for (_, col) in &cols {
            if !first {
                qb.push(", ");
            }
            first = false;
            qb.push(*col);
        }
        if bucket.is_some() {
            if !first {
                qb.push(", ");
            }
            qb.push("time_bucket");
        }
        if let Some(lim) = query.limit {
            qb.push(" LIMIT ").push_bind(lim);
        }

        let rows = self
            .read(true, async |conn| qb.build().fetch_all(conn).await)
            .await?;
        Ok(rows
            .iter()
            .map(|r| row_to_aggregate(r, &cols, bucket.is_some()))
            .collect())
    }

    async fn get_step_aggregates(&self, query: &StepAggregateQuery) -> Result<Vec<StepAggregate>> {
        let dims = query.group_exprs();
        let bucket = query.time_bucket_ms.filter(|b| *b > 0);

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new("SELECT ");
        for (key, expr) in &dims {
            qb.push(*expr).push(" AS ").push(*key).push(", ");
        }
        if let Some(b) = bucket {
            qb.push("(completed_at_epoch_ms / ")
                .push_bind(b)
                .push(") * ")
                .push_bind(b)
                .push(" AS time_bucket, ");
        }
        let mut sel = Vec::new();
        if query.select_count {
            sel.push("COUNT(*) AS cnt");
        }
        if query.select_max_duration_ms {
            sel.push("MAX(completed_at_epoch_ms - started_at_epoch_ms) AS max_dur");
        }
        qb.push(sel.join(", "));
        qb.push(format!(" FROM {}", self.tables.operation_outputs));
        push_step_agg_filters(&mut qb, query);
        qb.push(" GROUP BY ");
        let mut first = true;
        for (_, expr) in &dims {
            if !first {
                qb.push(", ");
            }
            first = false;
            qb.push(*expr);
        }
        if let Some(b) = bucket {
            if !first {
                qb.push(", ");
            }
            qb.push("(completed_at_epoch_ms / ")
                .push_bind(b)
                .push(") * ")
                .push_bind(b);
        }
        if let Some(lim) = query.limit {
            qb.push(" LIMIT ").push_bind(lim);
        }

        let rows = self
            .read(true, async |conn| qb.build().fetch_all(conn).await)
            .await?;
        Ok(rows
            .iter()
            .map(|r| {
                row_to_step_aggregate(
                    r,
                    &dims,
                    bucket.is_some(),
                    query.select_count,
                    query.select_max_duration_ms,
                )
            })
            .collect())
    }

    async fn cancel_workflow(&self, id: &str) -> Result<()> {
        self.cancel_workflows(&[id.to_owned()]).await
    }

    async fn resume_workflow(&self, id: &str) -> Result<bool> {
        Ok(!self.resume_workflows(&[id.to_owned()]).await?.is_empty())
    }

    async fn enqueue_existing(&self, id: &str, queue: &str) -> Result<()> {
        self.enqueue_existing_on(&self.pool, id, queue).await
    }

    async fn cancel_workflows(&self, ids: &[String]) -> Result<()> {
        self.cancel_workflows_with_options(ids, CancelOptions::default())
            .await
    }

    async fn cancel_workflows_with_options(
        &self,
        ids: &[String],
        options: CancelOptions,
    ) -> Result<()> {
        self.cancel_workflows_on(&self.pool, ids, options).await
    }

    async fn resume_workflows(&self, ids: &[String]) -> Result<Vec<String>> {
        self.resume_workflows_on(&self.pool, ids).await
    }

    async fn delete_workflows(&self, ids: &[String], delete_children: bool) -> Result<()> {
        let mut tx = self.pool.begin_with(READ_COMMITTED_BEGIN).await?;
        self.delete_workflows_on(&mut tx, ids, delete_children)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn garbage_collect(
        &self,
        cutoff_epoch_ms: Option<i64>,
        rows_threshold: Option<i64>,
    ) -> Result<u64> {
        let Some(cutoff) =
            crate::provider::resolve_gc_cutoff(self, cutoff_epoch_ms, rows_threshold).await?
        else {
            return Ok(0);
        };
        // The canonical DBOS GC delete: rows that *finished* before the cutoff
        // go; in-flight work survives regardless of age, because it has no
        // `completed_at` for the bound to select. Events and streams cascade;
        // steps and payload rows go by name, as in `delete_workflows`. Batched
        // so a large backlog is many short transactions, not one long delete
        // pinning the MVCC horizon of the hottest table.
        //
        // The status list is redundant given the `completed_at` bound and kept
        // as a second line of defence: a stray row with both a terminal-looking
        // `completed_at` and a live status must never be collected.
        let mut total = 0u64;
        loop {
            let mut tx = self.pool.begin_with(READ_COMMITTED_BEGIN).await?;
            let gone: Vec<String> = sqlx::query_scalar(&format!(
                "DELETE FROM {workflow_status}
                 WHERE workflow_uuid IN (
                     SELECT workflow_uuid FROM {workflow_status}
                     WHERE completed_at < $1 AND status NOT IN ($2, $3, $4, $5)
                     LIMIT $6
                 )
                 RETURNING workflow_uuid",
                workflow_status = self.tables.workflow_status
            ))
            .bind(cutoff)
            .bind(STATUS_PENDING)
            .bind(STATUS_ENQUEUED)
            .bind(STATUS_DELAYED)
            .bind(STATUS_SUSPENDED)
            .bind(crate::provider::GC_BATCH)
            .fetch_all(&mut *tx)
            .await?;
            self.delete_dependents(&mut tx, &gone).await?;
            tx.commit().await?;
            total += gone.len() as u64;
            if gone.len() < crate::provider::GC_BATCH as usize {
                return Ok(total);
            }
        }
    }

    async fn nth_newest_completed_at(&self, threshold: i64) -> Result<Option<i64>> {
        // `IS NOT NULL` matches the partial index created by migration 36, so
        // this is an index-only skip rather than a scan of the whole table. It
        // is also load-bearing on Postgres, which sorts NULLs *first* under
        // `DESC` and would otherwise count them against the offset.
        Ok(sqlx::query_scalar(&format!(
            "SELECT completed_at FROM {workflow_status}
             WHERE completed_at IS NOT NULL
             ORDER BY completed_at DESC
             LIMIT 1 OFFSET $1",
            workflow_status = self.tables.workflow_status
        ))
        .bind(threshold - 1)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn debounce_delayed_workflow(
        &self,
        req: &DebounceRequest<'_>,
    ) -> Result<DebounceOutcome> {
        let inputs = serialize::encode_input(&self.serializer, req.input)?;
        // The deadline caps the push-back: CASE rather than LEAST so the
        // statement reads the same on both dialects. One statement, no
        // transaction: a miss is re-read by the holder lookup, and the caller
        // bounces again on anything that moved in between.
        //
        // The new input also replaces the payload row of a run a peer created,
        // which every reader would otherwise take over the column.
        let bounced: Option<String> = sqlx::query_scalar(&format!(
            "WITH bounced AS (
                 UPDATE {workflow_status}
                 SET delay_until_epoch_ms = CASE
                       WHEN debounce_deadline_epoch_ms IS NOT NULL AND debounce_deadline_epoch_ms < $1
                       THEN debounce_deadline_epoch_ms ELSE $1 END,
                     inputs = $2, serialization = $3, updated_at = $4
                 WHERE name = $5 AND queue_name = $6 AND deduplication_id = $7
                   AND status = $8 AND is_debounced = TRUE
                   AND COALESCE(class_name, '') = COALESCE($9, '')
                   AND COALESCE(config_name, '') = COALESCE($10, '')
                 RETURNING workflow_uuid
             ),
             payload AS (
                 UPDATE {workflow_input} SET inputs = $2
                 WHERE workflow_uuid IN (SELECT workflow_uuid FROM bounced)
             )
             SELECT workflow_uuid FROM bounced",
            workflow_input = self.tables.workflow_input,
            workflow_status = self.tables.workflow_status
        ))
        .bind(req.delay_until_ms)
        .bind(inputs)
        .bind(self.serializer.name())
        .bind(Utc::now().timestamp_millis())
        .bind(req.workflow_name)
        .bind(req.queue_name)
        .bind(req.dedup_id)
        .bind(STATUS_DELAYED)
        .bind(req.class_name)
        .bind(req.config_name)
        .fetch_optional(&self.pool)
        .await?;
        if let Some(id) = bounced {
            return Ok(DebounceOutcome::Bounced(id));
        }
        // The partial unique index admits at most one holder.
        let holder = sqlx::query_as(&format!(
            "SELECT name, is_debounced, class_name, config_name FROM {workflow_status}
             WHERE queue_name = $1 AND deduplication_id = $2",
            workflow_status = self.tables.workflow_status
        ))
        .bind(req.queue_name)
        .bind(req.dedup_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(holder_outcome(holder))
    }

    async fn set_workflow_delay(&self, id: &str, delay_until_ms: i64) -> Result<bool> {
        self.set_workflow_delay_on(&self.pool, id, delay_until_ms)
            .await
    }

    async fn set_workflow_attributes(
        &self,
        id: &str,
        attributes: Option<&serde_json::Map<String, Value>>,
    ) -> Result<()> {
        self.set_workflow_attributes_on(&self.pool, id, attributes)
            .await
    }

    async fn set_workflow_attributes_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        id: &str,
        attributes: Option<&serde_json::Map<String, Value>>,
    ) -> Result<()> {
        retry_deadlock(|| async move {
            let tx = self.pool.begin().await?;
            let Some(mut tx) = self.claim_step(tx, workflow_id, seq, step_name).await? else {
                return Ok(());
            };
            self.set_workflow_attributes_on(&mut *tx, id, attributes)
                .await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    async fn fork_workflow(&self, params: &ForkParams) -> Result<()> {
        self.fork_workflow_with_timeout(params, None).await
    }

    async fn fork_workflow_with_timeout(
        &self,
        params: &ForkParams,
        timeout_ms: Option<i64>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        self.fork_workflow_on(&mut tx, params, timeout_ms).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn manage_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        call: &ManagementCall,
    ) -> Result<Value> {
        retry_deadlock(|| async move {
            let tx = self.pool.begin_with(READ_COMMITTED_BEGIN).await?;
            // The checkpoint goes in first: a second execution at this position
            // waits on it here, before it can repeat the change.
            let mut tx = match self
                .claim_step_or_recorded(tx, workflow_id, seq, step_name)
                .await?
            {
                Ok(tx) => tx,
                Err(recorded) => return Ok(recorded),
            };
            let output = match call {
                ManagementCall::Cancel { ids, options } => {
                    self.cancel_workflows_on(&mut *tx, ids, *options).await?;
                    Value::Null
                }
                ManagementCall::Resume { ids, queue } => {
                    for id in self.resume_workflows_on(&mut *tx, ids).await? {
                        self.enqueue_existing_on(&mut *tx, &id, queue).await?;
                    }
                    let existing: Vec<String> = sqlx::query_scalar(&format!(
                        "SELECT workflow_uuid FROM {workflow_status} WHERE workflow_uuid = ANY($1)",
                        workflow_status = self.tables.workflow_status
                    ))
                    .bind(ids)
                    .fetch_all(&mut *tx)
                    .await?;
                    ManagementCall::found(ids, &existing)
                }
                ManagementCall::Fork { params, timeout_ms } => {
                    self.fork_workflow_on(&mut tx, params, *timeout_ms).await?;
                    Value::String(params.new_id.clone())
                }
                ManagementCall::Delete {
                    ids,
                    delete_children,
                } => {
                    self.delete_workflows_on(&mut tx, ids, *delete_children)
                        .await?;
                    Value::Null
                }
                ManagementCall::SetDelay { id, delay_until_ms } => Value::Bool(
                    self.set_workflow_delay_on(&mut *tx, id, *delay_until_ms)
                        .await?,
                ),
            };
            if !output.is_null() {
                sqlx::query(&format!(
                    "UPDATE {operation_outputs} SET output = $3
                     WHERE workflow_uuid = $1 AND function_id = $2",
                    operation_outputs = self.tables.operation_outputs
                ))
                .bind(workflow_id)
                .bind(seq)
                .bind(self.serializer.encode(&output)?)
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
            Ok(output)
        })
        .await
    }

    async fn claim_for_recovery(&self, req: &RecoveryClaimRequest<'_>) -> Result<RecoveryClaim> {
        let now = Utc::now().timestamp_millis();
        let attempts = req.expected_attempts + 1;
        // Every arm carries the same compare-and-set predicate: the row is
        // still PENDING, still owned by the executor the sweep observed, and
        // still at the attempt count it observed. One UPDATE per claim — the
        // predicate, not a transaction, is the arbiter.
        let cas = "WHERE workflow_uuid = $1 AND status = 'PENDING' AND executor_id = $2 \
                   AND recovery_attempts = $3";

        let (set, needs_executor) = if attempts > req.max_attempts {
            // This dispatch would exceed the cap: park the row instead.
            (
                "status = 'MAX_RECOVERY_ATTEMPTS_EXCEEDED', recovery_attempts = recovery_attempts + 1,
                 deduplication_id = NULL, owner_xid = NULL, started_at_epoch_ms = NULL,
                 completed_at = $4, updated_at = $4",
                false,
            )
        } else if req.requeue {
            // Give the row back to its queue; the dispatcher's own atomic
            // ENQUEUED → PENDING claim admits exactly one runner.
            (
                "status = 'ENQUEUED', recovery_attempts = recovery_attempts + 1,
                 started_at_epoch_ms = NULL, updated_at = $4, owner_xid = NULL",
                false,
            )
        } else {
            // Claim it for direct re-dispatch by this executor.
            (
                "recovery_attempts = recovery_attempts + 1, executor_id = $5,
                 owner_xid = $6, updated_at = $4",
                true,
            )
        };
        let sql = format!(
            "UPDATE {workflow_status} SET {set} {cas}",
            workflow_status = self.tables.workflow_status
        );
        let mut q = sqlx::query(&sql)
            .bind(req.workflow_id)
            .bind(req.expected_executor)
            .bind(req.expected_attempts)
            .bind(now);
        let owner = crate::provider::claim_token();
        if needs_executor {
            q = q.bind(req.new_executor).bind(&*owner);
        }
        let res = q.execute(&self.pool).await?;
        if res.rows_affected() == 0 {
            return Ok(RecoveryClaim::Lost);
        }
        Ok(if attempts > req.max_attempts {
            RecoveryClaim::Parked { attempts }
        } else if req.requeue {
            RecoveryClaim::Requeued
        } else {
            RecoveryClaim::Claimed { attempts }
        })
    }

    async fn insert_child_workflow(
        &self,
        child: WorkflowStatus,
        parent_id: &str,
        seq: i32,
        return_existing: bool,
    ) -> Result<Option<crate::provider::ChildInsert>> {
        let mut tx = self.pool.begin().await?;
        let parent = sqlx::query(&format!(
            "SELECT status, owner_xid FROM {workflow_status} WHERE workflow_uuid = $1 FOR UPDATE",
            workflow_status = self.tables.workflow_status
        ))
        .bind(parent_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| Error::nonexistent_workflow(parent_id))?;
        // A parent taken from the calling execution starts no child.
        crate::provider::still_owned(parent_id, Some(parent.get("owner_xid")))?;
        if let Some(step) = sqlx::query(&format!(
            "SELECT function_name, child_workflow_id FROM {operation_outputs}
             WHERE workflow_uuid = $1 AND function_id = $2",
            operation_outputs = self.tables.operation_outputs,
        ))
        .bind(parent_id)
        .bind(seq)
        .fetch_optional(&mut *tx)
        .await?
        {
            let id: Option<String> = step.get("child_workflow_id");
            if step.get::<String, _>("function_name") != child.name || id.is_none() {
                return Err(Error::WorkflowConflict(parent_id.to_owned()));
            }
            tx.commit().await?;
            return Ok(Some(crate::provider::ChildInsert::Replayed(id.unwrap())));
        }
        if parent.get::<String, _>("status") == STATUS_CANCELLED {
            return Err(Error::Cancelled(parent_id.to_owned()));
        }
        let mut attempts = 0;
        let (canonical, created) = loop {
            attempts += 1;
            if let Some(run) = self
                .insert_status_on(&mut tx, &child, return_existing)
                .await?
            {
                break run;
            }
            // An INSERT conflict can disappear before this read on Postgres.
            // Retry inside this transaction; no decision is exposed until the
            // parent checkpoint commits alongside it.
            if let Some(row) = sqlx::query(&format!(
                "SELECT {cols} FROM {workflow_status}
                 WHERE queue_name = $1 AND deduplication_id = $2 FOR UPDATE",
                cols = self.tables.status_cols(true, true),
                workflow_status = self.tables.workflow_status,
            ))
            .bind(&child.queue_name)
            .bind(&child.dedup_id)
            .fetch_optional(&mut *tx)
            .await?
            {
                break (row_to_status(&self.serializer, &row), false);
            }
            if attempts == 8 {
                return Err(crate::execution::recovery_error(Error::app(
                    "child deduplication race retry limit exceeded",
                )));
            }
            tokio::task::yield_now().await;
        };
        crate::provider::check_child_target(&canonical, &child)?;
        let recorded = sqlx::query(&format!(
            "INSERT INTO {operation_outputs}
                 (workflow_uuid, function_id, function_name, child_workflow_id, started_at_epoch_ms)
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (workflow_uuid, function_id) DO NOTHING",
            operation_outputs = self.tables.operation_outputs,
        ))
        .bind(parent_id)
        .bind(seq)
        .bind(&child.name)
        .bind(&canonical.id)
        .bind(child.created_at.timestamp_millis())
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if recorded != 1 {
            return Err(Error::WorkflowConflict(parent_id.to_owned()));
        }
        tx.commit().await?;
        Ok(Some(crate::provider::ChildInsert::Resolved {
            child: canonical,
            created,
        }))
    }

    async fn record_child_workflow(
        &self,
        parent_id: &str,
        seq: i32,
        name: &str,
        child_id: &str,
    ) -> Result<()> {
        land_step(
            sqlx::query_scalar(&self.tables.insert_step(
                "workflow_uuid, function_id, function_name, child_workflow_id",
                false,
            ))
            .bind(parent_id)
            .bind(seq)
            .bind(name)
            .bind(child_id),
            &self.pool,
            parent_id,
        )
        .await?;
        Ok(())
    }

    async fn check_child_workflow(
        &self,
        parent_id: &str,
        seq: i32,
    ) -> Result<Option<(String, String)>> {
        let row = sqlx::query(&format!(
            "SELECT child_workflow_id, function_name FROM {operation_outputs}
             WHERE workflow_uuid = $1 AND function_id = $2",
            operation_outputs = self.tables.operation_outputs
        ))
        .bind(parent_id)
        .bind(seq)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.and_then(|r| {
            r.get::<Option<String>, _>("child_workflow_id")
                .map(|id| (id, r.get::<String, _>("function_name")))
        }))
    }

    async fn get_workflow_steps(&self, workflow_id: &str) -> Result<Vec<StepInfo>> {
        self.get_workflow_steps_with_options(workflow_id, StepListOptions::default())
            .await
    }

    async fn get_workflow_steps_with_options(
        &self,
        workflow_id: &str,
        options: StepListOptions,
    ) -> Result<Vec<StepInfo>> {
        let sql = format!(
            "SELECT function_id, function_name, {output}, error, child_workflow_id,
                    started_at_epoch_ms, completed_at_epoch_ms, serialization
             FROM {operation_outputs}
             WHERE workflow_uuid = $1
             ORDER BY function_id ASC LIMIT $2 OFFSET $3",
            output = if options.load_output {
                "output"
            } else {
                "NULL::TEXT AS output"
            },
            operation_outputs = self.tables.operation_outputs
        );
        let rows = self
            .read(true, async |conn| {
                sqlx::query(&sql)
                    .bind(workflow_id)
                    .bind(options.limit.filter(|n| *n >= 0))
                    .bind(options.offset.unwrap_or(0).max(0))
                    .fetch_all(conn)
                    .await
            })
            .await?;
        rows.iter()
            .map(|r| row_to_step(&self.serializer, r))
            .collect()
    }

    async fn get_step_name(&self, workflow_id: &str, seq: i32) -> Result<Option<String>> {
        let name: Option<String> = sqlx::query_scalar(&format!(
            "SELECT function_name FROM {operation_outputs}
             WHERE workflow_uuid = $1 AND function_id = $2",
            operation_outputs = self.tables.operation_outputs
        ))
        .bind(workflow_id)
        .bind(seq)
        .fetch_optional(&self.pool)
        .await?;
        Ok(name)
    }

    async fn record_patch(&self, workflow_id: &str, seq: i32, name: &str) -> Result<()> {
        land_step(
            sqlx::query_scalar(
                &self
                    .tables
                    .insert_step("workflow_uuid, function_id, function_name", false),
            )
            .bind(workflow_id)
            .bind(seq)
            .bind(name),
            &self.pool,
            workflow_id,
        )
        .await?;
        Ok(())
    }

    async fn write_stream(
        &self,
        workflow_id: &str,
        key: &str,
        value: Option<Value>,
        function_id: i32,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        self.lock_streams_on(&mut tx, workflow_id).await?;
        self.write_stream_on(&mut tx, workflow_id, key, value, function_id)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn write_stream_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        key: &str,
        value: Option<Value>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        // Lock before the checkpoint, so a rival closing the same stream is
        // seen at its checkpoint rather than at the closed-stream check.
        self.lock_streams_on(&mut tx, workflow_id).await?;
        let Some(mut tx) = self.claim_step(tx, workflow_id, seq, step_name).await? else {
            return Ok(());
        };
        self.write_stream_on(&mut tx, workflow_id, key, value, seq)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn read_stream(
        &self,
        workflow_id: &str,
        key: &str,
        from_offset: i32,
    ) -> Result<(Vec<Value>, bool)> {
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(&format!(
            "SELECT value, serialization FROM {streams}
             WHERE workflow_uuid = $1 AND key = $2 AND \"offset\" >= $3
             ORDER BY \"offset\" ASC",
            streams = self.tables.streams
        ))
        .bind(workflow_id)
        .bind(key)
        .bind(from_offset)
        .fetch_all(&self.pool)
        .await?;

        let mut values = Vec::with_capacity(rows.len());
        let mut closed = false;
        for (value, fmt) in rows {
            if value == STREAM_CLOSED_SENTINEL {
                closed = true;
                break;
            }
            values.push(serialize::decode(&self.serializer, fmt.as_deref(), &value)?);
        }
        Ok((values, closed))
    }

    async fn list_workflow_events(&self, workflow_id: &str) -> Result<Vec<(String, Value)>> {
        let sql = format!(
            "SELECT key, value, serialization FROM {workflow_events}
             WHERE workflow_uuid = $1 ORDER BY key ASC",
            workflow_events = self.tables.workflow_events
        );
        let rows: Vec<(String, String, Option<String>)> = self
            .read(true, async |conn| {
                sqlx::query_as(&sql).bind(workflow_id).fetch_all(conn).await
            })
            .await?;
        rows.into_iter()
            .map(|(key, value, fmt)| {
                Ok((
                    key,
                    serialize::decode(&self.serializer, fmt.as_deref(), &value)?,
                ))
            })
            .collect()
    }

    async fn list_workflow_notifications(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<NotificationInfo>> {
        let rows: Vec<(String, String, Option<String>, i64, bool)> = sqlx::query_as(&format!(
            "SELECT topic, message, serialization, created_at_epoch_ms, consumed
             FROM {notifications} WHERE destination_uuid = $1
             ORDER BY created_at_epoch_ms ASC",
            notifications = self.tables.notifications
        ))
        .bind(workflow_id)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(topic, message, fmt, created_at_ms, consumed)| {
                Ok(NotificationInfo {
                    topic: Some(topic),
                    message: serialize::decode(&self.serializer, fmt.as_deref(), &message)?,
                    created_at_ms,
                    consumed,
                })
            })
            .collect()
    }

    async fn list_workflow_streams(&self, workflow_id: &str) -> Result<Vec<(String, Vec<Value>)>> {
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(&format!(
            "SELECT key, value, serialization FROM {streams}
             WHERE workflow_uuid = $1 ORDER BY key ASC, \"offset\" ASC",
            streams = self.tables.streams
        ))
        .bind(workflow_id)
        .fetch_all(&self.pool)
        .await?;
        group_stream_rows(&self.serializer, rows)
    }

    async fn create_schedule(&self, schedule: &WorkflowSchedule) -> Result<()> {
        sqlx::query(&format!(
            "INSERT INTO {workflow_schedules} (
                 schedule_id, schedule_name, workflow_name, schedule, status, context,
                 last_fired_at, automatic_backfill, cron_timezone, queue_name
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
            workflow_schedules = self.tables.workflow_schedules
        ))
        .bind(&schedule.schedule_id)
        .bind(&schedule.schedule_name)
        .bind(&schedule.workflow_name)
        .bind(&schedule.schedule)
        .bind(schedule.status.as_str())
        .bind(encode_schedule_context(&schedule.context))
        .bind(schedule.last_fired_at.map(|t| t.to_rfc3339()))
        .bind(schedule.automatic_backfill)
        .bind(&schedule.cron_timezone)
        .bind(&schedule.queue_name)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn update_schedule(&self, name: &str, update: &ScheduleUpdate) -> Result<()> {
        update.validate(name)?;
        let mut qb = QueryBuilder::<Postgres>::new(format!(
            "UPDATE {} SET schedule_name = schedule_name",
            self.tables.workflow_schedules
        ));
        if let Some(cron) = &update.schedule {
            qb.push(", schedule = ").push_bind(cron);
        }
        if let Some(context) = &update.context {
            qb.push(", context = ")
                .push_bind(encode_schedule_context(context));
        }
        if let Some(on) = update.automatic_backfill {
            qb.push(", automatic_backfill = ").push_bind(on);
        }
        if let Some(tz) = &update.cron_timezone {
            qb.push(", cron_timezone = ").push_bind(tz.as_deref());
        }
        if let Some(queue) = &update.queue_name {
            qb.push(", queue_name = ").push_bind(queue.as_deref());
        }
        qb.push(" WHERE schedule_name = ").push_bind(name);
        qb.push(" AND ").push(ORDINARY_SCHEDULE);
        if qb.build().execute(&self.pool).await?.rows_affected() == 0 {
            return Err(Error::app(format!("schedule `{name}` not found")));
        }
        Ok(())
    }

    async fn apply_schedules(&self, schedules: &[WorkflowSchedule]) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let names: Vec<&str> = schedules.iter().map(|s| s.schedule_name.as_str()).collect();
        let taken: Option<String> = sqlx::query_scalar(&format!(
            "SELECT schedule_name FROM {workflow_schedules}
             WHERE schedule_name = ANY($1) AND NOT ({ORDINARY_SCHEDULE})
             ORDER BY schedule_name LIMIT 1",
            workflow_schedules = self.tables.workflow_schedules
        ))
        .bind(&names)
        .fetch_optional(&mut *tx)
        .await?;
        // For the message only: the delete below would not remove such a row,
        // and the insert after it would then fail on the name.
        if let Some(name) = taken {
            return Err(object_schedule_conflict(&name));
        }
        for s in schedules {
            sqlx::query(&format!(
                "DELETE FROM {workflow_schedules}
                 WHERE schedule_name = $1 AND {ORDINARY_SCHEDULE}",
                workflow_schedules = self.tables.workflow_schedules
            ))
            .bind(&s.schedule_name)
            .execute(&mut *tx)
            .await?;
            sqlx::query(&format!(
                "INSERT INTO {workflow_schedules} (
                     schedule_id, schedule_name, workflow_name, schedule, status, context,
                     last_fired_at, automatic_backfill, cron_timezone, queue_name
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                workflow_schedules = self.tables.workflow_schedules
            ))
            .bind(&s.schedule_id)
            .bind(&s.schedule_name)
            .bind(&s.workflow_name)
            .bind(&s.schedule)
            .bind(s.status.as_str())
            .bind(encode_schedule_context(&s.context))
            .bind(s.last_fired_at.map(|t| t.to_rfc3339()))
            .bind(s.automatic_backfill)
            .bind(&s.cron_timezone)
            .bind(&s.queue_name)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn list_schedules(&self, filter: &ScheduleFilter) -> Result<Vec<WorkflowSchedule>> {
        let mut qb = QueryBuilder::new(format!(
            "SELECT schedule_id, schedule_name, workflow_name, schedule, status, context, \
             last_fired_at, automatic_backfill, cron_timezone, queue_name FROM {workflow_schedules} \
             WHERE {ORDINARY_SCHEDULE}",
            workflow_schedules = self.tables.workflow_schedules
        ));
        let mut sep = " AND ";
        if !filter.statuses.is_empty() {
            let statuses: Vec<String> = filter
                .statuses
                .iter()
                .map(|s| s.as_str().to_string())
                .collect();
            qb.push(sep)
                .push("status = ANY(")
                .push_bind(statuses)
                .push(")");
            sep = " AND ";
        }
        if !filter.workflow_names.is_empty() {
            qb.push(sep)
                .push("workflow_name = ANY(")
                .push_bind(filter.workflow_names.clone())
                .push(")");
            sep = " AND ";
        }
        if !filter.name_prefixes.is_empty() {
            let patterns: Vec<String> = filter
                .name_prefixes
                .iter()
                .map(|p| format!("{p}%"))
                .collect();
            qb.push(sep)
                .push("schedule_name LIKE ANY(")
                .push_bind(patterns)
                .push(")");
        }
        qb.push(" ORDER BY schedule_name ASC");

        let rows = qb.build().fetch_all(&self.pool).await?;
        rows.iter().map(row_to_schedule).collect()
    }

    async fn set_schedule_status(&self, name: &str, status: ScheduleStatus) -> Result<bool> {
        let res = sqlx::query(&format!(
            "UPDATE {workflow_schedules} SET status = $1
             WHERE schedule_name = $2 AND {ORDINARY_SCHEDULE}",
            workflow_schedules = self.tables.workflow_schedules
        ))
        .bind(status.as_str())
        .bind(name)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    async fn set_schedule_last_fired(&self, name: &str, at_ms: i64) -> Result<()> {
        let at = DateTime::from_timestamp_millis(at_ms).map(|t| t.to_rfc3339());
        sqlx::query(&format!(
            "UPDATE {workflow_schedules} SET last_fired_at = $1
             WHERE schedule_name = $2 AND {ORDINARY_SCHEDULE}",
            workflow_schedules = self.tables.workflow_schedules
        ))
        .bind(at)
        .bind(name)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn delete_schedule(&self, name: &str) -> Result<bool> {
        let res = sqlx::query(&format!(
            "DELETE FROM {workflow_schedules}
             WHERE schedule_name = $1 AND {ORDINARY_SCHEDULE}",
            workflow_schedules = self.tables.workflow_schedules
        ))
        .bind(name)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    async fn create_application_version(&self, version_name: &str) -> Result<()> {
        let now = Utc::now().timestamp_millis();
        sqlx::query(&format!(
            "INSERT INTO {application_versions} \
             (version_id, version_name, version_timestamp, created_at) \
             VALUES ($1, $2, $3, $4) ON CONFLICT (version_name) DO NOTHING",
            application_versions = self.tables.application_versions
        ))
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(version_name)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_application_versions(&self) -> Result<Vec<VersionInfo>> {
        let rows = sqlx::query(&format!(
            "SELECT version_id, version_name, version_timestamp, created_at \
             FROM {application_versions} ORDER BY version_timestamp DESC",
            application_versions = self.tables.application_versions
        ))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(row_to_version).collect())
    }

    async fn get_latest_application_version(&self) -> Result<Option<VersionInfo>> {
        let row = sqlx::query(&format!(
            "SELECT version_id, version_name, version_timestamp, created_at \
             FROM {application_versions} ORDER BY version_timestamp DESC LIMIT 1",
            application_versions = self.tables.application_versions
        ))
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.as_ref().map(row_to_version))
    }

    async fn set_latest_application_version(&self, version_name: &str) -> Result<bool> {
        let res = sqlx::query(&format!(
            "UPDATE {application_versions} SET version_timestamp = $1 WHERE version_name = $2",
            application_versions = self.tables.application_versions
        ))
        .bind(Utc::now().timestamp_millis())
        .bind(version_name)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    async fn upsert_queue(&self, queue: &WorkflowQueue, update_existing: bool) -> Result<()> {
        let now = Utc::now().timestamp_millis();
        // A name collision does nothing unless the engine resolved that this
        // process may overwrite (it runs the latest application version).
        let conflict = if update_existing {
            "ON CONFLICT (name) DO UPDATE SET \
             concurrency = excluded.concurrency, \
             worker_concurrency = excluded.worker_concurrency, \
             rate_limit_max = excluded.rate_limit_max, \
             rate_limit_period_sec = excluded.rate_limit_period_sec, \
             priority_enabled = excluded.priority_enabled, \
             partition_queue = excluded.partition_queue, \
             polling_interval_sec = excluded.polling_interval_sec, \
             updated_at = excluded.updated_at"
        } else {
            "ON CONFLICT (name) DO NOTHING"
        };
        // The concurrency columns are `INTEGER` (int4) in the DBOS schema, so
        // bind them as i32 (SQLite is dynamically typed; Postgres is not).
        let sql = format!(
            "INSERT INTO {queues} \
             (queue_id, name, concurrency, worker_concurrency, rate_limit_max, \
              rate_limit_period_sec, priority_enabled, partition_queue, \
              polling_interval_sec, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) {conflict}",
            queues = self.tables.queues
        );
        sqlx::query(&sql)
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(&queue.name)
            .bind(queue.global_concurrency.map(|n| n as i32))
            .bind(queue.worker_concurrency.map(|n| n as i32))
            .bind(queue.rate_limit.as_ref().map(|r| r.limit as i32))
            .bind(queue.rate_limit.as_ref().map(|r| r.period.as_secs_f64()))
            .bind(queue.priority_enabled)
            .bind(queue.partitioned)
            .bind(queue.base_polling_interval.as_secs_f64())
            .bind(now)
            .bind(now)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn list_queues(&self) -> Result<Vec<WorkflowQueue>> {
        let rows = sqlx::query(&format!(
            "SELECT name, concurrency, worker_concurrency, rate_limit_max, \
             rate_limit_period_sec, priority_enabled, partition_queue, polling_interval_sec \
             FROM {queues} ORDER BY name",
            queues = self.tables.queues
        ))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(row_to_queue).collect())
    }

    async fn export_workflow(
        &self,
        workflow_id: &str,
        export_children: bool,
    ) -> Result<Vec<ExportedWorkflow>> {
        let mut tx = self.pool.begin().await?;

        // Root first, then transitive children discovered through parent_workflow_id.
        let mut ids = vec![workflow_id.to_string()];
        if export_children {
            let mut queue = vec![workflow_id.to_string()];
            while let Some(parent) = queue.pop() {
                let children: Vec<(String,)> = sqlx::query_as(&format!(
                    "SELECT workflow_uuid FROM {workflow_status} \
                     WHERE parent_workflow_id = $1 ORDER BY workflow_uuid ASC",
                    workflow_status = self.tables.workflow_status
                ))
                .bind(&parent)
                .fetch_all(&mut *tx)
                .await?;
                for (id,) in children {
                    ids.push(id.clone());
                    queue.push(id);
                }
            }
        }

        let mut exported = Vec::with_capacity(ids.len());
        for id in &ids {
            let status_row = sqlx::query(&format!(
                "SELECT * FROM {workflow_status} WHERE workflow_uuid = $1",
                workflow_status = self.tables.workflow_status
            ))
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(status_row) = status_row else {
                return Err(Error::nonexistent_workflow(id));
            };
            let mut workflow_status = export_status_map(&status_row);
            // The payload tables win over the status columns, as on every read.
            let payload = sqlx::query(&format!(
                "SELECT (SELECT inputs FROM {workflow_input} WHERE workflow_uuid = $1) AS inputs,
                        (SELECT output FROM {workflow_output} WHERE workflow_uuid = $1) AS output,
                        (SELECT error FROM {workflow_output} WHERE workflow_uuid = $1) AS error",
                workflow_input = self.tables.workflow_input,
                workflow_output = self.tables.workflow_output
            ))
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
            for col in ["inputs", "output", "error"] {
                if let Some(v) = payload.get::<Option<String>, _>(col) {
                    workflow_status.insert(col.to_owned(), json!(v));
                }
            }

            let op_rows = sqlx::query(&format!("SELECT * FROM {operation_outputs} WHERE workflow_uuid = $1 ORDER BY function_id ASC", operation_outputs = self.tables.operation_outputs),
            )
            .bind(id)
            .fetch_all(&mut *tx)
            .await?;
            let operation_outputs = op_rows.iter().map(export_op_map).collect();

            let event_rows = sqlx::query(&format!(
                "SELECT * FROM {workflow_events} WHERE workflow_uuid = $1 ORDER BY key ASC",
                workflow_events = self.tables.workflow_events
            ))
            .bind(id)
            .fetch_all(&mut *tx)
            .await?;
            let workflow_events = event_rows.iter().map(export_event_map).collect();

            let history_rows = sqlx::query(&format!(
                "SELECT * FROM {workflow_events_history} WHERE workflow_uuid = $1 \
                 ORDER BY function_id ASC, key ASC",
                workflow_events_history = self.tables.workflow_events_history
            ))
            .bind(id)
            .fetch_all(&mut *tx)
            .await?;
            let workflow_events_history = history_rows.iter().map(export_history_map).collect();

            let stream_rows = sqlx::query(&format!(
                "SELECT * FROM {streams} WHERE workflow_uuid = $1 ORDER BY key ASC, \"offset\" ASC",
                streams = self.tables.streams
            ))
            .bind(id)
            .fetch_all(&mut *tx)
            .await?;
            let streams = stream_rows.iter().map(export_stream_map).collect();

            exported.push(ExportedWorkflow {
                workflow_status,
                operation_outputs,
                workflow_events,
                workflow_events_history,
                streams,
            });
        }

        tx.commit().await?;
        Ok(exported)
    }

    async fn import_workflow(&self, workflows: &[ExportedWorkflow]) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for wf in workflows {
            let s = &wf.workflow_status;
            sqlx::query(&format!(
                "INSERT INTO {workflow_status}
                     (workflow_uuid, status, name, authenticated_user, assumed_role,
                      authenticated_roles, output, error, executor_id, created_at, updated_at,
                      application_version, application_id, class_name, config_name,
                      recovery_attempts, queue_name, workflow_timeout_ms,
                      workflow_deadline_epoch_ms, started_at_epoch_ms, deduplication_id, inputs,
                      priority, queue_partition_key, forked_from, parent_workflow_id,
                      delay_until_epoch_ms, serialization, was_forked_from, completed_at,
                      schedule_name, debounce_deadline_epoch_ms, is_debounced)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
                         $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30,
                         $31, $32, $33)",
                workflow_status = self.tables.workflow_status
            ))
            .bind(col_str(s, "workflow_uuid"))
            .bind(col_str(s, "status"))
            .bind(col_str(s, "name"))
            .bind(col_str(s, "authenticated_user"))
            .bind(col_str(s, "assumed_role"))
            .bind(col_str(s, "authenticated_roles"))
            .bind(col_str(s, "output"))
            .bind(col_str(s, "error"))
            .bind(col_str(s, "executor_id"))
            .bind(col_i64(s, "created_at"))
            .bind(col_i64(s, "updated_at"))
            // An exported `""` (the in-memory provider renders an unset
            // version that way) must import as NULL, not as an unclaimable `''`.
            .bind(col_str(s, "application_version").filter(|v| !v.is_empty()))
            .bind(col_str(s, "application_id"))
            .bind(col_str(s, "class_name"))
            .bind(col_str(s, "config_name"))
            .bind(col_i64(s, "recovery_attempts"))
            .bind(col_str(s, "queue_name"))
            .bind(col_i64(s, "workflow_timeout_ms"))
            .bind(col_i64(s, "workflow_deadline_epoch_ms"))
            .bind(col_i64(s, "started_at_epoch_ms"))
            .bind(col_str(s, "deduplication_id"))
            .bind(col_str(s, "inputs"))
            .bind(col_i32(s, "priority"))
            .bind(col_str(s, "queue_partition_key"))
            .bind(col_str(s, "forked_from"))
            .bind(col_str(s, "parent_workflow_id"))
            .bind(col_i64(s, "delay_until_epoch_ms"))
            .bind(col_str(s, "serialization"))
            // `was_forked_from` marks a fork *source*, not the fork. Carry over
            // the exported value (Python-style portable format); the fallback
            // reconstruction below covers payloads that omit it (Go exports, or
            // older Rust ones). Never derived from this row's own `forked_from`.
            .bind(col_bool(s, "was_forked_from").unwrap_or(false))
            .bind(col_i64(s, "completed_at"))
            .bind(col_str(s, "schedule_name"))
            .bind(col_i64(s, "debounce_deadline_epoch_ms"))
            .bind(col_bool(s, "is_debounced").unwrap_or(false))
            .execute(&mut *tx)
            .await?;

            for op in &wf.operation_outputs {
                sqlx::query(&format!(
                    "INSERT INTO {operation_outputs}
                         (workflow_uuid, function_id, function_name, output, error,
                          child_workflow_id, started_at_epoch_ms, completed_at_epoch_ms, serialization)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                    operation_outputs = self.tables.operation_outputs
                ))
                .bind(col_str(op, "workflow_uuid"))
                .bind(col_i32(op, "function_id"))
                .bind(col_str(op, "function_name"))
                .bind(col_str(op, "output"))
                .bind(col_str(op, "error"))
                .bind(col_str(op, "child_workflow_id"))
                .bind(col_i64(op, "started_at_epoch_ms"))
                .bind(col_i64(op, "completed_at_epoch_ms"))
                .bind(col_str(op, "serialization"))
                .execute(&mut *tx)
                .await?;
            }

            for ev in &wf.workflow_events {
                sqlx::query(&format!(
                    "INSERT INTO {workflow_events} (workflow_uuid, key, value) VALUES ($1, $2, $3)",
                    workflow_events = self.tables.workflow_events
                ))
                .bind(col_str(ev, "workflow_uuid"))
                .bind(col_str(ev, "key"))
                .bind(col_str(ev, "value"))
                .execute(&mut *tx)
                .await?;
            }

            for h in &wf.workflow_events_history {
                sqlx::query(&format!(
                    "INSERT INTO {workflow_events_history} (workflow_uuid, function_id, key, value)
                     VALUES ($1, $2, $3, $4)",
                    workflow_events_history = self.tables.workflow_events_history
                ))
                .bind(col_str(h, "workflow_uuid"))
                .bind(col_i32(h, "function_id"))
                .bind(col_str(h, "key"))
                .bind(col_str(h, "value"))
                .execute(&mut *tx)
                .await?;
            }

            for st in &wf.streams {
                sqlx::query(&format!(
                    "INSERT INTO {streams} (workflow_uuid, key, value, \"offset\", function_id)
                     VALUES ($1, $2, $3, $4, $5)",
                    streams = self.tables.streams
                ))
                .bind(col_str(st, "workflow_uuid"))
                .bind(col_str(st, "key"))
                .bind(col_str(st, "value"))
                .bind(col_i32(st, "offset"))
                .bind(col_i32(st, "function_id"))
                .execute(&mut *tx)
                .await?;
            }
        }
        // Reconstruct `was_forked_from`: any workflow an imported fork points at
        // (via `forked_from`) is a fork source, so mark it — mirroring what
        // `fork_workflow` stamps and what the in-memory backend derives.
        let sources: Vec<String> = workflows
            .iter()
            .filter_map(|wf| col_str(&wf.workflow_status, "forked_from"))
            .collect();
        if !sources.is_empty() {
            sqlx::query(&format!(
                "UPDATE {workflow_status} SET was_forked_from = TRUE WHERE workflow_uuid = ANY($1)",
                workflow_status = self.tables.workflow_status
            ))
            .bind(&sources)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

/// An exported column read as an `i32` (Postgres `INTEGER`), matching the
/// narrower columns (`priority`, `function_id`, `offset`).
fn col_i32(m: &Map<String, Value>, key: &str) -> Option<i32> {
    col_i64(m, key).map(|v| v as i32)
}

/// A `String` column of a Postgres row as a JSON value (`null` when SQL NULL).
fn s_col(row: &sqlx::postgres::PgRow, key: &str) -> Value {
    json!(row.try_get::<Option<String>, _>(key).ok().flatten())
}

/// A `BIGINT` column of a Postgres row as a JSON value (`null` when SQL NULL).
fn i64_col(row: &sqlx::postgres::PgRow, key: &str) -> Value {
    json!(row.try_get::<Option<i64>, _>(key).ok().flatten())
}

/// An `INTEGER` column of a Postgres row as a JSON value (`null` when SQL NULL).
fn i32_col(row: &sqlx::postgres::PgRow, key: &str) -> Value {
    json!(row.try_get::<Option<i32>, _>(key).ok().flatten())
}

/// A `BOOLEAN` column of a Postgres row as a JSON value (`false` when SQL NULL).
fn bool_col(row: &sqlx::postgres::PgRow, key: &str) -> Value {
    json!(row
        .try_get::<Option<bool>, _>(key)
        .ok()
        .flatten()
        .unwrap_or(false))
}

fn export_status_map(row: &sqlx::postgres::PgRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in EXPORT_STATUS_STR_COLS {
        m.insert(c.to_string(), s_col(row, c));
    }
    for &c in EXPORT_STATUS_BIGINT_COLS {
        m.insert(c.to_string(), i64_col(row, c));
    }
    // The one exported status integer that is not BIGINT here: INTEGER on
    // Postgres, BIGINT on SQLite, so it sits outside the shared list.
    m.insert("priority".to_string(), i32_col(row, "priority"));
    for &c in EXPORT_STATUS_BOOL_COLS {
        m.insert(c.to_string(), bool_col(row, c));
    }
    m
}

fn export_op_map(row: &sqlx::postgres::PgRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in &[
        "workflow_uuid",
        "function_name",
        "output",
        "error",
        "child_workflow_id",
        "serialization",
    ] {
        m.insert(c.to_string(), s_col(row, c));
    }
    m.insert("function_id".to_string(), i32_col(row, "function_id"));
    for &c in &["started_at_epoch_ms", "completed_at_epoch_ms"] {
        m.insert(c.to_string(), i64_col(row, c));
    }
    m
}

fn export_event_map(row: &sqlx::postgres::PgRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in &["workflow_uuid", "key", "value"] {
        m.insert(c.to_string(), s_col(row, c));
    }
    m
}

fn export_history_map(row: &sqlx::postgres::PgRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in &["workflow_uuid", "key", "value"] {
        m.insert(c.to_string(), s_col(row, c));
    }
    m.insert("function_id".to_string(), i32_col(row, "function_id"));
    m
}

fn export_stream_map(row: &sqlx::postgres::PgRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in &["workflow_uuid", "key", "value"] {
        m.insert(c.to_string(), s_col(row, c));
    }
    for &c in &["offset", "function_id"] {
        m.insert(c.to_string(), i32_col(row, c));
    }
    m
}

fn row_to_version(row: &sqlx::postgres::PgRow) -> VersionInfo {
    VersionInfo {
        version_id: row.get("version_id"),
        version_name: row.get("version_name"),
        version_timestamp: ms_to_dt(row.get("version_timestamp")),
        created_at: ms_to_dt(row.get("created_at")),
    }
}

fn row_to_queue(row: &sqlx::postgres::PgRow) -> WorkflowQueue {
    // Concurrency columns are `INTEGER` (int4); widen back to the queue's i64/usize.
    let rate_limit = match (
        row.get::<Option<i32>, _>("rate_limit_max"),
        row.get::<Option<f64>, _>("rate_limit_period_sec"),
    ) {
        (Some(limit), Some(period_sec)) => Some(RateLimiter {
            limit: limit as i64,
            period: Duration::from_secs_f64(period_sec),
        }),
        _ => None,
    };
    // Start from the defaults so the fields the table doesn't store
    // (`max_tasks_per_iteration`, `max_polling_interval`) are populated.
    let mut q = WorkflowQueue::new(row.get::<String, _>("name"));
    q.global_concurrency = row.get::<Option<i32>, _>("concurrency").map(|n| n as i64);
    q.worker_concurrency = row
        .get::<Option<i32>, _>("worker_concurrency")
        .map(|n| n as usize);
    q.rate_limit = rate_limit;
    q.priority_enabled = row.get::<bool, _>("priority_enabled");
    q.partitioned = row.get::<bool, _>("partition_queue");
    q.base_polling_interval = Duration::from_secs_f64(row.get::<f64, _>("polling_interval_sec"));
    q
}

/// Encode a schedule's optional context as the stored JSON text (`null` when
/// absent, matching the cross-SDK `context TEXT NOT NULL` column).
fn encode_schedule_context(context: &Option<Value>) -> String {
    context
        .as_ref()
        .and_then(|v| serde_json::to_string(v).ok())
        .unwrap_or_else(|| "null".to_string())
}

/// Decode the stored context text back to an optional value (`null` -> `None`).
fn decode_schedule_context(text: &str) -> Option<Value> {
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Null) => None,
        Ok(v) => Some(v),
        Err(_) => None,
    }
}

/// Map a `workflow_schedules` row to a [`WorkflowSchedule`].
fn row_to_schedule(row: &sqlx::postgres::PgRow) -> Result<WorkflowSchedule> {
    let context: String = row
        .try_get("context")
        .unwrap_or_else(|_| "null".to_string());
    let last_fired: Option<String> = row.try_get("last_fired_at").ok().flatten();
    Ok(WorkflowSchedule {
        schedule_id: row.get("schedule_id"),
        schedule_name: row.get("schedule_name"),
        workflow_name: row.get("workflow_name"),
        schedule: row.get("schedule"),
        status: ScheduleStatus::parse(&row.get::<String, _>("status")),
        context: decode_schedule_context(&context),
        last_fired_at: last_fired
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
            .map(|t| t.with_timezone(&Utc)),
        automatic_backfill: row.try_get("automatic_backfill").unwrap_or(false),
        cron_timezone: row.try_get("cron_timezone").ok().flatten(),
        queue_name: row.try_get("queue_name").ok().flatten(),
    })
}

/// Map an `operation_outputs` row to a [`StepInfo`], decoding `output` per the
/// row's recorded serialization format.
fn row_to_step(serializer: &Serializer, row: &sqlx::postgres::PgRow) -> Result<StepInfo> {
    let fmt: Option<String> = row.try_get("serialization").ok().flatten();
    let output: Option<String> = row.try_get("output").ok().flatten();
    let error: Option<String> = row.try_get("error").ok().flatten();
    Ok(StepInfo {
        step_id: row.get("function_id"),
        name: row.try_get("function_name").unwrap_or_default(),
        output: serialize::decode_opt(serializer, fmt.as_deref(), output.as_deref())?,
        // A recorded failure is decoded to its human message (the envelope's
        // `message` for a portable row), like `WorkflowStatus.error`.
        error: error.map(|e| serialize::decode_error(fmt.as_deref(), &e).0),
        child_workflow_id: row.try_get("child_workflow_id").ok().flatten(),
        started_at: row
            .try_get::<Option<i64>, _>("started_at_epoch_ms")
            .ok()
            .flatten()
            .map(ms_to_dt),
        completed_at: row
            .try_get::<Option<i64>, _>("completed_at_epoch_ms")
            .ok()
            .flatten()
            .map(ms_to_dt),
    })
}

/// Append the WHERE clause shared by `list_workflows` (Postgres dialect).
fn push_list_filters<'a>(qb: &mut QueryBuilder<'a, Postgres>, filter: &'a ListFilter) {
    let mut sep = " WHERE ";
    let mut clause = |qb: &mut QueryBuilder<'a, Postgres>| {
        qb.push(sep);
        sep = " AND ";
    };
    // `col = ANY($n)` for a non-empty value set (OR-match).
    let mut push_in = |qb: &mut QueryBuilder<'a, Postgres>, col: &str, vals: &'a [String]| {
        if vals.is_empty() {
            return;
        }
        clause(qb);
        qb.push(col).push(" = ANY(").push_bind(vals).push(")");
    };
    push_in(qb, "workflow_uuid", &filter.workflow_ids);
    push_in(qb, "name", &filter.name);
    push_in(qb, "status", &filter.status);
    push_in(qb, "queue_name", &filter.queue_name);
    push_in(qb, "application_version", &filter.app_version);
    push_in(qb, "executor_id", &filter.executor_ids);
    push_in(qb, "authenticated_user", &filter.authenticated_users);
    push_in(qb, "forked_from", &filter.forked_from);
    push_in(qb, "parent_workflow_id", &filter.parent_workflow_ids);
    push_in(qb, "schedule_name", &filter.schedule_name);
    if !filter.workflow_id_prefix.is_empty() {
        clause(qb);
        let patterns: Vec<String> = filter
            .workflow_id_prefix
            .iter()
            .map(|p| format!("{p}%"))
            .collect();
        qb.push("workflow_uuid LIKE ANY(").push_bind(patterns);
        qb.push(")");
    }
    if let Some(wf) = filter.was_forked_from {
        // The column is NOT NULL DEFAULT FALSE, so plain equality suffices.
        clause(qb);
        qb.push(if wf {
            "was_forked_from = TRUE"
        } else {
            "was_forked_from = FALSE"
        });
    }
    if let Some(debounced) = filter.is_debounced {
        // NOT NULL DEFAULT FALSE, so plain equality suffices.
        clause(qb);
        qb.push("is_debounced = ").push_bind(debounced);
    }
    if let Some(t) = filter.start_time_ms {
        clause(qb);
        qb.push("created_at >= ").push_bind(t);
    }
    if let Some(t) = filter.end_time_ms {
        clause(qb);
        qb.push("created_at <= ").push_bind(t);
    }
    if let Some(t) = filter.completed_after_ms {
        clause(qb);
        qb.push("completed_at >= ").push_bind(t);
    }
    if let Some(t) = filter.completed_before_ms {
        clause(qb);
        qb.push("completed_at <= ").push_bind(t);
    }
    if let Some(t) = filter.dequeued_after_ms {
        clause(qb);
        qb.push("started_at_epoch_ms >= ").push_bind(t);
    }
    if let Some(t) = filter.dequeued_before_ms {
        clause(qb);
        qb.push("started_at_epoch_ms <= ").push_bind(t);
    }
    if let Some(hp) = filter.has_parent {
        clause(qb);
        qb.push(if hp {
            "parent_workflow_id IS NOT NULL"
        } else {
            "parent_workflow_id IS NULL"
        });
    }
    if let Some(attrs) = &filter.attributes {
        // JSONB containment, served by the partial GIN index on `attributes`.
        clause(qb);
        qb.push("attributes @> ")
            .push_bind(serde_json::Value::Object(attrs.clone()));
    }
    if filter.queues_only {
        clause(qb);
        qb.push("queue_name IS NOT NULL");
    }
}

/// Append the WHERE clause for `get_workflow_aggregates` (Postgres dialect).
fn push_agg_filters<'a>(qb: &mut QueryBuilder<'a, Postgres>, q: &'a WorkflowAggregateQuery) {
    let mut sep = " WHERE ";
    let mut clause = |qb: &mut QueryBuilder<'a, Postgres>| {
        qb.push(sep);
        sep = " AND ";
    };
    let mut push_in = |qb: &mut QueryBuilder<'a, Postgres>, col: &str, vals: &'a [String]| {
        if vals.is_empty() {
            return;
        }
        clause(qb);
        qb.push(col).push(" = ANY(").push_bind(vals).push(")");
    };
    push_in(qb, "status", &q.status);
    push_in(qb, "name", &q.name);
    push_in(qb, "application_version", &q.app_version);
    push_in(qb, "executor_id", &q.executor_ids);
    push_in(qb, "queue_name", &q.queue_names);
    if let Some(prefix) = &q.workflow_id_prefix {
        clause(qb);
        qb.push("workflow_uuid LIKE ")
            .push_bind(format!("{prefix}%"));
    }
    if let Some(t) = q.start_time_ms {
        clause(qb);
        qb.push("created_at >= ").push_bind(t);
    }
    if let Some(t) = q.end_time_ms {
        clause(qb);
        qb.push("created_at <= ").push_bind(t);
    }
    if let Some(t) = q.completed_after_ms {
        clause(qb);
        qb.push("completed_at >= ").push_bind(t);
    }
    if let Some(t) = q.completed_before_ms {
        clause(qb);
        qb.push("completed_at <= ").push_bind(t);
    }
    if let Some(t) = q.dequeued_after_ms {
        clause(qb);
        qb.push("started_at_epoch_ms >= ").push_bind(t);
    }
    if let Some(t) = q.dequeued_before_ms {
        clause(qb);
        qb.push("started_at_epoch_ms <= ").push_bind(t);
    }
}

/// Materialize one `get_workflow_aggregates` group row: read each enabled
/// dimension column (and the computed `time_bucket`) plus the `cnt`.
fn row_to_aggregate(
    row: &sqlx::postgres::PgRow,
    cols: &[(&str, &str)],
    has_bucket: bool,
) -> WorkflowAggregate {
    let mut group: BTreeMap<String, Option<String>> = BTreeMap::new();
    for (key, col) in cols {
        let v: Option<String> = row.try_get(*col).ok().flatten();
        group.insert(key.to_string(), v);
    }
    if has_bucket {
        let b: Option<i64> = row.try_get("time_bucket").ok().flatten();
        group.insert("time_bucket".to_string(), b.map(|x| x.to_string()));
    }
    WorkflowAggregate {
        group,
        count: row.try_get("cnt").ok(),
        min_created_at: row.try_get("min_created_at").ok().flatten(),
        max_queue_wait_ms: row.try_get("max_queue_wait_ms").ok().flatten(),
        max_total_latency_ms: row.try_get("max_total_latency_ms").ok().flatten(),
    }
}

/// Append the WHERE clause for `get_step_aggregates` (Postgres dialect).
fn push_step_agg_filters<'a>(qb: &mut QueryBuilder<'a, Postgres>, q: &'a StepAggregateQuery) {
    let mut sep = " WHERE ";
    let mut clause = |qb: &mut QueryBuilder<'a, Postgres>| {
        qb.push(sep);
        sep = " AND ";
    };
    if !q.status.is_empty() {
        clause(qb);
        qb.push(STEP_STATUS_EXPR)
            .push(" = ANY(")
            .push_bind(&q.status)
            .push(")");
    }
    if !q.function_name.is_empty() {
        clause(qb);
        qb.push("function_name = ANY(")
            .push_bind(&q.function_name)
            .push(")");
    }
    if let Some(prefix) = &q.workflow_id_prefix {
        clause(qb);
        qb.push("workflow_uuid LIKE ")
            .push_bind(format!("{prefix}%"));
    }
    if let Some(t) = q.completed_after_ms {
        clause(qb);
        qb.push("completed_at_epoch_ms >= ").push_bind(t);
    }
    if let Some(t) = q.completed_before_ms {
        clause(qb);
        qb.push("completed_at_epoch_ms <= ").push_bind(t);
    }
}

/// Materialize one `get_step_aggregates` group row.
fn row_to_step_aggregate(
    row: &sqlx::postgres::PgRow,
    dims: &[(&str, &str)],
    has_bucket: bool,
    want_count: bool,
    want_duration: bool,
) -> StepAggregate {
    let mut group: BTreeMap<String, Option<String>> = BTreeMap::new();
    for (key, _) in dims {
        let v: Option<String> = row.try_get(*key).ok().flatten();
        group.insert(key.to_string(), v);
    }
    if has_bucket {
        let b: Option<i64> = row.try_get("time_bucket").ok().flatten();
        group.insert("time_bucket".to_string(), b.map(|x| x.to_string()));
    }
    StepAggregate {
        group,
        count: want_count.then(|| row.try_get("cnt").unwrap_or(0)),
        max_duration_ms: want_duration
            .then(|| row.try_get("max_dur").ok().flatten())
            .flatten(),
    }
}

#[cfg(test)]
mod notify_hub_tests {
    use super::*;

    #[tokio::test]
    async fn a_signal_before_the_wait_is_kept() {
        let hub = Arc::new(NotifyHub::default());
        let sub = hub.subscribe("k".into());
        hub.signal("k");
        tokio::time::timeout(Duration::from_millis(100), sub.notify.notified())
            .await
            .expect("the permit stored by the early signal completes the wait");
    }

    #[tokio::test]
    async fn every_subscriber_on_a_payload_wakes() {
        let hub = Arc::new(NotifyHub::default());
        let first = hub.subscribe("k".into());
        let second = hub.subscribe("k".into());
        hub.signal("k");
        for sub in [&first, &second] {
            tokio::time::timeout(Duration::from_millis(100), sub.notify.notified())
                .await
                .expect("each subscription has its own permit");
        }
    }

    #[tokio::test]
    async fn dropping_a_subscription_deregisters_it() {
        let hub = Arc::new(NotifyHub::default());
        let kept = hub.subscribe("k".into());
        let dropped = hub.subscribe("k".into());
        drop(dropped);
        assert_eq!(hub.waiters.lock().unwrap()["k"].len(), 1);
        drop(kept);
        assert!(hub.waiters.lock().unwrap().is_empty());
    }
}

#[cfg(test)]
mod migration_set_tests {
    /// A marker that no longer matches would quietly apply the trigger DDL.
    #[test]
    fn listen_notify_ddl_is_found() {
        for (version, marker) in super::LISTEN_NOTIFY_DDL {
            let migration = super::MIGRATOR
                .iter()
                .find(|m| m.version == version)
                .expect("embedded");
            let Some(marker) = marker else { continue };
            let (kept, tail) = migration.sql.split_once(marker).expect("marker");
            assert!(!kept.contains("notifications_function"), "{version}");
            assert!(tail.contains("_function()"), "{version}");
        }
    }

    #[test]
    fn embedded_migrations_are_well_formed() {
        crate::migrate::check_embedded(&super::MIGRATOR);
    }
}

#[cfg(test)]
mod pool_size_tests {
    use super::take_pool_max_conns;

    #[test]
    fn taken_from_the_query_and_stripped() {
        let (url, size) =
            take_pool_max_conns("postgres://u:p@h/db?sslmode=require&pool_max_conns=20").unwrap();
        assert_eq!(url, "postgres://u:p@h/db?sslmode=require");
        assert_eq!(size, Some(20));
        let (url, size) = take_pool_max_conns("postgres://u:p@h/db?pool_max_conns=3").unwrap();
        assert_eq!(url, "postgres://u:p@h/db");
        assert_eq!(size, Some(3));
        let (url, size) = take_pool_max_conns("postgres://u:p@h/db").unwrap();
        assert_eq!(url, "postgres://u:p@h/db");
        assert_eq!(size, None);
    }

    #[test]
    fn rejects_a_bad_size() {
        for bad in ["0", "1", "many"] {
            assert!(take_pool_max_conns(&format!("postgres://h/db?pool_max_conns={bad}")).is_err());
        }
    }
}
