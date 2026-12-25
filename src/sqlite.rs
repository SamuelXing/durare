use crate::error::{Error, Result};
use crate::provider::{
    col_bool, col_i64, col_str, decode_roles, dedup_or, encode_roles, group_stream_rows,
    holder_outcome, is_terminal, nonexistent_or, queue_partitions_sql, workflow_agg_selects,
    CancelOptions, DebounceOutcome, DebounceRequest, DequeueRequest, ExportedWorkflow, ForkParams,
    ListFilter, ManagementCall, NotificationInfo, NotificationInsert, RecordedColumns,
    RecordedStep, RecoveryClaim, RecoveryClaimRequest, StateProvider, StepAggregate,
    StepAggregateQuery, StepInfo, StepListOptions, StepOutcome, VersionInfo, WorkflowAggregate,
    WorkflowAggregateQuery, WorkflowStatus, EXPORT_STATUS_BIGINT_COLS, EXPORT_STATUS_BOOL_COLS,
    EXPORT_STATUS_STR_COLS, STATUS_CANCELLED, STATUS_DELAYED, STATUS_ENQUEUED, STATUS_ERROR,
    STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED, STATUS_PENDING, STATUS_SUCCESS, STATUS_SUSPENDED,
    STEP_STATUS_EXPR, STREAM_CLOSED_SENTINEL,
};
use crate::schedule::{
    object_schedule_conflict, ScheduleFilter, ScheduleStatus, ScheduleUpdate, WorkflowSchedule,
    ORDINARY_SCHEDULE,
};
use crate::serialize::{self, Serializer};
use crate::tx::{TransactionOptions, Tx, TxBody};
use crate::{RateLimiter, WorkflowQueue};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{json, Map, Value};
use sqlx::sqlite::{Sqlite, SqliteConnectOptions, SqlitePool, SqlitePoolOptions};
use sqlx::{Connection as _, Executor as _};
use sqlx::{QueryBuilder, Row};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

/// A run's payload column: the row in the payload table `$table` when there
/// is one (the reference SDKs write there since shared migration 109), and
/// the `workflow_status` column otherwise.
/// The `workflow_status` columns [`row_to_status`] reads besides the three
/// payload columns.
macro_rules! status_cols {
    () => {
        "workflow_uuid, name, status, executor_id, \
         application_version, queue_name, queue_partition_key, priority, deduplication_id, recovery_attempts, \
         parent_workflow_id, workflow_timeout_ms, workflow_deadline_epoch_ms, \
         started_at_epoch_ms, rate_limited, delay_until_epoch_ms, completed_at, forked_from, \
         authenticated_user, assumed_role, authenticated_roles, class_name, config_name, \
         serialization, created_at, updated_at, attributes, schedule_name, \
         debounce_deadline_epoch_ms, is_debounced"
    };
}

macro_rules! payload_col {
    ($table:literal, $col:literal) => {
        concat!(
            "COALESCE((SELECT p.",
            $col,
            " FROM ",
            $table,
            " p WHERE p.workflow_uuid = workflow_status.workflow_uuid), workflow_status.",
            $col,
            ") AS ",
            $col
        )
    };
}

const SELECT_COLS: &str = concat!(
    payload_col!("workflow_input", "inputs"),
    ", ",
    payload_col!("workflow_output", "output"),
    ", ",
    payload_col!("workflow_output", "error"),
    ", ",
    status_cols!()
);

/// SQLite-backed [`StateProvider`].
///
/// Gives durable, crash-recoverable state without running a database server —
/// the embedded counterpart to [`crate::PostgresProvider`], using the same
/// canonical DBOS schema. A file URL (`sqlite://durare.db`) survives process
/// restarts; `sqlite::memory:` is handy for tests within a single process.
pub struct SqliteProvider {
    pool: SqlitePool,
    /// Format used when *encoding* stored values; decoding follows each row's
    /// recorded format. See [`crate::Serializer`].
    serializer: Serializer,
    /// This instance's identity; binds system data sources to it.
    identity: crate::provider::ProviderIdentity,
    /// Whether `init` verifies the schema instead of creating and migrating it.
    skip_migrations: bool,
}

impl SqliteProvider {
    async fn insert_status_on(
        &self,
        connection: &mut sqlx::SqliteConnection,
        s: &WorkflowStatus,
        adopt: bool,
    ) -> Result<Option<(WorkflowStatus, bool)>> {
        let conflict = if adopt {
            "ON CONFLICT DO NOTHING"
        } else {
            "ON CONFLICT (workflow_uuid) DO NOTHING"
        };
        // The token of this insert is the run's `creator_xid`, and its
        // `owner_xid` too when the run starts out `PENDING`, as on Postgres.
        let created = sqlx::query(&format!(
            "INSERT INTO workflow_status
                 (workflow_uuid, name, inputs, status, executor_id, application_version,
                  queue_name, queue_partition_key, priority, deduplication_id, parent_workflow_id,
                  workflow_timeout_ms, workflow_deadline_epoch_ms, delay_until_epoch_ms,
                  authenticated_user, assumed_role, authenticated_roles, class_name, config_name,
                  serialization, created_at, updated_at, attributes, schedule_name,
                  debounce_deadline_epoch_ms, is_debounced, creator_xid, owner_xid)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                     ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27,
                     CASE WHEN ?4 = 'PENDING' THEN ?27 END)
             {conflict}",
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
        .bind(encode_attributes(&s.attributes)?)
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
            "SELECT {SELECT_COLS} FROM workflow_status WHERE workflow_uuid = ?"
        ))
        .bind(&s.id)
        .fetch_optional(&mut *connection)
        .await?;
        Ok(row.map(|row| (row_to_status(&self.serializer, &row), created)))
    }

    /// Connect using a sqlx SQLite URL, e.g. `sqlite://durare.db` (created if
    /// missing) or `sqlite::memory:`. Every connection is configured for
    /// write-heavy concurrent use: foreign keys on (the schema's `ON DELETE
    /// CASCADE` relationships require them), WAL journaling (concurrent reads
    /// alongside writes; the setting is database-wide and sticks),
    /// `synchronous = NORMAL` (safe under WAL, much faster than `FULL`), and a
    /// 5s busy timeout so writers block on lock conflicts instead of failing.
    pub async fn connect(database_url: &str) -> Result<Self> {
        let opts = SqliteConnectOptions::from_str(database_url)?
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
            .busy_timeout(std::time::Duration::from_secs(5));
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect_with(opts)
            .await?;
        Ok(Self::from_pool(pool))
    }

    /// Build a provider from an existing pool.
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self {
            pool,
            serializer: Serializer::default(),
            identity: crate::provider::ProviderIdentity::new(),
            skip_migrations: false,
        }
    }

    /// A [`SqliteDataSource`](crate::SqliteDataSource) over this provider's
    /// own pool, for application tables that live **in the system database**.
    /// [`transaction_on`](crate::DurableContext::transaction_on) then takes
    /// the single-commit fast path — writes and checkpoint in one transaction,
    /// with the body on the native `&mut sqlx::SqliteConnection`; no
    /// completion table is used or created. A durare extension; see
    /// `PostgresProvider::system_datasource` for the full story, including
    /// the trust note (the connection is unrestricted by design — the
    /// application owns the database).
    pub fn system_datasource(&self) -> crate::SqliteDataSource {
        crate::SqliteDataSource::system(self.pool.clone(), self.identity.clone())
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
        let row = sqlx::query(
            "SELECT function_name, output, error, started_at_epoch_ms
             FROM operation_outputs
             WHERE workflow_uuid = ? AND function_id = ?",
        )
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
        let status: std::result::Result<Option<String>, _> =
            sqlx::query_scalar("SELECT status FROM workflow_status WHERE workflow_uuid = ?")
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

    /// Choose the format new values are encoded with (see [`crate::Serializer`]).
    pub fn with_serializer(mut self, serializer: Serializer) -> Self {
        self.serializer = serializer;
        self
    }

    /// Verify the system schema on `init` instead of creating and migrating
    /// it. `init` then changes nothing: it reads the recorded schema version
    /// and fails if the schema is missing or older than this binary needs. See
    /// `PostgresProvider::skip_migrations`.
    ///
    /// [`connect`](Self::connect) still creates a missing database file, which
    /// then fails this check as an unmigrated one.
    pub fn skip_migrations(mut self) -> Self {
        self.skip_migrations = true;
        self
    }
}

fn ms_to_dt(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or_else(Utc::now)
}

fn row_to_status(serializer: &Serializer, row: &sqlx::sqlite::SqliteRow) -> WorkflowStatus {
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
        attributes: row
            .try_get::<Option<String>, _>("attributes")
            .ok()
            .flatten()
            .and_then(|t| serde_json::from_str(&t).ok()),
        queue_partition_key: row.try_get("queue_partition_key").ok().flatten(),
        priority: row.get::<i64, _>("priority") as i32,
        dedup_id: row.try_get("deduplication_id").ok().flatten(),
        // `recovery_attempts INTEGER DEFAULT 0` is nullable, so a writer that
        // omits it leaves SQL NULL and a plain `get` panics. Unset means no
        // recovery has been attempted: zero.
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

impl SqliteProvider {
    /// The outcome already recorded at `(workflow_id, seq)`, read on
    /// `executor`: what a `recv` there serves instead of consuming (a recorded
    /// timeout is `Value::Null`), and how a lost checkpoint is classified. A
    /// different step name at the position is a divergent replay.
    async fn recorded_output_on<'e, E: sqlx::SqliteExecutor<'e>>(
        &self,
        executor: E,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<Option<Value>> {
        let row: Option<RecordedColumns> = sqlx::query_as(
            "SELECT function_name, output, error, serialization FROM operation_outputs
                 WHERE workflow_uuid = ? AND function_id = ?",
        )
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
    async fn checkpoint_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        output: &str,
        serialization: Option<&str>,
    ) -> Result<bool> {
        let inserted = land_step(
            sqlx::query(&insert_step(
                "workflow_uuid, function_id, function_name, output, serialization,
             completed_at_epoch_ms",
            ))
            .bind(workflow_id)
            .bind(seq)
            .bind(step_name)
            .bind(output)
            .bind(serialization)
            .bind(Utc::now().timestamp_millis()),
            &mut *conn,
            workflow_id,
        )
        .await?;
        Ok(inserted)
    }

    /// [`checkpoint_on`](Self::checkpoint_on) with a null output: the record a
    /// send or stream write leaves. It does not refresh the workflow's
    /// executor id.
    async fn checkpoint_null_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<bool> {
        let output = self.serializer.encode(&Value::Null)?;
        self.checkpoint_on(
            conn,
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
        tx: sqlx::Transaction<'c, sqlx::Sqlite>,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<Option<sqlx::Transaction<'c, sqlx::Sqlite>>> {
        Ok(self
            .claim_step_or_recorded(tx, workflow_id, seq, step_name)
            .await?
            .ok())
    }

    /// [`claim_step`](Self::claim_step), handing back what the rival
    /// recorded when the position is already held.
    async fn claim_step_or_recorded<'c>(
        &self,
        mut tx: sqlx::Transaction<'c, sqlx::Sqlite>,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<std::result::Result<sqlx::Transaction<'c, sqlx::Sqlite>, Value>> {
        if self
            .checkpoint_null_on(&mut tx, workflow_id, seq, step_name)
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

    /// Mirrors the Postgres row lock for symmetry; on SQLite `BEGIN IMMEDIATE`
    /// already serializes writers, so this only checks the row is readable.
    async fn lock_streams_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        workflow_id: &str,
    ) -> Result<()> {
        let held: Option<Option<String>> =
            sqlx::query_scalar("SELECT owner_xid FROM workflow_status WHERE workflow_uuid = ?")
                .bind(workflow_id)
                .fetch_optional(&mut *conn)
                .await?;
        crate::provider::still_owned(workflow_id, held)
    }

    /// [`StateProvider::insert_notifications`] in the transaction on `conn`,
    /// so a workflow send can share the one that checkpoints it. After the
    /// messages, every receiver another SDK parked on one of their topics is
    /// made due, for that SDK to re-enqueue.
    async fn insert_notifications_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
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
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
            "INSERT INTO notifications
                 (message_uuid, destination_uuid, topic, message, serialization, created_at_epoch_ms) ",
        );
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
        // Destinations and topics are matched as two sets, as on Postgres. The
        // status can be tested in WHERE here: there is one writer at a time.
        let topics: Vec<&str> = rows.iter().map(|r| r.topic.as_str()).collect();
        sqlx::query(
            "UPDATE workflow_status SET delay_until_epoch_ms = 0
             WHERE status = ?3
               AND workflow_uuid IN (SELECT value FROM json_each(?1))
               AND suspend_key IN (SELECT value FROM json_each(?2))",
        )
        .bind(serde_json::to_string(&dests)?)
        .bind(serde_json::to_string(&topics)?)
        .bind(STATUS_SUSPENDED)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// [`StateProvider::write_stream`] on `conn`, so a workflow write can share
    /// the transaction that checkpoints it.
    async fn write_stream_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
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

        let closed: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM streams WHERE workflow_uuid = ? AND key = ? AND value = ? LIMIT 1",
        )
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

        sqlx::query(
            "INSERT INTO streams (workflow_uuid, key, value, \"offset\", function_id, serialization)
             SELECT ?, ?, ?, COALESCE(
                 (SELECT MAX(\"offset\") FROM streams WHERE workflow_uuid = ? AND key = ?), -1
             ) + 1, ?, ?",
        )
        .bind(workflow_id)
        .bind(key)
        .bind(&stored)
        .bind(workflow_id)
        .bind(key)
        .bind(function_id)
        .bind(&ser)
        .execute(&mut *conn)
        .await
        .map_err(|e| nonexistent_or(e, workflow_id))?;

        Ok(())
    }

    /// [`StateProvider::upsert_event`] on `executor`, so a workflow set can
    /// share the transaction that checkpoints it.
    async fn upsert_event_on<'e, E: sqlx::SqliteExecutor<'e>>(
        &self,
        executor: E,
        workflow_id: &str,
        key: &str,
        value: Value,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO workflow_events (workflow_uuid, key, value, serialization)
             VALUES (?, ?, ?, ?)
             ON CONFLICT (workflow_uuid, key)
             DO UPDATE SET value = excluded.value, serialization = excluded.serialization",
        )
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
    async fn set_workflow_attributes_on<'e, E: sqlx::SqliteExecutor<'e>>(
        &self,
        executor: E,
        id: &str,
        attributes: Option<&serde_json::Map<String, Value>>,
    ) -> Result<()> {
        // Replace-not-merge; an empty map clears to NULL (the reference shape).
        // Stored as TEXT — filtering requires Postgres, storage does not.
        let value = attributes
            .filter(|m| !m.is_empty())
            .map(|m| serde_json::to_string(&Value::Object(m.clone())))
            .transpose()?;
        let res = sqlx::query(
            "UPDATE workflow_status SET attributes = ?, updated_at = ?
             WHERE workflow_uuid = ?",
        )
        .bind(value)
        .bind(Utc::now().timestamp_millis())
        .bind(id)
        .execute(executor)
        .await?;
        if res.rows_affected() == 0 {
            return Err(Error::nonexistent_workflow(id));
        }
        Ok(())
    }
}

/// The system schema's migrations, embedded at compile time.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations/sqlite");

// A cancelled or failed migration must not return a connection with foreign
// keys disabled to the pool. Successful migrations restore its pragmas first.
struct MigrationConnection(Option<sqlx::pool::PoolConnection<Sqlite>>);

impl Drop for MigrationConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.0.as_mut() {
            conn.close_on_drop();
        }
    }
}

/// Old durare SQLite schemas omitted defaults that peer writers rely on.
/// Repair them before publishing the shared version, without changing the
/// checksums of the legacy migrations or allocating a peer's migration number.
async fn repair_timestamp_defaults(conn: &mut sqlx::SqliteConnection) -> Result<()> {
    const NOW: &str = "(CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER))";
    for (table, columns) in [
        ("workflow_status", &["created_at", "updated_at"][..]),
        ("notifications", &["created_at_epoch_ms"][..]),
        (
            "application_versions",
            &["version_timestamp", "created_at"][..],
        ),
        ("queues", &["created_at", "updated_at"][..]),
    ] {
        let info = sqlx::query(&format!("PRAGMA table_info(\"{table}\")"))
            .fetch_all(&mut *conn)
            .await?;
        let missing: Vec<&str> = columns
            .iter()
            .copied()
            .filter(|column| {
                info.iter().any(|row| {
                    row.get::<String, _>("name") == *column
                        && row.get::<Option<String>, _>("dflt_value").is_none()
                })
            })
            .collect();
        if missing.is_empty() {
            continue;
        }
        let mut ddl: String =
            sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE type='table' AND name=?")
                .bind(table)
                .fetch_one(&mut *conn)
                .await?;
        for column in missing {
            // Match the exact declaration written by our unchanged migration
            // files. Refuse unfamiliar DDL rather than guessing how to edit it.
            let old = format!("{column} INTEGER NOT NULL");
            if !ddl.contains(&old) {
                return Err(Error::app(format!("cannot add the shared timestamp default to {table}.{column}: unexpected column declaration")));
            }
            ddl = ddl.replacen(&old, &format!("{old} DEFAULT {NOW}"), 1);
        }
        let objects: Vec<String> = sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE tbl_name=? AND type IN ('index', 'trigger') AND sql IS NOT NULL")
            .bind(table).fetch_all(&mut *conn).await?;
        let body = ddl
            .split_once('(')
            .ok_or_else(|| Error::app("invalid table definition"))?
            .1;
        let temporary = format!("__durare_defaults_{table}");
        conn.execute(format!("CREATE TABLE \"{temporary}\" ({body}").as_str())
            .await?;
        let names = info
            .iter()
            .map(|row| format!("\"{}\"", row.get::<String, _>("name").replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute(
            format!("INSERT INTO \"{temporary}\" ({names}) SELECT {names} FROM \"{table}\"")
                .as_str(),
        )
        .await?;
        conn.execute(format!("DROP TABLE \"{table}\"").as_str())
            .await?;
        conn.execute(format!("ALTER TABLE \"{temporary}\" RENAME TO \"{table}\"").as_str())
            .await?;
        for sql in objects {
            conn.execute(sql.as_str()).await?;
        }
    }
    if sqlx::query("PRAGMA foreign_key_check")
        .fetch_optional(&mut *conn)
        .await?
        .is_some()
    {
        return Err(Error::app(
            "foreign key violation while adopting the shared SQLite schema",
        ));
    }
    Ok(())
}

/// The version the shared ledger records; `None` before it exists or has its
/// row.
async fn ledger_version(conn: &mut sqlx::SqliteConnection) -> Result<Option<i64>> {
    let read = sqlx::query_scalar(&format!(
        "SELECT version FROM {ledger} LIMIT 1",
        ledger = crate::migrate::LEDGER
    ))
    .fetch_optional(conn)
    .await;
    match read {
        Ok(version) => Ok(version),
        Err(sqlx::Error::Database(db)) if db.message().contains("no such table") => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// The newest version durare's legacy sqlx ledger applied, if that table exists.
async fn legacy_ledger_version(conn: &mut sqlx::SqliteConnection) -> Result<Option<i64>> {
    let exists: i64 =
        sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(crate::migrate::LEGACY_LEDGER)
            .fetch_one(&mut *conn)
            .await?;
    if exists == 0 {
        return Ok(None);
    }
    Ok(sqlx::query_scalar(&format!(
        "SELECT max(version) FROM {legacy} WHERE success",
        legacy = crate::migrate::LEGACY_LEDGER
    ))
    .fetch_one(conn)
    .await?)
}

/// The schema version this database is at: the shared ledger, or the legacy
/// one for a durare database no new binary has initialised yet.
async fn recorded_schema_version(conn: &mut sqlx::SqliteConnection) -> Result<Option<i64>> {
    match ledger_version(conn).await? {
        Some(version) => Ok(Some(version)),
        None => legacy_ledger_version(conn).await,
    }
}

/// Move the ledger's single row to `version`, creating it on first use, the way
/// the other SDKs write it.
async fn record_schema_version(conn: &mut sqlx::SqliteConnection, version: i64) -> Result<()> {
    let updated = sqlx::query(&format!(
        "UPDATE {ledger} SET version = ?",
        ledger = crate::migrate::LEDGER
    ))
    .bind(version)
    .execute(&mut *conn)
    .await?
    .rows_affected();
    if updated == 0 {
        sqlx::query(&format!(
            "INSERT INTO {ledger} (version) VALUES (?)",
            ledger = crate::migrate::LEDGER
        ))
        .bind(version)
        .execute(conn)
        .await?;
    }
    Ok(())
}

/// The writes a workflow can make to other workflows, on a connection the
/// caller chooses, so a workflow's call can share the transaction that
/// checkpoints it.
impl SqliteProvider {
    /// [`StateProvider::cancel_workflows_with_options`] on `conn`.
    async fn cancel_workflows_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        ids: &[String],
        options: CancelOptions,
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let now = Utc::now().timestamp_millis();
        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new("");
        if options.cancel_children {
            qb.push("WITH RECURSIVE targets AS (SELECT workflow_uuid FROM workflow_status WHERE workflow_uuid IN (");
            push_bind_list(&mut qb, ids);
            qb.push(") OR parent_workflow_id IN (");
            push_bind_list(&mut qb, ids);
            qb.push(") UNION SELECT w.workflow_uuid FROM workflow_status w JOIN targets t ON w.parent_workflow_id = t.workflow_uuid) ");
        }
        qb.push("UPDATE workflow_status SET status = ");
        qb.push_bind(STATUS_CANCELLED)
            .push(", completed_at = ")
            .push_bind(now)
            .push(", started_at_epoch_ms = NULL, queue_name = NULL, deduplication_id = NULL, owner_xid = NULL, updated_at = ")
            .push_bind(now)
            .push(" WHERE workflow_uuid IN (");
        if options.cancel_children {
            qb.push("SELECT workflow_uuid FROM targets");
        } else {
            push_bind_list(&mut qb, ids);
        }
        qb.push(") AND status NOT IN (");
        push_bind_list(&mut qb, &[STATUS_SUCCESS, STATUS_ERROR, STATUS_CANCELLED]);
        qb.push(")");
        qb.build().execute(&mut *conn).await?;
        Ok(())
    }

    /// [`StateProvider::resume_workflows`] on `conn`.
    async fn resume_workflows_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        ids: &[String],
    ) -> Result<Vec<String>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let now = Utc::now().timestamp_millis();
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new("UPDATE workflow_status SET status = ");
        qb.push_bind(STATUS_PENDING)
            .push(", recovery_attempts = 0, workflow_deadline_epoch_ms = NULL, deduplication_id = NULL, started_at_epoch_ms = NULL, completed_at = NULL, owner_xid = NULL, updated_at = ")
            .push_bind(now)
            .push(" WHERE workflow_uuid IN (");
        push_bind_list(&mut qb, ids);
        qb.push(") AND status NOT IN (");
        push_bind_list(&mut qb, &[STATUS_SUCCESS, STATUS_ERROR]);
        qb.push(") RETURNING workflow_uuid");
        let resumed = qb
            .build_query_scalar::<String>()
            .fetch_all(&mut *conn)
            .await?;
        Ok(resumed)
    }

    /// [`StateProvider::enqueue_existing`] on `conn`.
    async fn enqueue_existing_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        id: &str,
        queue: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE workflow_status
             SET status = ?, queue_name = ?, executor_id = '', owner_xid = NULL,
                 started_at_epoch_ms = NULL, updated_at = ?
             WHERE workflow_uuid = ?",
        )
        .bind(STATUS_ENQUEUED)
        .bind(queue)
        .bind(Utc::now().timestamp_millis())
        .bind(id)
        .execute(&mut *conn)
        .await?;
        Ok(())
    }

    /// [`StateProvider::set_workflow_delay`] on `conn`.
    async fn set_workflow_delay_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        id: &str,
        delay_until_ms: i64,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE workflow_status SET delay_until_epoch_ms = ?, updated_at = ?
             WHERE workflow_uuid = ? AND status = ?",
        )
        .bind(delay_until_ms)
        .bind(Utc::now().timestamp_millis())
        .bind(id)
        .bind(STATUS_DELAYED)
        .execute(&mut *conn)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// [`StateProvider::delete_workflows`] in the transaction `tx`.
    async fn delete_workflows_on(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
        ids: &[String],
        delete_children: bool,
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        // ON DELETE CASCADE removes each workflow's event / stream rows. Steps
        // and payload rows are deleted by name in the same transaction: neither
        // has a foreign key.
        let mut qb: QueryBuilder<Sqlite> = if delete_children {
            let mut qb = QueryBuilder::new(
                "WITH RECURSIVE targets AS (
                     SELECT workflow_uuid FROM workflow_status WHERE workflow_uuid IN (",
            );
            push_bind_list(&mut qb, ids);
            qb.push(
                ")
                     UNION
                     SELECT w.workflow_uuid FROM workflow_status w
                       JOIN targets t ON w.parent_workflow_id = t.workflow_uuid
                 )
                 DELETE FROM workflow_status
                 WHERE workflow_uuid IN (SELECT workflow_uuid FROM targets)",
            );
            qb
        } else {
            let mut qb = QueryBuilder::new("DELETE FROM workflow_status WHERE workflow_uuid IN (");
            push_bind_list(&mut qb, ids);
            qb.push(")");
            qb
        };
        qb.push(" RETURNING workflow_uuid");
        let mut gone: Vec<String> = qb.build_query_scalar().fetch_all(&mut **tx).await?;
        // The ids asked for go too, so a run already gone leaves nothing.
        gone.extend_from_slice(ids);
        delete_dependents(tx, &gone).await
    }

    /// [`StateProvider::fork_workflow_with_timeout`] in the transaction `tx`.
    async fn fork_workflow_on(
        &self,
        tx: &mut sqlx::Transaction<'_, Sqlite>,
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

        let inserted = sqlx::query(concat!(
            "INSERT INTO workflow_status
                 (workflow_uuid, status, name, inputs, serialization, executor_id,
                  application_version, application_id, forked_from, recovery_attempts,
                  authenticated_user, assumed_role, authenticated_roles,
                  class_name, config_name, queue_name, queue_partition_key,
                  attributes, created_at, updated_at, workflow_timeout_ms)
             SELECT ?, ?, name, ",
            payload_col!("workflow_input", "inputs"),
            ", serialization, '',
                    COALESCE(?, application_version), application_id, ?, 0,
                    authenticated_user, assumed_role, authenticated_roles,
                    class_name, config_name, ?, ?, attributes, ?, ?, ?
             FROM workflow_status WHERE workflow_uuid = ?
             ON CONFLICT (workflow_uuid) DO NOTHING",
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
        .bind(now)
        .bind(timeout_ms)
        .bind(original_id)
        .execute(&mut **tx)
        .await?;
        if inserted.rows_affected() == 0 {
            // Either there was nothing to fork, or the id is taken.
            let taken: Option<i32> =
                sqlx::query_scalar("SELECT 1 FROM workflow_status WHERE workflow_uuid = ?")
                    .bind(new_id)
                    .fetch_optional(&mut **tx)
                    .await?;
            return Err(match taken {
                Some(_) => Error::workflow_target_conflict(new_id),
                None => Error::nonexistent_workflow(original_id),
            });
        }

        sqlx::query("UPDATE workflow_status SET was_forked_from = TRUE WHERE workflow_uuid = ?")
            .bind(original_id)
            .execute(&mut **tx)
            .await?;

        if start_step > 0 {
            sqlx::query(
                "INSERT INTO operation_outputs
                     (workflow_uuid, function_id, function_name, output, error,
                      child_workflow_id, serialization)
                 SELECT ?, function_id, function_name, output, error,
                        child_workflow_id, serialization
                 FROM operation_outputs WHERE workflow_uuid = ? AND function_id < ?",
            )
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
impl StateProvider for SqliteProvider {
    fn provider_identity(&self) -> Option<&crate::provider::ProviderIdentity> {
        Some(&self.identity)
    }

    async fn ping(&self) -> Result<()> {
        // One round trip proves reachability and that the system schema is at
        // least the version this binary embeds; a database no new binary has
        // initialised yet is read from its legacy ledger instead.
        let mut conn = self.pool.acquire().await?;
        let recorded = recorded_schema_version(&mut conn).await?;
        crate::migrate::check_current(recorded, crate::migrate::latest(&MIGRATOR))
    }

    async fn reset(&self) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        // The runs go first and take their dependents with them.
        for table in crate::migrate::SYSTEM_TABLES {
            sqlx::query(&format!("DELETE FROM {table}"))
                .execute(&mut *tx)
                .await?;
        }
        Ok(tx.commit().await?)
    }

    async fn init(&self) -> Result<()> {
        if self.skip_migrations {
            return self.ping().await.map_err(crate::migrate::not_migrating);
        }
        let latest = crate::migrate::latest(&MIGRATOR);
        // The common case, a database already at this version, costs one read.
        let mut conn = self.pool.acquire().await?;
        if ledger_version(&mut conn)
            .await?
            .is_some_and(|version| version >= latest)
        {
            return Ok(());
        }
        // Everything else happens in one `BEGIN IMMEDIATE` transaction, so two
        // processes starting together apply the pending set once.
        let mut guarded = MigrationConnection(Some(conn));
        let conn = guarded.0.as_mut().expect("migration connection");
        let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
            .fetch_one(&mut **conn)
            .await?;
        let legacy_alter: i64 = sqlx::query_scalar("PRAGMA legacy_alter_table")
            .fetch_one(&mut **conn)
            .await?;
        // SQLite's create/copy/drop/rename procedure preserves dependent rows.
        // Legacy rename handling leaves views and foreign-key references at the
        // final table name while that name is temporarily absent.
        conn.execute("PRAGMA foreign_keys = OFF; PRAGMA legacy_alter_table = ON")
            .await?;
        let mut tx = conn.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {ledger} (version BIGINT NOT NULL PRIMARY KEY)",
            ledger = crate::migrate::LEDGER
        ))
        .execute(&mut *tx)
        .await?;
        let recorded = ledger_version(&mut tx).await?;
        let applied = match recorded {
            Some(version) => version,
            None => {
                // A database durare migrated before it kept the shared ledger
                // records its version in sqlx's; adopt that once.
                let legacy = legacy_ledger_version(&mut tx).await?.unwrap_or(0);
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
            // Tables without a ledger: a database something else created and
            // left unrecorded. Migration 1 would fail on them less clearly.
            let occupied: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'workflow_status'",
            )
            .fetch_one(&mut *tx)
            .await?;
            if occupied > 0 {
                return Err(Error::app(crate::migrate::UNRECORDED_SCHEMA));
            }
        }
        for migration in crate::migrate::pending(&MIGRATOR, applied) {
            (&mut *tx).execute(&*migration.sql).await?;
            tracing::info!(
                version = migration.version,
                "applied system schema migration"
            );
        }
        repair_timestamp_defaults(&mut tx).await?;
        let reached = applied.max(latest);
        if recorded != Some(reached) {
            record_schema_version(&mut tx, reached).await?;
        }
        tx.commit().await?;
        conn.execute(
            format!(
                "PRAGMA foreign_keys = {foreign_keys}; PRAGMA legacy_alter_table = {legacy_alter}"
            )
            .as_str(),
        )
        .await?;
        drop(guarded.0.take());
        Ok(())
    }

    fn serializer(&self) -> serialize::Serializer {
        self.serializer.clone()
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
        let row = sqlx::query(
            "SELECT workflow_uuid FROM workflow_status \
             WHERE queue_name = ? AND deduplication_id = ? LIMIT 1",
        )
        .bind(queue_name)
        .bind(dedup_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|r| r.get("workflow_uuid")))
    }

    async fn get_workflow_status(&self, id: &str) -> Result<Option<WorkflowStatus>> {
        let row = sqlx::query(&format!(
            "SELECT {SELECT_COLS} FROM workflow_status WHERE workflow_uuid = ?"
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
        // its place, so it goes in the same transaction.
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query(&format!(
            "UPDATE workflow_status
             SET status = ?,
                 output = COALESCE(?, output),
                 error  = COALESCE(?, error),
                 completed_at = COALESCE(?, completed_at),
                 deduplication_id = CASE WHEN ? THEN NULL ELSE deduplication_id END,
                 owner_xid = CASE WHEN ? = 'PENDING' THEN owner_xid ELSE NULL END,
                 updated_at = ?
             WHERE workflow_uuid = ?{guard} AND (?9 IS NULL OR owner_xid = ?9)",
        ))
        .bind(status)
        .bind(&output_str)
        .bind(error)
        .bind(completed)
        .bind(terminal)
        .bind(status)
        .bind(now)
        .bind(id)
        // The execution writing its own outcome must still own the run.
        .bind(crate::execution::owner_of(id).as_deref())
        .execute(&mut *tx)
        .await?;
        let updated = res.rows_affected() > 0;
        if updated && (output_str.is_some() || error.is_some()) {
            sqlx::query("DELETE FROM workflow_output WHERE workflow_uuid = ?")
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(updated)
    }

    async fn get_step_result(&self, workflow_id: &str, seq: i32) -> Result<Option<RecordedStep>> {
        let row = sqlx::query(
            "SELECT function_name, output, error, serialization FROM operation_outputs
             WHERE workflow_uuid = ? AND function_id = ?",
        )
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
        let won = {
            let mut conn = self.pool.acquire().await?;
            land_step(
                sqlx::query(&insert_step(
                    "workflow_uuid, function_id, function_name, output, error, serialization,
             started_at_epoch_ms, completed_at_epoch_ms",
                ))
                .bind(workflow_id)
                .bind(seq)
                .bind(name)
                .bind(&output_col)
                .bind(&error_col)
                .bind(self.serializer.name())
                .bind(started_at_ms)
                .bind(completed_at_ms),
                &mut conn,
                workflow_id,
            )
            .await?
        };

        // Winning the checkpoint proves this executor is the one actually
        // running the workflow; refresh the row's executor_id so it reports
        // that. Best-effort — a failure never fails the checkpoint itself.
        // (Two statements, unlike Postgres's single CTE: SQLite has no
        // data-modifying CTEs, and the round trip is in-process anyway.)
        if won {
            if let Some(executor) = executor_id {
                if let Err(e) = sqlx::query(
                    "UPDATE workflow_status SET executor_id = ?
                     WHERE workflow_uuid = ? AND (executor_id IS NULL OR executor_id <> ?)",
                )
                .bind(executor)
                .bind(workflow_id)
                .bind(executor)
                .execute(&self.pool)
                .await
                {
                    tracing::warn!(
                        workflow = %workflow_id,
                        error = %e,
                        "failed to refresh workflow executor id after step checkpoint"
                    );
                }
            }
            // Winning means the stored row is exactly this write — no
            // read-back.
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
        let row = sqlx::query(
            "SELECT function_name, output, error, serialization, started_at_epoch_ms
             FROM operation_outputs
             WHERE workflow_uuid = ? AND function_id = ?",
        )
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
        // SQLite runs every transaction serializably, so the isolation level and
        // read-only flag are advisory here. We still retry on SQLITE_BUSY /
        // SQLITE_LOCKED, the SQLite analog of a transaction conflict.
        use crate::tx::TransactionAttempt;
        let name = opts.name.as_str();
        // Replay: a previously recorded outcome — a committed success or a durable
        // failure written by an earlier exhausted run — is returned immediately,
        // ahead of the retry loops (a recorded failure is terminal, not a fresh
        // error to be retried; otherwise a replay would spin the user-retry loop
        // through its backoff before returning it). The `ON CONFLICT DO NOTHING`
        // inserts below guard the write side; there is a single writer per
        // (workflow_id, seq).
        if let Some(r) = sqlx::query(
            "SELECT function_name, output, error, serialization FROM operation_outputs
             WHERE workflow_uuid = ? AND function_id = ?",
        )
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
        // OUTER loop: the user-facing retry policy for application errors (see the
        // Postgres provider for the shared design). Conflicts (SQLITE_BUSY /
        // SQLITE_LOCKED) and transient DB errors are handled by the inner loop —
        // retried unbounded until they clear or the workflow is cancelled — and
        // don't count against this budget.
        let mut user_attempt: u32 = 0;
        loop {
            let mut conflict_attempt: u32 = 0;
            let body_err = 'conflict: loop {
                let outcome = async {
                    let mut tx = self.pool.begin().await?;
                    // Run the user's body against this transaction. (Replay is
                    // handled up front, before the retry loops.)
                    let body_result = {
                        let mut h = Tx::sqlite(&mut tx);
                        body(&mut h).await
                    };
                    match body_result {
                        // Success. SQLite treats `read_only` as advisory, but
                        // the semantics must match Postgres (which rejects any
                        // write in a read-only transaction): commit the read,
                        // then checkpoint ordinary-step-style — at-least-once
                        // is harmless for a pure read, and
                        // `record_step_result` classifies any rival row.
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
                            let won = land_step(sqlx::query(&insert_step(
                                "workflow_uuid, function_id, function_name, output, serialization,
                                 started_at_epoch_ms, completed_at_epoch_ms",
                            ))
                            .bind(workflow_id)
                            .bind(seq)
                            .bind(name)
                            .bind(&encoded)
                            .bind(self.serializer.name())
                            .bind(started_at_ms)
                            .bind(Utc::now().timestamp_millis()), &mut tx, workflow_id).await?;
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
                        // Any error rolls back the body's writes so the step stays
                        // atomic. Nothing is recorded here: a conflict or transient DB
                        // error retries on a fresh tx, an application error is left for
                        // the outer user-retry loop (recorded only once the budget is
                        // spent).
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
                    // A conflict (SQLITE_BUSY / SQLITE_LOCKED) or transient DB error:
                    // retry on a fresh transaction, unbounded, backing off and bailing
                    // if the workflow is cancelled. Matches Go/Python, which retry
                    // these until they clear rather than failing under contention.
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
            // A body error reached the user-retry policy: retry the whole body if
            // the budget allows and the predicate accepts, otherwise record the
            // failure durably and surface the same representation as replay.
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
            let won = {
                let mut conn = self.pool.acquire().await?;
                land_step(
                    sqlx::query(&insert_step(
                        "workflow_uuid, function_id, function_name, error, serialization,
                 started_at_epoch_ms, completed_at_epoch_ms",
                    ))
                    .bind(workflow_id)
                    .bind(seq)
                    .bind(name)
                    .bind(&encoded_err)
                    .bind(self.serializer.name())
                    .bind(started_at_ms)
                    .bind(Utc::now().timestamp_millis()),
                    &mut conn,
                    workflow_id,
                )
                .await?
            };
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
        // A plain (deferred) transaction suffices for claim-once here: each queue
        // has a single dispatch loop (one per `launch`), which iterates its
        // partitions sequentially, so two dequeue transactions never scan the
        // same queue's rows at once, and SQLite is single-process. Postgres needs
        // FOR UPDATE + snapshot isolation only because dispatchers race across
        // processes; Go's SQLite `BEGIN IMMEDIATE` is defense-in-depth for that
        // model and not required under this one.
        let mut tx = self.pool.begin().await?;

        let mut max_tasks = req.max_tasks;

        // A partitioned queue scopes every count and the candidate scan to one
        // partition key; a non-partitioned queue (`None`) leaves them unscoped.
        let part = req.partition_key.as_deref();
        let part_clause = if part.is_some() {
            " AND queue_partition_key = ?"
        } else {
            ""
        };

        if let (Some(limit), Some(period_ms)) = (req.rate_limit_max, req.rate_limit_period_ms) {
            let sql = format!(
                "SELECT COUNT(*) FROM workflow_status
                 WHERE queue_name = ? AND rate_limited = TRUE
                   AND status NOT IN (?, ?) AND started_at_epoch_ms > ?{part_clause}"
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
            let sql = format!(
                "SELECT COUNT(*) FROM workflow_status WHERE queue_name = ? AND status = ?{part_clause}"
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

        // A row's version must match this executor's exactly; unversioned rows
        // (NULL, e.g. client-enqueued) are claimable only by the fleet
        // running the LATEST registered application version — otherwise a
        // stale-version executor could claim work whose handlers it no longer
        // has. No registered versions ⇒ treat this executor as latest.
        let is_latest = sqlx::query_scalar::<_, String>(
            "SELECT version_name FROM application_versions
             ORDER BY version_timestamp DESC LIMIT 1",
        )
        .fetch_optional(&mut *tx)
        .await?
        .is_none_or(|latest| latest == req.app_version);
        // Byte-identical to Go/Python/TypeScript's gate. An unversioned row is
        // NULL, never `''` — admitting `''` here would let durare claim rows no
        // other SDK's executor can see.
        let version_clause = if is_latest {
            "(application_version = ? OR application_version IS NULL)"
        } else {
            "application_version = ?"
        };
        let sql = format!(
            "SELECT workflow_uuid FROM workflow_status
             WHERE queue_name = ? AND status = ?
               AND {version_clause}{part_clause}
             ORDER BY priority ASC, created_at ASC
             LIMIT ?"
        );
        let mut q = sqlx::query_scalar(&sql)
            .bind(&req.queue_name)
            .bind(STATUS_ENQUEUED)
            .bind(&req.app_version);
        if let Some(p) = part {
            q = q.bind(p);
        }
        let ids: Vec<String> = q.bind(max_tasks).fetch_all(&mut *tx).await?;

        let rate_limited = req.rate_limit_max.is_some();
        let owner = crate::provider::claim_token();
        let mut claimed = Vec::with_capacity(ids.len());
        for id in &ids {
            let row = sqlx::query(&format!(
                "UPDATE workflow_status
                 SET status = ?, executor_id = ?, application_version = ?,
                     started_at_epoch_ms = ?, rate_limited = ?, updated_at = ?,
                     owner_xid = ?,
                     workflow_deadline_epoch_ms = CASE
                         WHEN workflow_timeout_ms IS NOT NULL AND workflow_deadline_epoch_ms IS NULL
                         THEN ? + workflow_timeout_ms
                         ELSE workflow_deadline_epoch_ms
                     END
                 WHERE workflow_uuid = ? AND status = ?
                 RETURNING {SELECT_COLS}"
            ))
            .bind(STATUS_PENDING)
            .bind(&req.executor_id)
            // Same normalization as `WorkflowStatus::app_version_opt`: an
            // empty-version executor must not stamp `''` onto a row it claims.
            .bind(Some(req.app_version.as_str()).filter(|v| !v.is_empty()))
            .bind(now_ms)
            .bind(rate_limited)
            .bind(now_ms)
            .bind(&*owner)
            .bind(now_ms)
            .bind(id)
            .bind(STATUS_ENQUEUED)
            .fetch_optional(&mut *tx)
            .await?;
            if let Some(r) = row {
                claimed.push(row_to_status(&self.serializer, &r));
            }
        }

        tx.commit().await?;
        Ok(claimed)
    }

    async fn transition_delayed_workflows(&self, now_ms: i64) -> Result<u64> {
        let res = sqlx::query(
            "UPDATE workflow_status
             SET status = ?, delay_until_epoch_ms = NULL, updated_at = ?,
                 deduplication_id = CASE WHEN is_debounced THEN NULL ELSE deduplication_id END
             WHERE status = ? AND delay_until_epoch_ms <= ?",
        )
        .bind(STATUS_ENQUEUED)
        .bind(now_ms)
        .bind(STATUS_DELAYED)
        .bind(now_ms)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    async fn queue_partitions(&self, queue_name: &str) -> Result<Vec<String>> {
        let keys: Vec<String> = sqlx::query_scalar(&queue_partitions_sql("workflow_status"))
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
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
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
        let tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let Some(mut tx) = self.claim_step(tx, workflow_id, seq, step_name).await? else {
            return Ok(());
        };
        self.insert_notifications_on(&mut tx, rows).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn consume_notification(
        &self,
        workflow_id: &str,
        topic: &str,
        seq: i32,
        step_name: &str,
    ) -> Result<Option<Value>> {
        // Claim and checkpoint in one transaction: a crash between them would
        // otherwise lose the message. IMMEDIATE takes the writer lock up front:
        // the transaction reads before it writes, and two deferred readers
        // that both try to upgrade deadlock instead of queueing.
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;

        // A rival may already have settled this position; serve that instead.
        if let Some(recorded) = self
            .recorded_output_on(&mut *tx, workflow_id, seq, step_name)
            .await?
        {
            return Ok(Some(recorded));
        }

        let claimed: Option<(String, Option<String>)> = sqlx::query_as(
            "UPDATE notifications SET consumed = TRUE, consumed_by_function_id = ?3
             WHERE message_uuid = (
                 SELECT message_uuid FROM notifications
                 WHERE destination_uuid = ?1 AND topic = ?2 AND consumed = FALSE
                 ORDER BY created_at_epoch_ms ASC
                 LIMIT 1
             ) AND consumed = FALSE
             RETURNING message, serialization",
        )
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
                &mut tx,
                workflow_id,
                seq,
                step_name,
                &message,
                fmt.as_deref(),
            )
            .await?;
        if !inserted {
            // Mirrors the Postgres path; IMMEDIATE holds the writer lock from
            // the read above, so a rival cannot reach this on SQLite.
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
            .await
    }

    async fn set_event_from_workflow(
        &self,
        workflow_id: &str,
        seq: i32,
        step_name: &str,
        key: &str,
        value: Value,
    ) -> Result<()> {
        let tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let Some(mut tx) = self.claim_step(tx, workflow_id, seq, step_name).await? else {
            return Ok(());
        };
        self.upsert_event_on(&mut *tx, workflow_id, key, value)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_event_value(&self, workflow_id: &str, key: &str) -> Result<Option<Value>> {
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT value, serialization FROM workflow_events WHERE workflow_uuid = ? AND key = ?",
        )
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
        if filter.attributes.is_some() {
            return Err(Error::app(
                "filtering workflows by attributes is not supported on SQLite; \
                 use a Postgres system database to filter by attributes",
            ));
        }
        let cols = list_select_cols(filter);
        let mut qb: QueryBuilder<Sqlite> =
            QueryBuilder::new(format!("SELECT {cols} FROM workflow_status"));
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
        let rows = qb.build().fetch_all(&self.pool).await?;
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

        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new("SELECT ");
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
        qb.push(" FROM workflow_status");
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

        let rows = qb.build().fetch_all(&self.pool).await?;
        Ok(rows
            .iter()
            .map(|r| row_to_aggregate(r, &cols, bucket.is_some()))
            .collect())
    }

    async fn get_step_aggregates(&self, query: &StepAggregateQuery) -> Result<Vec<StepAggregate>> {
        let dims = query.group_exprs();
        let bucket = query.time_bucket_ms.filter(|b| *b > 0);

        let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new("SELECT ");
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
        // At least one select is guaranteed by the engine; emit a stable order.
        let mut sel = Vec::new();
        if query.select_count {
            sel.push("COUNT(*) AS cnt");
        }
        if query.select_max_duration_ms {
            sel.push("MAX(completed_at_epoch_ms - started_at_epoch_ms) AS max_dur");
        }
        qb.push(sel.join(", "));
        qb.push(" FROM operation_outputs");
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

        let rows = qb.build().fetch_all(&self.pool).await?;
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
        let mut conn = self.pool.acquire().await?;
        self.enqueue_existing_on(&mut conn, id, queue).await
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
        if ids.is_empty() {
            return Ok(());
        }
        let mut conn = self.pool.acquire().await?;
        self.cancel_workflows_on(&mut conn, ids, options).await
    }

    async fn resume_workflows(&self, ids: &[String]) -> Result<Vec<String>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.pool.acquire().await?;
        self.resume_workflows_on(&mut conn, ids).await
    }

    async fn delete_workflows(&self, ids: &[String], delete_children: bool) -> Result<()> {
        let mut tx = self.pool.begin().await?;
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
        // so a large backlog is many short write transactions — under WAL,
        // long writes starve every other writer in the process.
        //
        // The status list is redundant given the `completed_at` bound and kept
        // as a second line of defence: a stray row with both a terminal-looking
        // `completed_at` and a live status must never be collected.
        let mut total = 0u64;
        loop {
            let mut tx = self.pool.begin().await?;
            let deleted: Vec<String> = sqlx::query_scalar(
                "DELETE FROM workflow_status
                 WHERE workflow_uuid IN (
                     SELECT workflow_uuid FROM workflow_status
                     WHERE completed_at < ? AND status NOT IN (?, ?, ?, ?)
                     LIMIT ?)
                 RETURNING workflow_uuid",
            )
            .bind(cutoff)
            .bind(STATUS_PENDING)
            .bind(STATUS_ENQUEUED)
            .bind(STATUS_DELAYED)
            .bind(STATUS_SUSPENDED)
            .bind(crate::provider::GC_BATCH)
            .fetch_all(&mut *tx)
            .await?;
            delete_dependents(&mut tx, &deleted).await?;
            tx.commit().await?;
            total += deleted.len() as u64;
            if deleted.len() < crate::provider::GC_BATCH as usize {
                return Ok(total);
            }
        }
    }

    async fn nth_newest_completed_at(&self, threshold: i64) -> Result<Option<i64>> {
        // `IS NOT NULL` matches the partial index created by migration 36, so
        // this is a covering index scan rather than a scan of the whole table.
        Ok(sqlx::query_scalar(
            "SELECT completed_at FROM workflow_status
             WHERE completed_at IS NOT NULL
             ORDER BY completed_at DESC
             LIMIT 1 OFFSET ?",
        )
        .bind(threshold - 1)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn debounce_delayed_workflow(
        &self,
        req: &DebounceRequest<'_>,
    ) -> Result<DebounceOutcome> {
        let inputs = serialize::encode_input(&self.serializer, req.input)?;
        // The deadline caps the push-back: CASE rather than min() so the
        // statement reads the same on both dialects. A miss is re-read by the
        // holder lookup, and the caller bounces again on anything that moved
        // in between.
        //
        // The new input also replaces the payload row of a run a peer created,
        // which every reader would otherwise take over the column.
        let mut tx = self.pool.begin().await?;
        let bounced: Option<String> = sqlx::query_scalar(
            "UPDATE workflow_status
             SET delay_until_epoch_ms = CASE
                   WHEN debounce_deadline_epoch_ms IS NOT NULL AND debounce_deadline_epoch_ms < ?1
                   THEN debounce_deadline_epoch_ms ELSE ?1 END,
                 inputs = ?2, serialization = ?3, updated_at = ?4
             WHERE name = ?5 AND queue_name = ?6 AND deduplication_id = ?7
               AND status = ?8 AND is_debounced = TRUE
               AND COALESCE(class_name, '') = COALESCE(?9, '')
               AND COALESCE(config_name, '') = COALESCE(?10, '')
             RETURNING workflow_uuid",
        )
        .bind(req.delay_until_ms)
        .bind(&inputs)
        .bind(self.serializer.name())
        .bind(Utc::now().timestamp_millis())
        .bind(req.workflow_name)
        .bind(req.queue_name)
        .bind(req.dedup_id)
        .bind(STATUS_DELAYED)
        .bind(req.class_name)
        .bind(req.config_name)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(id) = bounced {
            sqlx::query("UPDATE workflow_input SET inputs = ? WHERE workflow_uuid = ?")
                .bind(&inputs)
                .bind(&id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            return Ok(DebounceOutcome::Bounced(id));
        }
        drop(tx);
        // The partial unique index admits at most one holder.
        let holder = sqlx::query_as(
            "SELECT name, is_debounced, class_name, config_name FROM workflow_status
             WHERE queue_name = ?1 AND deduplication_id = ?2",
        )
        .bind(req.queue_name)
        .bind(req.dedup_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(holder_outcome(holder))
    }

    async fn set_workflow_delay(&self, id: &str, delay_until_ms: i64) -> Result<bool> {
        let mut conn = self.pool.acquire().await?;
        self.set_workflow_delay_on(&mut conn, id, delay_until_ms)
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
        let tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let Some(mut tx) = self.claim_step(tx, workflow_id, seq, step_name).await? else {
            return Ok(());
        };
        self.set_workflow_attributes_on(&mut *tx, id, attributes)
            .await?;
        tx.commit().await?;
        Ok(())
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
        let tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        // The checkpoint goes in first, as on Postgres; here the write lock
        // already keeps a second execution out.
        let mut tx = match self
            .claim_step_or_recorded(tx, workflow_id, seq, step_name)
            .await?
        {
            Ok(tx) => tx,
            Err(recorded) => return Ok(recorded),
        };
        let output = match call {
            ManagementCall::Cancel { ids, options } => {
                self.cancel_workflows_on(&mut tx, ids, *options).await?;
                Value::Null
            }
            ManagementCall::Resume { ids, queue } => {
                for id in self.resume_workflows_on(&mut tx, ids).await? {
                    self.enqueue_existing_on(&mut tx, &id, queue).await?;
                }
                let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
                    "SELECT workflow_uuid FROM workflow_status WHERE workflow_uuid IN (",
                );
                push_bind_list(&mut qb, ids);
                qb.push(")");
                let existing: Vec<String> = qb.build_query_scalar().fetch_all(&mut *tx).await?;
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
                self.set_workflow_delay_on(&mut tx, id, *delay_until_ms)
                    .await?,
            ),
        };
        if !output.is_null() {
            sqlx::query(
                "UPDATE operation_outputs SET output = ?
                 WHERE workflow_uuid = ? AND function_id = ?",
            )
            .bind(self.serializer.encode(&output)?)
            .bind(workflow_id)
            .bind(seq)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(output)
    }

    async fn claim_for_recovery(&self, req: &RecoveryClaimRequest<'_>) -> Result<RecoveryClaim> {
        let now = Utc::now().timestamp_millis();
        let attempts = req.expected_attempts + 1;
        // Every arm carries the same compare-and-set predicate: the row is
        // still PENDING, still owned by the executor the sweep observed, and
        // still at the attempt count it observed. One UPDATE per claim — the
        // predicate, not a transaction, is the arbiter.
        let cas = "WHERE workflow_uuid = ? AND status = ? AND executor_id = ? \
                   AND recovery_attempts = ?";

        let set = if attempts > req.max_attempts {
            // This dispatch would exceed the cap: park the row instead.
            "status = 'MAX_RECOVERY_ATTEMPTS_EXCEEDED', recovery_attempts = recovery_attempts + 1,
             deduplication_id = NULL, owner_xid = NULL, started_at_epoch_ms = NULL,
             completed_at = ?, updated_at = ?"
        } else if req.requeue {
            // Give the row back to its queue; the dispatcher's own atomic
            // ENQUEUED → PENDING claim admits exactly one runner.
            "status = 'ENQUEUED', recovery_attempts = recovery_attempts + 1,
             started_at_epoch_ms = NULL, owner_xid = NULL, updated_at = ?"
        } else {
            // Claim it for direct re-dispatch by this executor.
            "recovery_attempts = recovery_attempts + 1, executor_id = ?,
             owner_xid = ?, updated_at = ?"
        };
        let sql = format!("UPDATE workflow_status SET {set} {cas}");
        let owner = crate::provider::claim_token();
        let mut q = sqlx::query(&sql);
        if attempts > req.max_attempts {
            // The completion instant of a parked run.
            q = q.bind(now);
        } else if !req.requeue {
            q = q.bind(req.new_executor).bind(&*owner);
        }
        let res = q
            .bind(now)
            .bind(req.workflow_id)
            .bind(STATUS_PENDING)
            .bind(req.expected_executor)
            .bind(req.expected_attempts)
            .execute(&self.pool)
            .await?;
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
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let parent =
            sqlx::query("SELECT status, owner_xid FROM workflow_status WHERE workflow_uuid = ?")
                .bind(parent_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| Error::nonexistent_workflow(parent_id))?;
        // A parent taken from the calling execution starts no child.
        crate::provider::still_owned(parent_id, Some(parent.get("owner_xid")))?;
        if let Some(step) = sqlx::query(
            "SELECT function_name, child_workflow_id FROM operation_outputs
             WHERE workflow_uuid = ? AND function_id = ?",
        )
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
        let (canonical, created) = match self
            .insert_status_on(&mut tx, &child, return_existing)
            .await?
        {
            Some(run) => run,
            None => {
                // BEGIN IMMEDIATE owns SQLite's writer lock. A conflicting
                // dedup slot cannot disappear between the insert and this read.
                let row = sqlx::query(&format!(
                    "SELECT {SELECT_COLS} FROM workflow_status WHERE queue_name = ? AND deduplication_id = ?"
                ))
                .bind(&child.queue_name)
                .bind(&child.dedup_id)
                .fetch_one(&mut *tx)
                .await?;
                (row_to_status(&self.serializer, &row), false)
            }
        };
        crate::provider::check_child_target(&canonical, &child)?;
        let recorded = sqlx::query(
            "INSERT INTO operation_outputs
                 (workflow_uuid, function_id, function_name, child_workflow_id, started_at_epoch_ms)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT (workflow_uuid, function_id) DO NOTHING",
        )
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
        {
            let mut conn = self.pool.acquire().await?;
            land_step(
                sqlx::query(&insert_step(
                    "workflow_uuid, function_id, function_name, child_workflow_id",
                ))
                .bind(parent_id)
                .bind(seq)
                .bind(name)
                .bind(child_id),
                &mut conn,
                parent_id,
            )
            .await?;
        }
        Ok(())
    }

    async fn check_child_workflow(
        &self,
        parent_id: &str,
        seq: i32,
    ) -> Result<Option<(String, String)>> {
        let row = sqlx::query(
            "SELECT child_workflow_id, function_name FROM operation_outputs
             WHERE workflow_uuid = ? AND function_id = ?",
        )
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
        let rows = sqlx::query(&format!(
            "SELECT function_id, function_name, {output}, error, child_workflow_id,
                    started_at_epoch_ms, completed_at_epoch_ms, serialization
             FROM operation_outputs
             WHERE workflow_uuid = ?
             ORDER BY function_id ASC LIMIT ? OFFSET ?",
            output = if options.load_output {
                "output"
            } else {
                "NULL AS output"
            },
        ))
        .bind(workflow_id)
        .bind(options.limit.filter(|n| *n >= 0).unwrap_or(-1))
        .bind(options.offset.unwrap_or(0).max(0))
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| row_to_step(&self.serializer, r))
            .collect()
    }

    async fn get_step_name(&self, workflow_id: &str, seq: i32) -> Result<Option<String>> {
        let name: Option<String> = sqlx::query_scalar(
            "SELECT function_name FROM operation_outputs
             WHERE workflow_uuid = ? AND function_id = ?",
        )
        .bind(workflow_id)
        .bind(seq)
        .fetch_optional(&self.pool)
        .await?;
        Ok(name)
    }

    async fn record_patch(&self, workflow_id: &str, seq: i32, name: &str) -> Result<()> {
        {
            let mut conn = self.pool.acquire().await?;
            land_step(
                sqlx::query(&insert_step("workflow_uuid, function_id, function_name"))
                    .bind(workflow_id)
                    .bind(seq)
                    .bind(name),
                &mut conn,
                workflow_id,
            )
            .await?;
        }
        Ok(())
    }

    async fn write_stream(
        &self,
        workflow_id: &str,
        key: &str,
        value: Option<Value>,
        function_id: i32,
    ) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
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
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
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
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT value, serialization FROM streams
             WHERE workflow_uuid = ? AND key = ? AND \"offset\" >= ?
             ORDER BY \"offset\" ASC",
        )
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
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT key, value, serialization FROM workflow_events
             WHERE workflow_uuid = ? ORDER BY key ASC",
        )
        .bind(workflow_id)
        .fetch_all(&self.pool)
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
        let rows: Vec<(String, String, Option<String>, i64, bool)> = sqlx::query_as(
            "SELECT topic, message, serialization, created_at_epoch_ms, consumed
             FROM notifications WHERE destination_uuid = ?
             ORDER BY created_at_epoch_ms ASC",
        )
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
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT key, value, serialization FROM streams
             WHERE workflow_uuid = ? ORDER BY key ASC, \"offset\" ASC",
        )
        .bind(workflow_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(group_stream_rows(&self.serializer, rows)?)
    }

    async fn create_schedule(&self, schedule: &WorkflowSchedule) -> Result<()> {
        sqlx::query(
            "INSERT INTO workflow_schedules (
                 schedule_id, schedule_name, workflow_name, schedule, status, context,
                 last_fired_at, automatic_backfill, cron_timezone, queue_name
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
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
        let mut qb = QueryBuilder::<Sqlite>::new(
            "UPDATE workflow_schedules SET schedule_name = schedule_name",
        );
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
        let mut taken: QueryBuilder<Sqlite> = QueryBuilder::new(format!(
            "SELECT schedule_name FROM workflow_schedules \
             WHERE NOT ({ORDINARY_SCHEDULE}) AND schedule_name IN ("
        ));
        let names: Vec<&str> = schedules.iter().map(|s| s.schedule_name.as_str()).collect();
        push_bind_list(&mut taken, &names);
        taken.push(") ORDER BY schedule_name LIMIT 1");
        let taken: Option<String> = taken.build_query_scalar().fetch_optional(&mut *tx).await?;
        // For the message only, as on Postgres.
        if let Some(name) = taken {
            return Err(object_schedule_conflict(&name));
        }
        for s in schedules {
            sqlx::query(&format!(
                "DELETE FROM workflow_schedules WHERE schedule_name = ? AND {ORDINARY_SCHEDULE}"
            ))
            .bind(&s.schedule_name)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "INSERT INTO workflow_schedules (
                     schedule_id, schedule_name, workflow_name, schedule, status, context,
                     last_fired_at, automatic_backfill, cron_timezone, queue_name
                 ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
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
             last_fired_at, automatic_backfill, cron_timezone, queue_name FROM workflow_schedules \
             WHERE {ORDINARY_SCHEDULE}"
        ));
        let mut sep = " AND ";
        if !filter.statuses.is_empty() {
            qb.push(sep).push("status IN (");
            let mut list = qb.separated(", ");
            for st in &filter.statuses {
                list.push_bind(st.as_str());
            }
            qb.push(")");
            sep = " AND ";
        }
        if !filter.workflow_names.is_empty() {
            qb.push(sep).push("workflow_name IN (");
            let mut list = qb.separated(", ");
            for n in &filter.workflow_names {
                list.push_bind(n);
            }
            qb.push(")");
            sep = " AND ";
        }
        if !filter.name_prefixes.is_empty() {
            qb.push(sep).push("(");
            let mut sub = " ";
            for p in &filter.name_prefixes {
                qb.push(sub).push("schedule_name LIKE ");
                qb.push_bind(format!("{p}%"));
                sub = " OR ";
            }
            qb.push(")");
        }
        qb.push(" ORDER BY schedule_name ASC");

        let rows = qb.build().fetch_all(&self.pool).await?;
        rows.iter().map(row_to_schedule).collect()
    }

    async fn set_schedule_status(&self, name: &str, status: ScheduleStatus) -> Result<bool> {
        let res = sqlx::query(&format!(
            "UPDATE workflow_schedules SET status = ? WHERE schedule_name = ? AND {ORDINARY_SCHEDULE}"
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
            "UPDATE workflow_schedules SET last_fired_at = ? WHERE schedule_name = ? AND {ORDINARY_SCHEDULE}"
        ))
        .bind(at)
        .bind(name)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn delete_schedule(&self, name: &str) -> Result<bool> {
        let res = sqlx::query(&format!(
            "DELETE FROM workflow_schedules WHERE schedule_name = ? AND {ORDINARY_SCHEDULE}"
        ))
        .bind(name)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    async fn create_application_version(&self, version_name: &str) -> Result<()> {
        let now = Utc::now().timestamp_millis();
        sqlx::query(
            "INSERT INTO application_versions \
             (version_id, version_name, version_timestamp, created_at) \
             VALUES (?, ?, ?, ?) ON CONFLICT (version_name) DO NOTHING",
        )
        .bind(uuid::Uuid::new_v4().to_string())
        .bind(version_name)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_application_versions(&self) -> Result<Vec<VersionInfo>> {
        let rows = sqlx::query(
            "SELECT version_id, version_name, version_timestamp, created_at \
             FROM application_versions ORDER BY version_timestamp DESC",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(row_to_version).collect())
    }

    async fn get_latest_application_version(&self) -> Result<Option<VersionInfo>> {
        let row = sqlx::query(
            "SELECT version_id, version_name, version_timestamp, created_at \
             FROM application_versions ORDER BY version_timestamp DESC LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.as_ref().map(row_to_version))
    }

    async fn set_latest_application_version(&self, version_name: &str) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE application_versions SET version_timestamp = ? WHERE version_name = ?",
        )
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
        let sql = format!(
            "INSERT INTO queues \
             (queue_id, name, concurrency, worker_concurrency, rate_limit_max, \
              rate_limit_period_sec, priority_enabled, partition_queue, \
              polling_interval_sec, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) {conflict}"
        );
        sqlx::query(&sql)
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(&queue.name)
            .bind(queue.global_concurrency)
            .bind(queue.worker_concurrency.map(|n| n as i64))
            .bind(queue.rate_limit.as_ref().map(|r| r.limit))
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
        let rows = sqlx::query(
            "SELECT name, concurrency, worker_concurrency, rate_limit_max, \
             rate_limit_period_sec, priority_enabled, partition_queue, polling_interval_sec \
             FROM queues ORDER BY name",
        )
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
                let children: Vec<(String,)> = sqlx::query_as(
                    "SELECT workflow_uuid FROM workflow_status \
                     WHERE parent_workflow_id = ? ORDER BY workflow_uuid ASC",
                )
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
            let status_row = sqlx::query("SELECT * FROM workflow_status WHERE workflow_uuid = ?")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;
            let Some(status_row) = status_row else {
                return Err(Error::nonexistent_workflow(id));
            };
            let mut workflow_status = export_status_map(&status_row);
            // The payload tables win over the status columns, as on every read.
            let payload = sqlx::query(
                "SELECT (SELECT inputs FROM workflow_input WHERE workflow_uuid = ?1) AS inputs,
                        (SELECT output FROM workflow_output WHERE workflow_uuid = ?1) AS output,
                        (SELECT error FROM workflow_output WHERE workflow_uuid = ?1) AS error",
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
            for col in ["inputs", "output", "error"] {
                if let Some(v) = payload.get::<Option<String>, _>(col) {
                    workflow_status.insert(col.to_owned(), json!(v));
                }
            }

            let op_rows = sqlx::query(
                "SELECT * FROM operation_outputs WHERE workflow_uuid = ? ORDER BY function_id ASC",
            )
            .bind(id)
            .fetch_all(&mut *tx)
            .await?;
            let operation_outputs = op_rows.iter().map(export_op_map).collect();

            let event_rows = sqlx::query(
                "SELECT * FROM workflow_events WHERE workflow_uuid = ? ORDER BY key ASC",
            )
            .bind(id)
            .fetch_all(&mut *tx)
            .await?;
            let workflow_events = event_rows.iter().map(export_event_map).collect();

            let history_rows = sqlx::query(
                "SELECT * FROM workflow_events_history WHERE workflow_uuid = ? \
                 ORDER BY function_id ASC, key ASC",
            )
            .bind(id)
            .fetch_all(&mut *tx)
            .await?;
            let workflow_events_history = history_rows.iter().map(export_history_map).collect();

            let stream_rows = sqlx::query(
                "SELECT * FROM streams WHERE workflow_uuid = ? ORDER BY key ASC, \"offset\" ASC",
            )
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
            sqlx::query(
                "INSERT INTO workflow_status
                     (workflow_uuid, status, name, authenticated_user, assumed_role,
                      authenticated_roles, output, error, executor_id, created_at, updated_at,
                      application_version, application_id, class_name, config_name,
                      recovery_attempts, queue_name, workflow_timeout_ms,
                      workflow_deadline_epoch_ms, started_at_epoch_ms, deduplication_id, inputs,
                      priority, queue_partition_key, forked_from, parent_workflow_id,
                      delay_until_epoch_ms, serialization, was_forked_from, completed_at,
                      schedule_name, debounce_deadline_epoch_ms, is_debounced)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                         ?, ?, ?, ?, ?, ?, ?, ?)",
            )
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
            .bind(col_i64(s, "priority"))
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
                sqlx::query(
                    "INSERT INTO operation_outputs
                         (workflow_uuid, function_id, function_name, output, error,
                          child_workflow_id, started_at_epoch_ms, completed_at_epoch_ms, serialization)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(col_str(op, "workflow_uuid"))
                .bind(col_i64(op, "function_id"))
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
                sqlx::query(
                    "INSERT INTO workflow_events (workflow_uuid, key, value) VALUES (?, ?, ?)",
                )
                .bind(col_str(ev, "workflow_uuid"))
                .bind(col_str(ev, "key"))
                .bind(col_str(ev, "value"))
                .execute(&mut *tx)
                .await?;
            }

            for h in &wf.workflow_events_history {
                sqlx::query(
                    "INSERT INTO workflow_events_history (workflow_uuid, function_id, key, value)
                     VALUES (?, ?, ?, ?)",
                )
                .bind(col_str(h, "workflow_uuid"))
                .bind(col_i64(h, "function_id"))
                .bind(col_str(h, "key"))
                .bind(col_str(h, "value"))
                .execute(&mut *tx)
                .await?;
            }

            for st in &wf.streams {
                sqlx::query(
                    "INSERT INTO streams (workflow_uuid, key, value, \"offset\", function_id)
                     VALUES (?, ?, ?, ?, ?)",
                )
                .bind(col_str(st, "workflow_uuid"))
                .bind(col_str(st, "key"))
                .bind(col_str(st, "value"))
                .bind(col_i64(st, "offset"))
                .bind(col_i64(st, "function_id"))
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
            let mut qb: QueryBuilder<Sqlite> = QueryBuilder::new(
                "UPDATE workflow_status SET was_forked_from = TRUE WHERE workflow_uuid IN (",
            );
            let mut sep = qb.separated(", ");
            for id in &sources {
                sep.push_bind(id.as_str());
            }
            qb.push(")");
            qb.build().execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

/// A `String` column of a SQLite row as a JSON value (`null` when SQL NULL).
fn s_col(row: &sqlx::sqlite::SqliteRow, key: &str) -> Value {
    json!(row.try_get::<Option<String>, _>(key).ok().flatten())
}

/// An integer column of a SQLite row as a JSON value (`null` when SQL NULL).
fn i_col(row: &sqlx::sqlite::SqliteRow, key: &str) -> Value {
    json!(row.try_get::<Option<i64>, _>(key).ok().flatten())
}

/// A boolean column of a SQLite row (stored as 0/1) as a JSON bool (`false` when
/// SQL NULL) — so the exported payload uses a real bool, like Postgres/Python.
fn bool_col(row: &sqlx::sqlite::SqliteRow, key: &str) -> Value {
    json!(
        row.try_get::<Option<i64>, _>(key)
            .ok()
            .flatten()
            .unwrap_or(0)
            != 0
    )
}

fn export_status_map(row: &sqlx::sqlite::SqliteRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in EXPORT_STATUS_STR_COLS {
        m.insert(c.to_string(), s_col(row, c));
    }
    for &c in EXPORT_STATUS_BIGINT_COLS {
        m.insert(c.to_string(), i_col(row, c));
    }
    // Not in the shared list: `priority` is INTEGER on Postgres and BIGINT
    // here, so each backend reads it at its own width.
    m.insert("priority".to_string(), i_col(row, "priority"));
    for &c in EXPORT_STATUS_BOOL_COLS {
        m.insert(c.to_string(), bool_col(row, c));
    }
    m
}

fn export_op_map(row: &sqlx::sqlite::SqliteRow) -> Map<String, Value> {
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
    for &c in &[
        "function_id",
        "started_at_epoch_ms",
        "completed_at_epoch_ms",
    ] {
        m.insert(c.to_string(), i_col(row, c));
    }
    m
}

fn export_event_map(row: &sqlx::sqlite::SqliteRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in &["workflow_uuid", "key", "value"] {
        m.insert(c.to_string(), s_col(row, c));
    }
    m
}

fn export_history_map(row: &sqlx::sqlite::SqliteRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in &["workflow_uuid", "key", "value"] {
        m.insert(c.to_string(), s_col(row, c));
    }
    m.insert("function_id".to_string(), i_col(row, "function_id"));
    m
}

fn export_stream_map(row: &sqlx::sqlite::SqliteRow) -> Map<String, Value> {
    let mut m = Map::new();
    for &c in &["workflow_uuid", "key", "value"] {
        m.insert(c.to_string(), s_col(row, c));
    }
    for &c in &["offset", "function_id"] {
        m.insert(c.to_string(), i_col(row, c));
    }
    m
}

fn row_to_version(row: &sqlx::sqlite::SqliteRow) -> VersionInfo {
    VersionInfo {
        version_id: row.get("version_id"),
        version_name: row.get("version_name"),
        version_timestamp: ms_to_dt(row.get("version_timestamp")),
        created_at: ms_to_dt(row.get("created_at")),
    }
}

fn row_to_queue(row: &sqlx::sqlite::SqliteRow) -> WorkflowQueue {
    let rate_limit = match (
        row.get::<Option<i64>, _>("rate_limit_max"),
        row.get::<Option<f64>, _>("rate_limit_period_sec"),
    ) {
        (Some(limit), Some(period_sec)) => Some(RateLimiter {
            limit,
            period: Duration::from_secs_f64(period_sec),
        }),
        _ => None,
    };
    // Start from the defaults so the fields the table doesn't store
    // (`max_tasks_per_iteration`, `max_polling_interval`) are populated.
    let mut q = WorkflowQueue::new(row.get::<String, _>("name"));
    q.global_concurrency = row.get::<Option<i64>, _>("concurrency");
    q.worker_concurrency = row
        .get::<Option<i64>, _>("worker_concurrency")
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
fn row_to_schedule(row: &sqlx::sqlite::SqliteRow) -> Result<WorkflowSchedule> {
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

/// Encode the attributes object for the TEXT `attributes` column: JSON text,
/// or NULL when unset.
fn encode_attributes(attributes: &Option<Value>) -> Result<Option<String>> {
    attributes
        .as_ref()
        .map(|v| serde_json::to_string(v).map_err(Error::from))
        .transpose()
}

/// Map an `operation_outputs` row to a [`StepInfo`], decoding `output` per the
/// row's recorded serialization format.
fn row_to_step(serializer: &Serializer, row: &sqlx::sqlite::SqliteRow) -> Result<StepInfo> {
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

/// A step insert into `columns` for the run `?1`, written only while the run
/// exists: migration 112 dropped the foreign key that used to refuse it. The values are
/// `?1` onwards, one per column, and then the token of the execution making
/// the write, or NULL for a write no execution makes: with a token, the
/// insert lands only while the run's `owner_xid` is that token. Run the
/// statement with [`land_step`], which supplies the token.
pub(crate) fn insert_step(columns: &str) -> String {
    let count = columns.split(',').count();
    let values: Vec<String> = (1..=count).map(|n| format!("?{n}")).collect();
    let owner = count + 1;
    format!(
        "INSERT INTO operation_outputs ({columns})
         SELECT {values}
         WHERE EXISTS (SELECT 1 FROM workflow_status
                       WHERE workflow_uuid = ?1 AND (?{owner} IS NULL OR owner_xid = ?{owner}))
         ON CONFLICT (workflow_uuid, function_id) DO NOTHING",
        values = values.join(", ")
    )
}

/// Run an [`insert_step`] statement whose values are bound, as a write for
/// `workflow_id`, and report whether the insert landed; `false` means a row
/// already holds the position. This binds the statement's last parameter, the
/// token of the calling execution: SQLite reads a parameter nobody bound as
/// NULL, which here would mean "not fenced", so no caller binds it itself. A
/// run that no longer exists is [`Error::NonExistentWorkflow`], and one the
/// calling execution no longer owns is [`Error::WorkflowConflict`].
pub(crate) async fn land_step<'q>(
    insert: sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments<'q>>,
    conn: &mut sqlx::SqliteConnection,
    workflow_id: &str,
) -> Result<bool> {
    let owner = crate::execution::owner_of(workflow_id).map(|token| token.to_string());
    if insert
        .bind(owner)
        .execute(&mut *conn)
        .await?
        .rows_affected()
        > 0
    {
        return Ok(true);
    }
    let held: Option<Option<String>> =
        sqlx::query_scalar("SELECT owner_xid FROM workflow_status WHERE workflow_uuid = ?")
            .bind(workflow_id)
            .fetch_optional(&mut *conn)
            .await?;
    if held.is_none() {
        return Err(Error::nonexistent_workflow(workflow_id));
    }
    crate::provider::still_owned(workflow_id, held)?;
    Ok(false)
}

/// Deletes what hangs off the runs `ids` names without a foreign key, for a
/// caller that has deleted the runs in `tx`: their steps and their payload
/// rows. The ids travel as one JSON array, so each statement is the same text
/// for any number of them and stays under the bound-parameter limit.
async fn delete_dependents(tx: &mut sqlx::Transaction<'_, Sqlite>, ids: &[String]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let ids = serde_json::to_string(ids)?;
    for table in ["operation_outputs", "workflow_input", "workflow_output"] {
        sqlx::query(&format!(
            "DELETE FROM {table} WHERE workflow_uuid IN (SELECT value FROM json_each(?))"
        ))
        .bind(&ids)
        .execute(&mut **tx)
        .await?;
    }
    Ok(())
}

/// Append the WHERE clause shared by `list_workflows` (SQLite dialect).
/// Push a comma-separated `?, ?, …` of bound values for an `IN (...)` clause.
/// Values are bound as owned `String`s so the list need not outlive the builder.
fn push_bind_list<T: AsRef<str>>(qb: &mut QueryBuilder<'_, Sqlite>, items: &[T]) {
    let mut sep = qb.separated(", ");
    for it in items {
        sep.push_bind(it.as_ref().to_owned());
    }
}

fn push_list_filters<'a>(qb: &mut QueryBuilder<'a, Sqlite>, filter: &'a ListFilter) {
    let mut sep = " WHERE ";
    let mut clause = |qb: &mut QueryBuilder<'a, Sqlite>| {
        qb.push(sep);
        sep = " AND ";
    };
    // `col IN (?, ?, …)` for a non-empty value set (OR-match).
    let mut push_in = |qb: &mut QueryBuilder<'a, Sqlite>, col: &str, vals: &'a [String]| {
        if vals.is_empty() {
            return;
        }
        clause(qb);
        qb.push(col).push(" IN (");
        let mut sebs = qb.separated(", ");
        for v in vals {
            sebs.push_bind(v.as_str());
        }
        sebs.push_unseparated(")");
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
        qb.push("(");
        let mut first = true;
        for prefix in &filter.workflow_id_prefix {
            if !first {
                qb.push(" OR ");
            }
            first = false;
            qb.push("workflow_uuid LIKE ")
                .push_bind(format!("{prefix}%"));
        }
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
    if filter.queues_only {
        clause(qb);
        qb.push("queue_name IS NOT NULL");
    }
}

/// Append the WHERE clause for `get_workflow_aggregates` (SQLite dialect).
fn push_agg_filters<'a>(qb: &mut QueryBuilder<'a, Sqlite>, q: &'a WorkflowAggregateQuery) {
    let mut sep = " WHERE ";
    let mut clause = |qb: &mut QueryBuilder<'a, Sqlite>| {
        qb.push(sep);
        sep = " AND ";
    };
    let mut push_in = |qb: &mut QueryBuilder<'a, Sqlite>, col: &str, vals: &'a [String]| {
        if vals.is_empty() {
            return;
        }
        clause(qb);
        qb.push(col).push(" IN (");
        let mut sebs = qb.separated(", ");
        for v in vals {
            sebs.push_bind(v.as_str());
        }
        sebs.push_unseparated(")");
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
    row: &sqlx::sqlite::SqliteRow,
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

/// Append the WHERE clause for `get_step_aggregates` (SQLite dialect).
fn push_step_agg_filters<'a>(qb: &mut QueryBuilder<'a, Sqlite>, q: &'a StepAggregateQuery) {
    let mut sep = " WHERE ";
    let mut clause = |qb: &mut QueryBuilder<'a, Sqlite>| {
        qb.push(sep);
        sep = " AND ";
    };
    if !q.status.is_empty() {
        clause(qb);
        qb.push(STEP_STATUS_EXPR).push(" IN (");
        let mut sebs = qb.separated(", ");
        for v in &q.status {
            sebs.push_bind(v.as_str());
        }
        sebs.push_unseparated(")");
    }
    if !q.function_name.is_empty() {
        clause(qb);
        qb.push("function_name IN (");
        let mut sebs = qb.separated(", ");
        for v in &q.function_name {
            sebs.push_bind(v.as_str());
        }
        sebs.push_unseparated(")");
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
    row: &sqlx::sqlite::SqliteRow,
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

/// The column list for `list_workflows`, with `NULL` for a payload the
/// caller opted out of loading, so it is never read.
fn list_select_cols(filter: &ListFilter) -> std::borrow::Cow<'static, str> {
    if filter.load_input && filter.load_output {
        return std::borrow::Cow::Borrowed(SELECT_COLS);
    }
    let inputs = if filter.load_input {
        payload_col!("workflow_input", "inputs")
    } else {
        "NULL AS inputs"
    };
    let output = if filter.load_output {
        payload_col!("workflow_output", "output")
    } else {
        "NULL AS output"
    };
    std::borrow::Cow::Owned(format!(
        concat!(
            "{}, {}, ",
            payload_col!("workflow_output", "error"),
            ", ",
            status_cols!()
        ),
        inputs, output
    ))
}

#[cfg(test)]
mod migration_set_tests {
    #[test]
    fn embedded_migrations_are_well_formed() {
        crate::migrate::check_embedded(&super::MIGRATOR);
    }
}
