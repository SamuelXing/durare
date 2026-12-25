# Changelog

All notable changes to this project are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Migrations 137 to 142, the schema behind the reference SDKs' durable
  objects, which brings both databases level with the Go and Python SDKs at
  142. This is schema only, and durare has no durable objects:
  `workflow_status.object_name` and `object_id` with two partial indexes, the
  `durable_object_state` table, three `workflow_schedules` columns, and an
  `enqueue_workflow()` SQL function that takes the object's name and id.
  durare leaves `durable_object_state` alone when it resets the database.

  **Upgrade note.** Nothing is rewritten or copied. On Postgres the migration
  holds its locks on the system tables for two scans of `workflow_status`, to
  build two partial indexes that come out empty unless a peer already runs
  durable objects. The 17-argument `enqueue_workflow()` is replaced by one
  with two more trailing, defaulted arguments, so existing calls keep
  working; a `GRANT` or `COMMENT` an operator put on the old signature is
  dropped with it.
- Migrations 131 to 136, which bring the system schema level with the Go SDK
  again. This is schema only: the `external_objects` table, the
  `enqueue_workflow()` SQL function as the reference SDKs now define it,
  database-clock defaults for the `workflow_status` timestamps and
  `workflow_input.retention_timestamp`, and two `workflow_status` columns
  durare does not use yet, `archive_pending` (with its index) and
  `result_waiter_ids`. SQLite gains a placeholder at 130, so both dialects now
  end at the same version.

  **Upgrade note.** Far lighter than 110 to 130: nothing is rewritten or
  copied on either database. On Postgres the migration holds its locks on the
  system tables for one scan of `workflow_status`, to build a partial index
  that comes out empty (#290, #286).

- Recorded calls a workflow makes about other workflows, on `DurableContext`:
  `get_workflow_status`, `get_result` and `get_workflow_result`,
  `list_workflows` and `list_workflow_steps`. Each takes a position and
  records what it first saw under the name the reference SDKs use
  (`DBOS.getStatus`, `DBOS.getResult`, `DBOS.listWorkflows`,
  `DBOS.listWorkflowSteps`), so a workflow that branches on another
  workflow's state takes the same branch on every replay. A result records the
  awaited workflow's output or its error. `WorkflowHandle::get_status` and
  `::result` are unchanged: they still read the current state and record
  nothing, so existing workflows keep their step numbering (#181, first part).
- Recorded calls a workflow makes to change other workflows, on
  `DurableContext`: `cancel_workflow` and `cancel_workflows_with_options`,
  `resume_workflow` and `resume_workflow_on`, `fork_workflow`,
  `delete_workflows`, `set_workflow_delay` and `set_workflow_delay_until`.
  Each takes a position and is recorded under the name the reference SDKs use
  (`DBOS.cancelWorkflow`, `DBOS.resumeWorkflow`, `DBOS.forkWorkflow`,
  `DBOS.deleteWorkflow`, `DBOS.setWorkflowDelay`). On the built-in providers
  the change and its record commit in one transaction, so a recovery makes no
  second fork and does not cancel a workflow that was resumed in between. A
  fork made without an id is named after the calling workflow and the step.
  A missing workflow to resume or fork, and a fork id already taken, are
  recorded as the step's error.
  A workflow cannot cancel, resume or delete itself, nor reach itself through
  an ancestor's children: the first is refused before a position is taken,
  the second is recorded as the step's error with nothing changed. The same
  methods on a captured engine or client still work and still record nothing
  (#181, second part).
- `StateProvider::manage_from_workflow` and `ManagementCall`, the storage
  method behind those calls. It has a default that writes and then records;
  a custom provider overrides it to make the two atomic.
- `DurableContext::wait_first`: wait for the first of several workflows to
  finish, recorded as `DBOS.waitFirst` with the winner's id. It returns the
  winner's index, rejects an empty list and a workflow named twice before
  taking a position, and breaks a tie by the order the handles were given in
  (#154).
- `WorkflowStatus` and `StepInfo` implement `Serialize` and `Deserialize`.
- `PostgresProvider::listen_notify(false)` runs a provider without
  `LISTEN`/`NOTIFY`, for a database or pooler that does not support it. The
  provider holds no listening connection, sends no notifications and polls
  instead; a schema it creates gets no notification trigger. The setting takes
  part in the migrations, as it does in the Python and TypeScript SDKs: choose
  it before the database is first created and give every process the same
  one. A listening process on a schema without the trigger waits five seconds
  for a message, not 25 milliseconds (#186).
- `PostgresProvider::listen` starts the notification listener on a provider
  that is never initialised. `Client::get_event` and
  `DurableEngine::get_event` now wait on the provider's change signal, so on a
  provider that listens they are woken when the event is set instead of
  polling every 25 ms. A client's provider does not listen unless told to, so
  a client still polls by default (#194).
- `DurableEngine::reset_system_database` and `StateProvider::reset` delete
  every row of the system tables this version knows and keep the schema, for
  clearing state between tests. The engine refuses once it is launched or
  while it has workflows in flight; the provider method is unguarded (#195).
- `PostgresProvider::observability_query_timeout`, 30 seconds by default, and
  `Error::QueryTimeout`. Workflow listings other than by id, a workflow's
  steps and events, the aggregates and the engine's metrics are cancelled by
  the database when they run, or wait for a lock, past it, so a scan over a
  large history cannot hold a pooled connection indefinitely. It applies to
  calls made through the engine and `Client`; every write, and the same
  queries made by the engine for recovery, retention and replay verification,
  are not capped. SQLite has no statement timeout and is unchanged (#207).
- `PostgresProvider::skip_migrations` and `SqliteProvider::skip_migrations`:
  `init` verifies the system schema instead of creating and migrating it, for
  application processes whose database role may not change the schema. It
  fails when the schema is missing or older than the binary needs, and accepts
  one that is newer. Migrate out of band with `init` on a provider without the
  option (#205).
- Migrations 110 to 130, which bring the system schema level with the Go SDK's.
  This is schema only: new columns durare does not write
  (`operation_outputs.retention_timestamp`, `workflow_status.creator_xid` and
  `suspend_key`) or writes since the fix below
  (`notifications.consumed_by_function_id`), three indexes rebuilt with `application_name` included, the
  `enqueue_workflow()` and `send_message()` SQL functions as the reference
  SDKs now define them, and the foreign key from `operation_outputs` to
  `workflow_status` dropped, which durare stopped depending on in #273 and
  #279. They land together because the ledger records one version: a database
  durare had taken to 126 alone would never get 110 to 125 from a peer.

  **Upgrade note.** The migrations run in one transaction, which keeps every
  lock it takes until it commits. On Postgres it locks the system tables
  against reads and writes while it builds two indexes over all of
  `operation_outputs` (111, 119) and four partial indexes over
  `workflow_status` (115, 117, 127, 128), so workers on the old version stall
  for that long. On SQLite, 112 copies `operation_outputs`. On a database with
  a large history, stop the old workers or start the new version in a quiet
  window.

- Migrations 100 to 107, the first of the history every DBOS SDK defines at
  the same version: an `application_name` column on `workflow_status`,
  `queues`, `workflow_schedules`, `application_versions` and
  `operation_outputs`, a trailing `application_name` argument on the
  `enqueue_workflow()` SQL function, and two unique indexes keying
  `application_versions` by owner. This is schema only. durare leaves the
  column NULL, which peers read as unclaimed, and does not filter by it, so
  nothing changes for a database only durare uses (#179).

- Migration 42 adds `workflow_status.debounce_deadline_epoch_ms` and
  `is_debounced`, as the Go and Python SDKs define them: a debounced run waits
  `DELAYED` holding its debounce key as its deduplication id. `WorkflowStatus`
  carries both columns, `ListFilter::is_debounced` filters by the marker, and
  the dispatcher clears a debounced run's deduplication id when it moves to
  `ENQUEUED`, so a peer's later debounce under the same key starts a fresh run.

- `WorkflowStatus::schedule_name` records the schedule that created a run,
  on every path the scheduler creates runs by (cron ticks, including
  `#[workflow(schedule)]` ones, `trigger_schedule` and `backfill_schedule`,
  through the engine or a client) and on no other; `ListFilter::schedule_name`
  filters by it. Migration 41 adds the column and its partial index on both
  dialects, as the Go and Python SDKs define it.

- `StepOutcome::from_columns` public constructor rebuilds a recorded step
  outcome from an `operation_outputs` row's columns and serialization format,
  so external `StateProvider` implementations can decode step rows exactly
  like the built-in SQL backends.
- `DurableContext::enqueue_workflow` enqueues named children without a local
  workflow registration, preserving child checkpoints and identity inheritance.
  Remote targets require an explicit target application version. Same-version
  targets also require a queue excluded from local dispatch with `listen_queues`;
  different-version targets are isolated by the dequeue version gate.
- `WorkflowResultOptions` and `WorkflowHandle::result_with_options` configure
  the database polling interval and an optional wait timeout. Cancelling a result
  wait preserves the local task for a later wait or another handle clone. Wait
  timeouts return `ObservationFailed(Timeout)` to distinguish them from workflow
  timeouts.
- `ScheduleUpdate` and engine/client `update_schedule` methods modify supplied
  definition fields in place while preserving schedule identity, status, and
  the last fired tick. Running schedule loops pick up definition changes on
  reconciliation; nullable context, timezone, and queue fields can be cleared.

- Forking through the engine or client now honors `WorkflowOptions::timeout`
  on all backends. The timeout starts at dequeue; forks do not inherit the
  source's timeout or deadline, matching the current reference SDKs.

- `StepListOptions` and engine/client step listing methods with options apply
  pagination and optional output loading in the provider. SQL providers and
  conductor requests now fetch only the requested window and skip output
  decoding when disabled.

- `CancelOptions` and engine/client cancellation methods with options can cancel
  all existing descendants, including through completed ancestors. The conductor
  now honors `cancel_children`. Existing cancellation calls remain root-only.
  In-memory cancellation now matches SQL providers for parked workflows.
- `StateProvider::watch_change` and `ChangeWatch`: a change watch registered
  before the caller checks the database, resolving when the `ChangeWait`
  condition is signalled. Providers without push signalling keep the default, a
  future that never resolves, and callers stay on their poll interval.
- `StateProvider::send_from_workflow` and `write_stream_from_workflow`: a
  workflow's send or stream write and its step checkpoint in one transaction.
  The defaults compose the existing primitives; the built-in providers
  override them atomically.
- `StateProvider::set_event_from_workflow` and
  `set_workflow_attributes_from_workflow`: a workflow's event set or attribute
  replacement and its step checkpoint in one transaction. Defaults and
  overrides as for `send_from_workflow`.
- `telemetry` example: durare's spans exported over OTLP, with a compose stack
  of OpenTelemetry Collector, Grafana Tempo and Grafana, and an exporting
  section in the `observability` docs covering Grafana and Datadog.
- `StepCtx::write_stream` and `close_stream`: stream writes from inside a step
  body, stamped with the step's position and taking no position of their own,
  as the reference SDKs allow. They are at-least-once across retries and
  recovery; the workflow body's checkpointed writes are unchanged (#173).
- Per-workflow recovery caps: `#[workflow(max_recovery_attempts = N)]` and
  `max_recovery_attempts_for` on the engine and its builder park one workflow
  after its own number of recovery claims, overriding the engine-wide cap, as
  the other SDKs' registration options do. The attribute submits a
  `WorkflowRecoveryCap` next to the workflow's registration (#188).
- `PostgresProvider::connect` honours `pool_max_conns` in the database URL,
  the pool-size parameter the Go SDK's driver reads, in place of the fixed
  default of eight connections, and logs the size it opens. Other `pool_*`
  parameters are not applied; build the pool and use `from_pool` for those
  (#201).
- `otel` feature with `WorkflowOptions::propagate_trace_context`: the caller's
  W3C trace context travels in the workflow's attributes under
  `dbos.otelContext`, the key the Python SDK uses, so queued and recovered
  runs join the caller's trace (#149).

- Migrations 45 to 47 add `idx_workflow_status_partition_dequeue_v2`, the
  partition dequeue index the Go and Python SDKs define, on both dialects.
  A partitioned queue's dispatcher now lists its active partitions by
  walking that index, one seek per distinct key, where it used to read every
  enqueued row of the queue. In one local measurement on Postgres, 500,000
  enqueued runs over 200 partitions, the listing went from 98 ms to 3.6 ms.
  The index serves the listing only for now; the per-partition dequeue is
  unchanged (#180).

### Changed

- A step that finishes after its workflow was cancelled, resumed or
  recovered is no longer recorded: its checkpoint is refused with
  `WorkflowConflict`. The workflow's outcome is unchanged; its step list is
  one row shorter than before. A run inserted on a queue now has a NULL
  `owner_xid` until it is dequeued, and every run durare inserts has a
  `creator_xid`, as in the reference SDKs.
- Forking onto an id that is already a workflow fails with
  `ErrorCode::WorkflowTargetConflict` and leaves that workflow as it is, on
  every provider. The SQL providers used to return the database's unique
  violation, and the in-memory provider replaced the existing workflow.
- Listings made through the engine or `Client` on Postgres now fail with
  `Error::QueryTimeout` after 30 seconds instead of running to the end. Raise
  or disable the limit with `PostgresProvider::observability_query_timeout`
  (#207).
- `PostgresProvider::supports_listen_notify` is true only while the
  provider's listener holds a connection that is listening, which `init`
  starts. It used to be true always, so waits on a provider that had not been
  initialised, or whose listener had lost its connection, re-checked every
  five seconds with nothing to wake them. They now poll every 25 ms until the
  listener is connected (#194).
- A Postgres migration no longer waits without bound for a table an open
  transaction holds, with every later query on that table queued behind it. It
  now takes all its table locks before the first migration runs and waits five
  seconds for each (`PostgresProvider::migration_lock_timeout`); on a timeout
  or a deadlock the attempt rolls back, having changed nothing, and is made
  again a second later, five times in all before `init` fails. A database
  where a transaction stays open on a system table for longer than that now
  fails to start instead of stalling. Every system table is locked for the
  length of the migration, including ones the pending migrations do not touch
  (#277).
- The Postgres migrations and the data-source completion table spell their
  32-bit integer columns and function arguments `INT4` instead of `INTEGER`,
  as the Go SDK's do and as migration 38's own function already did. The two
  are one type on Postgres, so nothing changes there; on CockroachDB
  `INTEGER` is 64-bit. Not run against CockroachDB (#200).
- Migration 44 drops the per-row `workflow_events` NOTIFY trigger migration 1
  created, as the Go and Python SDKs do at that index. A Postgres provider now
  wakes its own `get_event` waiters the moment a `set_event` commits and pushes
  the notification to other processes from a notifier task, coalesced every
  10 ms into one statement, so event writes no longer serialize on the
  notification queue's global lock. The `notifications` trigger stays, since a
  message can be sent from a process with no notifier to flush it.
- Migration 43 drops the per-row `streams` NOTIFY trigger migration 39
  created, as the Go and Python SDKs do at that index. durare never listened
  on its channel, stream reads poll, and the trigger serialized every SDK's
  stream writes on the notification queue's global lock. Postgres-only; the
  SQLite chain stops at 42 until the next shared migration, as upstream's does.
- The debouncer runs on the model the Go and Python SDKs use. A debounced
  workflow is the target itself, waiting `DELAYED` on its queue and holding
  `{workflow}-{key}` (or `{workflow}/{config}-{key}` for configured instances)
  as its deduplication id; each bounce is one atomic update
  that pushes the wake instant out, never past the deadline a `timeout` sets,
  and replaces the input. A durare debounce and a peer's debounce of the same
  workflow and key now coalesce into one run. The internal collector workflow
  and its ACK protocol are retired: nothing creates one, and its registration
  stays for one release so collectors a 0.5 engine enqueued finish after an
  upgrade. `Debouncer::options` now carries the full `WorkflowOptions` to the
  run (queue, priority, version, timeout, attributes, class and config name,
  identity, and the id of a fresh run); a deduplication id, delay, partition
  key or deduplication policy is refused, as the reference SDKs refuse them,
  and a key held by a run that is not a debounce of the same workflow is a
  `QueueDeduplicated` error instead of a second collector. Bounces also check
  the class and configured instance before replacing input; reusing a workflow
  id for another target returns `WorkflowTargetConflict` on both producer APIs.
- `StateProvider::debounce_delayed_workflow` is a new provided method, the
  atomic bounce behind the debouncer, with `DebounceRequest` and
  `DebounceOutcome`. The built-in providers implement it; the default refuses,
  so a third-party provider must implement it to debounce.
- `WorkflowStatus` gains `schedule_name`, `debounce_deadline_ms` and
  `is_debounced`, and `ListFilter` gains `schedule_name` and `is_debounced`, so
  code that builds either with a struct literal must name them; `WorkflowStatus::new` and
  `ListFilter::default` are unaffected. The crate version moves to 0.6.0 for it.
- The system schema's version is recorded in the `dbos_migrations` ledger every
  DBOS SDK shares instead of sqlx's `_sqlx_migrations`, so durare and the other
  SDKs can attach to a schema the other migrated and apply only what is pending.
  A database durare migrated before this release is adopted once from
  `_sqlx_migrations`, which is left in place so an older binary still runs
  against it; a database this release creates has no `_sqlx_migrations`, so an
  older binary cannot be rolled back onto it (#174). SQLite adoption also
  fills in the timestamp defaults peer SDKs rely on, preserving existing data,
  indexes, triggers, and foreign keys.
- `DurableEngine::listen_queues` returns `Result` and is refused once the engine
  is launched. The filter now lives only in the shared queue configuration, so
  remote-child routing and the dispatcher set cannot read different values.
- `StateProvider::insert_child_workflow` returns `ChildInsert`. A position that
  already holds a child checkpoint replays as `ChildInsert::Replayed` with the
  recorded id alone; the child's status row is no longer read on replay.
- Queued `start_workflow` children can target workflows not registered locally
  when an explicit target version and safe queue routing are supplied.
  Both child APIs reject empty workflow names and empty queue names.
- Child-start refusals that depend on process configuration (an unregistered
  inline target or queue, a remote target without a version, unsafe
  same-version routing) interrupt the execution with `RecoveryRequired` instead
  of returning a catchable error. The workflow stays pending and is retried, so
  fixing the configuration completes it. A pending 0.5.0 history whose body
  caught such an error and continued is now interrupted at that position;
  finish it on 0.5.x or fork past the refusal. Argument errors remain ordinary
  errors; positions and checkpointing are unchanged.
- Reusing a workflow ID or adopting a deduplication key for a different workflow
  name, class, or configured instance now returns `WorkflowTargetConflict` from
  `Error::code()` (carried by the existing `Error::Portable` variant), instead
  of returning a handle to another target. This tightens engine/client ID reuse.
- Engine/client enqueue deduplication races use a bounded retry budget;
  exhausted races report an observation failure. Debouncer collector/ACK
  turnover retains its unbounded retry behavior. Returning an existing enqueue
  verifies the workflow name, class, and configured instance.

### Deprecated

- `StateProvider::await_change`, superseded by `watch_change`. It now forwards
  to `watch_change` under its timeout and will be removed in a later release.

### Fixed

- An execution that has lost its run can no longer write for it. On
  Postgres and SQLite each execution now holds the run's owner token
  (`workflow_status.owner_xid`), and its step rows and its outcome land only
  while the row still holds it. Before, when another DBOS SDK recovered and
  claimed a run durare was executing, or durare recovered a run whose old
  body was still alive, the old execution kept recording steps and could
  write the outcome, and a panic in it could park the run under its new
  owner. It now stops at the first refused write, records nothing, and waits
  for the outcome the new owner records. `docs/schema.md` lists what is not
  fenced (#281, second part).
- A workflow another DBOS SDK is executing has its writes refused once
  durare cancels, resumes, re-enqueues or dead-letters it. Those SDKs fence
  step writes on `workflow_status.owner_xid`, and Python and TypeScript fence
  the outcome write on it alone; durare left the token in place, so a
  workflow it had cancelled could go on and overwrite `CANCELLED` with
  `SUCCESS`. durare now clears or replaces the token wherever a run leaves
  its execution, on Postgres and SQLite. durare's own executions do not
  check the token yet; `docs/schema.md` says what that leaves open (#281,
  first part).
- A workflow parked past its recovery limit gets a `completed_at`, and its
  start time is cleared, as in the reference SDKs, on every provider. Without
  it durare's own retention never collected such a run, and the
  `completed_after` and `completed_before` filters missed it (#307).
- A schedule another SDK put on a durable object is no longer fired as an
  ordinary workflow. durare's scheduler fired every active schedule by
  workflow name, under the per-tick id the owning SDK would have used. Such
  a schedule (`object_name` set) is now invisible to durare on Postgres and
  SQLite: not listed, fired or changed, and `apply_schedules` refuses a batch
  that names it instead of replacing it. `docs/schema.md` has the details
  (#294).
- A message consumed by `recv` records the step that took it, in
  `notifications.consumed_by_function_id`, as the reference SDKs do since
  shared migration 121. Their rewind deletes the messages the discarded steps
  consumed by that column. A message durare had consumed carried none, so a
  peer rewinding that run left the row behind, marked consumed by a step that
  no longer existed. Messages consumed before this change keep an empty stamp
  (#280).

- A send wakes a receiver another DBOS SDK parked. With suspend mode on, the
  reference SDKs park a waiting `recv` in the database as `SUSPENDED` and rely
  on every sender to make it due. durare's sends only stored the message, so
  such a receiver got it when its own timeout passed. Every send path on
  Postgres and SQLite now sets the wake time of the receivers parked on its
  topics, in the transaction that stores the messages. A send outside a
  workflow therefore runs in a transaction of its own, three more round trips
  than before; a send from a workflow gains one statement. `STATUS_SUSPENDED`
  is exported, and garbage collection never collects a run in that status
  (#282).

- Runs written by a current reference SDK read correctly. Since shared
  migration 109 those SDKs store a run's input and outcome in the
  `workflow_input` and `workflow_output` tables, and durare read only the
  `workflow_status` columns: a durare worker claiming a run a peer had enqueued
  ran it with no input, and a peer's result read as absent. Migration 109
  adds the tables, every read prefers the row there, and deleting, collecting,
  exporting and forking a run cover it. durare still writes the columns, which
  peers read. Migration 108 adds the per-partition queue limit columns, unused
  so far (#274).

- A step is no longer recorded for a run that has been deleted. The foreign
  key from `operation_outputs` to `workflow_status` used to refuse it, and the
  reference SDKs drop that key in shared migration 112: in such a database a
  worker still executing a deleted run kept writing its steps, and a later run
  of the same id replayed them. Every step write now takes the run's row and
  fails with `Error::NonExistentWorkflow` when it is gone, on Postgres, SQLite
  and the in-memory backend, whether or not the key exists, and that includes
  the checkpoint of a transaction on the system data source, whose writes roll
  back with it. The execution stops there with `Error::RecoveryRequired`, as
  it did on the foreign key violation, even if the workflow body ignores the
  error. `delete_workflows` and `garbage_collect` delete the status rows
  first, so a delete racing a step write waits for it and removes its step,
  and `delete_workflows` also clears steps left behind for an id whose run is
  already gone (#279).

- `delete_workflows` and `garbage_collect` delete a run's steps themselves on
  Postgres and SQLite. They used to rely on the foreign key from
  `operation_outputs` to `workflow_status`, which the reference SDKs drop in
  shared migration 112: on a database a peer had migrated that far, a deleted
  run left its step checkpoints behind, where a later run with the same
  workflow id would find them.

- Step timing matches the reference SDKs: a child workflow's checkpoint
  records when the child was started (on the built-in providers), a durable
  timer's `DBOS.sleep` row (`sleep`, and the `recv`/`get_event` deadlines)
  records its wake instant as its completion so the row spans the wait, and a
  step's start is taken before its replay check rather than after it.
  `StateProvider::record_timed_step_result` carries the completion instant;
  a provider that does not override it records such rows untimed, as before
  (#199).
- A message sent or received with an empty topic uses the `__null__topic__`
  mailbox every DBOS SDK stores a topic-less message in, so a durare `recv`
  takes delivery of another SDK's topic-less send and the other way round.
  Listings surface the sentinel as no topic. A topic-less message an earlier
  durare stored under the empty string is listed as `Some("")` and is not
  delivered to a topic-less `recv` after upgrading (#185).
- `send`, `send_bulk`, `write_stream` and `close_stream` commit their side
  effect and their checkpoint together. A second execution of a workflow
  reaching the same position used to deliver or append again, and a second
  `close_stream` failed instead of converging (#250).
- `set_event` and `set_workflow_attributes` commit their write and their
  checkpoint together. An execution lagging behind another used to put back
  the value it had computed after a later position had already replaced it,
  and nothing reported the regression (#251).
- Concurrent appends to one workflow's streams no longer collide on the
  offset primary key: Postgres serializes them on the workflow row, and SQLite
  opens the append transaction immediately.
- `recv` and `get_event` take their change watch before checking the database.
  On Postgres, a message or event written between the check and the wait was
  noticed only at the 5 s backstop; a debounce producer could then time out
  waiting for the collector's acknowledgement and start a second collector, so
  one burst ran the target twice (#244).
- `recv` serves the outcome already recorded at its position instead of
  consuming another message. When a second execution of a workflow, such as a
  recovery double-run, or a retried attempt reached a `recv` whose checkpoint
  was already written, the built-in providers marked a further message
  consumed and silently dropped its checkpoint, losing the message (#248).
- Replaying a child checkpoint whose child status row was removed by retention
  returns the recorded child id instead of failing with a storage error, on all
  built-in providers.
- Child creation checks parent cancellation before starting fresh work. Built-in
  providers atomically commit child creation/deduplication and its parent
  checkpoint, preventing duplicate children after a deduplication slot is freed.
  Custom providers must implement atomic child insertion for `ReturnExisting`;
  the default refuses that mode before writing.
- Queue registration and `listen_queues` share a locked configuration between
  the engine and runtime. Queues added after the first workflow starts are
  available to both enqueue APIs and dispatch at launch.
- Workflow target comparison treats empty class/config names like absent values,
  matching rows written by other SDKs without accepting different named targets.
- Forked workflows retain their source's searchable attributes on all backends.
- Admin queue rate limits use lowercase `limit`/`period` keys and seconds,
  including fractional seconds, matching the reference SDK wire format.
- Engine and client enqueue paths share deduplication validation. Partition
  keys cannot be combined with deduplication ids, and a non-default collision
  policy requires both a deduplication id and a queue.
- `RecordedStep`, `StepOutcome`, and `NotificationInfo` are exported from the
  crate root. They appear in the required `StateProvider` methods
  `get_step_result`, `record_step_result`, and `list_workflow_notifications`,
  so a provider implemented in another crate could not compile.

### Documentation

- The README and crate introduction describe durare as an independent Rust
  durable-execution library. DBOS storage and tooling details live in
  `docs/dbos-compatibility.md`; the README keeps a short compatibility link
  and explains explicit context without an SDK comparison. The first example
  now states the idempotency requirement for external calls.

## [0.5.0] - 2026-10-06

Durable semantics now survive code motion or fail loudly. Every durable call
claims its checkpoint position where it is written, not where it is first
polled, so `tokio::select!` and out-of-order awaits can no longer renumber a
workflow's history; a call built inside another operation's body, awaited
across a body boundary, or made from a task that is not its workflow's
execution is refused before any position is spent. A checkpoint that cannot be
written stops the execution for recovery instead of being recorded as a
business failure, and a failure that was recorded replays as the same error it
was. Steps get their own identity (`StepCtx`: position, attempt, a stable
idempotency key, cancellation observation), `transaction_on` takes an async
closure, and `DurableEngine::verify_replay` checks an edited workflow body
against its recorded histories before deploy. `durare-macros` moves to `0.2.0`:
`#[durare::step]` and `#[durare::transaction]` emit the same `PendingStep`
shape as the hand-written calls and are required by this release.

Compatibility (the 0.x minor lane allows breaking changes), grouped by what to
change:

- *Call sites.* `ctx.step(..).await?` and every other durable call read as
  before. `transaction_on` / `transaction_on_with` bodies become
  `async |conn| { .. }`; a `|conn| Box::pin(..)` body still compiles but may
  need `|conn: &mut sqlx::PgConnection|` to infer. `ctx.transaction` is
  unchanged. A durable call built and never awaited now spends its position,
  and `PendingStep` is `#[must_use]`; step bodies and outputs need `Send`.
- *Exhaustive matches on `Error` / `ErrorCode`.* New variants:
  `RecoveryRequired`, `ObservationFailed`, `OutputSerialization`,
  `DurableCallOutsideExecution`, `NestedDurableCall`, `DurableCallCrossedBody`,
  `WorkflowConflict`, `ReplayDiverged`, and `Recorded` (which carries a replayed
  driver, migration or JSON error with its `ErrorCode` and `is_*`
  classifications). `Error::Cancelled` returned from a step body is control
  flow: not checkpointed, not retried.
- *Histories written by 0.4.x.* A workflow whose durable calls were polled in
  a different order than written was numbered under the old rule; recovering it
  under 0.5.0 fails with `UnexpectedStep` or, for same-named calls, replays the
  wrong result. This cannot happen by default — `app_version` hashes the
  executable — but a deployment that pins `app_version` must drain in-flight
  workflows first or move the pin. Fieldless portable `DBOSNotAuthorizedError`
  records now decode as `Error::NotAuthorized` rather than `Error::Portable`;
  review workflows that branch on authorization failures before replaying old
  histories.
- *Rollout order.* This release records new persisted error kinds (the
  versioned recorded-error envelope, `DurableCallOutsideExecution`,
  `RecoveryRequired` settlement). Upgrade every reader before any writer: a
  0.4.x binary cannot decode a record a 0.5.0 binary wrote.
- *Custom `StateProvider`s.* `set_workflow_status` returns `Result<bool>`,
  `bump_recovery_attempts` is replaced by `claim_for_recovery`,
  `record_step_result` takes an `executor_id`, and the provider error contract
  (documented on the trait) separates storage faults from semantic rejections;
  a provider that flattens its own commit or insert failure into a recorded
  error defeats recovery.
- *Operations.* Interrupted executions recover automatically after backoff
  under an ownership CAS; `max_recovery_attempts` now counts those claims as
  well as process loss, and exhausted or panicked workflows park in
  `MAX_RECOVERY_ATTEMPTS_EXCEEDED` for explicit resume. Retention collects on
  `completed_at` rather than `created_at`, so long-running workflows keep more
  history than before.

### Added

- A `design` guide explaining execution context, call positions, and the
  checks and caller rules that keep replay consistent. The companion
  `docs/design/explicit-context.md` records the design decisions and alternatives.

- `StepCtx::cancelled().await` lets a running step observe a persisted workflow
  cancellation, including one requested by another client or process. The
  observation polls only while awaited and reports storage faults for recovery.
  This does not undo external effects or add a grace period to workflow deadlines.

- `StepCtx::idempotency_key_for(effect)` derives a fixed-length, versioned key
  from the workflow id, claimed step position, and an application-chosen effect
  label. It remains stable across retry and recovery; a fork uses its new
  workflow id and gets a different key for re-executed steps. The external
  receiver must atomically deduplicate by that key. The label distinguishes
  multiple effects inside one step and must change if the effect's meaning
  changes.

- `StepCtx` gives an ordinary step body its own workflow id, claimed step
  position, zero-based attempt, and total allowed attempts. Both `step` and
  `step_with` accept either an existing `||` callback or an opt-in `|step|`
  callback on the same method; existing call sites and stored histories need no
  migration. A completed checkpoint still skips the body on replay. This
  metadata does not include a cancellation token or promise exactly-once
  external effects; those contracts remain separate.

- `DurableEngine::verify_replay(workflow_id)`: re-runs a recorded workflow's
  function against the code in this binary and reports the first durable
  operation the two disagree about — the pre-deploy check for an edited
  workflow body, which the runs still in flight would otherwise discover at
  recovery time. The pass runs nothing: every operation is served from its
  record and the first one with nothing recorded at its position stops the
  run, so no body executes and nothing is written. It returns a `ReplayReport`
  (`recorded` / `matched` counts, whether the history is `complete`) with the
  first `Divergence`: `Mismatch`, `Extra`, `Missing` or `Failed`; `passes()`
  and `into_result()` make it a `?` in a test or a CI step, the latter with the
  new `Error::ReplayDiverged` variant (`ErrorCode::ReplayDiverged`), so a CI
  caller can tell a divergence from a failure in its own code. A workflow that
  is still running has a history that legitimately ends early, so `Extra` is
  never reported against one. What the check cannot see is in the determinism
  guide.

- `PostgresProvider::from_pool_with_schema(pool, schema)`: a caller-owned
  pool with the system tables pinned to an explicit schema — created on
  `init`, every system query schema-qualified — closing the hole where
  `from_pool` providers depended entirely on the pool's `search_path`
  configuration for where durable state lives. The caller's pool is left
  untouched: a transactional step's user SQL still resolves unqualified
  names per the pool's own configuration.

### Changed

- **Breaking: `Error::Cancelled` naming the current workflow is control flow
  when returned by a step body.** `step` no longer checkpoints it and
  `step_with` no longer retries it. Once the previous execution stops, an
  explicit resume can run the unfinished step. Previously, a failed-step
  checkpoint could make cancellation replay forever after resume. Existing
  histories with a recorded cancellation failure still replay that saved
  failure; this change applies to fresh step executions. A cancelled child
  workflow awaited inside a step remains a recorded step failure; it does not
  cancel the parent workflow.

- **Breaking: native transactions claim checkpoint positions when called.**
  `transaction_on` and `transaction_on_with` now keep their construction-order
  positions when awaited in another order, matching `step` and `transaction`.
  Previously, same-named native transactions could silently exchange recorded
  outputs on replay. A call constructed inside a durable body is now refused
  even if first polled outside it. Refused construction spends no position;
  dropping a valid unpolled call spends its position without opening a database
  transaction. Execution placement is still checked on every poll.
  The `async |conn|` callback and ordinary `.await` syntax are unchanged; the
  returned future remains opaque so stable Rust can infer `Send` per callback.
  Immediately awaited calls keep their numbering. Histories that saved native
  calls for later polling, interleaved their construction with other calls, or
  dropped them unpolled may use different positions; finish affected histories
  on the previous application version. This applies to both checkpoints and
  application-database completion rows. A same-name mismatch may return the
  wrong result without an error. Patches retain conditional poll-time allocation
  and must still be awaited in sequence.

- **Breaking: durable calls require their original workflow execution.** Moving
  an owned or cloned `DurableContext` into `tokio::spawn`, or using it from
  another execution, now returns `Error::DurableCallOutsideExecution` before
  claiming a position. Already-built calls check on every poll; refusing one
  does not reclaim its position. Native transactions and patches also check
  every poll. Use `join!` in the workflow, child workflows for independent
  durable work, or plain tasks inside a checkpointed step. Context metadata
  remains accessible outside the execution. This is a recordable programming
  error, not an infrastructure recovery signal. This error and the existing
  nested/crossed-body errors bypass step and transaction retries, including
  `retry_if`; retrying cannot repair an invalid call scope. Its new persisted
  error kind requires readers-before-writers rollout: upgrade readers before
  allowing executions that can record it; older readers cannot decode this new kind.

- **Breaking: checkpoint storage failures stop the execution with
  `Error::RecoveryRequired` instead of finalizing a business failure.** Catching
  the error does not permit further durable work or terminal writes. Committed
  records replay; uncommitted plain steps can repeat. Lost terminal-write replies
  are reconciled with stored status. User-body database errors and semantic
  provider rejections remain business errors.
  Direct, child, scheduled, recovered and queued runs now share automatic recovery
  after backoff. An ownership CAS uses the original executor and recovery
  generation; only its winner may restart a direct run or requeue a queued run.
  Workflow-body panics have zero automatic body retries: the same ownership CAS
  parks them in `MAX_RECOVERY_ATTEMPTS_EXCEEDED` for explicit resume, releasing
  queue capacity. Step-body panics retain their step retry policy.
  Recorded business failures schedule no recovery claim.
  `max_recovery_attempts` counts restart claims after
  infrastructure interruptions as well as process loss; progress does not reset
  it. Exhausted workflows park and release queue capacity. Repair and explicit
  resume reset a parked workflow (including on the in-memory backend).
  Deactivation stops automatic dispatch and direct recovery claims that would
  restart a body, while stopped executions can still requeue or park. Another
  active executor may pick up requeued work. Shutdown stops all automatic settlement.
  A shutdown timeout still returns `Ok(())` and leaves running bodies alive;
  explicit recovery/resume requires confirming that the previous executions
  stopped. The recovery CAS does not fence a live old body.
  Failed storage claims retry at most eight times, then emit an error and leave
  the unfinished row for explicit recovery after repair. A lost/ambiguous direct
  claim never authorizes duplicate dispatch; it may need explicit recovery once
  the previous owner is known to have stopped.
  `RecoveryRequired` cannot be persisted as a business failure, including when
  propagated through a child handle. Failure to encode a terminal error enters
  recovery settlement rather than leaving an untracked `PENDING` row.
  Creation/retrieval/polling infrastructure faults return `Error::ObservationFailed`,
  preserving the cause's error code without claiming the target stopped.
  Stream reads and handle status reads use
  the same observation channel. Retry reads or creation with the same id;
  this reconciles existence but cannot prove that an existing direct run has an
  owner. A lost creation reply can require explicit recovery after the original
  owner stops. Do not recover a target based on an observation fault alone.
  Existing children are observed, never redispatched merely because their
  parent's relationship checkpoint is missing. A polling child handle reports
  `MaxRecoveryAttemptsExceeded` when the child parks. A parent that returns that
  error becomes `ERROR`; resuming the child does not reopen its parent, and
  resume preserves `SUCCESS`/`ERROR` outcomes. Propagating either
  signal through a durable body interrupts that execution and bypasses business
  retries. Output-to-Rust-type mismatches remain catchable.
  SQL transaction machinery errors do not become business failures or enter
  `max_retries` / `retry_if`; existing live transient database retries remain.
  Output conversion failures use `Error::OutputSerialization` and bypass body
  retries, then record the existing Serialization diagnostic. Replay reuses that
  failure once committed. After a duplicate checkpoint, a rollback error does
  not override a readable, validated committed outcome; other rollback failures
  retain their infrastructure classification.
  Replay verification exits on a latched storage fault even if the body catches
  it and parks; history-read faults are observation failures, not divergence.
  Every interrupted execution emits a structured diagnostic. Stopping drops the
  workflow future, including sibling calls with checkpoint writes in flight;
  effects without committed checkpoints may repeat and post-fault compensation
  is not guaranteed. There is no new schema or recorded-error format; exhaustive
  matches must handle the new error variants.

- **Breaking: recorded failures return the same error representation on the
  initial execution and replay.** Built-in variants retain their fields;
  live driver, migration, and JSON errors become `Error::Recorded`, preserving
  their message, `ErrorCode`, and `is_*` classifications. `app_source` sources
  are available to live retry predicates but no longer escape a successful
  checkpoint. Structured application errors keep their fields in either format.

  Step, transaction, workflow, and handle readers share the versioned error
  decoder. Legacy bare text remains `Error::App`. Existing fieldless portable
  `DBOSNotAuthorizedError` records (including foreign SDK records) now return
  `Error::NotAuthorized` / `ErrorCode::NotAuthorized`, rather than
  `Error::Portable` / `ErrorCode::Application`. Review workflows that branch on
  authorization failures before replaying old histories under this version.
  Upgrade readers before
  recording new typed failures: older binaries cannot replay the new records
  with their classifications. See the durability guide's "Recorded errors"
  section for reserved-marker collisions and mixed-version restrictions.

- **Breaking: a durable call may not be created inside another durable
  operation's body, and may not be awaited in a body other than the one it was
  built in.** A step body, a transaction body and a `select` branch are all
  bodies. Creating a durable call while one is being polled is
  `Error::NestedDurableCall`; awaiting a call across that boundary is
  `Error::DurableCallCrossedBody`. Both are refused at the call, before the
  position counter moves, so the calls around a refused one keep the positions
  they would have had.

  A body does not run on a replay: the outer operation is served from its
  record. So a durable call inside one claimed a position on the first run that
  no replay claims again, and every later call shifted onto it. Under a
  different name that surfaced as an `UnexpectedStep` somewhere unrelated, on
  code that had not changed; under the same name nothing detected it and the
  outer call was served the inner call's recorded value. The `select`
  documentation asked callers to keep this rule themselves and nothing checked
  it; a step inside a step silently shifted every later position.

  A body is the closure's own work *and* the future it returns. A closure does
  its work where it is called, so `|| { let p = ctx.step(..); async move { .. } }`
  reaches `ctx.step` before anything is awaited; the scope is entered around the
  call itself, not only around the future, and covers `transaction` bodies as
  well as steps, `select` branches and `transaction_on`.

  A transaction opened inside a transaction body now reports this error too,
  rather than the previous `Error::app("cannot start a transaction inside
  another transaction")` — one mistake, one error. The in-transaction flag keeps
  what it alone catches, two transactions running *at once* in one workflow,
  which a poll-scoped check cannot see, and says so: "a transaction is already
  running in this workflow".

  The check is a task-local scope around the body's poll, not a flag held for
  the body's lifetime: a lifetime flag cannot tell a body that is *running* from
  one that is merely *in flight*, and would refuse a sibling call the workflow
  body makes while another step is parked mid-await. The scope is restored
  however a poll ends, including an early `?` and a panic unwinding through it.

  The check is task-local, so it does not reach a task spawned from inside a
  body; `tokio::spawn` of durable work remains a documented rule with no
  mechanism behind it.

  Bodies may still call ordinary functions as deeply as they like. What changes
  is durable calls: do the body's work plainly, and keep the durable operations
  as siblings in the workflow body. `ctx.select`'s documentation now also states
  what it always did but never said: it is a step whose body is a race, so the
  winner's effect is at-least-once, a dropped loser may already have had effects,
  and dropping a branch does not stop tasks it spawned.

- **Breaking: a durable call claims its position where it is written, not where
  it is first polled.** `ctx.step`, `step_with`, `sleep`, `send`, `send_bulk`,
  `recv`, `set_event`, `get_event`, `write_stream`, `close_stream`, `now`,
  `uuid`, `random`, `set_workflow_attributes`, `start_workflow`, `select`,
  `transaction` and `transaction_with` are plain `fn`s returning a
  `PendingStep`, which is a `Future` — so `ctx.step(..).await?` reads exactly as
  it did and no call site changes. `#[durare::step]` and
  `#[durare::transaction]` emit such a `fn` rather than an `async fn`, so a
  macro-written call follows the same rule.

  A position is the `(workflow_id, seq)` key a checkpoint is written under, and
  a replay finds a recorded result only by asking for the position the first run
  asked for. Claiming it inside an `async fn` body tied it to poll order, which
  the combinator decides rather than the code: `tokio::select!` randomises it,
  and awaiting two calls in the opposite order to the one they were written in
  reversed them. Two same-named steps that swapped positions replayed each
  other's recorded output, silently. Claiming the position at the call ties it
  to Rust's evaluation order instead, which a replay reproduces by construction.

  Building a call and dropping it now spends its position — deterministic, since
  a replay skips the same one, but no longer a no-op, so `PendingStep` is
  `#[must_use]`. Bodies and outputs need `Send`, and a call that cannot encode
  its argument now fails without moving the counter.

  `ctx.patch` / `deprecate_patch` keep the old shape and must be awaited where
  they are written: their positions are claimed only if a database read says
  so. Native transactions now also claim at construction, as described above,
  while preserving their async-closure callbacks.

  **Upgrading renumbers work already in flight.** A workflow whose durable calls
  were polled in an order other than the one they are written in was recorded
  under the old numbering; recovering it under this version asks for different
  positions, which fails the workflow with `UnexpectedStep` or — where two calls
  share a name — replays the wrong one's result. By default this cannot happen,
  because `app_version` is a hash of the executable and a rebuilt binary does
  not claim the old version's workflows. It does happen if you pin
  `app_version`, through `EngineConfig::app_version` or `DBOS__APPVERSION`, so
  that a new deployment recovers the previous one's work. Pinned deployments
  should drain in-flight workflows before rolling this version out, or move the
  pin to a new value and let the old build finish what it started.

- **Breaking:** `ctx.transaction_on` / `transaction_on_with` take an async
  closure — `async |conn| { … }` — instead of a closure returning a boxed
  future. The `Box::pin(async move { … })` scaffolding, and the per-call
  `let x = x.clone()` shuffling it forced, are both gone; the connection type
  now infers, so `conn` needs no annotation. Bodies stay re-runnable
  (`AsyncFn`, not `AsyncFnOnce`), since a serialization conflict restarts them
  on a fresh transaction — write `async move |conn|` and clone anything the
  body consumes. Existing `|conn| Box::pin(…)` bodies still satisfy the new
  bound (a closure returning a future implements `AsyncFn`), but ones that
  relied on the old bound to infer the connection type now need an explicit
  `|conn: &mut sqlx::PgConnection|`; converting to `async |conn|` is the fix.

  `ctx.transaction` / `transaction_with` are **unchanged** and still take
  `|tx| Box::pin(async move { … })`. They pass the body to the provider
  through a `dyn` boundary, and stable Rust cannot require that an async
  closure's returned future is `Send` — the `async_fn_traits` associated
  types are unstable. `transaction_on` calls its body directly on a generic
  data source, so it has no such boundary. The asymmetry is documented in the
  `transactions` guide's "Which transaction API?" table; use
  `#[durare::transaction]` to skip the scaffolding on the `Tx` path.

### Fixed

- **Retention now collects on `completed_at`, not `created_at`**, matching the
  change Go (#456) and Python (#833) both made upstream. A workflow created 100
  days ago that finished yesterday holds one day of history, and a 90-day policy
  now keeps it; previously it was collected the moment it finished. Both halves
  of the bound moved: the delete filter and the `rows_threshold` cutoff, which
  ranks by completion — so a long-running workflow created first but finished
  last counts among the newest. In-flight work has no `completed_at`, so no
  cutoff can select it and it is not counted against `rows_threshold`.

  This is a behaviour change for anyone relying on the old bound: long-running
  workflows now retain more history than before, since the clock starts when
  they finish rather than when they start. The `completed_at` column and its
  partial index have existed since migration 36, so no migration is needed.

  `completed_at` also now survives an export/import round trip on all three
  backends. Neither side carried it, so a reimported workflow had a NULL
  `completed_at` and — with collection keyed on it — would never have been
  collectable again.

- `recovery_attempts` decoded as a bare `i64` even though the column is
  `DEFAULT 0` rather than `NOT NULL` on both backends, so reading a row written
  without it panicked with `UnexpectedNullError`. It now decodes as `Option` and
  treats NULL as zero. This completes the NULL-tolerance sweep below, which
  fixed `executor_id`, `name`, and `status` but checked the wrong nullability
  for this column; the other four read the same way (`created_at`, `updated_at`,
  `priority`, `rate_limited`) are genuinely `NOT NULL`.

- **Client-enqueued workflows were invisible to Go, Python, and TypeScript
  executors, and reading a foreign-written row panicked.** Two halves of the
  same mismatch: durare assumed columns are non-NULL where the other SDKs leave
  them NULL.

  *Writes.* An enqueue with no explicit application version persisted
  `application_version = ''` rather than SQL NULL. Every other SDK admits an
  unversioned row with `application_version = $n OR application_version IS
  NULL`; `''` satisfies neither predicate, so the row was skipped by every
  foreign executor and sat `ENQUEUED` forever, silently. It was invisible in a
  Rust-only fleet because durare's own gate carried an extra
  `OR application_version = ''` clause no reference SDK has. An unset version
  now persists as NULL on every path that writes it — enqueue, the fork
  override, the dequeue claim, and `import_workflow` — and both gates are
  byte-identical to the references', with the `''` clause removed.

  *Reads.* `row_to_status` decoded `executor_id`, `name`, and `status` as bare
  `String`s, but all three are nullable and the shared `enqueue_workflow()` SQL
  function does not write `executor_id` at all. Any status read of a
  foreign-enqueued workflow therefore panicked on Postgres with
  `UnexpectedNullError` (SQLite silently decoded NULL as `""`, which is why the
  always-on backend never caught it). All three now decode as `Option` and
  treat NULL as unset.

  Recovery no longer filters on an empty application version: `binary_version()`
  falls back to `""` when the executable cannot be hashed, and
  `application_version = ANY(ARRAY[''])` matches no NULL row, which would have
  stranded every pending workflow of such an engine. The predicate is dropped
  when the version is unset, as Go does.

  On startup the Postgres provider warns if unfinished workflows still carry the
  legacy `''`, naming the one-line backfill
  (`UPDATE <schema>.workflow_status SET application_version = NULL WHERE
  application_version = ''`) — those rows are claimable by no executor, durare's
  or otherwise, until it is run.

- Workflow ownership is fenced across processes. Recovery now *claims* each
  pending row through an atomic compare-and-set on
  `(PENDING, executor_id, recovery_attempts)` — any number of concurrent
  recoverers admit exactly one dispatch, where before two sweeps racing the
  same dead executor both re-ran every workflow. A workflow's terminal
  outcome (`SUCCESS`/`ERROR`/parking) lands only on a `PENDING` row and
  `CANCELLED` never overwrites a completed one; an execution whose terminal
  write is refused adopts the recorded outcome instead of reporting its own.
  A step checkpoint that loses its insert race is classified: an identical
  write (same name, content, start instant) converges as a replay/retry, a
  divergent one is the new `Error::WorkflowConflict` and the losing
  execution stops rather than doubling every remaining step's side effects.
  Winning a checkpoint also refreshes the row's `executor_id`, and
  `owner_xid` is stamped at insert for cross-SDK schema parity. Breaking for
  custom `StateProvider`s: `set_workflow_status` returns `Result<bool>`,
  `bump_recovery_attempts` is replaced by `claim_for_recovery`, and
  `record_step_result` gains an `executor_id` parameter.
- `recover()` no longer runs recovered workflows inline to completion: each
  re-dispatches onto its own tracked task (queued rows go back to their
  queue), so a run parked on `recv` or a durable timer stalls neither the
  caller of `recover()` nor the pending runs behind it — an embedder that
  makes recovery part of engine construction previously deadlocked outright.
  And a same-id `start()` of a live `PENDING` run now returns a polling
  handle to the existing run instead of spawning a concurrent duplicate
  execution: the workflow id is an idempotency key on every path, not just
  for queued and terminal runs.
- Transactional steps now classify a lost checkpoint race the same way plain
  steps do. Before, a `ctx.transaction` body whose checkpoint insert collided
  with an already-recorded row **committed its writes anyway** — applying the
  body a second time — and the datasource paths silently replayed the stored
  outcome and kept executing, doubling every later step's side effects. Now
  the losing transaction rolls back and the stored row is classified: an
  identical write (same name, content, and start instant) converges as a
  replay/retry; a different name is `Error::UnexpectedStep`; anything else is
  `Error::WorkflowConflict` — the losing execution stops and returns the
  recorded workflow outcome instead of its own. Applies to `ctx.transaction`
  on both SQL backends and to `transaction_on`'s single-commit and two-commit
  paths.
- `TransactionOptions::read_only(true)` now works on Postgres. Every
  transactional path used to insert its durability row inside the read-only
  transaction, which Postgres rejects (`25006`) — so the option failed
  unconditionally there while SQLite silently accepted it. A read-only body
  has no writes to make atomic with a checkpoint, so the read now commits
  first (releasing its snapshot) and the checkpoint is recorded afterwards,
  ordinary-step-style: at-least-once execution is harmless for a pure read,
  and the recorded outcome is durable and replayable. Same semantics on both
  backends and on all three transactional paths.

- `connect_with_schema` rejects reserved SQL keywords (`user`, `select`, …)
  up front with a clear error. Such names passed shape validation, then
  failed `CREATE SCHEMA` at `init` with a bare syntax error that said
  nothing about the cause. Quoted-identifier paths are unaffected — quoting
  makes any name legal.

## [0.4.1] - 2026-08-13

Durable transactions land end to end: run a step's SQL against your own
application database through your existing `sqlx` pool with exactly-once
semantics, or — when the tables live in the system database — through a
single-commit fast path with no witness table at all. Alongside them:
declarative role-based authorization, and a hardening pass that stops the
Postgres provider from trusting `search_path` — mutable session state that
a transactional step could change out from under the system's own queries.
`durare-macros` is unchanged and stays at `0.1.0`.

Compatibility: additive throughout — code written against 0.4.0 compiles
and behaves unchanged. The one trait addition,
`StateProvider::provider_identity`, ships a functional default, so custom
providers are unaffected.

### Added

- Single-commit fast path for application tables in the system database:
  `PostgresProvider::system_datasource()` / `SqliteProvider::system_datasource()`
  return a data source over the provider's own pool, so `transaction_on`
  commits the body's writes and the step checkpoint in one transaction — the
  same guarantee as `ctx.transaction`, with no witness table — while the body
  keeps the native `sqlx` connection and its full type support (`jsonb`,
  arrays, `uuid`, …) that the portable `Param` set can't express. Sameness is
  established by construction (the provider hands out its own pool), never by
  detection: a user-constructed `PgDataSource` always uses the two-commit
  protocol, which stays correct on any database. A system data source is
  bound to the provider instance that minted it via the new `ProviderIdentity`
  token (`StateProvider::provider_identity`, a defaulted method — custom
  providers are unaffected); used under a different engine it is rejected
  with an error instead of misrouting its checkpoint. The fast path's
  checkpoint insert is schema-qualified, so nothing a body does to
  `search_path` can redirect it, and a duplicate execution that loses the
  checkpoint race is rolled back — its writes discarded — and replays the
  canonical outcome, keeping the step exactly-once even under double
  execution.

- Declarative role-based authorization: `require_roles(name, roles)` on the
  engine and builder declares the roles a caller must hold to invoke a
  workflow. The check runs before the body on every execution path (direct,
  queued, scheduled, child, recovery) against the run's `AuthContext`; the
  first matching required role becomes the run's assumed role, and a denial
  is a typed `Error::NotAuthorized` (`ErrorCode::NotAuthorized`) that
  finalizes the run `ERROR` — terminal by construction, so an unauthorized
  queued run cannot loop through the dispatcher. Portable-mode rows record
  the denial under the cross-SDK `DBOSNotAuthorizedError` envelope name. A
  declaration naming an unregistered workflow is rejected at launch/build.
  Documented in the `security` guide's new Authorization section.
- Durable transactions on a separate application database:
  `ctx.transaction_on(&ds, name, |conn| …)` (and `transaction_on_with` for
  isolation/read-only/retry options) runs a body against your own database
  through a `PgDataSource` or `SqliteDataSource` over your `sqlx` pool. The
  body's writes commit atomically with a `transaction_completion` witness
  row in your database (table shape matches the Go SDK's; created on
  construction, schema configurable on Postgres), then the step checkpoint
  commits to the system database; recovery replays checkpoint-first, then
  the witness row, so the body runs exactly once even across a crash
  between the two commits. The body receives the backend's native `sqlx`
  connection (`&mut PgConnection` / `&mut SqliteConnection`), so existing
  queries, `sqlx` macros, and DAOs work unchanged; on Postgres a raw
  `COMMIT`/`ROLLBACK` inside the body is detected and refused. Permanent
  failures are mirrored into the witness table; conflicts retry on fresh
  transactions without consuming the application retry budget. The
  `DataSource` trait is sealed. Documented in the `transactions` guide.

### Fixed

- Every Postgres provider query now names its system tables with an explicit
  schema (`<schema>.workflow_status`) instead of relying on the connection's
  `search_path`. The search path is mutable session state on pooled
  connections: SQL in a transactional step that changed it could redirect the
  step's own checkpoint insert — running in the same transaction — and any
  later system query on the reused connection into the wrong schema. `init`
  likewise pins `search_path` on the one connection it runs migrations over,
  since their DDL is unqualified by design. `from_pool` providers have no
  configured schema and keep the documented contract: the caller's pool
  decides where unqualified names resolve.

### Documentation

- HTTP triggering recipe: a runnable axum example
  (`examples/http_trigger.rs`) showing the two-line integration — extract
  the `dbos-idempotency-key` header, make it the workflow id — so retried
  requests attach to the same run instead of repeating effects. The same
  shape works in any framework; no adapter crate needed.
- Event-source receiver recipe: the `messaging` guide now documents the
  exactly-once consumption pattern (message coordinates as the workflow
  id; ack only after the start persisted), which turns any at-least-once
  source — Kafka, SQS, `LISTEN` — into exactly-once workflow execution
  without a broker integration crate.

## [0.4.0] - 2026-08-01

The schema catches up to the reference SDKs (migrations 38-40) and the
history-lifecycle story lands end to end: garbage collection with the
cross-SDK semantics, an opt-in client-side retention policy (a durare
extension - no reference SDK trims history for self-hosted deployments),
searchable workflow attributes, and atomic bulk send. Rounding it out:
the security-posture pass (injection sweep, secret-handling guarantees,
`cargo deny` in CI) and the admin server's explicit bind address.
`durare-macros` is unchanged and stays at `0.1.0`.

Compatibility (the 0.x minor lane allows breaking changes): custom
`StateProvider` implementations must add `set_workflow_attributes`
(`garbage_collect` and `insert_notifications` ship functional defaults),
and several public structs gained fields (`WorkflowStatus`,
`WorkflowOptions`, `ListFilter`, `EngineConfig`, `EngineMetrics`) -
breaking only for exhaustive struct literals; `..Default::default()`
construction is unaffected. The schema migrations (38-40) apply
automatically on first connect and are shared with the other DBOS SDKs.

### Added

- Retention policy: `EngineConfig::retention(RetentionPolicy)` makes history
  trimming set-and-forget — `launch` starts a background sweeper that
  periodically garbage-collects per the policy (an age bound, a
  keep-the-newest-N bound, or both; a boundless policy is rejected at
  launch). Sweeps are per-executor with jittered intervals, so a fleet
  needs no coordination, and stop with `shutdown`. A new
  `workflows_collected_total` counter in `EngineMetrics` makes trimming
  observable. Garbage-collection deletes now run in bounded batches
  (10k rows per statement) on all backends, so enabling a policy over a
  large backlog is many short transactions instead of one long
  vacuum-pinning delete.
- Searchable workflow attributes: attach arbitrary key-value metadata at
  creation (`WorkflowOptions::attributes`), replace or clear it later
  (`set_workflow_attributes` on `DurableEngine`, `Client`, and — as one
  durable step — `DurableContext`), and filter `list_workflows` by
  containment (`ListFilter::attributes`): a workflow matches when its
  attributes contain all given pairs, served on Postgres by migration 40's
  GIN index. Cross-SDK semantics throughout: replace-not-merge, no child
  inheritance, and filtering requires Postgres (SQLite stores and reads
  attributes but errors on an attribute filter, matching the reference
  SDKs; the in-memory backend emulates containment for tests). The
  conductor's list requests accept the attributes filter and its responses
  carry each row's attributes, so the DBOS console's attribute views work
  against a Rust process.
- Bulk send: `send_bulk(&[SendMessage])` on `DurableEngine`, `Client`, and
  `DurableContext` fans one call out to many destinations — each message
  with its own destination, topic, and optional at-most-once idempotency
  key (a repeated key within one call is rejected). The SQL backends
  deliver the batch atomically in a single multi-row insert (one missing
  destination rejects the whole batch); from workflow code the batch is
  one recorded step (`DBOS.send_bulk`), so a replay re-delivers nothing.
  Backed by a new `StateProvider::insert_notifications` (sequential
  default for custom providers).
- Garbage collection: `DurableEngine::garbage_collect(cutoff_epoch_ms,
  rows_threshold)` deletes workflow history — every non-in-flight workflow
  created strictly before the cutoff, with its step/event/stream rows — and
  returns the deleted count. The cutoff is the newer of the absolute bound
  and the Nth-newest workflow's `created_at`, matching the other DBOS SDKs;
  `PENDING`/`ENQUEUED`/`DELAYED` work survives regardless of age. Backed by
  a new `StateProvider::garbage_collect` (single-statement overrides on
  Postgres/SQLite; a generic default implementation covers custom
  providers). The conductor's `retention` message now enforces its GC
  bounds — so DBOS Cloud's server-side retention policy actually takes
  effect on a console-connected app — and the admin server's
  `POST /dbos-garbage-collect` runs the real collection instead of the
  reserved no-op.

- `AdminServer::start_on` binds the admin server to an explicit address —
  e.g. loopback, so the unauthenticated control surface is reachable only
  from the machine itself. `start` keeps the cross-SDK all-interfaces
  default (orchestrator probes arrive over the pod network); the admin
  module docs now spell out the exposure model.
- Metrics snapshot: `DurableEngine::metrics()` returns an `EngineMetrics` —
  poll-style, like tokio's runtime metrics, so no metrics-system choice is
  made for you and no dependency is added. Gauges: in-flight workflow runs on
  this process, `ENQUEUED` depth per registered queue (fleet-wide, stable
  keys). Process-lifetime counters: workflows recovered, step retries,
  dead-lettered workflows, failed dequeue polls. Wiring examples in the
  `observability` guide's new Metrics section.
- Readiness probe: `DurableEngine::health()` returns a `HealthReport` with a
  reason per unhealthy axis — the state backend (reachable, dbos schema
  present and migration-current, via the new `StateProvider::ping` method,
  default healthy) and dispatch (launched, not deactivated, not shut down,
  every dispatcher task alive). Never fails; failures are the report's
  content. The admin server serves it as `GET /readyz` (`200`/`503` with the
  per-axis report) — a durare extension alongside the cross-SDK static
  `GET /dbos-healthz` liveness probe, so an orchestrator can drain a
  deactivated process without restarting it.

### Documentation

- Added an `operations` concept guide — the production resource model:
  what durare opens per backend (pool defaults; the Postgres
  `LISTEN`/`NOTIFY` listener holds one connection), who holds a connection
  for how long (transactional steps are the real occupants; blocked
  `recv`/`get_event` hold none), a pool-sizing rule of thumb and the
  executors × pool-size fleet math (with the PgBouncer session-mode
  caveat), statement-cache notes, and SQLite's single-writer shape.
- Added a `security` concept guide — the trust map: the dynamic-SQL
  invariant (no caller-supplied string becomes SQL text; every value is a
  bind parameter — now enforced by an injection sweep in `tests/security.rs`
  across both SQL backends), secret handling (the database URL and conductor
  API key are never logged; `ConductorConfig` has no `Debug` impl, pinned by
  a `compile_fail` doctest), the network-exposure model of the opt-in admin
  and conductor surfaces, and the payloads-live-in-the-database trust
  boundary.

### Security

- CI now runs `cargo deny` (RustSec advisories, a permissive-license
  allow-list, and crates.io-only source pinning, per the new `deny.toml`)
  alongside `cargo audit`, weekly and on dependency changes.

## [0.3.3] - 2026-07-15

Observability and DBOS-console compatibility: the engine now emits `tracing`
spans around every workflow and step, and the conductor client works against
the live DBOS console — connecting a demo app to it surfaced (and fixed) a
dead documented endpoint and a wire-shape incompatibility. `durare-macros` is
unchanged and stays at `0.1.0`.

### Added

- **Tracing spans.** The engine now emits `tracing` spans around every
  workflow execution (direct, queued, scheduled, child, and recovery runs)
  and every durable operation (`step`, `step_with`, `transaction`), carrying
  the DBOS trace attributes (`dbos.operation.workflow_id`,
  `dbos.application.version`, `dbos.executor.id`, `dbos.queue.name`, the
  user identity, and the recorded outcome). Step spans nest under their
  workflow span, child workflows under their parent, and replayed steps are
  marked `dbos.step.replayed = true` — so a post-crash trace shows exactly
  which steps were served from checkpoints. Spans follow the
  `tracing-opentelemetry` conventions (`otel.name`, `otel.status_code`), so
  bridging them to an OTLP exporter needs no engine configuration. See the
  new `observability` module guide.

### Changed

- An empty `ConductorConfig::url` now defaults to the hosted DBOS conductor,
  `wss://cloud.dbos.dev/conductor/v1alpha1` (the domain honors the
  `DBOS_DOMAIN` env var), matching the Go and Python SDKs — previously an
  empty URL was rejected.

### Fixed

- The conductor documentation pointed at `wss://conductor.dbos.dev`, a
  hostname that does not exist — following it produced an endless
  DNS-failure retry loop. The real endpoint is the default above.
- The conductor now tolerates explicit JSON `null` for list-typed request
  fields (`workflow_uuids`, `workflow_ids`, `executor_ids`). The conductor
  service marshals absent lists as `null`, so the console's very first
  workflow-list query failed with `serialization error: invalid type: null,
  expected a sequence` — every list view in the console was broken against
  a Rust process. Found connecting a demo app to the live console.

## [0.3.2] - 2026-07-13

Recovery ergonomics and shutdown correctness: launch can now (opt-in) resume
the work a previous run left pending, and shutdown promptly stops the
background loops and genuinely drains every in-flight run — including recovered
ones. `durare-macros` is unchanged and stays at `0.1.0`.

One compatibility note: `EngineConfig` gained a public field
(`recover_on_launch`), which is technically breaking for code constructing it
as an exhaustive struct literal. The documented construction path —
`EngineConfig::default()` plus setters — and `..Default::default()` literals
are unaffected, and no such literal usage is known. (Marking the config structs
`#[non_exhaustive]` is queued for the pre-1.0 API review, so field additions
stop being breaking at all.)

### Added

- Opt-in recovery on launch: `EngineConfig::recover_on_launch(true)` (or the
  builder's `recover_on_launch(true)`) makes `DurableEngine::launch` recover this
  executor's workflows left pending by a previous run, re-dispatching them on a
  background task — so a crash and restart resumes unfinished work without a
  separate `recover()` call. **Off by default** (no behavior change): it is
  opt-in because it is only sound when each live process has a *unique* executor
  id — recovering "this executor's" pending work assumes the previous owner is
  gone, not running concurrently. Enable it for a single-process app, or when you
  set a distinct `DBOS__VMID` per process; otherwise keep driving recovery
  yourself with `recover()`. (A future release may default it on once recovery
  is liveness-aware.) Recovery honors the graceful-shutdown contract: runs it
  re-dispatches count as in-flight, so `shutdown` drains them, and a shutdown
  that begins mid-recovery stops further dispatch — the run in flight finishes,
  the untouched remainder stays pending for a later recovery.

### Changed

- `shutdown` now stops the background loops promptly: they are signalled through
  a cancellation token they await, instead of a flag they polled between
  iterations — previously a queue dispatcher asleep on its poll interval would
  not notice shutdown until it woke (up to the queue's base polling interval).
  In-flight runs are likewise drained through a task tracker that counts a run
  from the moment it is spawned. Internal modernization (`tokio-util`'s
  `CancellationToken` + `TaskTracker`); no API change.

## [0.3.1] - 2026-07-12

### Added

- `Error::MaxRecoveryAttemptsExceeded` and the matching
  `ErrorCode::MaxRecoveryAttemptsExceeded`: a workflow that exceeds its
  recovery-attempt cap and is parked in the `MAX_RECOVERY_ATTEMPTS_EXCEEDED`
  dead-letter state now surfaces this typed error when its result is awaited, so
  a caller can distinguish a parked workflow from one that ran to completion.
- The queue registry is now persisted to the `queues` table on `launch` — the
  database-backed, fleet-wide registry the DBOS conductor and control plane read —
  and `DurableEngine::list_queues()` reads it back. A queue registered by any
  executor against a shared database is visible to every conductor pointed at it,
  matching the Go and Python SDKs. The write is version-gated and resolved on
  launch: a process self-elects as latest when it first registers its version (so
  its queue config lands on the first launch), and an already-registered
  older-version straggler will not overwrite a newer queue's configuration.
- Durable `ctx.now()`, `ctx.uuid()`, and `ctx.random()`: read the wall clock,
  mint a v4 UUID, or draw an `f64` in `[0, 1)` inside a workflow and have the
  value **checkpointed** — recorded on first execution and replayed identically
  after a recovery, instead of silently breaking determinism the way a bare
  `Utc::now()` / `Uuid::new_v4()` would. Each consumes one step slot, like
  `ctx.sleep`.

### Changed

- The Conductor client's queue views (`list_queues` / `get_queue`) now read the
  database-backed `queues` table (fleet-wide) rather than this process's in-memory
  registry, so a conductor sees queues registered by every executor. The admin
  server's `/dbos-workflow-queues-metadata` still reports the local in-process
  registry (matching Go).

### Fixed

- Awaiting a dead-lettered workflow (`WorkflowHandle::result` /
  `retrieve_workflow` + `await`) no longer falls through to output decoding —
  which for a unit-typed workflow silently returned `Ok(())`, masking the
  failure, and for other output types produced a confusing deserialization
  error. It now returns the typed error above.
- A panic in a workflow or step body is now caught rather than unwinding past the
  terminal-status write, which previously left the row non-terminal (`PENDING`)
  with any polling observer waiting forever. A panic in a **step** becomes a step
  error subject to that step's retry policy (a step that panics once can succeed
  on retry). A panic in the **workflow body** is treated as a recoverable failure,
  like a crash: the row is left non-terminal and a later `recover()` re-runs it
  from its checkpoints (bounded by the recovery-attempt cap — a deterministic
  panic eventually dead-letters), matching the durable-execution model where only
  a returned error terminates a workflow. (Requires the default `panic = "unwind"`;
  under `panic = "abort"` there is nothing to catch.)

### Documentation

- Added a `determinism` concept guide — a `std`-style companion to the
  `durability` guide covering how to write a correct workflow body: the catalog
  of non-determinism foot-guns (wall clock, RNG, `HashMap` iteration order,
  `spawn`/task races, `Drop` side effects, direct env/config/file/network reads)
  and their durable fixes; the durable-safe data rules for values that cross a
  checkpoint-and-replay or cross-SDK boundary (no `NaN`/infinity, string-encoded
  integers past 2⁵³, ordered maps for byte-stable records); and the
  dependency-injection pattern — build a pool/client/config once at startup into
  a process global and read it inside steps, never in durable state — with a note
  on why workflows stay free functions and the trigger that would justify a
  method-based API.
- Added `examples/dependencies.rs`, a runnable companion to that guide's
  dependency-injection section: a `PricingService` (stand-in for an HTTP client
  and its config) wired through a global `OnceLock` and read inside a step, with
  a re-run proving the dependency is invoked exactly once while the replay serves
  the checkpoint.

## [0.3.0] - 2026-07-12

The feature-gating release: optional components you don't use no longer weigh
down your build. The Postgres and SQLite backends are cargo features (both on by
default; at least one required), and the Conductor client and admin HTTP server
are opt-in. `durare-macros` is unchanged and stays at `0.1.0`.

### Changed

- **(breaking)** The DBOS Conductor client — `Conductor`, `ConductorConfig`,
  `AlertHandler` — now lives behind an opt-in `conductor` cargo feature, off by
  default. Enable it with `features = ["conductor"]`. This keeps its
  `tokio-tungstenite` (TLS websocket) and `flate2` (gzip) dependencies out of
  builds that never talk to the DBOS control plane.
- The Postgres and SQLite backends are now cargo features (`postgres`,
  `sqlite`), both enabled by default. Enable a single backend to drop the
  other's driver: a Postgres-only build skips SQLite's bundled C library, and a
  SQLite-only build skips the Postgres network/TLS driver. **At least one backend
  is required** — a build with neither is a compile error. `InMemoryProvider`
  stays available in every build.
- **(breaking)** The admin HTTP server (`AdminServer`) is now behind an opt-in
  `admin` cargo feature, off by default. Enable it with `features = ["admin"]`.
  This keeps the axum/hyper/tower HTTP stack out of builds that don't expose the
  DBOS admin endpoints.

### Documentation

- Added a "Cargo features" section to the crate docs and the README documenting
  the `postgres`, `sqlite`, and opt-in `conductor`/`admin` features, and fixed
  the stale README quick-start version requirement (it had pinned `0.1`, which
  does not resolve to newer releases).

## [0.2.0] - 2026-07-11

This release proves durare's on-the-wire compatibility with the other DBOS
Transact SDKs (Python, Go, TypeScript, Java) and carries one small breaking
change to keep `Result<_, Error>` cheap. `durare-macros` is unchanged and stays
at `0.1.0`.

### Added

- Cross-SDK serialization conformance tests (`tests/interop.rs`) asserting durare
  reproduces the shared DBOS golden `portable_json` strings byte-for-byte
  (encode, decode, both input-envelope orderings, structured errors, round-trip).
- End-to-end cross-SDK conformance test (`tests/interop_db.rs`, SQLite +
  Postgres) mirroring the other SDKs' direct-insert replay: portable rows are
  written to the `dbos` schema via raw SQL (as a Python/Go/TS/Java producer
  would), and durare's engine claims the `ENQUEUED` workflow, runs it (portable
  input → event → stream → consuming a portable message), and writes
  byte-identical output/event/stream.
- Conformance test that durare reads a workflow another SDK ran and *failed*:
  the portable error envelope surfaces as structured `error_info` and
  `result()` reconstructs the typed `Error::Portable`.

### Changed

- **(breaking)** `Error::Portable` now wraps a `Box<PortableWorkflowError>`
  rather than a bare `PortableWorkflowError`, so `Error` (and every
  `Result<_, Error>`) stays small after the `preserve_order` change enlarged
  `serde_json::Value`. Construct it as
  `Error::Portable(Box::new(PortableWorkflowError { … }))` or via the unchanged
  `Error::portable(name, message)` constructor; field access on a matched value
  is unaffected (the `Box` auto-derefs).

### Fixed

- **Portable serialization now preserves object key order** (enabled
  `serde_json`'s `preserve_order`). durare previously sorted object keys
  alphabetically, so its `portable_json` records — though still readable — were
  not byte-identical to those written by the Python, Go, TypeScript, and Java
  SDKs. Cross-SDK portable records are now byte-compatible.

## [0.1.1] - 2026-07-11

Documentation-only release: no library code changed, so `durare-macros` stays at
`0.1.0`. Every improvement below is visible on [docs.rs](https://docs.rs/durare).

### Documentation

- Documented every public API item and enabled `#![warn(missing_docs)]`, now
  enforced in CI so the public surface stays fully documented.
- Rewrote the crate-level docs (the docs.rs landing page) around a tested
  example of the `#[durare::workflow]` + `start_with` path, with a capability
  map linking every major API.
- Converted all `ignore`d doc examples to compiled (most of them runnable)
  doctests, so every example in the docs is checked by `cargo test`.
- Added examples and `# Errors` sections to the hot-path APIs — `step`,
  `step_with`, `sleep`, `send`/`recv`, `set_event`/`get_event`,
  `write_stream`, `start_workflow`, `DurableEngine::start`,
  `WorkflowHandle::result`, and `Client` — plus `#[doc(alias)]`es ("cron",
  "signal", "delay", "timer") for docs.rs search.
- Added crates.io and docs.rs badges, an MSRV policy section, and a
  `CONTRIBUTING.md`.
- Added four `std`-style concept guides as public modules — `durability`
  (checkpoints, replay, and the determinism contract), `queues`, `messaging`,
  and `transactions` — each a module-level essay with tested, mostly runnable
  examples.

## [0.1.0] - 2026-07-10

First release. A DBOS-compatible durable-execution SDK for Rust: write ordinary
async code, checkpoint every step to Postgres or SQLite, and resume unfinished
workflows after a crash.

### Added

- Durable workflows and steps — `#[durare::workflow]`, `#[durare::step]`, and
  `ctx.step` / `ctx.step_with` with exponential-backoff retry policies.
- Transactions — `#[durare::transaction]` commits SQL and its checkpoint in one
  database transaction, making the step exactly-once.
- Durable timers — `ctx.sleep` with a persisted wake instant that does not drift
  across restarts.
- Queues — per-process and global concurrency limits, rate limiting, priorities,
  delayed enqueue, deduplication, and partitioned queues.
- Scheduling — six-field cron via `#[durare::workflow(schedule = "…")]`, plus a
  managed schedule API (create, pause, resume, trigger, backfill).
- Messaging, events, and streams — durable FIFO `send` / `recv`, idempotency-key
  sends, `set_event` / `get_event`, and append-only streams a consumer can tail.
- Child workflows — `ctx.start_workflow` with deterministic ids and parent links.
- Recovery and versioning — `recover()` by application version, a version
  registry for fleet routing, and a recovery-attempt cap.
- Management — list, cancel, resume, and fork (from an arbitrary step) workflows;
  per-workflow timeouts; `ctx.patch` for evolving in-flight workflows; debouncing.
- Operations — an admin HTTP server with the standard DBOS endpoints, and a DBOS
  Conductor client.
- A registry-free `Client` for out-of-process producers.
- Backends — Postgres, SQLite, and in-memory, behind one `StateProvider` trait.
- DBOS compatibility — state is stored in the `dbos` system schema with the same
  tables the DBOS Transact SDKs use, plus a portable cross-SDK serialization
  envelope.

[Unreleased]: https://github.com/SamuelXing/durare/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/SamuelXing/durare/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/SamuelXing/durare/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/SamuelXing/durare/compare/v0.3.3...v0.4.0
[0.3.3]: https://github.com/SamuelXing/durare/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/SamuelXing/durare/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/SamuelXing/durare/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/SamuelXing/durare/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/SamuelXing/durare/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/SamuelXing/durare/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/SamuelXing/durare/releases/tag/v0.1.0
