//! A consumed message records the `recv` that took it. The reference SDKs
//! rewind a run to a step by deleting, among other things, the messages the
//! discarded steps consumed, which they find through
//! `notifications.consumed_by_function_id` (shared migration 121). A message
//! durare consumed has to carry it too, or a peer's rewind of that run leaves
//! the row behind, consumed by a step that is gone. The in-memory backend is
//! never shared.
use durare::{Result, StateProvider};
use serde_json::json;
mod common;

/// A run with three messages waiting on one topic, oldest first.
const SEED: &str = "
    INSERT INTO workflow_status (workflow_uuid, name, status, created_at, updated_at)
    VALUES ('rx', 'wf', 'PENDING', 1, 1);
    INSERT INTO notifications
        (message_uuid, destination_uuid, topic, message, serialization, created_at_epoch_ms)
    VALUES ('a', 'rx', 't', '\"first\"', 'portable_json', 1),
           ('b', 'rx', 't', '\"second\"', 'portable_json', 2),
           ('c', 'rx', 't', '\"third\"', 'portable_json', 3);";

/// The statement the reference SDKs' rewind runs on the mailbox, here for a
/// rewind of `rx` to step 4.
const REWIND_TO_4: &str = "
    DELETE FROM notifications
    WHERE destination_uuid = 'rx' AND (consumed_by_function_id >= 4 OR consumed = false)";

/// `run` executes a script; `stamps` lists the step that consumed each
/// remaining message, oldest first.
async fn contract<R, RF, S, SF>(db: &dyn StateProvider, run: R, stamps: S) -> Result<()>
where
    R: Fn(&'static str) -> RF,
    RF: std::future::Future<Output = ()>,
    S: Fn() -> SF,
    SF: std::future::Future<Output = Vec<Option<i32>>>,
{
    run(SEED).await;
    let first = db.consume_notification("rx", "t", 2, "DBOS.recv").await?;
    let second = db.consume_notification("rx", "t", 5, "DBOS.recv").await?;
    assert_eq!(
        (first, second),
        (Some(json!("first")), Some(json!("second")))
    );
    let consumed = [Some(2), Some(5), None];
    assert_eq!(
        stamps().await,
        consumed,
        "each consumed message names its recv"
    );

    // A replay of a recorded recv takes nothing and restamps nothing.
    let replayed = db.consume_notification("rx", "t", 2, "DBOS.recv").await?;
    assert_eq!(replayed, Some(json!("first")));
    assert_eq!(stamps().await, consumed);

    // A peer's rewind keeps what the surviving steps consumed and drops the
    // rest, consumed or not.
    run(REWIND_TO_4).await;
    assert_eq!(stamps().await, [Some(2)]);
    Ok(())
}

const STAMPS: &str =
    "SELECT consumed_by_function_id FROM notifications ORDER BY created_at_epoch_ms";

#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_consumed_message_names_its_recv() -> Result<()> {
    use durare::PostgresProvider;
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "consumed_by").await;
    let result = async {
        let db = PostgresProvider::connect(&url).await?;
        db.init().await?;
        let pool = &common::pg_raw_pool(&url).await;
        let run = |script| async move {
            sqlx::raw_sql(script).execute(pool).await.unwrap();
        };
        let stamps = || async move { sqlx::query_scalar(STAMPS).fetch_all(pool).await.unwrap() };
        contract(&db, run, stamps).await?;
        pool.close().await;
        Ok(())
    }
    .await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_consumed_message_names_its_recv() -> Result<()> {
    use durare::SqliteProvider;
    let (url, path) = common::temp_db_url("consumed_by");
    let db = SqliteProvider::connect(&url).await?;
    db.init().await?;
    let pool = &sqlx::SqlitePool::connect(&url).await?;
    let run = |script| async move {
        sqlx::raw_sql(script).execute(pool).await.unwrap();
    };
    let stamps = || async move { sqlx::query_scalar(STAMPS).fetch_all(pool).await.unwrap() };
    contract(&db, run, stamps).await?;
    pool.close().await;
    common::remove_sqlite_files(&path);
    Ok(())
}
