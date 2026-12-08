//! Provider options that change how the system database is used, not what is
//! stored: whether `LISTEN`/`NOTIFY` is used, how long a listing may run, and
//! the reset that empties the system tables between tests.
use durare::{DurableEngine, Error, ListFilter, Result, StateProvider};
use std::sync::Arc;
use std::time::Duration;
mod common;

/// `reset` leaves nothing stored and the provider usable.
async fn reset_contract(db: &dyn StateProvider) -> Result<()> {
    common::seed_pending(db, &["a", "b"]).await?;
    common::record_null(db, "a", 0, "step").await?;
    db.upsert_event("a", "key", serde_json::json!(1)).await?;
    db.reset().await?;
    assert!(db.list_workflows(&ListFilter::default()).await?.is_empty());
    assert!(db.get_workflow_steps("a").await?.is_empty());
    assert_eq!(db.get_event_value("a", "key").await?, None);
    // The schema is still there: the same ids can be stored again.
    common::seed_pending(db, &["a"]).await?;
    assert_eq!(db.list_workflows(&ListFilter::default()).await?.len(), 1);
    db.reset().await
}

#[tokio::test]
async fn memory_reset_empties_the_system_tables() -> Result<()> {
    reset_contract(&durare::InMemoryProvider::new()).await
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_reset_empties_the_system_tables() -> Result<()> {
    let (url, path) = common::temp_db_url("reset");
    let db = durare::SqliteProvider::connect(&url).await?;
    reset_contract(&db).await?;
    db.ping().await?;
    drop(db);
    common::remove_sqlite_files(&path);
    Ok(())
}

/// The engine resets before launch and refuses after it.
#[tokio::test]
async fn a_launched_engine_refuses_to_reset() -> Result<()> {
    let engine = DurableEngine::new(Arc::new(durare::InMemoryProvider::new())).await?;
    engine.reset_system_database().await?;
    engine.launch().await?;
    let refused = engine.reset_system_database().await;
    assert!(
        matches!(&refused, Err(e) if e.to_string().contains("before launch")),
        "{refused:?}"
    );
    engine.shutdown(Duration::from_secs(5)).await
}

/// Run `test` against a Postgres database of its own.
#[cfg(feature = "postgres")]
async fn with_pg<T>(
    prefix: &str,
    test: impl AsyncFnOnce(String, sqlx::PgPool) -> Result<T>,
) -> Result<()> {
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, prefix).await;
    let pool = common::pg_raw_pool(&url).await;
    let result = test(url, pool.clone()).await;
    pool.close().await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result.map(drop)
}

/// Wait for the provider's listener to have connected.
#[cfg(feature = "postgres")]
async fn listening(provider: &durare::PostgresProvider) {
    for _ in 0..500 {
        if provider.supports_listen_notify() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the listener never connected");
}

#[cfg(feature = "postgres")]
async fn notification_trigger(pool: &sqlx::PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'dbos_notifications_trigger')",
    )
    .fetch_one(pool)
    .await
    .expect("read the triggers")
}

/// Without LISTEN/NOTIFY: no trigger in a schema this provider creates, no
/// listener, and the whole history still applied.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_without_listen_notify_creates_no_trigger_and_polls() -> Result<()> {
    with_pg("no_listen", async |url, pool| {
        let polling = durare::PostgresProvider::connect(&url)
            .await?
            .listen_notify(false);
        polling.init().await?;
        assert!(!notification_trigger(&pool).await);
        polling.listen();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!polling.supports_listen_notify());
        polling.ping().await?;
        reset_contract(&polling).await?;
        polling.ping().await
    })
    .await
}

/// A provider says it is woken only once its listener is connected, and a
/// client's provider, which is never initialised, only once told to listen.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_client_is_woken_once_its_provider_listens() -> Result<()> {
    use durare::{Client, PostgresProvider};
    with_pg("client_listen", async |url, pool| {
        let writer = PostgresProvider::connect(&url).await?;
        assert!(!writer.supports_listen_notify(), "nothing listens yet");
        writer.init().await?;
        assert!(notification_trigger(&pool).await);
        listening(&writer).await;
        common::seed_pending(&writer, &["run"]).await?;

        let reader = Arc::new(PostgresProvider::connect(&url).await?);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !reader.supports_listen_notify(),
            "a client's provider polls"
        );
        reader.listen();
        listening(&reader).await;

        // Woken well inside the five-second backstop.
        let client = Client::new(reader);
        let asked = std::time::Instant::now();
        let set = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            writer
                .upsert_event("run", "key", serde_json::json!(7))
                .await
        };
        let (got, set) = tokio::join!(
            client.get_event::<i64>("run", "key", Duration::from_secs(20)),
            set
        );
        set?;
        assert_eq!(got?, Some(7));
        assert!(
            asked.elapsed() < Duration::from_secs(3),
            "woken, not polled: {:?}",
            asked.elapsed()
        );
        Ok(())
    })
    .await
}

/// A listing made for a caller is cancelled at the timeout; the same query
/// made by the provider's owner is left to finish.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_caller_listings_are_cancelled_at_the_timeout() -> Result<()> {
    with_pg("query_timeout", async |url, pool| {
        let limit = Duration::from_millis(50);
        let bounded: Arc<dyn StateProvider> = Arc::new(
            durare::PostgresProvider::connect(&url)
                .await?
                .observability_query_timeout(limit),
        );
        let engine = DurableEngine::new(bounded.clone()).await?;
        common::seed_pending(bounded.as_ref(), &["run"]).await?;
        let filter = ListFilter::default();

        let mut holder = pool.begin().await?;
        sqlx::query("LOCK TABLE workflow_status IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *holder)
            .await?;
        let cancelled = engine.list_workflows(&filter).await;
        assert!(
            matches!(cancelled, Err(Error::QueryTimeout(cut)) if cut == limit),
            "{cancelled:?}"
        );
        let metrics = engine.metrics().await;
        assert!(
            matches!(metrics, Err(Error::QueryTimeout(_))),
            "{metrics:?}"
        );
        // Well past the limit before the table is released.
        let (listed, ()) = tokio::join!(bounded.list_workflows(&filter), async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            holder.commit().await.expect("release the table");
        });
        assert_eq!(listed?.len(), 1);
        assert_eq!(engine.list_workflows(&filter).await?.len(), 1);
        Ok(())
    })
    .await
}
