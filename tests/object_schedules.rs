//! A schedule another SDK put on a durable object is not durare's to see: it
//! is not listed, fired or changed, and its name cannot be taken over.
use durare::{
    ApplySchedule, DurableContext, DurableEngine, Result, ScheduleFilter, ScheduleOptions,
    ScheduleUpdate, ScheduledInput, StateProvider,
};
use std::sync::Arc;
use std::time::Duration;
mod common;

/// A peer's schedule on the durable object `Cart`/`c1`, firing the workflow
/// `tick` every second.
const PEER: &str = "INSERT INTO workflow_schedules
    (schedule_id, schedule_name, workflow_name, schedule, status, context,
     object_name, object_id, queue_partition_key)
    VALUES ('peer', 'cart-sweep', 'tick', '* * * * * *', 'ACTIVE', 'null', 'Cart', 'c1', 'c1')";

/// The peer's row as it stands: what durare must not have changed.
type PeerRow = (
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
);
const PEER_ROW: &str = "SELECT workflow_name, status, last_fired_at, object_name,
    queue_partition_key FROM workflow_schedules WHERE schedule_name = 'cart-sweep'";

/// `peer` reads the peer's row behind the provider's back; the caller has
/// seeded it with [`PEER`].
async fn contract<P, PF>(provider: Arc<dyn StateProvider>, peer: P) -> Result<()>
where
    P: Fn() -> PF,
    PF: std::future::Future<Output = PeerRow>,
{
    let mut engine = DurableEngine::new(provider.clone()).await?;
    engine.register(
        "tick",
        |_ctx: DurableContext, _tick: ScheduledInput| async move { Ok::<_, durare::Error>(()) },
    );
    let untouched = peer().await;
    engine
        .create_schedule("plain", "tick", "* * * * * *", ScheduleOptions::new())
        .await?;

    // Not listed, by name or at all.
    let listed = engine.list_schedules(&ScheduleFilter::default()).await?;
    let names: Vec<&str> = listed.iter().map(|s| s.schedule_name.as_str()).collect();
    assert_eq!(names, ["plain"]);
    assert!(engine.get_schedule("cart-sweep").await?.is_none());

    // Not changed: every write by name finds nothing.
    assert!(!engine.pause_schedule("cart-sweep").await?);
    assert!(!engine.resume_schedule("cart-sweep").await?);
    assert!(!engine.delete_schedule("cart-sweep").await?);
    let update = ScheduleUpdate {
        schedule: Some("0 0 * * * *".to_owned()),
        ..Default::default()
    };
    assert!(engine.update_schedule("cart-sweep", update).await.is_err());
    provider.set_schedule_last_fired("cart-sweep", 1).await?;

    // Its name cannot be taken over, and the rest of the batch goes with it.
    let batch = vec![
        ApplySchedule::new("also-plain", "tick", "* * * * * *"),
        ApplySchedule::new("cart-sweep", "tick", "* * * * * *"),
    ];
    let refused = engine
        .apply_schedules(batch)
        .await
        .expect_err("a durable object's schedule holds the name");
    assert!(refused.to_string().contains("cart-sweep"), "{refused}");
    assert!(engine.get_schedule("also-plain").await?.is_none());
    assert!(engine
        .create_schedule("cart-sweep", "tick", "* * * * * *", ScheduleOptions::new())
        .await
        .is_err());

    // Not fired, by hand or by the clock, while an ordinary schedule is.
    assert!(engine.trigger_schedule::<()>("cart-sweep").await.is_err());
    let now = chrono::Utc::now();
    let earlier = now - chrono::Duration::seconds(3);
    assert!(engine
        .backfill_schedule("cart-sweep", earlier, now)
        .await
        .is_err());
    engine.launch().await?;
    let fired = |name: &'static str| {
        let engine = &engine;
        async move {
            let runs = engine
                .list_workflows(&durare::ListFilter {
                    workflow_id_prefix: vec![format!("sched-{name}-")],
                    ..Default::default()
                })
                .await?;
            Ok::<_, durare::Error>(runs.len())
        }
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while fired("plain").await? == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the ordinary schedule never fired"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    engine.shutdown(Duration::from_secs(5)).await?;
    assert_eq!(fired("cart-sweep").await?, 0);
    assert_eq!(peer().await, untouched);
    Ok(())
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_leaves_object_schedules_alone() -> Result<()> {
    let (url, path) = common::temp_db_url("object_schedules");
    let provider = durare::SqliteProvider::connect(&url).await?;
    provider.init().await?;
    let pool = &sqlx::SqlitePool::connect(&url).await?;
    sqlx::query(PEER).execute(pool).await?;
    let peer = || async move { sqlx::query_as(PEER_ROW).fetch_one(pool).await.unwrap() };
    let result = contract(Arc::new(provider), peer).await;
    pool.close().await;
    common::remove_sqlite_files(&path);
    result
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_leaves_object_schedules_alone() -> Result<()> {
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "object_schedules").await;
    let result = async {
        let provider = durare::PostgresProvider::connect(&url).await?;
        provider.init().await?;
        let pool = &common::pg_raw_pool(&url).await;
        sqlx::query(PEER).execute(pool).await?;
        let peer = || async move { sqlx::query_as(PEER_ROW).fetch_one(pool).await.unwrap() };
        contract(Arc::new(provider), peer).await?;
        pool.close().await;
        Ok(())
    }
    .await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}
