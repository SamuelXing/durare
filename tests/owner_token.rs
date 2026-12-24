//! `workflow_status.owner_xid` names the execution that owns a run, and the
//! other DBOS SDKs refuse a write that does not carry it. Whenever durare
//! takes a run from its execution, the token goes with it: cleared on a
//! hand-off, replaced on a claim.
use durare::{
    CancelOptions, DequeueRequest, RecoveryClaim, RecoveryClaimRequest, Result, StateProvider,
    WorkflowStatus, STATUS_CANCELLED, STATUS_ENQUEUED, STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED,
    STATUS_PENDING, STATUS_SUCCESS,
};
use serde_json::json;
mod common;

/// The token a peer's execution holds on every run this test seeds.
const PEER: &str = "peer-token";

/// What a peer's executor runs when its workflow finishes: an outcome write
/// that lands only while it still owns the run.
const PEER_FINISHES: &str = "UPDATE workflow_status SET status = 'SUCCESS'
    WHERE workflow_uuid = 'cancelled' AND owner_xid = 'peer-token'";

/// `own` hands the peer's token to a run, as its claim would; `owner` reads
/// the token back; `run` executes a statement and reports the rows it changed.
async fn contract<O, OF, R, RF, X, XF>(
    db: &dyn StateProvider,
    own: O,
    owner: R,
    run: X,
) -> Result<()>
where
    O: Fn(&'static str) -> OF,
    OF: std::future::Future<Output = ()>,
    R: Fn(&'static str) -> RF,
    RF: std::future::Future<Output = Option<String>>,
    X: Fn(&'static str) -> XF,
    XF: std::future::Future<Output = u64>,
{
    let pending = [
        "cancelled",
        "family",
        "resumed",
        "requeued",
        "finished",
        "released",
        "parked",
        "handed-back",
        "reclaimed",
    ];
    common::seed_pending(db, &pending).await?;
    let mut child = WorkflowStatus::new("kid", "wf", json!(null), STATUS_PENDING, "executor", "v");
    child.parent_workflow_id = Some("family".to_owned());
    db.insert_workflow_status(child).await?;
    for id in pending.into_iter().chain(["kid"]) {
        own(id).await;
        assert_eq!(owner(id).await.as_deref(), Some(PEER));
    }

    // Cancelled: the peer's execution no longer owns the run, so the outcome
    // it writes when it finishes lands nowhere.
    db.cancel_workflow("cancelled").await?;
    assert_eq!(owner("cancelled").await, None);
    assert_eq!(run(PEER_FINISHES).await, 0);
    let row = db.get_workflow_status("cancelled").await?.expect("row");
    assert_eq!(row.status, STATUS_CANCELLED);
    let with_children = CancelOptions {
        cancel_children: true,
    };
    db.cancel_workflows_with_options(&["family".to_owned()], with_children)
        .await?;
    assert_eq!((owner("family").await, owner("kid").await), (None, None));

    // Resumed, and put on a queue.
    assert!(db.resume_workflow("resumed").await?);
    assert_eq!(owner("resumed").await, None);
    db.enqueue_existing("requeued", "q").await?;
    assert_eq!(owner("requeued").await, None);

    // Finished, or given back to its queue after a claim nothing could run.
    assert!(
        db.set_workflow_status("finished", STATUS_SUCCESS, Some(&json!(1)), None)
            .await?
    );
    assert_eq!(owner("finished").await, None);
    // A write that leaves the run running leaves its owner.
    db.set_workflow_status("released", STATUS_PENDING, None, None)
        .await?;
    assert_eq!(owner("released").await.as_deref(), Some(PEER));
    db.set_workflow_status("released", STATUS_ENQUEUED, None, None)
        .await?;
    assert_eq!(owner("released").await, None);

    // Recovery. A run past its limit is parked, and finished as far as
    // retention is concerned; one within it goes back to its queue with no
    // owner, or stays under a new one.
    let claim = |workflow_id, max_attempts, requeue| RecoveryClaimRequest {
        workflow_id,
        expected_executor: "executor",
        expected_attempts: 0,
        new_executor: "recoverer",
        max_attempts,
        requeue,
    };
    let parked = db.claim_for_recovery(&claim("parked", 0, false)).await?;
    assert_eq!(parked, RecoveryClaim::Parked { attempts: 1 });
    assert_eq!(owner("parked").await, None);
    let row = db.get_workflow_status("parked").await?.expect("row");
    assert_eq!(row.status, STATUS_MAX_RECOVERY_ATTEMPTS_EXCEEDED);
    assert!(row.started_at_ms.is_none());
    let future = row.completed_at_ms.expect("stamped") + 1;
    assert!(db.garbage_collect(Some(future), None).await? >= 1);
    assert!(db.get_workflow_status("parked").await?.is_none());

    let back = db
        .claim_for_recovery(&claim("handed-back", 5, true))
        .await?;
    assert_eq!(back, RecoveryClaim::Requeued);
    assert_eq!(owner("handed-back").await, None);

    let kept = db.claim_for_recovery(&claim("reclaimed", 5, false)).await?;
    assert_eq!(kept, RecoveryClaim::Claimed { attempts: 1 });
    let fresh = owner("reclaimed").await.expect("a new owner");
    assert_ne!(fresh, PEER);

    // A dequeue claim replaces whatever the enqueuer left.
    let mut queued = WorkflowStatus::new("queued", "wf", json!(null), STATUS_ENQUEUED, "", "v");
    queued.queue_name = Some("claims".to_owned());
    db.insert_workflow_status(queued).await?;
    own("queued").await;
    let claimed = db
        .dequeue_workflows(&DequeueRequest {
            queue_name: "claims".to_owned(),
            executor_id: "executor".to_owned(),
            app_version: "v".to_owned(),
            partition_key: None,
            max_tasks: 1,
            global_concurrency: None,
            rate_limit_max: None,
            rate_limit_period_ms: None,
        })
        .await?;
    assert_eq!(claimed.len(), 1);
    let fresh = owner("queued").await.expect("a new owner");
    assert_ne!(fresh, PEER);
    Ok(())
}

const OWN: &str = "UPDATE workflow_status SET owner_xid = 'peer-token' WHERE workflow_uuid = ";
const OWNER: &str = "SELECT owner_xid FROM workflow_status WHERE workflow_uuid = ";

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_hand_offs_change_the_owner_token() -> Result<()> {
    let (url, path) = common::temp_db_url("owner_token");
    let db = durare::SqliteProvider::connect(&url).await?;
    let pool = &sqlx::SqlitePool::connect(&url).await?;
    let own = |id| async move {
        sqlx::query(&format!("{OWN}'{id}'"))
            .execute(pool)
            .await
            .unwrap();
    };
    let owner = |id| async move {
        sqlx::query_scalar(&format!("{OWNER}'{id}'"))
            .fetch_one(pool)
            .await
            .unwrap()
    };
    let run = |sql| async move {
        sqlx::query(sql)
            .execute(pool)
            .await
            .unwrap()
            .rows_affected()
    };
    contract(&db, own, owner, run).await?;
    pool.close().await;
    common::remove_sqlite_files(&path);
    Ok(())
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_hand_offs_change_the_owner_token() -> Result<()> {
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "owner_token").await;
    let result = async {
        let db = durare::PostgresProvider::connect(&url).await?;
        let pool = &common::pg_raw_pool(&url).await;
        let own = |id| async move {
            sqlx::query(&format!("{OWN}'{id}'"))
                .execute(pool)
                .await
                .unwrap();
        };
        let owner = |id| async move {
            sqlx::query_scalar(&format!("{OWNER}'{id}'"))
                .fetch_one(pool)
                .await
                .unwrap()
        };
        let run = |sql| async move {
            sqlx::query(sql)
                .execute(pool)
                .await
                .unwrap()
                .rows_affected()
        };
        contract(&db, own, owner, run).await?;
        pool.close().await;
        Ok(())
    }
    .await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}

/// A run parked past its recovery limit is finished as far as retention
/// goes, on the provider with no token column too.
#[tokio::test]
async fn memory_parks_a_run_as_completed() -> Result<()> {
    let db = durare::InMemoryProvider::new();
    common::seed_pending(&db, &["parked"]).await?;
    let parked = db
        .claim_for_recovery(&RecoveryClaimRequest {
            workflow_id: "parked",
            expected_executor: "executor",
            expected_attempts: 0,
            new_executor: "recoverer",
            max_attempts: 0,
            requeue: false,
        })
        .await?;
    assert_eq!(parked, RecoveryClaim::Parked { attempts: 1 });
    let row = db.get_workflow_status("parked").await?.expect("row");
    assert!(row.started_at_ms.is_none());
    let future = row.completed_at_ms.expect("stamped") + 1;
    assert_eq!(db.garbage_collect(Some(future), None).await?, 1);
    Ok(())
}
