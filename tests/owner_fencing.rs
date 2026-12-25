//! An execution writes for its run only while the run's `owner_xid` is the
//! token it took the run with. Once another execution has taken the run, the
//! first one's steps and its outcome are refused, and it waits for the outcome
//! the new owner records.
use durare::{
    DurableContext, DurableEngine, Error, ErrorCode, Result, StateProvider, WorkflowOptions,
    STATUS_PENDING,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
mod common;

/// What another SDK's recovery and claim leave on a run it took over.
const PEER_TAKES: &str =
    "UPDATE workflow_status SET owner_xid = 'peer-token' WHERE workflow_uuid = 'taken'";
/// The new owner's outcome, fenced on its own token as its SDK writes it.
const PEER_FINISHES: &str = "UPDATE workflow_status
    SET status = 'CANCELLED', owner_xid = NULL, completed_at = 1
    WHERE workflow_uuid = 'taken' AND owner_xid = 'peer-token'";
/// `(creator_xid, owner_xid)` of a run.
const TOKENS: &str = "SELECT creator_xid, owner_xid FROM workflow_status WHERE workflow_uuid = ";

type Tokens = (Option<String>, Option<String>);

/// `run` executes a statement behind the provider's back and reports the rows
/// it changed; `tokens` reads a run's creator and owner tokens.
async fn contract<X, XF, T, TF>(provider: Arc<dyn StateProvider>, run: X, tokens: T) -> Result<()>
where
    X: Fn(&'static str) -> XF,
    XF: std::future::Future<Output = u64>,
    T: Fn(&'static str) -> TF,
    TF: std::future::Future<Output = Tokens>,
{
    let (reached, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let returned = Arc::new(AtomicBool::new(false));
    let mut engine = DurableEngine::new(provider.clone()).await?;
    engine.register("plain", |ctx: DurableContext, (): ()| async move {
        ctx.step("only", || async { Ok::<_, Error>(1_i64) }).await
    });
    let (at_gate, gate, done) = (reached.clone(), release.clone(), returned.clone());
    engine.register("guarded", move |ctx: DurableContext, (): ()| {
        let (at_gate, gate, done) = (at_gate.clone(), gate.clone(), done.clone());
        async move {
            ctx.step("before", || async { Ok::<_, Error>(()) }).await?;
            at_gate.notify_one();
            gate.notified().await;
            // The run has a new owner by now. The body swallows the refusal
            // and returns a value of its own, which must not be recorded.
            let refused = ctx.step("after", || async { Ok::<_, Error>(()) }).await;
            let conflict = matches!(&refused, Err(e) if e.code() == ErrorCode::WorkflowConflict);
            // Nor does it start a child, or run another step's body.
            let child = ctx
                .start_workflow::<_, i64>("plain", (), WorkflowOptions::with_id("orphan"))
                .await;
            let ran = AtomicBool::new(false);
            let _ = ctx
                .step("later", || async {
                    ran.store(true, Ordering::SeqCst);
                    Ok::<_, Error>(())
                })
                .await;
            done.store(
                conflict && child.is_err() && !ran.load(Ordering::SeqCst),
                Ordering::SeqCst,
            );
            Ok(1_i64)
        }
    });

    // A run that keeps its token: the creator's while it runs, none once it
    // has finished.
    let plain: i64 = engine
        .start("plain", (), WorkflowOptions::with_id("kept"))
        .await?
        .result()
        .await?;
    assert_eq!(plain, 1);
    let (creator, owner) = tokens("'kept'").await;
    assert!(creator.is_some(), "the insert left its token");
    assert_eq!(owner, None, "a finished run has no owner");

    // A run taken from its execution part way through.
    let handle = engine
        .start::<_, i64>("guarded", (), WorkflowOptions::with_id("taken"))
        .await?;
    reached.notified().await;
    let (creator, owner) = tokens("'taken'").await;
    assert!(
        creator.is_some() && creator == owner,
        "{creator:?} {owner:?}"
    );
    assert_eq!(run(PEER_TAKES).await, 1);
    release.notify_one();
    // Long enough for the body to return and for an outcome, were one
    // written, to land.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        returned.load(Ordering::SeqCst),
        "the step was refused, no child started, no later step body ran"
    );
    assert!(provider.get_workflow_status("orphan").await?.is_none());
    let row = provider.get_workflow_status("taken").await?.expect("row");
    assert_eq!(row.status, STATUS_PENDING, "the old execution's outcome");
    let steps = provider.get_workflow_steps("taken").await?;
    let names: Vec<&str> = steps.iter().map(|step| step.name.as_str()).collect();
    assert_eq!(names, ["before"], "the refused step left no row");

    // The new owner's outcome lands, and it is the one the old execution's
    // caller gets.
    assert_eq!(run(PEER_FINISHES).await, 1);
    let outcome = handle.result().await;
    assert!(
        matches!(&outcome, Err(Error::Cancelled(id)) if id == "taken"),
        "{outcome:?}"
    );
    Ok(())
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_a_taken_run_refuses_its_old_execution() -> Result<()> {
    let (url, path) = common::temp_db_url("owner_fencing");
    let db = durare::SqliteProvider::connect(&url).await?;
    let pool = &sqlx::SqlitePool::connect(&url).await?;
    let run = |sql| async move {
        sqlx::query(sql)
            .execute(pool)
            .await
            .unwrap()
            .rows_affected()
    };
    let tokens = |id| async move {
        sqlx::query_as(&format!("{TOKENS}{id}"))
            .fetch_one(pool)
            .await
            .unwrap()
    };
    contract(Arc::new(db), run, tokens).await?;
    pool.close().await;
    common::remove_sqlite_files(&path);
    Ok(())
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_a_taken_run_refuses_its_old_execution() -> Result<()> {
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "owner_fencing").await;
    let result = async {
        let db = durare::PostgresProvider::connect(&url).await?;
        let pool = &common::pg_raw_pool(&url).await;
        let run = |sql| async move {
            sqlx::query(sql)
                .execute(pool)
                .await
                .unwrap()
                .rows_affected()
        };
        let tokens = |id| async move {
            sqlx::query_as(&format!("{TOKENS}{id}"))
                .fetch_one(pool)
                .await
                .unwrap()
        };
        contract(Arc::new(db), run, tokens).await?;
        pool.close().await;
        Ok(())
    }
    .await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}

/// Whether some session of this database is waiting on a lock, polled for up
/// to two seconds.
#[cfg(feature = "postgres")]
async fn a_session_waits(pool: &sqlx::PgPool) -> bool {
    for _ in 0..200 {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
             WHERE datname = current_database() AND wait_event_type = 'Lock')",
        )
        .fetch_one(pool)
        .await
        .expect("read lock waits");
        if waiting {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// A step write holds its run's row so that a hand-off cannot slip between
/// its check and its insert, but not so that the steps one workflow writes at
/// once queue behind each other.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_a_step_write_waits_for_a_hand_off_and_not_for_another_step() -> Result<()> {
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "owner_locks").await;
    let result = async {
        let db = Arc::new(durare::PostgresProvider::connect(&url).await?);
        common::seed_pending(db.as_ref(), &["w"]).await?;
        let pool = common::pg_raw_pool(&url).await;
        let record = |seq| {
            let db = db.clone();
            async move {
                db.record_step_result("w", seq, "step", serde_json::json!(seq), None, None, None)
                    .await
            }
        };

        // Another step of the same workflow, still in its transaction, holds
        // the lock a step insert takes. A second step does not wait for it.
        let mut other_step = pool.begin().await?;
        sqlx::query("SELECT 1 FROM workflow_status WHERE workflow_uuid = 'w' FOR SHARE")
            .execute(&mut *other_step)
            .await?;
        tokio::time::timeout(Duration::from_secs(5), record(0))
            .await
            .expect("a step does not wait for another step of its workflow")?;
        other_step.commit().await?;

        // A hand-off that has not committed yet. A step write waits for it,
        // so it sees the hand-off's token and not the one from before.
        let mut hand_off = pool.begin().await?;
        sqlx::query("UPDATE workflow_status SET owner_xid = NULL WHERE workflow_uuid = 'w'")
            .execute(&mut *hand_off)
            .await?;
        let writing = tokio::spawn(record(1));
        assert!(a_session_waits(&pool).await, "the step write waits");
        assert!(!writing.is_finished());
        hand_off.commit().await?;
        tokio::time::timeout(Duration::from_secs(5), writing)
            .await
            .expect("the step write goes on once the hand-off commits")
            .expect("joined")?;
        pool.close().await;
        Ok(())
    }
    .await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}

/// A step that changes another run holds its own run's row first, so it can
/// meet a writer holding the two the other way round. The database rolls one
/// of them back; the step is made again and lands.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_a_step_rolled_back_by_a_deadlock_is_made_again() -> Result<()> {
    use durare::{CancelOptions, ManagementCall, STATUS_CANCELLED};
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "owner_deadlock").await;
    let result = async {
        let db = Arc::new(durare::PostgresProvider::connect(&url).await?);
        common::seed_pending(db.as_ref(), &["a", "b"]).await?;
        let pool = common::pg_raw_pool(&url).await;

        // The rival holds `b`.
        let mut rival = pool.begin().await?;
        sqlx::query("SELECT 1 FROM workflow_status WHERE workflow_uuid = 'b' FOR UPDATE")
            .execute(&mut *rival)
            .await?;
        // The step holds `a` and waits for `b`.
        let step = {
            let db = db.clone();
            tokio::spawn(async move {
                let cancel_b = ManagementCall::Cancel {
                    ids: vec!["b".to_owned()],
                    options: CancelOptions::default(),
                };
                db.manage_from_workflow("a", 0, "DBOS.cancelWorkflow", &cancel_b)
                    .await
            })
        };
        assert!(a_session_waits(&pool).await, "the step waits for `b`");
        // The rival now asks for `a`: a cycle. The step has waited longer, so
        // it is the one rolled back. The rival then gets `a` and commits, and
        // the step's second attempt finds both rows free.
        sqlx::query("UPDATE workflow_status SET updated_at = updated_at WHERE workflow_uuid = 'a'")
            .execute(&mut *rival)
            .await?;
        rival.commit().await?;
        tokio::time::timeout(Duration::from_secs(20), step)
            .await
            .expect("the step finishes")
            .expect("joined")?;
        let cancelled = db.get_workflow_status("b").await?.expect("b");
        assert_eq!(cancelled.status, STATUS_CANCELLED);
        assert!(db.get_step_result("a", 0).await?.is_some());
        pool.close().await;
        Ok(())
    }
    .await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}
