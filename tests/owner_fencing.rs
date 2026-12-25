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
