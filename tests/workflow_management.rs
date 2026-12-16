//! What a workflow does to other workflows is one of its steps: the change
//! and its record commit together, and a replay returns the record without
//! making the change again, however the other workflows have moved on since.
use durare::{
    CancelOptions, DurableContext, DurableEngine, Error, ErrorCode, ForkParams, InMemoryProvider,
    ListFilter, ManagementCall, Result, StateProvider, WorkflowOptions, STATUS_CANCELLED,
    STATUS_ENQUEUED, STATUS_PENDING,
};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
mod common;

const CANCEL: &str = "DBOS.cancelWorkflow";

fn ids(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

async fn status(db: &dyn StateProvider, id: &str) -> Result<Option<String>> {
    Ok(db.get_workflow_status(id).await?.map(|row| row.status))
}

fn cancel(targets: &[&str]) -> ManagementCall {
    ManagementCall::Cancel {
        ids: ids(targets),
        options: CancelOptions::default(),
    }
}

fn fork(original: &str, new_id: &str) -> ManagementCall {
    ManagementCall::Fork {
        params: ForkParams {
            original_id: original.to_owned(),
            new_id: new_id.to_owned(),
            start_step: 0,
            app_version: None,
            queue_name: "parked".to_owned(),
            partition_key: None,
        },
        timeout_ms: None,
    }
}

/// The storage half: each call changes what it names and leaves its record,
/// and a position that already holds the record changes nothing.
async fn contract(db: Arc<dyn StateProvider>) -> Result<()> {
    common::seed_pending(db.as_ref(), &["caller", "a", "b", "seed"]).await?;
    let run = |seq: i32, name: &'static str, call: ManagementCall| {
        let db = db.clone();
        async move { db.manage_from_workflow("caller", seq, name, &call).await }
    };

    assert_eq!(run(0, CANCEL, cancel(&["a", "ghost"])).await?, Value::Null);
    assert_eq!(
        status(db.as_ref(), "a").await?.as_deref(),
        Some(STATUS_CANCELLED)
    );
    // The position is taken: a second execution arriving there cancels nothing.
    assert_eq!(run(0, CANCEL, cancel(&["b"])).await?, Value::Null);
    assert_eq!(
        status(db.as_ref(), "b").await?.as_deref(),
        Some(STATUS_PENDING)
    );
    let other = run(0, "DBOS.deleteWorkflow", cancel(&["b"])).await;
    assert!(
        matches!(&other, Err(e) if e.code() == ErrorCode::UnexpectedStep),
        "{other:?}"
    );

    // Resumed workflows go straight on the queue; the record is who exists.
    let resume = ManagementCall::Resume {
        ids: ids(&["ghost", "a"]),
        queue: "parked".to_owned(),
    };
    assert_eq!(
        run(1, "DBOS.resumeWorkflow", resume.clone()).await?,
        json!(["a"])
    );
    let resumed = db.get_workflow_status("a").await?.expect("a");
    assert_eq!(
        (resumed.status.as_str(), resumed.queue_name.as_deref()),
        (STATUS_ENQUEUED, Some("parked"))
    );
    db.cancel_workflow("a").await?;
    assert_eq!(run(1, "DBOS.resumeWorkflow", resume).await?, json!(["a"]));
    assert_eq!(
        status(db.as_ref(), "a").await?.as_deref(),
        Some(STATUS_CANCELLED)
    );

    // One fork, whoever asks again.
    for _ in 0..2 {
        assert_eq!(
            run(2, "DBOS.forkWorkflow", fork("seed", "seed-fork")).await?,
            json!("seed-fork")
        );
    }
    let forks = db
        .list_workflows(&ListFilter {
            forked_from: ids(&["seed"]),
            ..Default::default()
        })
        .await?;
    assert_eq!(forks.len(), 1);
    assert_eq!(forks[0].id, "seed-fork");
    // Refused with nothing changed and nothing recorded: no original to
    // fork, and an id that is already a workflow.
    let missing = run(3, "DBOS.forkWorkflow", fork("ghost", "ghost-fork")).await;
    assert!(
        matches!(&missing, Err(Error::NonExistentWorkflow(id)) if id == "ghost"),
        "{missing:?}"
    );
    let taken = run(3, "DBOS.forkWorkflow", fork("seed", "b")).await;
    assert!(
        matches!(&taken, Err(e) if e.code() == ErrorCode::WorkflowTargetConflict),
        "{taken:?}"
    );
    let untouched = db.get_workflow_status("b").await?.expect("b");
    assert_eq!(untouched.forked_from, None);
    assert!(db.get_workflow_status("ghost-fork").await?.is_none());
    assert!(db.get_step_result("caller", 3).await?.is_none());

    // Nothing here is DELAYED.
    let delay = ManagementCall::SetDelay {
        id: "b".to_owned(),
        delay_until_ms: 1,
    };
    assert_eq!(run(4, "DBOS.setWorkflowDelay", delay).await?, json!(false));

    let delete = ManagementCall::Delete {
        ids: ids(&["a", "b", "ghost"]),
        delete_children: false,
    };
    assert_eq!(run(5, "DBOS.deleteWorkflow", delete).await?, Value::Null);
    assert!(db.get_workflow_status("a").await?.is_none());
    assert!(db.get_workflow_status("b").await?.is_none());
    assert_eq!(db.get_workflow_steps("caller").await?.len(), 5);

    // No record, no change: a caller that cannot hold the checkpoint.
    let orphan = db
        .manage_from_workflow("nobody", 0, CANCEL, &cancel(&["seed"]))
        .await;
    assert!(orphan.is_err(), "{orphan:?}");
    assert_eq!(
        status(db.as_ref(), "seed").await?.as_deref(),
        Some(STATUS_PENDING)
    );
    Ok(())
}

#[tokio::test]
async fn management_step_memory() -> Result<()> {
    contract(Arc::new(InMemoryProvider::new())).await
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn management_step_sqlite() -> Result<()> {
    contract(Arc::new(
        durare::SqliteProvider::connect("sqlite::memory:").await?,
    ))
    .await
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn management_step_postgres() -> Result<()> {
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "management_step").await;
    let result = contract(Arc::new(durare::PostgresProvider::connect(&url).await?)).await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}

#[tokio::test]
async fn memory_calls_replay_without_changing_anything_again() -> Result<()> {
    calls_replay(Arc::new(InMemoryProvider::new())).await
}

/// The recorded values go through a SQL provider's serializer and back.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_calls_replay_without_changing_anything_again() -> Result<()> {
    let (url, path) = common::temp_db_url("workflow_management");
    calls_replay(Arc::new(durare::SqliteProvider::connect(&url).await?)).await?;
    common::remove_sqlite_files(&path);
    Ok(())
}

async fn calls_replay(provider: Arc<dyn StateProvider>) -> Result<()> {
    common::seed_pending(provider.as_ref(), &["t1", "t2", "seed"]).await?;
    // Encoded as delayed, missing: `run_body` returns an integer.
    let engine = common::run_body(&provider, "manager", "run", |ctx| async move {
        ctx.cancel_workflow("t1").await?;
        let resumed = ctx.resume_workflow_on::<i64>("t1", "parked").await?;
        let parked = WorkflowOptions {
            queue: Some("parked".to_owned()),
            ..Default::default()
        };
        let fork = ctx.fork_workflow::<i64>("seed", 0, parked).await?;
        let delayed = ctx.set_workflow_delay("t1", Duration::from_secs(1)).await?;
        ctx.delete_workflows(&["t2".to_owned()], false).await?;
        let ghost = ctx.resume_workflow::<i64>("ghost").await;
        let missing = matches!(&ghost, Err(Error::NonExistentWorkflow(id)) if id == "ghost");
        let taken = WorkflowOptions {
            workflow_id: Some("t1".to_owned()),
            ..Default::default()
        };
        let taken = ctx.fork_workflow::<i64>("seed", 0, taken).await;
        let taken = taken.err().map(|e| e.code());
        assert_eq!(taken, Some(ErrorCode::WorkflowTargetConflict));
        assert_eq!(resumed.id(), "t1");
        assert!(fork.id().ends_with("-2"), "{}", fork.id());
        Ok(i64::from(delayed) * 10 + i64::from(missing))
    })
    .await?;
    let seen: i64 = engine.retrieve_workflow("run").await?.result().await?;
    assert_eq!(seen, 1, "nothing was delayed, and the ghost was missing");
    assert_eq!(
        common::recorded(&engine, "run").await?,
        [
            (0, CANCEL.to_owned()),
            (1, "DBOS.resumeWorkflow".to_owned()),
            (2, "DBOS.forkWorkflow".to_owned()),
            (3, "DBOS.setWorkflowDelay".to_owned()),
            (4, "DBOS.deleteWorkflow".to_owned()),
            (5, "DBOS.resumeWorkflow".to_owned()),
            (6, "DBOS.forkWorkflow".to_owned()),
        ]
    );
    let steps = engine.get_workflow_steps("run").await?;
    assert_eq!(steps[1].output, Some(json!(["t1"])));
    assert_eq!(steps[2].output, Some(json!("run-2")));
    assert_eq!(steps[5].output, Some(json!([])));
    assert!(steps[6].error.is_some(), "the taken id is the record");
    assert!(engine.verify_replay("run").await?.passes());
    assert_eq!(
        status(provider.as_ref(), "t1").await?.as_deref(),
        Some(STATUS_ENQUEUED)
    );
    assert!(provider.get_workflow_status("t2").await?.is_none());

    // The world moves on, and a replay leaves it where it is.
    engine.cancel_workflow("t1").await?;
    common::seed_pending(provider.as_ref(), &["t2", "ghost"]).await?;
    engine.launch().await?;
    let replayed: i64 = engine
        .fork_workflow::<i64>("run", 7, WorkflowOptions::default())
        .await?
        .result()
        .await?;
    assert_eq!(replayed, 1, "the ghost is still missing to the record");
    assert_eq!(
        status(provider.as_ref(), "t1").await?.as_deref(),
        Some(STATUS_CANCELLED)
    );
    assert!(provider.get_workflow_status("t2").await?.is_some());
    let forks = engine
        .list_workflows(&ListFilter {
            forked_from: ids(&["seed"]),
            ..Default::default()
        })
        .await?;
    assert_eq!(forks.len(), 1, "the replay returned the fork it had");
    engine.shutdown(Duration::from_secs(5)).await
}

/// A workflow cannot cancel, resume or delete itself: refused before a
/// position is taken. Reaching itself through an ancestor's children is a
/// fact about the database: refused whole, and recorded.
#[tokio::test]
async fn a_workflow_cannot_target_itself() -> Result<()> {
    let mut engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
    engine.register("kid", |ctx: DurableContext, (): ()| async move {
        let own = ctx.workflow_id().to_owned();
        let direct = [
            ctx.cancel_workflow(&own).await.is_err(),
            ctx.resume_workflow::<()>(&own).await.is_err(),
            ctx.delete_workflows(std::slice::from_ref(&own), false)
                .await
                .is_err(),
        ];
        assert_eq!(direct, [true; 3]);
        let inner = ctx.clone();
        let nested = ctx
            .step("outer", move || async move {
                inner.cancel_workflow("anything").await
            })
            .await
            .expect_err("a durable call inside a step");
        assert_eq!(nested.code(), ErrorCode::NestedDurableCall);

        let family = ["family".to_owned()];
        let with_children = CancelOptions {
            cancel_children: true,
        };
        let cancelled = ctx
            .cancel_workflows_with_options(&family, with_children)
            .await;
        let deleted = ctx.delete_workflows(&family, true).await;
        let ahead = ctx
            .fork_workflow::<()>(&own, 99, WorkflowOptions::default())
            .await;
        Ok(cancelled.is_err() && deleted.is_err() && ahead.is_err())
    });
    engine.register("family", |ctx: DurableContext, (): ()| async move {
        let kid = ctx
            .start_workflow::<_, bool>("kid", (), WorkflowOptions::with_id("kid"))
            .await?;
        ctx.get_result(&kid).await
    });
    let refused: bool = engine
        .start("family", (), WorkflowOptions::with_id("family"))
        .await?
        .result()
        .await?;
    assert!(refused);
    // Nothing in the family changed, and only the cascades left a record.
    for id in ["family", "kid"] {
        let row = engine.retrieve_workflow::<bool>(id).await?;
        assert_eq!(row.get_status().await?.status, durare::STATUS_SUCCESS);
    }
    let steps = engine.get_workflow_steps("kid").await?;
    let recorded: Vec<(&str, bool)> = steps
        .iter()
        .map(|step| (step.name.as_str(), step.error.is_some()))
        .collect();
    assert_eq!(
        recorded,
        [
            ("outer", true),
            (CANCEL, true),
            ("DBOS.deleteWorkflow", true),
            ("DBOS.forkWorkflow", true),
        ]
    );
    Ok(())
}
