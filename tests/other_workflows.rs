//! What a workflow learns about other workflows is recorded: the status, the
//! listing, the result and the winner of a race are whatever the call first
//! saw, on every replay, however the other workflows have moved on since.
use durare::{
    DurableContext, DurableEngine, Error, ErrorCode, InMemoryProvider, ListFilter, Result,
    StateProvider, WorkflowOptions,
};
use std::sync::Arc;
use std::time::Duration;
mod common;

/// Replays `id` up to `from` out of its record and runs the rest again.
async fn fork<O: serde::de::DeserializeOwned>(
    engine: &DurableEngine,
    id: &str,
    from: i32,
) -> Result<O> {
    engine
        .fork_workflow::<O>(id, from, WorkflowOptions::default())
        .await?
        .result()
        .await
}

/// The operation names `id` recorded, in position order.
async fn names(engine: &DurableEngine, id: &str) -> Result<Vec<String>> {
    Ok(common::recorded(engine, id)
        .await?
        .into_iter()
        .map(|(_, name)| name)
        .collect())
}

#[tokio::test]
async fn memory_status_and_listings_replay_what_they_first_saw() -> Result<()> {
    status_and_listings(Arc::new(InMemoryProvider::new())).await
}

/// The recorded rows go through a SQL provider's serializer and back.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_status_and_listings_replay_what_they_first_saw() -> Result<()> {
    let (url, path) = common::temp_db_url("other_workflows");
    status_and_listings(Arc::new(durare::SqliteProvider::connect(&url).await?)).await?;
    common::remove_sqlite_files(&path);
    Ok(())
}

async fn status_and_listings(provider: Arc<dyn StateProvider>) -> Result<()> {
    // Encoded as exists, listed, steps: `run_body` returns an integer.
    let engine = common::run_body(&provider, "observer", "run", |ctx| async move {
        let only = ListFilter {
            workflow_ids: vec!["target".to_owned()],
            ..Default::default()
        };
        let exists = ctx.get_workflow_status("target").await?.is_some();
        let listed = ctx.list_workflows(&only).await?.len();
        let steps = ctx.list_workflow_steps("target").await?.len();
        ctx.step("after", || async { Ok::<_, Error>(()) }).await?;
        Ok(i64::from(exists) * 100 + listed as i64 * 10 + steps as i64)
    })
    .await?;
    let seen: i64 = engine.retrieve_workflow("run").await?.result().await?;
    assert_eq!(seen, 0, "the target did not exist yet");
    assert_eq!(
        common::recorded(&engine, "run").await?,
        [
            (0, "DBOS.getStatus".to_owned()),
            (1, "DBOS.listWorkflows".to_owned()),
            (2, "DBOS.listWorkflowSteps".to_owned()),
            (3, "after".to_owned()),
        ]
    );
    assert!(engine.verify_replay("run").await?.passes());

    // The target appears afterwards, with a step.
    engine.launch().await?;
    common::seed_pending(provider.as_ref(), &["target"]).await?;
    common::record_null(provider.as_ref(), "target", 0, "step").await?;
    let replayed: i64 = fork(&engine, "run", 3).await?;
    assert_eq!(replayed, 0, "replayed from the record");
    let asked_again: i64 = fork(&engine, "run", 0).await?;
    assert_eq!(asked_again, 111, "exists, one listed, one step");
    // What was recorded once the target existed is its whole row.
    let forked = engine
        .list_workflows(&ListFilter {
            name: vec!["observer".to_owned()],
            sort_desc: true,
            limit: Some(1),
            ..Default::default()
        })
        .await?;
    let recorded = engine.get_workflow_steps(&forked[0].id).await?;
    let status: durare::WorkflowStatus =
        serde_json::from_value(recorded[0].output.clone().expect("a status"))?;
    assert_eq!((status.id.as_str(), status.name.as_str()), ("target", "wf"));
    engine.shutdown(Duration::from_secs(5)).await
}

/// Two children race; the parent records who won and what it returned.
#[tokio::test]
async fn the_winner_and_its_result_replay() -> Result<()> {
    let mut engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
    engine.register(
        "child",
        |_ctx: DurableContext, (wait_ms, value): (u64, i64)| async move {
            tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            Ok(value)
        },
    );
    engine.register("parent", |ctx: DurableContext, (): ()| async move {
        let start =
            |input| ctx.start_workflow::<_, i64>("child", input, WorkflowOptions::default());
        let racers = [start((400_u64, 1_i64)).await?, start((0, 2)).await?];
        let first = ctx.wait_first(&racers).await?;
        let value = ctx.get_result(&racers[first]).await?;
        // Let the slower one finish before this run does.
        racers[1 - first].result().await?;
        Ok((first, value))
    });
    engine.launch().await?;
    let ran: (usize, i64) = engine
        .start("parent", (), WorkflowOptions::with_id("race"))
        .await?
        .result()
        .await?;
    assert_eq!(ran, (1, 2), "the second child, with its value");
    assert_eq!(
        names(&engine, "race").await?,
        ["child", "child", "DBOS.waitFirst", "DBOS.getResult"]
    );

    // Both have finished now, and the first in order would win a fresh race.
    let replayed: (usize, i64) = fork(&engine, "race", 4).await?;
    assert_eq!(replayed, (1, 2), "the recorded winner");
    let raced_again: (usize, i64) = fork(&engine, "race", 2).await?;
    assert_eq!(raced_again, (0, 1));
    engine.shutdown(Duration::from_secs(5)).await
}

/// The awaited workflow's failure is the recorded outcome, and stays it.
#[tokio::test]
async fn a_failed_result_is_recorded_and_replays() -> Result<()> {
    let mut engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
    engine.register("child", |_ctx: DurableContext, (): ()| async move {
        Err::<i64, _>(Error::app("no stock"))
    });
    engine.register("parent", |ctx: DurableContext, (): ()| async move {
        let child = ctx
            .start_workflow::<_, i64>("child", (), WorkflowOptions::default())
            .await?;
        let failed = ctx.get_result(&child).await.expect_err("the child failed");
        let again = ctx.get_workflow_result::<i64>(child.id()).await;
        Ok(failed.to_string().contains("no stock") && again.is_err())
    });
    engine.launch().await?;
    let ran: bool = engine
        .start("parent", (), WorkflowOptions::with_id("failing"))
        .await?
        .result()
        .await?;
    assert!(ran);
    let steps = engine.get_workflow_steps("failing").await?;
    assert_eq!(steps[1].name, "DBOS.getResult");
    assert!(steps[1].error.is_some(), "recorded as the step's error");

    // The child's row is gone; the record still answers.
    let child = steps[0].child_workflow_id.clone().expect("the child's id");
    engine.delete_workflows(&[child], false).await?;
    assert!(fork::<bool>(&engine, "failing", 3).await?);
    engine.shutdown(Duration::from_secs(5)).await
}

/// A cancelled workflow's result is its cancellation, recorded as the awaiting
/// workflow's own failure: the awaiting workflow is not cancelled by it.
#[tokio::test]
async fn a_cancelled_result_fails_the_waiter_without_cancelling_it() -> Result<()> {
    let mut engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
    engine.register("child", |ctx: DurableContext, (): ()| async move {
        ctx.sleep(Duration::from_secs(600)).await?;
        Ok(1_i64)
    });
    engine.register("parent", |ctx: DurableContext, (): ()| async move {
        let child = ctx
            .start_workflow::<_, i64>("child", (), WorkflowOptions::with_id("sleeper"))
            .await?;
        ctx.get_result(&child).await
    });
    let parent = engine
        .start::<_, i64>("parent", (), WorkflowOptions::with_id("waiter"))
        .await?;
    while engine.get_workflow_steps("waiter").await?.is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    engine.cancel_workflow("sleeper").await?;
    let outcome = parent.result().await;
    assert!(
        matches!(&outcome, Err(Error::Cancelled(id)) if id == "sleeper"),
        "{outcome:?}"
    );
    let waiter = engine.retrieve_workflow::<i64>("waiter").await?;
    assert_eq!(waiter.get_status().await?.status, durare::STATUS_ERROR);
    let steps = engine.get_workflow_steps("waiter").await?;
    assert_eq!(steps[1].name, "DBOS.getResult");
    assert!(steps[1].error.is_some(), "the cancellation is the record");
    Ok(())
}

/// Refused before a position is taken: a race over nothing, a workflow named
/// twice, a workflow waiting on itself, and any of these calls made inside a
/// step. An output read as the wrong type fails without replacing the record.
#[tokio::test]
async fn refusals_take_no_position() -> Result<()> {
    let mut engine = DurableEngine::new(Arc::new(InMemoryProvider::new())).await?;
    engine.register(
        "child",
        |_ctx: DurableContext, (): ()| async move { Ok(1_i64) },
    );
    engine.register("parent", |ctx: DurableContext, (): ()| async move {
        let child = ctx
            .start_workflow::<_, i64>("child", (), WorkflowOptions::default())
            .await?;
        let none = ctx.wait_first::<i64>(&[]).await;
        let twice = ctx.wait_first(&[child.clone(), child.clone()]).await;
        let own = ctx.get_workflow_result::<i64>("refusals").await;
        assert!(none.is_err() && twice.is_err() && own.is_err());
        let inner = ctx.clone();
        let nested = ctx
            .step("outer", move || async move {
                inner.get_workflow_status("anything").await.map(|_| ())
            })
            .await
            .expect_err("a durable call inside a step");
        assert_eq!(nested.code(), ErrorCode::NestedDurableCall);
        let mistyped = ctx.get_workflow_result::<String>(child.id()).await;
        assert!(mistyped.is_err(), "an integer is not a string");
        ctx.get_result(&child).await
    });
    let ran: i64 = engine
        .start("parent", (), WorkflowOptions::with_id("refusals"))
        .await?
        .result()
        .await?;
    assert_eq!(ran, 1);
    assert_eq!(
        names(&engine, "refusals").await?,
        ["child", "outer", "DBOS.getResult", "DBOS.getResult"]
    );
    // The mistyped read recorded the output, not its own failure.
    let steps = engine.get_workflow_steps("refusals").await?;
    assert_eq!(steps[2].output, Some(serde_json::json!(1)));
    assert!(steps[2].error.is_none());
    Ok(())
}

/// A status a workflow recorded keeps decoding: the serialized form is
/// persisted, so a field may be added only as optional or defaulted.
#[test]
fn a_recorded_status_from_this_version_still_decodes() {
    let recorded = serde_json::json!({
        "id": "run", "name": "wf", "status": "SUCCESS", "input": [1], "output": 2,
        "error": null, "error_info": null, "executor_id": "local", "app_version": "v1",
        "queue_name": null, "queue_partition_key": null, "priority": 0, "dedup_id": null,
        "recovery_attempts": 1, "parent_workflow_id": null, "timeout_ms": null,
        "deadline_ms": null, "started_at_ms": 5, "rate_limited": false,
        "delay_until_ms": null, "completed_at_ms": 9, "forked_from": null,
        "authenticated_user": null, "assumed_role": null, "authenticated_roles": [],
        "class_name": null, "config_name": null, "schedule_name": null,
        "debounce_deadline_ms": null, "is_debounced": false,
        "created_at": "2026-12-01T00:00:00Z", "updated_at": "2026-12-01T00:00:01Z",
        "attributes": null
    });
    let status: durare::WorkflowStatus = serde_json::from_value(recorded).expect("decodes");
    assert_eq!(
        (status.id.as_str(), status.completed_at_ms),
        ("run", Some(9))
    );
    let step: durare::StepInfo = serde_json::from_value(serde_json::json!({
        "step_id": 0, "name": "step", "output": 1, "error": null,
        "child_workflow_id": null, "started_at": null, "completed_at": null
    }))
    .expect("decodes");
    assert_eq!(step.name, "step");
}
