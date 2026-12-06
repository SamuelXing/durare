//! How a provider brings the system schema up: told not to migrate, it
//! verifies and changes nothing; migrating, it does not queue behind a
//! transaction that holds a system table.
use durare::{Result, StateProvider};
mod common;

fn assert_refused(outcome: Result<()>, reason: &str) {
    let message = outcome.expect_err(reason).to_string();
    assert!(
        message.contains(reason) && message.contains("skip_migrations"),
        "{message}"
    );
}

/// The version the ledger records.
#[cfg(feature = "postgres")]
async fn pg_version(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar("SELECT version FROM dbos.dbos_migrations")
        .fetch_one(pool)
        .await
        .expect("read the ledger")
}

/// Move the ledger to `version` behind the provider's back.
#[cfg(feature = "postgres")]
async fn pg_set_version(pool: &sqlx::PgPool, version: i64) {
    sqlx::query("UPDATE dbos.dbos_migrations SET version = $1")
        .bind(version)
        .execute(pool)
        .await
        .expect("write the ledger");
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_skip_migrations_verifies_the_schema() -> Result<()> {
    use durare::PostgresProvider;
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "skip_migrations").await;
    let result = async {
        let verifying = PostgresProvider::connect(&url).await?.skip_migrations();
        assert_refused(verifying.init().await, "not migrated");
        let pool = sqlx::PgPool::connect(&url).await?;
        let created: bool = sqlx::query_scalar("SELECT to_regnamespace('dbos') IS NOT NULL")
            .fetch_one(&pool)
            .await?;
        assert!(!created, "a verifying provider creates nothing");

        PostgresProvider::connect(&url).await?.init().await?;
        verifying.init().await?;

        // Behind is refused and left behind; ahead belongs to a newer peer.
        pg_set_version(&pool, 120).await;
        assert_refused(verifying.init().await, "behind");
        assert_eq!(pg_version(&pool).await, 120);
        pg_set_version(&pool, 500).await;
        verifying.init().await?;

        pool.close().await;
        Ok(())
    }
    .await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}

/// A migration waiting on a system table gives up before changing anything, lets the queries queued
/// behind it through, and tries again.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_migration_does_not_queue_behind_a_held_table() -> Result<()> {
    use durare::PostgresProvider;
    use std::time::Duration;
    let Ok(base) = std::env::var("DATABASE_URL") else {
        return Ok(());
    };
    let (admin, url, name) = common::hermetic_pg_db(&base, "migration_lock").await;
    let result = async {
        PostgresProvider::connect(&url).await?.init().await?;
        let pool = sqlx::PgPool::connect(&url).await?;
        let latest = pg_version(&pool).await;
        let hold = "LOCK TABLE dbos.notifications IN ACCESS SHARE MODE";
        let impatient = PostgresProvider::connect(&url)
            .await?
            .migration_lock_timeout(Duration::from_millis(50));

        // Held throughout: every attempt times out, and nothing is applied.
        // Migrations 121 on apply again cleanly.
        pg_set_version(&pool, 120).await;
        let mut holder = pool.begin().await?;
        sqlx::query(hold).execute(&mut *holder).await?;
        let blocked = impatient.init().await.expect_err("the table is held");
        assert!(
            blocked.to_string().contains("migration_lock_timeout"),
            "{blocked}"
        );
        // No migration is left waiting in front of this read.
        assert_eq!(pg_version(&pool).await, 120);

        // Released between attempts: a later attempt applies everything.
        let release = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            holder.commit().await
        };
        let (migrated, released) = tokio::join!(impatient.init(), release);
        released?;
        migrated?;
        assert_eq!(pg_version(&pool).await, latest);

        pool.close().await;
        Ok(())
    }
    .await;
    common::drop_hermetic_pg_db(&admin, &name).await;
    result
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_skip_migrations_verifies_the_schema() -> Result<()> {
    use durare::SqliteProvider;
    let (url, path) = common::temp_db_url("skip_migrations");
    let verifying = SqliteProvider::connect(&url).await?.skip_migrations();
    assert_refused(verifying.init().await, "not migrated");
    let pool = sqlx::SqlitePool::connect(&url).await?;
    let tables: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_master")
        .fetch_one(&pool)
        .await?;
    assert_eq!(tables, 0, "a verifying provider creates nothing");

    SqliteProvider::connect(&url).await?.init().await?;
    verifying.init().await?;
    sqlx::query("UPDATE dbos_migrations SET version = 120")
        .execute(&pool)
        .await?;
    assert_refused(verifying.init().await, "behind");
    sqlx::query("UPDATE dbos_migrations SET version = 500")
        .execute(&pool)
        .await?;
    verifying.init().await?;

    pool.close().await;
    common::remove_sqlite_files(&path);
    Ok(())
}
