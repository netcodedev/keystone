//! The migration runner against an embedded in-memory datastore.

use include_dir::include_dir;
use keystone::db::migrations::{MigrationError, Migrations};
use surrealdb::engine::any::connect;

/// A migration that fails reports the statement that failed it, not the
/// "not executed" error every other statement of its transaction reports,
/// and commits nothing.
#[tokio::test]
async fn a_failing_migration_reports_its_cause_and_commits_nothing() {
    let db = connect("memory").await.unwrap();
    db.use_ns("test").use_db("test").await.unwrap();
    let err = Migrations::new(include_dir!(
        "$CARGO_MANIFEST_DIR/tests/fixtures/failing_migrations"
    ))
    .run_migrations(&db, "test".into())
    .await
    .expect_err("the migration throws");
    match err {
        MigrationError::ScriptFailed { id, source } => {
            assert_eq!(id, "0001_fails");
            assert!(
                source
                    .to_string()
                    .contains("keystone-test: this migration fails"),
                "{source}"
            );
        }
        other => panic!("expected ScriptFailed, got {other}"),
    }
    let applied: Vec<String> = db
        .query("SELECT VALUE migration FROM schema_migration")
        .await
        .unwrap()
        .take(0)
        .unwrap_or_default();
    assert!(applied.is_empty(), "{applied:?}");
}
