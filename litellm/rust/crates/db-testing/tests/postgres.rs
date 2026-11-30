use std::{collections::BTreeSet, fs};

use litellm_db_testing::{MigratedPostgres, PRISMA_MIGRATIONS_DIR};
use rstest::rstest;

#[rstest]
#[tokio::test]
async fn real_prisma_migrations_apply_to_a_fresh_postgres() {
    let postgres = MigratedPostgres::start().await.unwrap();

    #[expect(
        clippy::disallowed_methods,
        reason = "the test schema has no offline query data"
    )]
    let applied: Vec<String> = sqlx::query_scalar("SELECT migration_name FROM _prisma_migrations WHERE finished_at IS NOT NULL AND rolled_back_at IS NULL")
        .fetch_all(postgres.pool())
        .await
        .unwrap();
    let expected: BTreeSet<String> = fs::read_dir(PRISMA_MIGRATIONS_DIR)
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.file_type().unwrap().is_dir())
        .map(|entry| entry.file_name().into_string().unwrap())
        .collect();
    assert_eq!(applied.len(), expected.len());
    assert_eq!(applied.into_iter().collect::<BTreeSet<_>>(), expected);
}
