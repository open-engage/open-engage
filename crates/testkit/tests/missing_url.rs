use open_engage_testkit::{TestDb, TestkitError};

#[tokio::test]
async fn missing_database_url_fails_instead_of_skipping() {
    // This integration test runs in its own process with a single test.
    std::env::remove_var("OPENENGAGE_TEST_DATABASE_URL");
    assert!(matches!(
        TestDb::fresh().await,
        Err(TestkitError::MissingUrl)
    ));
    assert!(matches!(
        TestDb::empty().await,
        Err(TestkitError::MissingUrl)
    ));
}
