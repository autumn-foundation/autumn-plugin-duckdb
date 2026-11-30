//! The fleet plugin in an Autumn test app.
#![cfg(feature = "fleet")]
#![allow(clippy::unwrap_used, reason = "a test fails on a bad fixture")]

use autumn_plugin_duckdb::DuckDbResultExt as _;
use autumn_plugin_duckdb::fleet::{DuckDbFleetConfig, DuckDbFleetPlugin, FleetDuckDb};
use autumn_web::config::DatabaseFleetConfig;
use autumn_web::prelude::*;
use autumn_web::test::{TestApp, TestClient};

/// Counts the rows of the `acme` tenant. A job uses `for_key` in the same way.
#[get("/acme/count")]
async fn acme(State(state): State<AppState>) -> AutumnResult<String> {
    let db = FleetDuckDb::for_key(&state, "acme").await.or_http()?;
    db.query("INSERT INTO hits VALUES (1)")
        .execute()
        .await
        .or_http()?;
    let n: i64 = db
        .query("SELECT count(*) FROM hits")
        .fetch_one_as()
        .await
        .or_http()?;
    Ok(n.to_string())
}

/// Uses the extractor. The test request names no tenant.
#[get("/count")]
async fn count(db: FleetDuckDb) -> AutumnResult<String> {
    let n: i64 = db.query("SELECT 1").fetch_one_as().await.or_http()?;
    Ok(n.to_string())
}

fn config(root: &std::path::Path) -> DuckDbFleetConfig {
    let mut table = toml::Table::new();
    table.insert("mode".to_owned(), "tenant".into());
    table.insert("root".to_owned(), root.display().to_string().into());
    table.insert("create_on_demand".to_owned(), true.into());
    let fleet: DatabaseFleetConfig = toml::Value::Table(table).try_into().unwrap();
    DuckDbFleetConfig::new(fleet)
}

fn app(plugin: DuckDbFleetPlugin) -> TestClient {
    TestApp::new()
        .routes(routes![acme, count])
        .plugin(plugin)
        .build()
}

#[tokio::test]
async fn the_plugin_serves_a_tenant_database() {
    let scratch = tempfile::tempdir().unwrap();
    let client = app(DuckDbFleetPlugin::new()
        .config(config(scratch.path()))
        .setup(|conn| conn.execute_batch("CREATE TABLE IF NOT EXISTS hits (n INT)"))
        .on_rebuild(|_, db| async move {
            db.query("INSERT INTO hits VALUES (0)")
                .execute()
                .await
                .map(drop)
        }));
    let response = client.get("/acme/count").send().await;
    response.assert_ok();
    // The rebuild hook added one row and the handler one more.
    assert_eq!(response.text(), "2");
    // The extractor needs a tenant.
    client.get("/count").send().await.assert_status(400);
}

#[test]
#[should_panic(expected = "resident_bytes")]
fn a_bad_config_stops_the_boot() {
    let scratch = tempfile::tempdir().unwrap();
    let mut config = config(scratch.path());
    config.engine.memory_limit = Some("80%".to_owned());
    let _ = app(DuckDbFleetPlugin::new().config(config));
}
