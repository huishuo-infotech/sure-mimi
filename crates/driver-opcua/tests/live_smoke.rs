//! Live OPC UA server smoke test (connect -> browse -> inspect -> read -> subscribe).
//!
//! Run against any real OPC UA server (e.g. Siemens S7-1500, Prosys Simulation Server, or open62541):
//! ```bash
//! OPCUA_TEST_ENDPOINT=opc.tcp://127.0.0.1:4840 \
//!   cargo test -p suremimi-driver-opcua --test live_smoke -- --ignored --nocapture
//! ```

use std::time::Duration;
use suremimi_driver_opcua::OpcUaDriver;
use suremimi_driver_sdk::{DriverAuth, DriverEndpointConfig, IndustrialDriver, ProtocolKind};

#[tokio::test]
#[ignore = "requires live OPC UA server; set OPCUA_TEST_ENDPOINT=opc.tcp://127.0.0.1:4840"]
async fn live_opcua_server_connect_browse_inspect_read_subscribe() {
    let endpoint = std::env::var("OPCUA_TEST_ENDPOINT")
        .unwrap_or_else(|_| "opc.tcp://127.0.0.1:4840".to_string());

    let mut cfg = DriverEndpointConfig::new(
        "smoke-opcua",
        "Live OPC UA Smoke Target",
        ProtocolKind::OpcUa,
        endpoint,
    );
    if let (Ok(user), Ok(pass)) = (
        std::env::var("OPCUA_TEST_USER"),
        std::env::var("OPCUA_TEST_PASS"),
    ) {
        cfg.auth = DriverAuth::UsernamePassword {
            username: user,
            password: pass,
        };
    }

    let mut driver = OpcUaDriver::new(cfg).expect("valid OPC UA config");
    driver.connect().await.expect("connect to OPC UA server");
    assert!(driver.health().connected);

    let root_nodes = driver.browse(None).await.expect("browse ObjectsFolder");
    assert!(!root_nodes.is_empty(), "ObjectsFolder returned no children");

    // Inspect ServerStatus.CurrentTime (i=2258) — mandatory on every OPC UA server
    let current_time_id = "i=2258";
    let inspector = driver
        .inspect_node(current_time_id)
        .await
        .expect("inspect ServerStatus.CurrentTime");
    assert!(inspector.current_value.is_some());
    assert!(!inspector.attributes.is_empty());

    let reads = driver
        .read_nodes(&[current_time_id.to_string()])
        .await
        .expect("read ServerStatus.CurrentTime");
    assert_eq!(reads.len(), 1);
    assert!(reads[0].to_quality().is_good());

    // Subscribe to ServerStatus.CurrentTime and verify at least one RBE notification arrives
    let mut rx = driver
        .subscribe(&[current_time_id.to_string()], 500)
        .await
        .expect("subscribe to ServerStatus.CurrentTime");
    let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for OPC UA publish notification")
        .expect("subscription stream closed");
    assert_eq!(first.node_id, current_time_id);

    driver.disconnect().await.expect("disconnect cleanly");
    assert!(!driver.health().connected);
}
