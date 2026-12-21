//! Live Siemens S7-1200/1500 S7CommPlus read-only smoke test
//! (`connect` -> `browse` -> type-coverage `read_nodes` -> `inspect_node` -> 100-tag batch latency -> `subscribe`).
//!
//! 100% READ-ONLY: never writes to any PLC variable.
//!
//! Run against a real PLC:
//! ```bash
//! S7PLUS_TEST_ENDPOINT=10.10.10.10:102 \
//!   cargo test -p suremimi-driver-s7plus --test live_smoke -- --ignored --nocapture
//! ```

use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use suremimi_driver_s7plus::{soft_datatype_name, S7PlusDriver};
use suremimi_driver_sdk::{DriverAuth, DriverEndpointConfig, IndustrialDriver, ProtocolKind};

#[tokio::test]
#[ignore = "requires live Siemens S7-1200/1500 PLC; set S7PLUS_TEST_ENDPOINT=10.10.10.10:102"]
async fn live_s7plus_plc_readonly_browse_read_inspect_batch_and_subscribe() {
    let endpoint = std::env::var("S7PLUS_TEST_ENDPOINT")
        .unwrap_or_else(|_| "127.0.0.1:102".to_string());

    let mut cfg = DriverEndpointConfig::new(
        "smoke-s7plus",
        "Live S7-1500 Smoke Target",
        ProtocolKind::S7CommPlus,
        endpoint.clone(),
    );
    cfg.extra
        .insert("tls".to_string(), serde_json::Value::String("auto".to_string()));
    if let Ok(pass) = std::env::var("S7PLUS_TEST_PASS") {
        let user = std::env::var("S7PLUS_TEST_USER").unwrap_or_default();
        cfg.auth = DriverAuth::UsernamePassword {
            username: user,
            password: pass,
        };
    }

    let mut driver = S7PlusDriver::new(cfg).expect("valid S7Plus config");
    let t_conn = Instant::now();
    driver.connect().await.expect("connect to live S7CommPlus PLC");
    let conn_ms = t_conn.elapsed().as_millis();
    assert!(driver.health().connected);
    let res = driver.comm_resources();
    println!(
        "[CONNECT] {endpoint} connected in {conn_ms} ms (tags_per_read_max={}, tags_per_write_max={})",
        res.tags_per_read_max, res.tags_per_write_max
    );

    // 1. Browse root (DataBlocks + process areas)
    let root = driver.browse(None).await.expect("browse root");
    println!("[BROWSE root] {} top-level nodes:", root.len());
    for n in &root {
        println!("  {:?}  {}  -> {}", n.node_class, n.node_id, n.display_name);
    }
    assert!(!root.is_empty(), "root browse should return DataBlocks and areas");

    // 2. Browse first DataBlock + any Chinese-named DataBlock via hierarchical browse()
    for db_node in root.iter().filter(|n| n.node_id.starts_with("db:")).take(6) {
        let children = driver
            .browse(Some(&db_node.node_id))
            .await
            .expect("browse DataBlock children");
        println!(
            "[BROWSE {}] {} direct children (sample 5):",
            db_node.node_id,
            children.len()
        );
        for c in children.iter().take(5) {
            println!(
                "    {:?} {:<36} type={:?} access={:?}",
                c.node_class, c.node_id, c.data_type, c.access_level
            );
        }
    }

    // 3. Analyze full cached SymbolCatalog distribution by data type
    let catalog = driver
        .cached_symbol_catalog()
        .expect("symbol catalog populated after browse");
    println!("[CATALOG] total symbolic tags = {}", catalog.len());

    let mut by_type: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut chinese_samples: Vec<(String, String)> = Vec::new();
    let mut db_counts: BTreeMap<String, usize> = BTreeMap::new();

    for tag in catalog.iter() {
        let top = tag.name.split('.').next().unwrap_or("").to_string();
        *db_counts.entry(top).or_default() += 1;
        let ty = soft_datatype_name(tag.softdatatype).to_string();
        let entry = by_type.entry(ty.clone()).or_default();
        // Prefer HMI-accessible tags for sample read tests
        if tag.hmi_accessible && entry.len() < 3 {
            entry.push(format!("sym:{}", tag.name));
        }
        if tag.hmi_accessible && !tag.name.is_ascii() && chinese_samples.len() < 10 {
            chinese_samples.push((format!("sym:{}", tag.name), ty));
        }
    }

    println!("[CATALOG BY DB/AREA]");
    for (db, cnt) in &db_counts {
        println!("  {:<32} {:>6} tags", db, cnt);
    }

    println!("[CATALOG BY DATATYPE] ({} distinct types)", by_type.len());
    for (ty, samples) in &by_type {
        println!("  {:<16} sample={:?}", ty, samples.first());
    }

    // 4. Read representative tags of EVERY distinct data type + Chinese-named tags
    let mut probe_ids: Vec<String> = Vec::new();
    for samples in by_type.values() {
        for s in samples.iter().take(2) {
            if !probe_ids.contains(s) {
                probe_ids.push(s.clone());
            }
        }
    }
    for (cn_id, _) in &chinese_samples {
        if !probe_ids.contains(cn_id) {
            probe_ids.push(cn_id.clone());
        }
    }

    let t_read = Instant::now();
    let snaps = driver
        .read_nodes(&probe_ids)
        .await
        .expect("read diverse symbolic tags");
    let read_ms = t_read.elapsed().as_millis();
    let mut good_cnt = 0usize;
    let mut bad_items = Vec::new();
    println!(
        "[DIVERSE READ] {} tags across {} types in {} ms:",
        snaps.len(),
        by_type.len(),
        read_ms
    );
    for s in &snaps {
        if s.to_quality().is_good() {
            good_cnt += 1;
        } else {
            bad_items.push((s.node_id.clone(), s.quality.clone()));
        }
        println!(
            "  {:<56} [{:<12}] {:<8} = {}",
            s.node_id, s.data_type, s.quality, s.value
        );
    }
    println!(
        "[DIVERSE READ SUMMARY] good={}/{}, bad={}",
        good_cnt,
        snaps.len(),
        bad_items.len()
    );
    if !bad_items.is_empty() {
        println!("[BAD ITEMS] {:?}", bad_items);
    }
    assert!(good_cnt > 0, "at least some diverse PLC tags must read GOOD");

    // 5. Inspect a symbolic node (prefer a Chinese-named tag if present, else first GOOD tag)
    let inspect_target = chinese_samples
        .first()
        .map(|(id, _)| id.clone())
        .or_else(|| snaps.iter().find(|s| s.to_quality().is_good()).map(|s| s.node_id.clone()))
        .expect("at least one tag to inspect");
    let insp = driver
        .inspect_node(&inspect_target)
        .await
        .expect("inspect symbolic node");
    println!(
        "[INSPECT {}] class={:?} dtype={:?} value={:?}",
        inspect_target,
        insp.node_class,
        insp.data_type,
        insp.current_value.as_ref().map(|v| (&v.value, &v.quality))
    );
    assert!(insp.current_value.is_some());

    // 6. 100-tag batch read latency benchmark (5 iterations)
    let batch_100: Vec<String> = catalog
        .iter()
        .filter(|t| t.hmi_accessible)
        .take(100)
        .map(|t| format!("sym:{}", t.name))
        .collect();
    println!("[BATCH BENCH] reading {} tags x 5 rounds:", batch_100.len());
    for round in 1..=5 {
        let t0 = Instant::now();
        let res = driver.read_nodes(&batch_100).await.expect("batch read 100 tags");
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let ok = res.iter().filter(|s| s.to_quality().is_good()).count();
        println!("  round {round}: {ok}/{} GOOD in {ms:.2} ms", res.len());
    }

    // 7. Subscribe RBE polling (200 ms) on 5 GOOD tags
    let sub_ids: Vec<String> = snaps
        .iter()
        .filter(|s| s.to_quality().is_good())
        .take(5)
        .map(|s| s.node_id.clone())
        .collect();
    let mut rx = driver
        .subscribe(&sub_ids, 200)
        .await
        .expect("subscribe S7Plus tags");
    let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for S7Plus subscription snapshot")
        .expect("subscription channel closed");
    println!(
        "[SUBSCRIBE] received initial snapshot: {} = {} ({})",
        first.node_id, first.value, first.quality
    );
    assert!(first.to_quality().is_good());

    driver.disconnect().await.expect("disconnect cleanly");
    assert!(!driver.health().connected);
    println!("[DONE] Disconnected cleanly.");
}
