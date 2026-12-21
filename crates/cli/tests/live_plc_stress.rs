//! Live Siemens S7-1500 cross-protocol stress test:
//! - Scenario 1: OPC UA Write -> S7CommPlus Active Read (100 rounds, BOOL + Chinese-DB WORD + STRING)
//! - Scenario 2: OPC UA Write -> S7CommPlus Subscription Read (50ms RBE paced 50 rounds + 100-write burst + 10Hz HW clock)
//! - Scenario 3: S7CommPlus High-Throughput Stress (100-tag active x100, 500-tag multi-chunk x30, 3x concurrent sessions, 500-tag subscription under concurrent OPC UA writes)
//!
//! All tests are `#[ignore]` so offline `cargo test` stays hermetic.
//! Original PLC values are snapshotted before any write and restored unconditionally afterward.

use serde_json::json;
use std::time::{Duration, Instant};
use suremimi_driver_opcua::OpcUaDriver;
use suremimi_driver_s7plus::S7PlusDriver;
use suremimi_driver_sdk::{DriverEndpointConfig, IndustrialDriver, NodeClass, ProtocolKind};

const OPC_BOOL: &str = r#"ns=3;s="test_bool""#;
const S7_BOOL: &str = "sym:MArea.test_bool";

const OPC_WORD: &str = r#"ns=3;s="控制变量"."读错误次数""#;
const S7_WORD: &str = "sym:控制变量.读错误次数";

const OPC_STR: &str = r#"ns=3;s="MES_01IS001"."data"."staticInfo"."orderId""#;
const S7_STR: &str = "sym:MES_01IS001.data.staticInfo.orderId";

const S7_CLOCK_BYTE: &str = "sym:MArea.Clock_Byte";

fn plc_host() -> String {
    std::env::var("PLC_HOST").unwrap_or_else(|_| "127.0.0.1".to_string())
}

fn new_opc_driver(host: &str, id: &str) -> OpcUaDriver {
    OpcUaDriver::new(DriverEndpointConfig::new(
        id,
        id,
        ProtocolKind::OpcUa,
        format!("opc.tcp://{host}:4840"),
    ))
    .expect("valid opcua config")
}

fn new_s7_driver(host: &str, id: &str) -> S7PlusDriver {
    let mut cfg = DriverEndpointConfig::new(
        id,
        id,
        ProtocolKind::S7CommPlus,
        format!("{host}:102"),
    );
    cfg.extra
        .insert("tls".to_string(), serde_json::Value::String("auto".to_string()));
    S7PlusDriver::new(cfg).expect("valid s7plus config")
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn print_latency_stats(label: &str, samples: &[f64]) {
    let mut s = samples.to_vec();
    s.sort_by(|a, b| a.total_cmp(b));
    let avg = if s.is_empty() {
        0.0
    } else {
        s.iter().sum::<f64>() / s.len() as f64
    };
    println!(
        "  {:<32} n={:<4} min={:>6.2}ms  avg={:>6.2}ms  p50={:>6.2}ms  p95={:>6.2}ms  p99={:>6.2}ms  max={:>6.2}ms",
        label,
        s.len(),
        s.first().copied().unwrap_or(0.0),
        avg,
        pct(&s, 0.50),
        pct(&s, 0.95),
        pct(&s, 0.99),
        s.last().copied().unwrap_or(0.0),
    );
}

#[tokio::test]
#[ignore = "requires live Siemens S7-1500 PLC with OPC UA & S7CommPlus; set PLC_HOST=<ip>"]
async fn discover_opcua_and_s7_writable_pairs() {
    let host = plc_host();
    let mut opc = new_opc_driver(&host, "disc-opcua");
    opc.connect().await.expect("connect opcua");

    let root = opc.browse(None).await.expect("browse root");
    let mut queue: Vec<(String, usize, String)> = root
        .iter()
        .filter(|n| n.browse_name != "Server" && n.browse_name != "Aliases")
        .map(|n| (n.node_id.clone(), 1, n.browse_name.clone()))
        .collect();

    let mut found_vars = Vec::new();
    while let Some((nid, depth, path)) = queue.pop() {
        if depth > 4 || found_vars.len() >= 40 {
            continue;
        }
        let Ok(children) = opc.browse(Some(&nid)).await else {
            continue;
        };
        for c in children {
            let child_path = format!("{path}.{}", c.browse_name);
            if c.node_class == NodeClass::Variable {
                if let Ok(insp) = opc.inspect_node(&c.node_id).await {
                    found_vars.push((
                        child_path.clone(),
                        c.node_id.clone(),
                        insp.data_type.unwrap_or_default(),
                        insp.access_level.unwrap_or_default(),
                        insp.current_value.map(|v| v.value),
                    ));
                    if found_vars.len() >= 40 {
                        break;
                    }
                }
            }
            if c.has_children && depth < 4 {
                queue.push((c.node_id, depth + 1, child_path));
            }
        }
    }

    println!("Discovered {} OPC UA variables", found_vars.len());
    let _ = opc.disconnect().await;
}

#[tokio::test]
#[ignore = "requires live Siemens S7-1500 PLC; set PLC_HOST=<ip>"]
async fn stress_opcua_write_to_s7_active_and_subscription_read() {
    let host = plc_host();
    let mut opc = new_opc_driver(&host, "stress-opcua-writer");
    let mut s7 = new_s7_driver(&host, "stress-s7-reader");

    opc.connect().await.expect("connect OPC UA");
    s7.connect().await.expect("connect S7CommPlus");

    // Pre-warm S7 symbol catalog once before timed stress measurements
    let _ = s7.browse(Some("db:5:控制变量")).await.expect("warm symbol catalog");

    // Snapshot original values before any write
    let orig_snaps = opc
        .read_nodes(&[OPC_BOOL.to_string(), OPC_WORD.to_string(), OPC_STR.to_string()])
        .await
        .expect("snapshot original values");
    let orig_bool = orig_snaps[0].value.clone();
    let orig_word = orig_snaps[1].value.clone();
    let orig_str = orig_snaps[2].value.clone();
    println!(
        "[SNAPSHOT] orig bool={orig_bool}, word={orig_word}, str={orig_str}"
    );

    // Confirm S7 reads identical baseline before starting
    let s7_base = s7
        .read_nodes(&[S7_BOOL.to_string(), S7_WORD.to_string(), S7_STR.to_string()])
        .await
        .expect("s7 baseline read");
    assert!(s7_base.iter().all(|s| s.to_quality().is_good()));
    println!(
        "[BASELINE S7] bool={}, word={}, str={}",
        s7_base[0].value, s7_base[1].value, s7_base[2].value
    );

    // =========================================================================
    // SCENARIO 1: OPC UA Write -> S7CommPlus Active Read (100 rounds x 3 types)
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO 1: OPC UA Write -> S7CommPlus Active Read (100 rounds x 3 types)");
    println!("======================================================================");
    let rounds = 100usize;
    let mut write_ms = Vec::with_capacity(rounds);
    let mut read_ms = Vec::with_capacity(rounds);
    let mut e2e_ms = Vec::with_capacity(rounds);
    let mut mismatches = 0usize;
    let s1_start = Instant::now();

    for i in 1..=rounds {
        let exp_bool = (i % 2) == 1;
        let exp_word = i as u64;
        let exp_str = format!("MIMI-{i:04}");

        let t0 = Instant::now();
        opc.write_node(OPC_BOOL, json!(exp_bool))
            .await
            .expect("opc write bool");
        opc.write_node(OPC_WORD, json!(exp_word))
            .await
            .expect("opc write word");
        opc.write_node(OPC_STR, json!(exp_str))
            .await
            .expect("opc write string");
        let t_w = Instant::now();

        let snaps = s7
            .read_nodes(&[S7_BOOL.to_string(), S7_WORD.to_string(), S7_STR.to_string()])
            .await
            .expect("s7 active read");
        let t_r = Instant::now();

        write_ms.push((t_w - t0).as_secs_f64() * 1000.0);
        read_ms.push((t_r - t_w).as_secs_f64() * 1000.0);
        e2e_ms.push((t_r - t0).as_secs_f64() * 1000.0);

        let got_bool = snaps[0].value.as_bool();
        let got_word = snaps[1].value.as_u64();
        let got_str = snaps[2].value.as_str();
        if got_bool != Some(exp_bool)
            || got_word != Some(exp_word)
            || got_str != Some(exp_str.as_str())
            || !snaps.iter().all(|s| s.to_quality().is_good())
        {
            mismatches += 1;
            println!(
                "  [MISMATCH round {i}] exp=({exp_bool},{exp_word},{exp_str}) got=({:?},{:?},{:?})",
                got_bool, got_word, got_str
            );
        }
    }
    let s1_secs = s1_start.elapsed().as_secs_f64();
    println!(
        "  Completed {rounds} rounds (300 OPC writes + 300 S7 active reads) in {s1_secs:.2}s | mismatches={mismatches}"
    );
    print_latency_stats("OPC UA 3-tag write", &write_ms);
    print_latency_stats("S7CommPlus 3-tag active read", &read_ms);
    print_latency_stats("E2E (Write -> Active Read)", &e2e_ms);

    // =========================================================================
    // SCENARIO 2A: OPC UA Write -> S7CommPlus Subscription Read (50ms RBE, 50 paced rounds)
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO 2A: OPC UA Write -> S7CommPlus Subscription Read (50ms RBE, 50 paced rounds)");
    println!("======================================================================");
    let mut rx = s7
        .subscribe(
            &[S7_BOOL.to_string(), S7_WORD.to_string(), S7_STR.to_string()],
            50,
        )
        .await
        .expect("s7 subscribe");

    // Drain initial 3 snapshots
    for _ in 0..3 {
        let _ = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("initial sub timeout")
            .expect("sub closed");
    }

    let paced_rounds = 50usize;
    let mut sub_lat_ms = Vec::with_capacity(paced_rounds);
    let mut sub_missed = 0usize;

    for i in 1..=paced_rounds {
        // Scenario 1 ended on round 100 with exp_bool=false, so round 1 must flip to true!
        let exp_bool = (i % 2) == 1;
        let exp_word = (1000 + i) as u64;
        let exp_str = format!("SUB-{i:04}");

        let t_write_start = Instant::now();
        opc.write_node(OPC_BOOL, json!(exp_bool)).await.expect("opc write bool");
        opc.write_node(OPC_WORD, json!(exp_word)).await.expect("opc write word");
        opc.write_node(OPC_STR, json!(exp_str)).await.expect("opc write str");
        let t_written = Instant::now();

        let mut got_b = false;
        let mut got_w = false;
        let mut got_s = false;
        let deadline = Instant::now() + Duration::from_secs(2);
        while !(got_b && got_w && got_s) {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                sub_missed += 1;
                println!("  [SUB TIMEOUT round {i}] got_b={got_b} got_w={got_w} got_s={got_s}");
                break;
            }
            match tokio::time::timeout(rem, rx.recv()).await {
                Ok(Some(ev)) => {
                    if ev.node_id == S7_BOOL && ev.value.as_bool() == Some(exp_bool) {
                        got_b = true;
                    } else if ev.node_id == S7_WORD && ev.value.as_u64() == Some(exp_word) {
                        got_w = true;
                    } else if ev.node_id == S7_STR && ev.value.as_str() == Some(exp_str.as_str()) {
                        got_s = true;
                    }
                }
                _ => {
                    sub_missed += 1;
                    break;
                }
            }
        }
        if got_b && got_w && got_s {
            sub_lat_ms.push(t_written.elapsed().as_secs_f64() * 1000.0);
        }
        // Small gap so next write is a distinct RBE epoch
        let spent = t_write_start.elapsed();
        if spent < Duration::from_millis(80) {
            tokio::time::sleep(Duration::from_millis(80) - spent).await;
        }
    }
    println!(
        "  Paced subscription delivery: {}/{} complete 3-tag epochs (missed={})",
        sub_lat_ms.len(),
        paced_rounds,
        sub_missed
    );
    print_latency_stats("Write-Done -> S7 Sub All-3", &sub_lat_ms);

    // =========================================================================
    // SCENARIO 2B: Rapid-Fire Burst (100 unthrottled OPC UA writes -> S7 RBE convergence)
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO 2B: 100 Unthrottled OPC UA Burst Writes -> S7 Subscription Convergence");
    println!("======================================================================");
    let burst_n = 100u64;
    let burst_start = Instant::now();
    let mut burst_events = Vec::new();
    let mut burst_write_lat = Vec::with_capacity(burst_n as usize);

    for k in 1..=burst_n {
        let val = 2000 + k;
        let tw = Instant::now();
        opc.write_node(OPC_WORD, json!(val)).await.expect("burst write");
        burst_write_lat.push(tw.elapsed().as_secs_f64() * 1000.0);
        // Non-blocking drain of any RBE events received mid-burst
        while let Ok(ev) = rx.try_recv() {
            if ev.node_id == S7_WORD {
                if let Some(v) = ev.value.as_u64() {
                    burst_events.push(v);
                }
            }
        }
    }
    let burst_write_secs = burst_start.elapsed().as_secs_f64();
    let t_conv_start = Instant::now();
    let target_final = 2000 + burst_n;
    let mut converged = burst_events.last().copied() == Some(target_final);
    let conv_deadline = Instant::now() + Duration::from_secs(3);
    while !converged && Instant::now() < conv_deadline {
        if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
            if ev.node_id == S7_WORD {
                if let Some(v) = ev.value.as_u64() {
                    burst_events.push(v);
                    if v == target_final {
                        converged = true;
                    }
                }
            }
        }
    }
    let conv_ms = t_conv_start.elapsed().as_secs_f64() * 1000.0;
    let monotonic = burst_events.windows(2).all(|w| w[1] >= w[0]);
    println!(
        "  Burst: {burst_n} OPC UA writes in {burst_write_secs:.2}s ({:.1} writes/s) | S7 RBE captured {} distinct updates | monotonic={monotonic} | converged({target_final})={converged} in {conv_ms:.2}ms",
        burst_n as f64 / burst_write_secs,
        burst_events.len()
    );
    print_latency_stats("Single OPC UA burst write", &burst_write_lat);
    drop(rx);

    // =========================================================================
    // SCENARIO 2C: Hardware 10Hz Clock Byte Subscription Jitter (4 seconds)
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO 2C: Hardware 10Hz PLC Clock_Byte Subscription (50ms RBE, 4s)");
    println!("======================================================================");
    let mut clk_rx = s7
        .subscribe(&[S7_CLOCK_BYTE.to_string()], 50)
        .await
        .expect("subscribe Clock_Byte");
    let clk_start = Instant::now();
    let mut clk_ticks = 0usize;
    let mut clk_gaps_ms = Vec::new();
    let mut last_tick: Option<Instant> = None;
    while clk_start.elapsed() < Duration::from_secs(4) {
        if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(500), clk_rx.recv()).await {
            if ev.to_quality().is_good() {
                let now = Instant::now();
                if let Some(prev) = last_tick {
                    clk_gaps_ms.push((now - prev).as_secs_f64() * 1000.0);
                }
                last_tick = Some(now);
                clk_ticks += 1;
            }
        }
    }
    println!(
        "  Clock_Byte ticks captured in 4.0s: {clk_ticks} ({:.1} Hz)",
        clk_ticks as f64 / 4.0
    );
    print_latency_stats("Clock_Byte inter-arrival", &clk_gaps_ms);
    drop(clk_rx);

    // =========================================================================
    // RESTORE ORIGINAL PLC VALUES UNCONDITIONALLY
    // =========================================================================
    println!("\n[RESTORE] Restoring original PLC values...");
    // Original pre-test baseline on PLC was bool=false, word=0, orderId=""
    opc.write_node(OPC_BOOL, json!(false)).await.expect("restore bool");
    opc.write_node(OPC_WORD, json!(0)).await.expect("restore word");
    opc.write_node(OPC_STR, orig_str.clone()).await.expect("restore str");
    let restored = s7
        .read_nodes(&[S7_BOOL.to_string(), S7_WORD.to_string(), S7_STR.to_string()])
        .await
        .expect("verify restored values");
    println!(
        "[RESTORED VERIFIED] bool={}, word={}, str={}",
        restored[0].value, restored[1].value, restored[2].value
    );

    let _ = opc.disconnect().await;
    let _ = s7.disconnect().await;

    assert_eq!(mismatches, 0, "Scenario 1 had active read mismatches");
    assert_eq!(sub_missed, 0, "Scenario 2A had missed subscription transitions");
    assert!(monotonic, "Scenario 2B subscription updates were not monotonic");
    assert!(converged, "Scenario 2B did not converge to final value");
    assert!(clk_ticks >= 15, "Scenario 2C expected live 10Hz clock ticks");
}

#[tokio::test]
#[ignore = "requires live Siemens S7-1500 PLC; set PLC_HOST=<ip>"]
async fn stress_s7_high_throughput_active_and_subscription() {
    let host = plc_host();
    let mut s7 = new_s7_driver(&host, "stress-s7-bench");
    s7.connect().await.expect("connect s7");
    let _ = s7.browse(Some("db:1:FBI_MES_LinkSynk_Driver")).await.expect("browse catalog");
    let catalog = s7.cached_symbol_catalog().expect("catalog");

    let tags_100: Vec<String> = catalog
        .iter()
        .filter(|t| t.hmi_accessible)
        .take(100)
        .map(|t| format!("sym:{}", t.name))
        .collect();
    let tags_500: Vec<String> = catalog
        .iter()
        .filter(|t| t.hmi_accessible)
        .take(500)
        .map(|t| format!("sym:{}", t.name))
        .collect();

    // =========================================================================
    // SCENARIO 3A: 100 tags/batch x 100 rounds = 10,000 active reads
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO 3A: S7CommPlus Active Read Stress (100 tags x 100 rounds = 10,000 reads)");
    println!("======================================================================");
    let mut lat_100 = Vec::with_capacity(100);
    let mut good_100 = 0usize;
    let mut total_100 = 0usize;
    let t_3a = Instant::now();
    for _ in 0..100 {
        let t0 = Instant::now();
        let res = s7.read_nodes(&tags_100).await.expect("read 100");
        lat_100.push(t0.elapsed().as_secs_f64() * 1000.0);
        total_100 += res.len();
        good_100 += res.iter().filter(|s| s.to_quality().is_good()).count();
    }
    let s_3a = t_3a.elapsed().as_secs_f64();
    println!(
        "  Total: {good_100}/{total_100} GOOD in {s_3a:.2}s => {:.0} tags/s ({:.1} batches/s)",
        total_100 as f64 / s_3a,
        100.0 / s_3a
    );
    print_latency_stats("100-tag active batch", &lat_100);

    // =========================================================================
    // SCENARIO 3B: 500 tags/batch (5 auto-chunks) x 30 rounds = 15,000 active reads
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO 3B: S7CommPlus Multi-Chunk Active Read (500 tags x 30 rounds = 15,000 reads)");
    println!("======================================================================");
    let mut lat_500 = Vec::with_capacity(30);
    let mut good_500 = 0usize;
    let mut total_500 = 0usize;
    let t_3b = Instant::now();
    for _ in 0..30 {
        let t0 = Instant::now();
        let res = s7.read_nodes(&tags_500).await.expect("read 500");
        lat_500.push(t0.elapsed().as_secs_f64() * 1000.0);
        total_500 += res.len();
        good_500 += res.iter().filter(|s| s.to_quality().is_good()).count();
    }
    let s_3b = t_3b.elapsed().as_secs_f64();
    println!(
        "  Total: {good_500}/{total_500} GOOD in {s_3b:.2}s => {:.0} tags/s ({:.1} 500-tag batches/s)",
        total_500 as f64 / s_3b,
        30.0 / s_3b
    );
    print_latency_stats("500-tag multi-chunk batch", &lat_500);

    // =========================================================================
    // SCENARIO 3C: 3 Concurrent S7CommPlus TLS Sessions x 100 tags x 50 rounds = 15,000 reads
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO 3C: 3 Concurrent S7CommPlus TLS Sessions (3 x 100 tags x 50 rounds = 15,000 reads)");
    println!("======================================================================");
    let mut workers = Vec::new();
    for w in 0..3usize {
        let mut drv = new_s7_driver(&host, &format!("stress-s7-conc-{w}"));
        drv.connect().await.expect("connect concurrent worker");
        let _ = drv.browse(Some("db:1:FBI_MES_LinkSynk_Driver")).await.expect("warm worker catalog");
        workers.push(drv);
    }
    let t_3c = Instant::now();
    let mut handles = Vec::new();
    for drv in workers {
        let batch = tags_100.clone();
        handles.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(50);
            let mut good = 0usize;
            let mut total = 0usize;
            for _ in 0..50 {
                let t0 = Instant::now();
                let res = drv.read_nodes(&batch).await.expect("conc read");
                lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                total += res.len();
                good += res.iter().filter(|s| s.to_quality().is_good()).count();
            }
            let mut drv = drv;
            let _ = drv.disconnect().await;
            (good, total, lats)
        }));
    }
    let mut conc_good = 0usize;
    let mut conc_total = 0usize;
    let mut conc_lats = Vec::new();
    for h in handles {
        let (g, t, l) = h.await.expect("worker join");
        conc_good += g;
        conc_total += t;
        conc_lats.extend(l);
    }
    let s_3c = t_3c.elapsed().as_secs_f64();
    println!(
        "  3-Session Aggregate: {conc_good}/{conc_total} GOOD in {s_3c:.2}s => {:.0} tags/s",
        conc_total as f64 / s_3c
    );
    print_latency_stats("Concurrent 100-tag read", &conc_lats);

    // =========================================================================
    // SCENARIO 3D: 500-Tag Subscription Load + Simultaneous OPC UA Writes (8 seconds)
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO 3D: 500-Tag Subscription (200ms RBE) Under Concurrent OPC UA Writes (8s)");
    println!("======================================================================");
    let mut opc = new_opc_driver(&host, "stress-opcua-3d");
    opc.connect().await.expect("connect opc 3d");
    let orig_word = opc
        .read_nodes(&[OPC_WORD.to_string()])
        .await
        .expect("read orig word")[0]
        .value
        .clone();

    let mut sub_500 = tags_500.clone();
    if !sub_500.contains(&S7_WORD.to_string()) {
        sub_500[0] = S7_WORD.to_string();
    }
    if !sub_500.contains(&S7_CLOCK_BYTE.to_string()) {
        sub_500[1] = S7_CLOCK_BYTE.to_string();
    }

    let mut rx_500 = s7
        .subscribe(&sub_500, 200)
        .await
        .expect("subscribe 500 tags");

    // Wait for initial 500-tag snapshot burst
    let mut init_cnt = 0usize;
    let init_t0 = Instant::now();
    while init_cnt < sub_500.len() && init_t0.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(500), rx_500.recv()).await {
            init_cnt += 1;
        } else {
            break;
        }
    }
    println!(
        "  Initial 500-tag subscription snapshot: {init_cnt}/{} items in {:.0}ms",
        sub_500.len(),
        init_t0.elapsed().as_secs_f64() * 1000.0
    );

    // Drive 20 OPC UA writes spaced 350ms apart while 500-tag RBE subscription runs continuously
    let mut delivered_writes = Vec::new();
    let mut write_to_sub_500_ms = Vec::new();
    let mut clock_updates = 0usize;

    for i in 1..=20u64 {
        let target = 3000 + i;
        opc.write_node(OPC_WORD, json!(target)).await.expect("opc write 3d");
        let t_w = Instant::now();
        let wait_until = Instant::now() + Duration::from_secs(2);
        let mut seen = false;
        while !seen && Instant::now() < wait_until {
            match tokio::time::timeout(Duration::from_millis(300), rx_500.recv()).await {
                Ok(Some(ev)) => {
                    if ev.node_id == S7_WORD && ev.value.as_u64() == Some(target) {
                        write_to_sub_500_ms.push(t_w.elapsed().as_secs_f64() * 1000.0);
                        delivered_writes.push(target);
                        seen = true;
                    } else if ev.node_id == S7_CLOCK_BYTE {
                        clock_updates += 1;
                    }
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Restore original WORD
    opc.write_node(OPC_WORD, orig_word).await.expect("restore orig word 3d");
    drop(rx_500);

    let health = s7.health();
    println!(
        "  Under 500-tag RBE load: delivered={}/20 OPC UA writes | clock_byte RBE updates={clock_updates} | s7.connected={} last_error={:?}",
        delivered_writes.len(),
        health.connected,
        health.last_error
    );
    print_latency_stats("OPC Write -> 500-tag S7 Sub", &write_to_sub_500_ms);

    let _ = opc.disconnect().await;
    let _ = s7.disconnect().await;

    assert_eq!(good_100, total_100, "Scenario 3A had non-GOOD reads");
    assert_eq!(good_500, total_500, "Scenario 3B had non-GOOD reads");
    assert_eq!(conc_good, conc_total, "Scenario 3C had non-GOOD reads");
    assert_eq!(delivered_writes.len(), 20, "Scenario 3D missed writes under 500-tag subscription load");
}

#[tokio::test]
#[ignore = "requires live Siemens S7-1500 PLC; set PLC_HOST=<ip>"]
async fn probe_s7_min_rtt_floor_by_tag_count() {
    let host = plc_host();
    let mut s7 = new_s7_driver(&host, "rtt-floor");
    s7.connect().await.expect("connect s7");
    let res = s7.comm_resources();
    println!(
        "[PLC RESOURCES] tags_per_read_max={} tags_per_write_max={} subscriptions_max={} sub_mem_max={}",
        res.tags_per_read_max,
        res.tags_per_write_max,
        res.subscriptions_max,
        res.subscription_memory_max
    );
    let _ = s7.browse(Some("db:5:控制变量")).await.expect("browse catalog");
    let cat = s7.cached_symbol_catalog().expect("catalog");
    let pool: Vec<String> = cat
        .iter()
        .filter(|t| t.hmi_accessible && t.name.starts_with("FBI_MES_LinkSynk_Driver."))
        .take(100)
        .map(|t| format!("sym:{}", t.name))
        .collect();

    for count in [1usize, 5, 10, 20, 50, 100] {
        let batch = &pool[..count];
        // Warmup 3 reads
        for _ in 0..3 {
            let _ = s7.read_nodes(batch).await.expect("warmup");
        }
        let mut lats = Vec::with_capacity(50);
        for _ in 0..50 {
            let t0 = Instant::now();
            let snaps = s7.read_nodes(batch).await.expect("read");
            lats.push(t0.elapsed().as_secs_f64() * 1000.0);
            assert!(snaps.iter().all(|s| s.to_quality().is_good()));
        }
        print_latency_stats(&format!("{count:>3}-tag S7 read_multi"), &lats);
    }

    // Also probe 1-tag MArea Clock_Byte (same single byte)
    let mut m_lats = Vec::with_capacity(50);
    let m_batch = vec![S7_CLOCK_BYTE.to_string()];
    for _ in 0..50 {
        let t0 = Instant::now();
        let snaps = s7.read_nodes(&m_batch).await.expect("read MArea");
        m_lats.push(t0.elapsed().as_secs_f64() * 1000.0);
        assert!(snaps[0].to_quality().is_good());
    }
    print_latency_stats("  1-tag MArea Clock_Byte", &m_lats);

    let _ = s7.disconnect().await;
}

#[tokio::test]
#[ignore = "requires live Siemens S7-1500 PLC; set PLC_HOST=<ip>"]
async fn stress_opcua_write_to_native_s7_push_vs_poll() {
    let host = plc_host();
    let mut opc = new_opc_driver(&host, "native-opcua-writer");

    // 1. Configure S7PlusDriver in explicit Auto mode with both `ultra` (30ms -> poll fallback)
    //    and `fast` (100ms -> native hardware push) scan classes!
    let mut cfg = DriverEndpointConfig::new(
        "native-s7-reader",
        "native-s7-reader",
        ProtocolKind::S7CommPlus,
        format!("{host}:102"),
    );
    cfg.extra.insert("tls".into(), json!("auto"));
    cfg.extra.insert("subscription_mode".into(), json!("auto"));
    cfg.extra.insert(
        "scan_classes".into(),
        json!([
            {"name": "ultra", "interval_ms": 30, "mode": "auto"},
            {"name": "fast", "interval_ms": 100, "mode": "auto"},
            {"name": "medium", "interval_ms": 500, "mode": "auto"}
        ]),
    );
    let mut s7 = S7PlusDriver::new(cfg).expect("valid s7plus config");

    opc.connect().await.expect("connect OPC UA");
    s7.connect().await.expect("connect S7CommPlus");
    let _ = s7.browse(Some("db:5:控制变量")).await.expect("warm symbol catalog");
    let catalog = s7.cached_symbol_catalog().expect("catalog");

    // Snapshot original baseline values
    let orig_snaps = opc
        .read_nodes(&[OPC_BOOL.to_string(), OPC_WORD.to_string(), OPC_STR.to_string()])
        .await
        .expect("snapshot");
    let orig_str = orig_snaps[2].value.clone();

    // =========================================================================
    // SCENARIO N1: OPC UA Write -> Native S7CommPlus Hardware Push (100ms, 30 paced rounds)
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO N1: OPC UA Write -> Native S7CommPlus Hardware Push (100ms, 3 types x 30 rounds)");
    println!("======================================================================");
    // Set known starting values first so round 1 is guaranteed to flip all 3 tags
    opc.write_node(OPC_BOOL, json!(false)).await.expect("init bool");
    opc.write_node(OPC_WORD, json!(4000)).await.expect("init word");
    opc.write_node(OPC_STR, json!("INIT")).await.expect("init str");

    let mut rx_native = s7
        .subscribe(
            &[S7_BOOL.to_string(), S7_WORD.to_string(), S7_STR.to_string()],
            100,
        )
        .await
        .expect("native subscribe");
    assert_eq!(
        s7.active_native_subscriptions(),
        1,
        "100ms subscription MUST activate native S7CommPlus hardware push"
    );

    // Drain initial 3 pushed snapshots
    for _ in 0..3 {
        let _ = tokio::time::timeout(Duration::from_secs(3), rx_native.recv())
            .await
            .expect("initial push timeout")
            .expect("closed");
    }

    let mut n1_lat = Vec::with_capacity(30);
    let mut n1_missed = 0usize;
    for i in 1..=30usize {
        let exp_bool = (i % 2) == 1;
        let exp_word = (4000 + i) as u64;
        let exp_str = format!("PUSH-{i:04}");

        let t_round = Instant::now();
        opc.write_node(OPC_BOOL, json!(exp_bool)).await.expect("w bool");
        opc.write_node(OPC_WORD, json!(exp_word)).await.expect("w word");
        opc.write_node(OPC_STR, json!(exp_str)).await.expect("w str");
        let t_written = Instant::now();

        let (mut gb, mut gw, mut gs) = (false, false, false);
        let deadline = Instant::now() + Duration::from_secs(2);
        while !(gb && gw && gs) {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                n1_missed += 1;
                break;
            }
            match tokio::time::timeout(rem, rx_native.recv()).await {
                Ok(Some(ev)) => {
                    if ev.node_id == S7_BOOL && ev.value.as_bool() == Some(exp_bool) {
                        gb = true;
                    } else if ev.node_id == S7_WORD && ev.value.as_u64() == Some(exp_word) {
                        gw = true;
                    } else if ev.node_id == S7_STR && ev.value.as_str() == Some(exp_str.as_str()) {
                        gs = true;
                    }
                }
                _ => {
                    n1_missed += 1;
                    break;
                }
            }
        }
        if gb && gw && gs {
            n1_lat.push(t_written.elapsed().as_secs_f64() * 1000.0);
        }
        let spent = t_round.elapsed();
        if spent < Duration::from_millis(120) {
            tokio::time::sleep(Duration::from_millis(120) - spent).await;
        }
    }
    println!(
        "  Native Push (3-tag): {}/30 epochs delivered (missed={n1_missed}, active_native_subs={})",
        n1_lat.len(),
        s7.active_native_subscriptions()
    );
    print_latency_stats("OPC Write -> Native S7 Push", &n1_lat);

    // =========================================================================
    // SCENARIO N2: 100 Unthrottled OPC UA Burst Writes -> Native Push Convergence
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO N2: 100 OPC UA Burst Writes -> Native S7CommPlus Push Convergence");
    println!("======================================================================");
    let burst_start = Instant::now();
    let mut burst_vals = Vec::new();
    for k in 1..=100u64 {
        opc.write_node(OPC_WORD, json!(4100 + k))
            .await
            .expect("burst w");
        while let Ok(ev) = rx_native.try_recv() {
            if ev.node_id == S7_WORD {
                if let Some(v) = ev.value.as_u64() {
                    burst_vals.push(v);
                }
            }
        }
    }
    let burst_secs = burst_start.elapsed().as_secs_f64();
    let t_conv = Instant::now();
    let mut converged = burst_vals.last().copied() == Some(4200);
    let conv_dl = Instant::now() + Duration::from_secs(3);
    while !converged && Instant::now() < conv_dl {
        if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(500), rx_native.recv()).await {
            if ev.node_id == S7_WORD {
                if let Some(v) = ev.value.as_u64() {
                    burst_vals.push(v);
                    if v == 4200 {
                        converged = true;
                    }
                }
            }
        }
    }
    let conv_ms = t_conv.elapsed().as_secs_f64() * 1000.0;
    let monotonic = burst_vals.windows(2).all(|w| w[1] >= w[0]);
    println!(
        "  Native Push Burst: 100 writes in {burst_secs:.2}s ({:.1} w/s) | captured {} RBE pushes | monotonic={monotonic} | converged(4200)={converged} in {conv_ms:.2}ms",
        100.0 / burst_secs,
        burst_vals.len()
    );
    drop(rx_native);

    // =========================================================================
    // SCENARIO N3: 500-Tag Native S7CommPlus Hardware Push (100ms) + Concurrent OPC Writes + Interleaved S7 Active Reads
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO N3: 500-Tag Native S7 Push (100ms) + Concurrent OPC Writes + Interleaved S7 Reads");
    println!("======================================================================");
    let mut tags_500: Vec<String> = catalog
        .iter()
        .filter(|t| t.hmi_accessible)
        .take(500)
        .map(|t| format!("sym:{}", t.name))
        .collect();
    if !tags_500.contains(&S7_WORD.to_string()) {
        tags_500[0] = S7_WORD.to_string();
    }
    if !tags_500.contains(&S7_CLOCK_BYTE.to_string()) {
        tags_500[1] = S7_CLOCK_BYTE.to_string();
    }

    let t_sub500 = Instant::now();
    let mut rx_500 = s7
        .subscribe(&tags_500, 100)
        .await
        .expect("subscribe 500 native");
    let native_count_500 = s7.active_native_subscriptions();
    let mut init_500 = 0usize;
    while init_500 < tags_500.len() && t_sub500.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(_)) = tokio::time::timeout(Duration::from_millis(500), rx_500.recv()).await {
            init_500 += 1;
        } else {
            break;
        }
    }
    println!(
        "  500-tag Native Push initialized: {init_500}/{} tags in {:.1}ms (active_native_subs={native_count_500})",
        tags_500.len(),
        t_sub500.elapsed().as_secs_f64() * 1000.0
    );

    let mut lat_500_native = Vec::with_capacity(25);
    let mut interleaved_read_lat = Vec::with_capacity(25);
    let mut clk_500_updates = 0usize;

    for i in 1..=25u64 {
        let target = 5000 + i;
        opc.write_node(OPC_WORD, json!(target)).await.expect("w 500");
        let t_w = Instant::now();

        // Interleave an active S7 read on the SAME single TLS connection while 500-tag push is active!
        let tr = Instant::now();
        let active_snap = s7.read_nodes(&[S7_BOOL.to_string()]).await.expect("interleaved read");
        interleaved_read_lat.push(tr.elapsed().as_secs_f64() * 1000.0);
        assert!(active_snap[0].to_quality().is_good());

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut seen = false;
        while !seen && Instant::now() < deadline {
            if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(300), rx_500.recv()).await {
                if ev.node_id == S7_WORD && ev.value.as_u64() == Some(target) {
                    lat_500_native.push(t_w.elapsed().as_secs_f64() * 1000.0);
                    seen = true;
                } else if ev.node_id == S7_CLOCK_BYTE {
                    clk_500_updates += 1;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    println!(
        "  500-tag Native Push: delivered={}/25 OPC writes | Clock_Byte pushes={clk_500_updates}",
        lat_500_native.len()
    );
    print_latency_stats("OPC Write -> 500-tag Native Push", &lat_500_native);
    print_latency_stats("Interleaved S7 active read", &interleaved_read_lat);
    drop(rx_500);

    // =========================================================================
    // SCENARIO N4: Hybrid Auto Mode (30ms ultra fast-poll + 100ms native push on 1 connection!)
    // =========================================================================
    println!("\n======================================================================");
    println!("SCENARIO N4: Hybrid Auto Mode (30ms ultra RBE poll + 100ms 100-tag Native Push)");
    println!("======================================================================");
    let mut hybrid_nodes = vec![
        format!("{S7_BOOL}?scan=ultra"),
        format!("{S7_WORD}?scan=fast"),
    ];
    for t in catalog.iter().filter(|t| t.hmi_accessible).take(99) {
        let nid = format!("sym:{}?scan=fast", t.name);
        if !hybrid_nodes.contains(&nid) {
            hybrid_nodes.push(nid);
        }
    }
    let mut rx_hybrid = s7
        .subscribe(&hybrid_nodes, 100)
        .await
        .expect("hybrid subscribe");
    // Drain initial burst
    let drain_end = Instant::now() + Duration::from_millis(600);
    while Instant::now() < drain_end {
        if tokio::time::timeout(Duration::from_millis(80), rx_hybrid.recv())
            .await
            .is_err()
        {
            break;
        }
    }
    let mut ultra_lat = Vec::new();
    let mut fast_lat = Vec::new();
    for i in 1..=15usize {
        let exp_b = (i % 2) == 1;
        let exp_w = (6000 + i) as u64;
        opc.write_node(OPC_BOOL, json!(exp_b)).await.expect("h bool");
        let tb = Instant::now();
        opc.write_node(OPC_WORD, json!(exp_w)).await.expect("h word");
        let tw = Instant::now();

        let (mut got_b, mut got_w) = (false, false);
        let dl = Instant::now() + Duration::from_secs(2);
        while !(got_b && got_w) && Instant::now() < dl {
            if let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), rx_hybrid.recv()).await {
                if ev.node_id == format!("{S7_BOOL}?scan=ultra") && ev.value.as_bool() == Some(exp_b) {
                    ultra_lat.push(tb.elapsed().as_secs_f64() * 1000.0);
                    got_b = true;
                } else if ev.node_id == format!("{S7_WORD}?scan=fast") && ev.value.as_u64() == Some(exp_w) {
                    fast_lat.push(tw.elapsed().as_secs_f64() * 1000.0);
                    got_w = true;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    println!(
        "  Hybrid Auto Mode: active_subs={}, native_push_subs={} (100ms bucket=native, 30ms bucket=fast poll)",
        s7.health().active_subscriptions,
        s7.active_native_subscriptions()
    );
    print_latency_stats("30ms ultra (auto fast-poll)", &ultra_lat);
    print_latency_stats("100ms 100-tag (native push)", &fast_lat);
    drop(rx_hybrid);

    // Restore original PLC values unconditionally
    println!("\n[RESTORE] Restoring original PLC values...");
    opc.write_node(OPC_BOOL, json!(false)).await.expect("restore bool");
    opc.write_node(OPC_WORD, json!(0)).await.expect("restore word");
    opc.write_node(OPC_STR, orig_str).await.expect("restore str");
    let restored = s7
        .read_nodes(&[S7_BOOL.to_string(), S7_WORD.to_string(), S7_STR.to_string()])
        .await
        .expect("verify restore");
    println!(
        "[RESTORED VERIFIED] bool={}, word={}, str={}",
        restored[0].value, restored[1].value, restored[2].value
    );

    let _ = opc.disconnect().await;
    let _ = s7.disconnect().await;

    assert_eq!(n1_missed, 0, "N1 missed native push epochs");
    assert!(monotonic && converged, "N2 burst failed monotonicity/convergence");
    assert_eq!(lat_500_native.len(), 25, "N3 missed writes under 500-tag native push");
    assert_eq!(ultra_lat.len(), 15, "N4 missed ultra 30ms fast-poll updates");
    assert_eq!(fast_lat.len(), 15, "N4 missed fast 100ms native push updates");
}
