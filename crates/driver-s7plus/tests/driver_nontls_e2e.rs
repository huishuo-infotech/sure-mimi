//! End-to-end TCP loopback test of `S7PlusDriver` (`IndustrialDriver` trait):
//! 1. `tls = "auto"` automatic fallback from declined `InitSsl` to Non-TLS V3 CSI SessionKey
//! 2. Online hierarchical symbolic tree browsing (`root` -> `db:1:MotorCtrl` -> `sym:...` + `area:I..C`)
//! 3. Symbolic read (`sym:MotorCtrl.Speed`, `"MotorCtrl"."Label"`), inspect, and typed `WriteForm` write!

use bytes::{BufMut, BytesMut};
use s7commplus_rs::codec::{
    encode_single_frame, encode_u32_vlq, encode_u64_vlq, PObject, PValue, StructValue,
};
use s7commplus_rs::consts::{
    datatype, datatype_flags, element_id, function_code, ids, opcode, protocol_version,
    softdatatype as sdt, PROTOCOL_ID,
};
use s7commplus_rs::keyed::{hmac_sha256, seal_v3_payload};
use s7commplus_rs::session_key;
use s7commplus_rs::transport::wrap_cotp_dt;
use s7commplus_rs::NotificationPdu;
use suremimi_driver_s7plus::S7PlusDriver;
use suremimi_driver_sdk::{DriverEndpointConfig, IndustrialDriver, NodeClass, ProtocolKind};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SESSION_ID: u32 = 0x7000_0777;
const SESSION_ID2: u32 = 0x7000_0778;

async fn read_tpkt(stream: &mut TcpStream) -> Vec<u8> {
    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await.unwrap();
    let len = u16::from_be_bytes([hdr[2], hdr[3]]) as usize;
    let mut body = vec![0u8; len - 4];
    stream.read_exact(&mut body).await.unwrap();
    body
}

async fn send_cotp_cc(stream: &mut TcpStream) {
    let cc: &[u8] = &[
        0x03, 0x00, 0x00, 0x16, 0x11, 0xD0, 0x00, 0x01, 0x00, 0x31, 0x00, 0xC0, 0x01, 0x0A, 0xC1,
        0x02, 0x06, 0x00, 0xC2, 0x02, 0x01, 0x00,
    ];
    stream.write_all(cc).await.unwrap();
    stream.flush().await.unwrap();
}

async fn recv_s7_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let cotp = read_tpkt(stream).await;
    let s7 = &cotp[3..];
    assert_eq!(s7[0], PROTOCOL_ID);
    let len = u16::from_be_bytes([s7[2], s7[3]]) as usize;
    (s7[1], s7[4..4 + len].to_vec())
}

async fn send_s7_plain(stream: &mut TcpStream, ver: u8, body: &[u8]) {
    let frame = encode_single_frame(ver, body);
    stream.write_all(&wrap_cotp_dt(&frame)).await.unwrap();
    stream.flush().await.unwrap();
}

fn resp_hdr(out: &mut BytesMut, fc: u16, seq: u16) {
    out.put_u8(opcode::RESPONSE);
    out.put_u16(0);
    out.put_u16(fc);
    out.put_u16(0);
    out.put_u16(seq);
    out.put_u8(0x34);
}

#[tokio::test]
async fn driver_auto_tls_fallback_to_nontls_browse_read_write_and_inspect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        // Connection 1 (Auto tries TLS first): accept COTP, reject InitSsl so driver falls back to Non-TLS!
        {
            let (mut s1, _) = listener.accept().await.unwrap();
            let _cr = read_tpkt(&mut s1).await;
            send_cotp_cc(&mut s1).await;
            let (ver, req) = recv_s7_frame(&mut s1).await;
            assert_eq!(ver, protocol_version::V1);
            assert_eq!(u16::from_be_bytes([req[3], req[4]]), function_code::INIT_SSL);
            let seq = u16::from_be_bytes([req[7], req[8]]);
            let mut rej = BytesMut::new();
            resp_hdr(&mut rej, function_code::INIT_SSL, seq);
            rej.put_u8(0x05); // non-zero status -> PLC has TLS disabled
            send_s7_plain(&mut s1, protocol_version::V1, &rej).await;
        }

        // Connection 2 (Non-TLS Plain V1 fallback): serve full browse + symbolic R/W + disconnect
        let (mut s2, _) = listener.accept().await.unwrap();
        let _cr = read_tpkt(&mut s2).await;
        send_cotp_cc(&mut s2).await;

        // 1. CreateObject directly (NO InitSsl!)
        let (_, req) = recv_s7_frame(&mut s2).await;
        assert_eq!(u16::from_be_bytes([req[3], req[4]]), function_code::CREATE_OBJECT);
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut co = BytesMut::new();
        resp_hdr(&mut co, function_code::CREATE_OBJECT, seq);
        co.put_u8(0);
        co.put_u8(2);
        encode_u32_vlq(&mut co, SESSION_ID);
        encode_u32_vlq(&mut co, SESSION_ID2);
        let mut obj = PObject::new(SESSION_ID, ids::CLASS_SERVER_SESSION, 0);
        let mut vs = StructValue::new(0x013A);
        vs.push(
            ids::LID_SESSION_VERSION_SYSTEM_PAOM_STRING,
            PValue::WString("1;6ES7 512-1CK01-0AB0;V2.6".into()),
        );
        obj.add_attribute(
            ids::SERVER_SESSION_VERSION,
            PValue::Struct {
                flags: 0,
                value: vs,
            },
        );
        obj.encode(&mut co);
        send_s7_plain(&mut s2, protocol_version::V1, &co).await;

        // 2. SessionSetup (V2)
        let (_, req) = recv_s7_frame(&mut s2).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut ok = BytesMut::new();
        resp_hdr(&mut ok, function_code::SET_MULTI_VARIABLES, seq);
        ok.put_u8(0);
        ok.put_u8(0);
        send_s7_plain(&mut s2, protocol_version::V2, &ok).await;

        // 3. SystemLimits
        let (_, req) = recv_s7_frame(&mut s2).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut lim = BytesMut::new();
        resp_hdr(&mut lim, function_code::GET_MULTI_VARIABLES, seq);
        lim.put_u8(0);
        for (i, v) in [32i32, 32, 100, 1000, 65536].iter().enumerate() {
            encode_u32_vlq(&mut lim, (i + 1) as u32);
            PValue::DInt(*v).encode(&mut lim);
        }
        lim.put_u8(0);
        lim.put_u8(0);
        send_s7_plain(&mut s2, protocol_version::V1, &lim).await;

        // Helper for DB list Explore
        let build_dbs = |seq: u16| {
            let mut b = BytesMut::new();
            resp_hdr(&mut b, function_code::EXPLORE, seq);
            b.put_u8(0);
            b.put_u32(ids::NATIVE_OBJECTS_THE_PLC_PROGRAM_RID);
            let mut root = PObject::new(
                ids::NATIVE_OBJECTS_THE_PLC_PROGRAM_RID,
                ids::PLC_PROGRAM_CLASS_RID,
                0,
            );
            let mut db1 = PObject::new(0x8A0E_0001, ids::DB_CLASS_RID, 0);
            db1.add_attribute(ids::OBJECT_VARIABLE_TYPE_NAME, PValue::WString("MotorCtrl".into()));
            db1.add_attribute(ids::BLOCK_NUMBER, PValue::UInt(1));
            root.add_child(db1);
            root.encode(&mut b);
            b.to_vec()
        };

        // 4. Initial connect() explore_datablocks
        let (_, req) = recv_s7_frame(&mut s2).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        send_s7_plain(&mut s2, protocol_version::V1, &build_dbs(seq)).await;

        // 5. browse("db:1:MotorCtrl") triggers browse_symbols: Explore(DBs) -> GetMulti(LID 1) -> Explore(TypeInfo)
        let (_, req) = recv_s7_frame(&mut s2).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        send_s7_plain(&mut s2, protocol_version::V1, &build_dbs(seq)).await;

        let (_, req) = recv_s7_frame(&mut s2).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut ti_id = BytesMut::new();
        resp_hdr(&mut ti_id, function_code::GET_MULTI_VARIABLES, seq);
        ti_id.put_u8(0);
        encode_u32_vlq(&mut ti_id, 1);
        PValue::Rid(0x9200_0001).encode(&mut ti_id);
        ti_id.put_u8(0);
        ti_id.put_u8(0);
        send_s7_plain(&mut s2, protocol_version::V1, &ti_id).await;

        let (_, req) = recv_s7_frame(&mut s2).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut ti = BytesMut::new();
        resp_hdr(&mut ti, function_code::EXPLORE, seq);
        ti.put_u8(0);
        ti.put_u32(ids::OBJECT_OMS_TYPE_INFO_CONTAINER);
        ti.put_u8(element_id::START_OF_OBJECT);
        ti.put_u32(0x9200_0001);
        encode_u32_vlq(&mut ti, ids::CLASS_TYPE_INFO);
        encode_u32_vlq(&mut ti, 0);
        encode_u32_vlq(&mut ti, 0);
        let mut vt = BytesMut::new();
        vt.put_u32_le(1);
        // Speed (REAL)
        vt.put_u32_le(10);
        vt.put_u32_le(0);
        vt.put_u8(sdt::REAL);
        vt.put_u16(0x8A00);
        vt.put_u8(0);
        vt.put_u16_le(0);
        vt.put_u16_le(0);
        // Label (STRING[12])
        vt.put_u32_le(11);
        vt.put_u32_le(0);
        vt.put_u8(sdt::STRING);
        vt.put_u16(0x9A00);
        vt.put_u8(0);
        vt.put_u16_le(12);
        vt.put_u16_le(14);
        vt.put_u32_le(4);
        vt.put_u32_le(4);
        ti.put_u8(element_id::VARTYPE_LIST);
        ti.put_u16(vt.len() as u16);
        ti.put_slice(&vt);
        ti.put_u16(0);
        let mut vn = BytesMut::new();
        vn.put_u8(5);
        vn.put_slice(b"Speed");
        vn.put_u8(0);
        vn.put_u8(5);
        vn.put_slice(b"Label");
        vn.put_u8(0);
        ti.put_u8(element_id::VARNAME_LIST);
        ti.put_u16(vn.len() as u16);
        ti.put_slice(&vn);
        ti.put_u16(0);
        ti.put_u8(element_id::TERMINATING_OBJECT);
        send_s7_plain(&mut s2, protocol_version::V1, &ti).await;

        // 6. read_nodes(["sym:MotorCtrl.Speed", "\"MotorCtrl\".\"Label\""])
        let (_, req) = recv_s7_frame(&mut s2).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut rd = BytesMut::new();
        resp_hdr(&mut rd, function_code::GET_MULTI_VARIABLES, seq);
        rd.put_u8(0);
        encode_u32_vlq(&mut rd, 1);
        PValue::Real(1250.25).encode(&mut rd);
        encode_u32_vlq(&mut rd, 2);
        PValue::USIntArray {
            flags: datatype_flags::ARRAY,
            values: vec![12, 4, b'R', b'U', b'N', b'!'],
        }
        .encode(&mut rd);
        rd.put_u8(0);
        rd.put_u8(0);
        send_s7_plain(&mut s2, protocol_version::V1, &rd).await;

        // 7. write_node("sym:MotorCtrl.Label", "AUTO") -> must send USIntArray(len=14, [12, 4, 'A','U','T','O', ...])
        let (_, req) = recv_s7_frame(&mut s2).await;
        assert_eq!(u16::from_be_bytes([req[3], req[4]]), function_code::SET_MULTI_VARIABLES);
        assert!(req
            .windows(7)
            .any(|w| w == [0x10, datatype::USINT, 14, 12, 4, b'A', b'U']));
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut wr = BytesMut::new();
        resp_hdr(&mut wr, function_code::SET_MULTI_VARIABLES, seq);
        wr.put_u8(0);
        wr.put_u8(0);
        send_s7_plain(&mut s2, protocol_version::V1, &wr).await;

        // 8. inspect_node("sym:MotorCtrl.Speed") reads current value
        let (_, req) = recv_s7_frame(&mut s2).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut rd2 = BytesMut::new();
        resp_hdr(&mut rd2, function_code::GET_MULTI_VARIABLES, seq);
        rd2.put_u8(0);
        encode_u32_vlq(&mut rd2, 1);
        PValue::Real(1250.25).encode(&mut rd2);
        rd2.put_u8(0);
        rd2.put_u8(0);
        send_s7_plain(&mut s2, protocol_version::V1, &rd2).await;

        // 9. disconnect DeleteObject
        let (_, req) = recv_s7_frame(&mut s2).await;
        assert_eq!(u16::from_be_bytes([req[3], req[4]]), function_code::DELETE_OBJECT);
        let _ = (hmac_sha256, seal_v3_payload, session_key::key_id);
    });

    let mut ep = DriverEndpointConfig::new(
        "s7-auto-test",
        "Mock Non-TLS PLC",
        ProtocolKind::S7CommPlus,
        format!("s7plus://127.0.0.1:{port}"),
    );
    ep.extra.insert("tls".into(), serde_json::json!("auto"));

    let mut driver = S7PlusDriver::new(ep).unwrap();
    driver.connect().await.unwrap();
    assert!(driver.health().connected);
    assert_eq!(driver.comm_resources().tags_per_read_max, 32);

    // Root browse exposes DataBlocks + 5 global areas
    let roots = driver.browse(None).await.unwrap();
    assert!(roots.iter().any(|n| n.node_id == "db:1:MotorCtrl" && n.node_class == NodeClass::DataBlock));
    assert!(roots.iter().any(|n| n.node_id == "area:M" && n.node_class == NodeClass::Folder));

    // Hierarchical symbolic browse under DB1
    let members = driver.browse(Some("db:1:MotorCtrl")).await.unwrap();
    assert_eq!(members.len(), 2);
    assert!(members
        .iter()
        .any(|n| n.node_id == "sym:MotorCtrl.Speed" && n.data_type.as_deref() == Some("REAL")));
    assert!(members
        .iter()
        .any(|n| n.node_id == "sym:MotorCtrl.Label" && n.data_type.as_deref() == Some("STRING")));

    // Symbolic batch read (both `sym:` and quoted `"DB"."Tag"` forms!)
    let snaps = driver
        .read_nodes(&[
            "sym:MotorCtrl.Speed".to_string(),
            "\"MotorCtrl\".\"Label\"".to_string(),
        ])
        .await
        .unwrap();
    assert_eq!(snaps[0].value, serde_json::json!(1250.25));
    assert_eq!(snaps[0].data_type, "REAL");
    assert_eq!(snaps[1].value, serde_json::json!("RUN!"));
    assert_eq!(snaps[1].data_type, "STRING");

    // Symbolic typed write
    driver
        .write_node("sym:MotorCtrl.Label", serde_json::json!("AUTO"))
        .await
        .unwrap();

    // Symbolic inspect
    let insp = driver.inspect_node("sym:MotorCtrl.Speed").await.unwrap();
    assert_eq!(insp.data_type.as_deref(), Some("REAL"));
    assert_eq!(
        insp.current_value.as_ref().map(|v| &v.value),
        Some(&serde_json::json!(1250.25))
    );

    driver.disconnect().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn driver_native_push_subscription_and_interleaved_read_on_actor() {
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    const SUB_OBJ_ID: u32 = 0x7000_0779;

    let server = tokio::spawn(async move {
        let (mut s, _) = listener.accept().await.unwrap();
        let _cr = read_tpkt(&mut s).await;
        send_cotp_cc(&mut s).await;

        // 1. CreateObject (NullServerSession)
        let (_, req) = recv_s7_frame(&mut s).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut co = BytesMut::new();
        resp_hdr(&mut co, function_code::CREATE_OBJECT, seq);
        co.put_u8(0);
        co.put_u8(2);
        encode_u32_vlq(&mut co, SESSION_ID);
        encode_u32_vlq(&mut co, SESSION_ID2);
        let mut obj = PObject::new(SESSION_ID, ids::CLASS_SERVER_SESSION, 0);
        let mut vs = StructValue::new(0x013A);
        vs.push(
            ids::LID_SESSION_VERSION_SYSTEM_PAOM_STRING,
            PValue::WString("1;6ES7 516-3AN02-0AB0;V2.9".into()),
        );
        obj.add_attribute(
            ids::SERVER_SESSION_VERSION,
            PValue::Struct {
                flags: 0,
                value: vs,
            },
        );
        obj.encode(&mut co);
        send_s7_plain(&mut s, protocol_version::V1, &co).await;

        // 2. SessionSetup
        let (_, req) = recv_s7_frame(&mut s).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut ok = BytesMut::new();
        resp_hdr(&mut ok, function_code::SET_MULTI_VARIABLES, seq);
        ok.put_u8(0);
        ok.put_u8(0);
        send_s7_plain(&mut s, protocol_version::V2, &ok).await;

        // 3. SystemLimits (subscriptions_max = 500)
        let (_, req) = recv_s7_frame(&mut s).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut lim = BytesMut::new();
        resp_hdr(&mut lim, function_code::GET_MULTI_VARIABLES, seq);
        lim.put_u8(0);
        for (i, v) in [100i32, 100, 500, 8000, 1_048_576].iter().enumerate() {
            encode_u32_vlq(&mut lim, (i + 1) as u32);
            PValue::DInt(*v).encode(&mut lim);
        }
        lim.put_u8(0);
        lim.put_u8(0);
        send_s7_plain(&mut s, protocol_version::V1, &lim).await;

        // 4. Initial explore_datablocks
        let (_, req) = recv_s7_frame(&mut s).await;
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut dbs = BytesMut::new();
        resp_hdr(&mut dbs, function_code::EXPLORE, seq);
        dbs.put_u8(0);
        dbs.put_u32(ids::NATIVE_OBJECTS_THE_PLC_PROGRAM_RID);
        PObject::new(
            ids::NATIVE_OBJECTS_THE_PLC_PROGRAM_RID,
            ids::PLC_PROGRAM_CLASS_RID,
            0,
        )
        .encode(&mut dbs);
        send_s7_plain(&mut s, protocol_version::V1, &dbs).await;

        // 5. CreateObject (CLASS_SUBSCRIPTION = 1001)
        let (_, req) = recv_s7_frame(&mut s).await;
        assert_eq!(
            u16::from_be_bytes([req[3], req[4]]),
            function_code::CREATE_OBJECT
        );
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut sub_res = BytesMut::new();
        resp_hdr(&mut sub_res, function_code::CREATE_OBJECT, seq);
        encode_u64_vlq(&mut sub_res, 0);
        sub_res.put_u8(1);
        encode_u32_vlq(&mut sub_res, SUB_OBJ_ID);
        send_s7_plain(&mut s, protocol_version::V1, &sub_res).await;

        // Immediately push initial notification
        let n1 = NotificationPdu {
            protocol_version: protocol_version::V1,
            subscription_object_id: SUB_OBJ_ID,
            unknown2: 0,
            unknown3: 0,
            unknown4: 0,
            credit_tick: 0,
            sequence_number: 1,
            timestamp_us: Some(1_325_381_789_513_922), // unsynced bench PLC clock -> falls back to local edge time
            change_counter: 1,
            values: vec![(1, PValue::DInt(111))],
            item_errors: Vec::new(),
            alarm_objects: Vec::new(),
        };
        let mut n1_buf = BytesMut::new();
        n1.encode(&mut n1_buf);
        send_s7_plain(&mut s, protocol_version::V1, &n1_buf).await;

        // 6. Serve an interleaved active read while native push is active, then push change #2!
        let (_, req) = recv_s7_frame(&mut s).await;
        assert_eq!(
            u16::from_be_bytes([req[3], req[4]]),
            function_code::GET_MULTI_VARIABLES
        );
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut rd = BytesMut::new();
        resp_hdr(&mut rd, function_code::GET_MULTI_VARIABLES, seq);
        rd.put_u8(0);
        encode_u32_vlq(&mut rd, 1);
        PValue::DInt(222).encode(&mut rd);
        rd.put_u8(0);
        rd.put_u8(0);
        send_s7_plain(&mut s, protocol_version::V1, &rd).await;

        let n2 = NotificationPdu {
            protocol_version: protocol_version::V1,
            subscription_object_id: SUB_OBJ_ID,
            unknown2: 0,
            unknown3: 0,
            unknown4: 0,
            credit_tick: 0,
            sequence_number: 2,
            timestamp_us: None,
            change_counter: 1,
            values: vec![(1, PValue::DInt(333))],
            item_errors: Vec::new(),
            alarm_objects: Vec::new(),
        };
        let mut n2_buf = BytesMut::new();
        n2.encode(&mut n2_buf);
        send_s7_plain(&mut s, protocol_version::V1, &n2_buf).await;

        // 7. Disconnect cleans up subscription object first, then session object
        let (_, req) = recv_s7_frame(&mut s).await;
        assert_eq!(
            u16::from_be_bytes([req[3], req[4]]),
            function_code::DELETE_OBJECT
        );
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let del_id = u32::from_be_bytes([req[14], req[15], req[16], req[17]]);
        assert_eq!(del_id, SUB_OBJ_ID);
        let mut del_ok = BytesMut::new();
        resp_hdr(&mut del_ok, function_code::DELETE_OBJECT, seq);
        encode_u64_vlq(&mut del_ok, 0);
        del_ok.put_u32(SUB_OBJ_ID);
        send_s7_plain(&mut s, protocol_version::V1, &del_ok).await;

        let (_, req) = recv_s7_frame(&mut s).await;
        assert_eq!(
            u16::from_be_bytes([req[3], req[4]]),
            function_code::DELETE_OBJECT
        );
        let seq = u16::from_be_bytes([req[7], req[8]]);
        let mut del_sess = BytesMut::new();
        resp_hdr(&mut del_sess, function_code::DELETE_OBJECT, seq);
        encode_u64_vlq(&mut del_sess, 0);
        del_sess.put_u32(SESSION_ID);
        send_s7_plain(&mut s, protocol_version::V1, &del_sess).await;
    });

    let mut ep = DriverEndpointConfig::new(
        "s7-native-mock",
        "Mock Native Push PLC",
        ProtocolKind::S7CommPlus,
        format!("s7plus://127.0.0.1:{port}"),
    );
    ep.extra.insert("tls".into(), serde_json::json!(false));
    ep.extra
        .insert("subscription_mode".into(), serde_json::json!("auto"));

    let mut driver = S7PlusDriver::new(ep).unwrap();
    driver.connect().await.unwrap();

    let mut rx = driver
        .subscribe(&["db:1:lid:10".to_string()], 100)
        .await
        .unwrap();
    assert_eq!(driver.active_native_subscriptions(), 1);

    let ev1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev1.value, serde_json::json!(111));
    assert!(ev1.to_quality().is_good());
    // Unsynced 2012 PLC timestamp must fall back to current edge time
    assert_eq!(ev1.source_timestamp_ms, ev1.server_timestamp_ms);

    // Interleaved active read on the same connection
    let rd = driver.read_nodes(&["db:1:lid:10".to_string()]).await.unwrap();
    assert_eq!(rd[0].value, serde_json::json!(222));

    // Async push #2 arrives instantaneously via actor select!
    let ev2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev2.value, serde_json::json!(333));

    driver.disconnect().await.unwrap();
    assert_eq!(driver.active_native_subscriptions(), 0);
    server.await.unwrap();
}
