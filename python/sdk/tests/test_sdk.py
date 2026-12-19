"""Zero-dependency unittest suite for ``suremimi`` Python 3.12 SDK."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import http.server
import json
import os
import struct
import sys
import threading
import unittest
from pathlib import Path

# Ensure `python/sdk` is importable regardless of working directory.
SDK_ROOT = Path(__file__).resolve().parents[1]
if str(SDK_ROOT) not in sys.path:
    sys.path.insert(0, str(SDK_ROOT))

from suremimi import (
    ENTRY_LEN,
    FRAME_TYPE_TAG_STRING_DELTA_BATCH,
    HEADER_LEN,
    MAGIC,
    MAX_STRING_VALUE_LEN,
    STRING_ENTRY_HEADER_LEN,
    AsyncWsClient,
    BinaryProtoError,
    DataType,
    MimiClient,
    MimiError,
    MimiScriptRuntime,
    TagContext,
    TagEvent,
    decode_delta_frame,
    decode_string_delta_frame,
    derived_tag,
    encode_delta_frame,
    encode_string_delta_frame,
    make_delta,
    matches_edge,
    memory_tag,
    on_tag_change,
    schedule,
)
from suremimi.ws_client import (
    OPCODE_BINARY,
    OPCODE_CLOSE,
    OPCODE_PING,
    OPCODE_PONG,
    OPCODE_TEXT,
    WS_GUID,
    _apply_mask,
)


class BinaryProtoTests(unittest.TestCase):
    def test_roundtrip_all_scalar_types_matches_rust_wire_layout(self) -> None:
        deltas = [
            make_delta(1, DataType.F64, 185.25, quality=0xC000, timestamp_ns=1_765_000_000_123_456_789),
            make_delta(4096, DataType.F32, 42.5, quality=0x4002, timestamp_ns=1_765_000_000_223_456_789),
            make_delta(999_999, DataType.I32, -1234, quality=0x0001, timestamp_ns=1_765_000_000_323_456_789),
            make_delta(7, DataType.BOOL, True, quality=0xC001, timestamp_ns=1_765_000_000_423_456_789),
            make_delta(88, DataType.I64, -9_000_000_000_123, quality=0xC000, timestamp_ns=1_765_000_000_523_456_789),
            make_delta(99, DataType.NULL, None, quality=0x4001, timestamp_ns=0),
        ]

        raw = encode_delta_frame(deltas)
        self.assertEqual(raw[0:2], MAGIC)
        self.assertEqual(raw[2], 1)
        self.assertEqual(raw[3], 1)
        self.assertEqual(struct.unpack(">I", raw[4:8])[0], len(deltas))
        self.assertEqual(len(raw), HEADER_LEN + len(deltas) * ENTRY_LEN)

        decoded = decode_delta_frame(raw)
        self.assertEqual(len(decoded), len(deltas))
        for orig, dec in zip(deltas, decoded):
            self.assertEqual(dec.tag_id, orig.tag_id)
            self.assertEqual(dec.data_type, orig.data_type)
            self.assertEqual(dec.value_bits, orig.value_bits)
            self.assertEqual(dec.quality, orig.quality)
            self.assertEqual(dec.timestamp_ns, orig.timestamp_ns)
            if orig.data_type == DataType.F32:
                self.assertAlmostEqual(dec.value, orig.value, places=5)
            else:
                self.assertEqual(dec.value, orig.value)

        self.assertTrue(decoded[0].is_good)
        self.assertTrue(decoded[1].is_uncertain)
        self.assertTrue(decoded[2].is_bad)

    def test_rejects_corrupted_frames(self) -> None:
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(b"SA")
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(b"\x00\x00\x01\x01\x00\x00\x00\x00")
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(b"SA\x02\x01\x00\x00\x00\x00")
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(b"SA\x01\x09\x00\x00\x00\x00")
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(b"SA\x01\x01\x00\x00\x00\x01")

    def test_string_delta_frame_type_2_roundtrip_and_validation(self) -> None:
        deltas = [
            make_delta(10, DataType.STR, "RUNNING", quality=0xC000, timestamp_ns=1_765_000_001_000),
            make_delta(
                20,
                DataType.STR,
                '{"vin":"LSVAA123456","msg":"涂装1区合格"}',
                quality=0xC001,
                timestamp_ns=1_765_000_002_000,
            ),
            make_delta(30, DataType.STR, "", quality=0x4002, timestamp_ns=0),
        ]

        raw = encode_string_delta_frame(deltas)
        self.assertEqual(raw[0:2], MAGIC)
        self.assertEqual(raw[2], 1)
        self.assertEqual(raw[3], FRAME_TYPE_TAG_STRING_DELTA_BATCH)
        self.assertEqual(struct.unpack(">I", raw[4:8])[0], len(deltas))
        expected_len = HEADER_LEN + sum(
            STRING_ENTRY_HEADER_LEN + len(str(d.value).encode("utf-8")) for d in deltas
        )
        self.assertEqual(len(raw), expected_len)

        # Both explicit decode_string_delta_frame and unified decode_delta_frame handle FrameType=2
        for decoded in (decode_string_delta_frame(raw), decode_delta_frame(raw)):
            self.assertEqual(len(decoded), len(deltas))
            for orig, dec in zip(deltas, decoded):
                self.assertEqual(dec.tag_id, orig.tag_id)
                self.assertEqual(dec.data_type, DataType.STR)
                self.assertEqual(dec.value, orig.value)
                self.assertEqual(dec.value_bits, 0)
                self.assertEqual(dec.quality, orig.quality)
                self.assertEqual(dec.timestamp_ns, orig.timestamp_ns)

        # Reject truncated header/payload, oversized length, invalid UTF-8, trailing bytes
        with self.assertRaises(BinaryProtoError):
            decode_string_delta_frame(b"SA\x01\x02\x00\x00\x00\x01\x00\x00")
        trunc_payload = b"SA\x01\x02\x00\x00\x00\x01" + struct.pack(">IHqI", 1, 0xC000, 10, 8) + b"abc"
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(trunc_payload)
        oversized = b"SA\x01\x02\x00\x00\x00\x01" + struct.pack(
            ">IHqI", 1, 0xC000, 10, MAX_STRING_VALUE_LEN + 1
        )
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(oversized)
        bad_utf8 = b"SA\x01\x02\x00\x00\x00\x01" + struct.pack(">IHqI", 1, 0xC000, 10, 2) + b"\xff\xfe"
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(bad_utf8)
        with self.assertRaises(BinaryProtoError):
            decode_delta_frame(raw + b"\x00")


def _build_server_frame(opcode: int, payload: bytes, *, fin: bool = True) -> bytes:
    head = bytearray()
    head.append((0x80 if fin else 0x00) | (opcode & 0x0F))
    n = len(payload)
    if n < 126:
        head.append(n)
    elif n < 65536:
        head.append(126)
        head.extend(struct.pack(">H", n))
    else:
        head.append(127)
        head.extend(struct.pack(">Q", n))
    head.extend(payload)
    return bytes(head)


async def _read_masked_client_frame(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    b0, b1 = await reader.readexactly(2)
    opcode = b0 & 0x0F
    masked = (b1 & 0x80) != 0
    length = b1 & 0x7F
    if length == 126:
        length = struct.unpack(">H", await reader.readexactly(2))[0]
    elif length == 127:
        length = struct.unpack(">Q", await reader.readexactly(8))[0]
    mask = await reader.readexactly(4) if masked else None
    payload = await reader.readexactly(length) if length else b""
    if mask is not None and payload:
        payload = _apply_mask(payload, mask)
    return opcode, payload


class AsyncWsClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_handshake_ping_pong_and_all_payload_length_tiers(self) -> None:
        received_on_server: list[tuple[int, bytes]] = []

        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            raw_req = await reader.readuntil(b"\r\n\r\n")
            lines = raw_req.decode("iso-8859-1").split("\r\n")
            hdrs: dict[str, str] = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1)
                    hdrs[k.strip().lower()] = v.strip()
            ws_key = hdrs["sec-websocket-key"]
            accept = base64.b64encode(
                hashlib.sha1((ws_key + WS_GUID).encode("ascii")).digest()
            ).decode("ascii")
            resp = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
            )
            writer.write(resp.encode("ascii"))
            await writer.drain()

            op, data = await _read_masked_client_frame(reader)
            received_on_server.append((op, data))

            writer.write(_build_server_frame(OPCODE_PING, b"hb-42"))
            await writer.drain()
            pong_op, pong_payload = await _read_masked_client_frame(reader)
            received_on_server.append((pong_op, pong_payload))

            small_delta = encode_delta_frame([make_delta(1, DataType.F64, 184.5)])
            med_payload = b"M" * 400
            large_payload = b"L" * 70_000

            writer.write(_build_server_frame(OPCODE_TEXT, b'{"op":"subscribed","tag_ids":[1]}'))
            writer.write(_build_server_frame(OPCODE_BINARY, small_delta))
            writer.write(_build_server_frame(OPCODE_BINARY, med_payload))
            writer.write(_build_server_frame(OPCODE_BINARY, large_payload))
            writer.write(_build_server_frame(OPCODE_CLOSE, struct.pack(">H", 1000)))
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]

        try:
            async with AsyncWsClient(f"ws://127.0.0.1:{port}/ws/v1/tags") as ws:
                await ws.send_json({"op": "subscribe", "paths": ["Plant/Paint/Oven/Zone1/ActTemp"]})

                msg1 = await ws.recv()
                self.assertIsNotNone(msg1)
                self.assertEqual(msg1[0], OPCODE_TEXT)

                msg2 = await ws.recv()
                self.assertIsNotNone(msg2)
                self.assertEqual(msg2[0], OPCODE_BINARY)
                decoded = decode_delta_frame(msg2[1])
                self.assertEqual(decoded[0].value, 184.5)

                msg3 = await ws.recv()
                self.assertIsNotNone(msg3)
                self.assertEqual(len(msg3[1]), 400)

                msg4 = await ws.recv()
                self.assertIsNotNone(msg4)
                self.assertEqual(len(msg4[1]), 70_000)

                self.assertIsNone(await ws.recv())
        finally:
            server.close()
            await server.wait_closed()

        self.assertEqual(received_on_server[0][0], OPCODE_TEXT)
        self.assertEqual(received_on_server[1], (OPCODE_PONG, b"hb-42"))


class MimiClientAndRuntimeMockTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.store: dict[str, object] = {
            "memory_tags": {},
            "derived_tags": {},
            "drivers": {
                "builtin-sim": {
                    "id": "builtin-sim",
                    "name": "Built-in Workshop Simulator",
                    "protocol": "simulator",
                    "endpoint": "sim://workshop",
                    "tagCount": 3,
                    "enabled": True,
                    "dynamic": False,
                    "connected": True,
                    "polls": 15,
                    "lastPollMs": 1730000001000,
                }
            },
            "writes": [],
            "next_id": 100,
        }
        store = self.store

        class MockHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: object) -> None:
                return

            def _send(self, code: int, obj: object) -> None:
                body = json.dumps(obj).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _read_json(self) -> dict:
                n = int(self.headers.get("Content-Length", "0"))
                return json.loads(self.rfile.read(n).decode("utf-8")) if n > 0 else {}

            def do_GET(self) -> None:
                if self.path == "/health":
                    self._send(200, {"status": "ok", "tag_count": 3, "memory_tag_count": len(store["memory_tags"])})
                elif self.path == "/api/v1/instance":
                    self._send(
                        200,
                        {
                            "instance_id": "mimi-mock-01",
                            "display_name": "Mock SureMimi Node",
                            "role": "SURE_MIMI",
                            "site": "Plant-Mock",
                            "workshop": "Paint-1",
                            "bind_addr": "127.0.0.1:8091",
                            "ws_endpoint": "/ws/v1/tags",
                            "tags_endpoint": "/api/v1/tags",
                            "device_tag_count": 3,
                            "memory_tag_count": len(store["memory_tags"]),
                            "derived_tag_count": len(store["derived_tags"]),
                            "historian_records_saved": 12,
                            "uptime_secs": 5,
                        },
                    )
                elif self.path == "/api/v1/metrics":
                    self._send(200, {"total_tags": 3, "memory_tags": len(store["memory_tags"])})
                elif self.path == "/api/v1/historian/stats":
                    self._send(200, {"enabled": True, "points_ingested": 10, "points_archived": 5})
                elif self.path.startswith("/api/v1/historian/query"):
                    self._send(
                        200,
                        {
                            "tagPath": "Plant/Paint/Oven/Zone1/ActTemp",
                            "tagId": 1,
                            "count": 2,
                            "points": [
                                {"timestampMs": 1730000000000, "value": 182.1, "quality": "Good"},
                                {"timestampMs": 1730000001000, "value": 182.5, "quality": "Good"},
                            ],
                        },
                    )
                elif self.path == "/api/v1/drivers":
                    self._send(200, {"drivers": list(store["drivers"].values())})
                elif self.path == "/api/v1/sync/status":
                    self._send(
                        200,
                        {
                            "instanceId": "mimi-mock-01",
                            "appliedRevisions": {
                                "tags": {
                                    "scope": "tags",
                                    "manifestRevision": "rev-1",
                                    "syncId": "sync-1",
                                    "appliedAtMs": 1730000001000,
                                }
                            },
                        },
                    )
                elif self.path.startswith("/api/v1/memory-tags"):
                    self._send(200, {"tags": list(store["memory_tags"].values())})
                elif self.path.startswith("/api/v1/derived-tags"):
                    self._send(200, {"derived_tags": list(store["derived_tags"].values())})
                elif self.path.startswith("/api/v1/tag-configs"):
                    self._send(200, {"configs": list(store["derived_tags"].values())})
                elif self.path.startswith("/api/v1/tags"):
                    self._send(
                        200,
                        {
                            "tags": [
                                {"tag_id": 1, "path": "Plant/Paint/Oven/Zone1/ActTemp", "kind": "device", "value": 182.345},
                                {"tag_id": 2, "path": "Plant/Paint/Oven/Zone2/ActTemp", "kind": "device", "value": 176.125},
                                {"tag_id": 3, "path": "Plant/Paint/Oven/Zone1/SensorJson", "kind": "device", "value": '{"readings":{"temp":188.4567}}'},
                            ]
                        },
                    )
                else:
                    self._send(404, {"error": "not found"})

            def do_POST(self) -> None:
                body = self._read_json()
                if self.path == "/api/v1/memory-tags":
                    path = body["path"]
                    if path not in store["memory_tags"]:
                        tid = store["next_id"]
                        store["next_id"] = tid + 1
                    else:
                        tid = store["memory_tags"][path]["tag_id"]
                    rec = {
                        "tag_id": tid,
                        "path": path,
                        "kind": "memory",
                        "data_type": body.get("data_type", "Float64"),
                        "value": body.get("initial_value", 0.0),
                        "unit": body.get("unit", ""),
                        "description": body.get("description", ""),
                        "record_history": body.get("record_history", True),
                    }
                    store["memory_tags"][path] = rec
                    self._send(200, rec)
                elif self.path == "/api/v1/memory-tags/write":
                    items = body["writes"] if "writes" in body else [body]
                    for item in items:
                        store["writes"].append(item)
                        if item["path"] in store["memory_tags"]:
                            store["memory_tags"][item["path"]]["value"] = item["value"]
                    self._send(200, {"written": len(items), "cov_emitted": len(items), "results": items})
                elif self.path in ("/api/v1/derived-tags/preview", "/api/v1/tag-configs/preview"):
                    val = body.get("sample_value")
                    if isinstance(val, str) and body.get("json_path") == "$.readings.temp":
                        parsed = json.loads(val)
                        val = parsed["readings"]["temp"]
                    if isinstance(val, (int, float)) and body.get("round_decimals") is not None:
                        val = round(float(val) * float(body.get("scale", 1.0)) + float(body.get("offset", 0.0)), int(body["round_decimals"]))
                    self._send(
                        200,
                        {
                            "ok": True,
                            "input_value": body.get("sample_value"),
                            "output_value": val,
                            "unit": body.get("unit", ""),
                            "alias": body.get("alias", ""),
                            "stages": [],
                            "error": None,
                        },
                    )
                elif self.path in ("/api/v1/derived-tags", "/api/v1/tag-configs"):
                    rid = body["id"]
                    rec = dict(body)
                    rec["target_tag_id"] = store["next_id"]
                    store["next_id"] = store["next_id"] + 1
                    store["derived_tags"][rid] = rec
                    self._send(200, rec)
                elif self.path == "/api/v1/tags/read":
                    out = []
                    for p in body.get("paths", []):
                        if p in store["memory_tags"]:
                            out.append({"tag_id": store["memory_tags"][p]["tag_id"], "path": p, "vtq": {"value": store["memory_tags"][p]["value"]}})
                    self._send(200, out)
                elif self.path == "/api/v1/drivers":
                    did = body["id"]
                    rec = {
                        "id": did,
                        "name": body.get("name") or did,
                        "protocol": body["protocol"],
                        "endpoint": body["endpoint"],
                        "tagCount": len(body.get("tags", [])),
                        "pollIntervalMs": body.get("poll_interval_ms", 1000),
                        "enabled": body.get("enabled", True),
                        "dynamic": True,
                        "connected": False,
                        "polls": 0,
                        "tags": body.get("tags", []),
                    }
                    store["drivers"][did] = rec
                    self._send(200, rec)
                elif self.path == "/api/v1/tags/write":
                    path = body["path"]
                    val = body["value"]
                    store["writes"].append(body)
                    if path in store["memory_tags"]:
                        store["memory_tags"][path]["value"] = val
                    self._send(
                        200,
                        {
                            "ok": True,
                            "tag_id": 1,
                            "path": path,
                            "kind": "device",
                            "value": val,
                            "quality": body.get("quality", "Good"),
                            "timestamp_ns": 1730000001000000000,
                            "cov_emitted": True,
                        },
                    )
                else:
                    self._send(404, {"error": "not found"})

            def do_DELETE(self) -> None:
                if self.path.startswith("/api/v1/drivers/"):
                    did = self.path.rsplit("/", 1)[-1]
                    if did in store["drivers"] and store["drivers"][did].get("dynamic"):
                        del store["drivers"][did]
                        self._send(200, {"deleted": True, "id": did})
                    else:
                        self._send(404, {"error": "not found"})
                elif self.path.startswith("/api/v1/derived-tags/") or self.path.startswith("/api/v1/tag-configs/"):
                    rid = self.path.rsplit("/", 1)[-1]
                    if rid in store["derived_tags"]:
                        del store["derived_tags"][rid]
                        self._send(200, {"deleted": True, "id": rid})
                    else:
                        self._send(404, {"error": "not found"})
                else:
                    self._send(404, {"error": "not found"})

        self._httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), MockHandler)
        self._port = self._httpd.server_address[1]
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()

    async def test_client_memory_and_derived_tag_endpoints(self) -> None:
        client = MimiClient(f"http://127.0.0.1:{self._port}")
        self.assertEqual((await client.health())["status"], "ok")
        inst = await client.instance_info()
        self.assertEqual(inst["instance_id"], "mimi-mock-01")
        self.assertEqual(inst["role"], "SURE_MIMI")
        self.assertEqual(inst["ws_endpoint"], "/ws/v1/tags")
        self.assertTrue((await client.historian_stats())["enabled"])

        hist_q = await client.query_history(
            "Plant/Paint/Oven/Zone1/ActTemp",
            from_ms=1730000000000,
            to_ms=1730000002000,
            limit=50,
        )
        self.assertEqual(hist_q["tagPath"], "Plant/Paint/Oven/Zone1/ActTemp")
        self.assertEqual(hist_q["count"], 2)

        drivers = await client.list_drivers()
        self.assertEqual(len(drivers), 1)
        self.assertEqual(drivers[0]["id"], "builtin-sim")
        self.assertTrue(drivers[0]["connected"])

        drv_created = await client.upsert_driver(
            {
                "id": "modbus-line2",
                "name": "Line 2 Meter",
                "protocol": "modbus_tcp",
                "endpoint": "modbus://127.0.0.1:5020",
                "poll_interval_ms": 200,
                "enabled": True,
                "tags": [
                    {
                        "path": "Plant/Line2/PowerW",
                        "address": "hr:100:u16",
                        "data_type": "Float64",
                        "unit": "W",
                        "writable": False,
                        "history_enabled": True,
                    }
                ],
            }
        )
        self.assertEqual(drv_created["id"], "modbus-line2")
        self.assertEqual(drv_created["tagCount"], 1)
        self.assertEqual(len(await client.list_drivers()), 2)

        drv_deleted = await client.delete_driver("modbus-line2")
        self.assertTrue(drv_deleted["deleted"])
        self.assertEqual(drv_deleted["id"], "modbus-line2")
        self.assertEqual(len(await client.list_drivers()), 1)

        with self.assertRaises(MimiError):
            await client.delete_driver("nonexistent-driver")

        sync_st = await client.sync_status()
        self.assertEqual(sync_st["instanceId"], "mimi-mock-01")
        self.assertEqual(sync_st["appliedRevisions"]["tags"]["manifestRevision"], "rev-1")

        tag_wr = await client.write_tag("Plant/Paint/Oven/Zone1/SetTemp", 190.0)
        self.assertTrue(tag_wr["ok"])
        self.assertEqual(tag_wr["value"], 190.0)

        preview = await client.preview_derived_tag(
            '{"readings":{"temp":188.4567}}',
            json_path="$.readings.temp",
            round_decimals=2,
            unit="°C",
            alias="炉温",
        )
        self.assertTrue(preview["ok"])
        self.assertEqual(preview["output_value"], 188.46)
        self.assertEqual(preview["unit"], "°C")

        created = await client.declare_memory_tag(
            "Virtual/KPI/Oven/TempDelta",
            data_type="Float64",
            initial_value=0.0,
            unit="°C",
            description="Zone delta",
        )
        self.assertEqual(created["kind"], "memory")

        wr = await client.write_memory_tag("Virtual/KPI/Oven/TempDelta", 6.22)
        self.assertEqual(wr["written"], 1)

        bwr = await client.write_memory_tags_batch(
            [{"path": "Virtual/KPI/Oven/TempDelta", "value": 6.5}]
        )
        self.assertEqual(bwr["written"], 1)

        # Upsert derived tag with json_path + decimal_places alias + bit_index/value_map support
        d1 = await client.upsert_derived_tag(
            "json_temp_2dp",
            "Plant/Paint/Oven/Zone1/SensorJson",
            target_path="Virtual/Paint/Oven/Zone1/ParsedTemp",
            json_path="$.readings.temp",
            decimal_places=2,
            unit="°C",
        )
        self.assertEqual(d1["json_path"], "$.readings.temp")
        self.assertEqual(d1["round_decimals"], 2)

        d2 = await client.upsert_tag_config(
            "mode_label",
            "Plant/Trim/Line1/Conveyor/ModeCode",
            target_path="Virtual/Trim/Line1/Conveyor/ModeLabel",
            value_map={"0": "IDLE", "1": "RUNNING", "2": "FAULT"},
        )
        self.assertEqual(d2["value_map"]["1"], "RUNNING")

        self.assertEqual(len(await client.list_derived_tags()), 2)
        self.assertEqual(len(await client.list_tag_configs()), 2)
        self.assertTrue((await client.delete_derived_tag("json_temp_2dp"))["deleted"])

        with self.assertRaises(MimiError):
            await client.delete_tag_config("nonexistent")

    async def test_runtime_memory_tag_server_push_and_python_derived_transform(self) -> None:
        self.assertTrue(matches_edge("rising", 0, 1))
        self.assertTrue(matches_edge("falling", True, False))
        self.assertFalse(matches_edge("rising", None, 1))

        client = MimiClient(f"http://127.0.0.1:{self._port}")
        runtime = MimiScriptRuntime(client)

        # 1. Server-push derived tag (no Python transform -> pushed to Rust /api/v1/derived-tags)
        json_rule = derived_tag(
            "Plant/Paint/Oven/Zone1/SensorJson",
            "Virtual/Paint/Oven/Zone1/ParsedTemp",
            rule_id="oven_json_temp",
            json_path="$.readings.temp",
            round_decimals=2,
            unit="°C",
        )
        runtime.register(json_rule)

        # 2. Python-side @derived_tag decorator (declares memory tag + binds @on_tag_change)
        @runtime.derived_tag(
            "Plant/Paint/Oven/Zone1/ActTemp",
            "Virtual/Paint/Oven/Zone1/TempKelvin",
            unit="K",
            round_decimals=2,
        )
        async def to_kelvin(ctx: TagContext, event: TagEvent) -> float:
            return float(event.value) + 273.15

        # 3. @memory_tag stacked with @on_tag_change computing Zone1 - Zone2
        @memory_tag("Virtual/Paint/Oven/ZoneDeltaTemp", unit="°C", initial=0.0)
        @on_tag_change("Plant/Paint/Oven/*/ActTemp")
        async def compute_delta(ctx: TagContext, event: TagEvent) -> None:
            vals = await ctx.read_many(
                ["Plant/Paint/Oven/Zone1/ActTemp", "Plant/Paint/Oven/Zone2/ActTemp"]
            )
            z1 = vals["Plant/Paint/Oven/Zone1/ActTemp"]
            z2 = vals["Plant/Paint/Oven/Zone2/ActTemp"]
            await ctx.set_memory("Virtual/Paint/Oven/ZoneDeltaTemp", round(z1 - z2, 2))

        # 4. @memory_tag stacked with @schedule
        ticks: list[int] = []

        @memory_tag("Virtual/KPI/HeartbeatCount", data_type="Int64", initial=0)
        @schedule(interval_seconds=0.04)
        async def hb_tick(ctx: TagContext) -> None:
            ticks.append(len(ticks) + 1)
            await ctx.set_memory("Virtual/KPI/HeartbeatCount", len(ticks))
            if len(ticks) >= 2:
                runtime.stop()

        runtime.register(compute_delta)
        runtime.register(hb_tick)

        # Provision declarations -> verify Rust push + Memory tags created
        await runtime.provision_declarations()
        self.assertIn("oven_json_temp", self.store["derived_tags"])
        self.assertEqual(self.store["derived_tags"]["oven_json_temp"]["json_path"], "$.readings.temp")
        self.assertEqual(self.store["derived_tags"]["oven_json_temp"]["round_decimals"], 2)
        self.assertIn("Virtual/Paint/Oven/Zone1/TempKelvin", self.store["memory_tags"])
        self.assertIn("Virtual/Paint/Oven/ZoneDeltaTemp", self.store["memory_tags"])
        self.assertIn("Virtual/KPI/HeartbeatCount", self.store["memory_tags"])

        # Dispatch simulated delta -> verify Python derived transform + @on_tag_change write via set_memory
        runtime.seed_tag_map(await client.list_tags())
        await runtime.dispatch_delta(make_delta(1, DataType.F64, 185.125, timestamp_ns=1000))

        self.assertEqual(
            self.store["memory_tags"]["Virtual/Paint/Oven/Zone1/TempKelvin"]["value"],
            458.27,
        )
        self.assertEqual(
            self.store["memory_tags"]["Virtual/Paint/Oven/ZoneDeltaTemp"]["value"],
            9.0,
        )

        # Verify scheduled job runs and stops cleanly
        sched_rt = MimiScriptRuntime(client)

        @sched_rt.schedule(interval_seconds=0.03)
        async def fast_job(ctx: TagContext) -> None:
            ticks.append(len(ticks) + 1)
            await ctx.set_memory("Virtual/KPI/HeartbeatCount", len(ticks))
            if len(ticks) >= 2:
                sched_rt.stop()

        await asyncio.wait_for(sched_rt.run(), timeout=2.0)
        self.assertGreaterEqual(len(ticks), 2)

    def test_api_token_and_worker_token_headers(self) -> None:
        c_api = MimiClient("http://127.0.0.1:8091", api_token="secret-api-tok")
        self.assertEqual(c_api._auth_headers(), {"Authorization": "Bearer secret-api-tok"})

        c_worker = MimiClient("http://127.0.0.1:8091", worker_token="worker-hex-tok")
        self.assertEqual(c_worker._auth_headers(), {"X-Worker-Token": "worker-hex-tok"})

        prev = os.environ.get("SUREMIMI_API_TOKEN")
        try:
            os.environ["SUREMIMI_API_TOKEN"] = "env-api-tok"
            c_env = MimiClient("http://127.0.0.1:8091")
            self.assertEqual(c_env._auth_headers(), {"Authorization": "Bearer env-api-tok"})
        finally:
            if prev is None:
                os.environ.pop("SUREMIMI_API_TOKEN", None)
            else:
                os.environ["SUREMIMI_API_TOKEN"] = prev


if __name__ == "__main__":
    unittest.main()
