"""Comprehensive tests for SureMimi YAML-driven multi-framing TCP protocol & script engine."""

from __future__ import annotations

import asyncio
import json
import struct
import sys
import unittest
from pathlib import Path
from typing import Any

SDK_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SDK_ROOT) not in sys.path:
    sys.path.insert(0, str(SDK_ROOT))

from suremimi import (
    FramingConfig,
    MimiClient,
    MimiScriptRuntime,
    TcpChannelConfig,
    TcpChannelRunner,
    TcpFrameReader,
    TelegramMessage,
    TelegramSchema,
    encode_handler_reply,
    interpolate_env_vars,
    load_tcp_channels,
    on_tcp_frame,
    parse_telegram_frame,
    parse_yaml_stdlib,
    parse_yaml_text,
)
from suremimi.worker import HostedScriptInstance


async def _feed_trickle(chunks: list[bytes], framing: FramingConfig) -> list[bytes]:
    reader = asyncio.StreamReader()
    for c in chunks:
        reader.feed_data(c)
    reader.feed_eof()
    fr = TcpFrameReader(reader, framing)
    out: list[bytes] = []
    while True:
        frame = await fr.read_frame()
        if frame is None:
            break
        out.append(frame)
    return out


class TestYamlAndFraming(unittest.IsolatedAsyncioTestCase):
    def test_stdlib_yaml_parser_matches_sample_protocols_yaml(self) -> None:
        sample_yaml = REPO_ROOT / "examples" / "tcp-mes-bridge" / "tcp_protocols.yaml"
        raw = sample_yaml.read_text(encoding="utf-8")
        expanded = interpolate_env_vars(raw, env={"TCP_LINKSYNK_PORT": "19000"})
        stdlib_doc = parse_yaml_stdlib(expanded)
        full_doc = parse_yaml_text(raw, env={"TCP_LINKSYNK_PORT": "19000"})

        self.assertEqual(stdlib_doc, full_doc)
        self.assertEqual(stdlib_doc["channels"]["plc_linksynk"]["port"], "19000")

        channels = load_tcp_channels(sample_yaml, env={"TCP_LINKSYNK_PORT": "19000"})
        self.assertEqual(
            set(channels.keys()),
            {
                "plc_linksynk",
                "barcode_scanner",
                "tightening_open_protocol",
                "custom_json_mes",
                "binary_sensor_socket",
            },
        )
        self.assertEqual(channels["plc_linksynk"].port, 19000)
        self.assertEqual(channels["plc_linksynk"].role, "server")
        self.assertEqual(channels["tightening_open_protocol"].role, "client")

    async def test_all_six_framing_modes_handle_fragmented_and_sticky_packets(self) -> None:
        # 1. fixed_length (fragmented byte-by-byte + sticky 2 frames)
        f_fixed = FramingConfig.from_dict({"mode": "fixed_length", "length": 5})
        got = await _feed_trickle([b"A", b"B", b"CDE12", b"345"], f_fixed)
        self.assertEqual(got, [b"ABCDE", b"12345"])

        # 2. delimiter (\r\n)
        f_delim = FramingConfig.from_dict({"mode": "delimiter", "delimiter": "\\r\\n"})
        got = await _feed_trickle([b"ST01,VIN1\r", b"\nST02,VIN2\r\n"], f_delim)
        self.assertEqual(got, [b"ST01,VIN1", b"ST02,VIN2"])

        # 3. stx_etx with noise prefix & 1-byte checksum
        f_stx = FramingConfig.from_dict(
            {"mode": "stx_etx", "start_hex": "02", "end_hex": "03", "checksum_bytes": 1}
        )
        got = await _feed_trickle([b"GARBAGE\x02WT=12.5", b"\x03X\x02WT=13.0\x03Y"], f_stx)
        self.assertEqual(got, [b"WT=12.5", b"WT=13.0"])

        # 4a. length_prefixed (binary 2-byte big-endian)
        f_lp_bin = FramingConfig.from_dict(
            {"mode": "length_prefixed", "length_size": 2, "byte_order": "big"}
        )
        p1 = b'{"a":1}'
        p2 = b'{"b":22}'
        wire = struct.pack(">H", len(p1)) + p1 + struct.pack(">H", len(p2)) + p2
        got = await _feed_trickle([wire[:3], wire[3:10], wire[10:]], f_lp_bin)
        self.assertEqual(got, [p1, p2])

        # 4b. length_prefixed (ASCII decimal 4-byte Open-Protocol style with length_includes_header + NUL trailer)
        f_lp_ascii = FramingConfig.from_dict(
            {
                "mode": "length_prefixed",
                "length_size": 4,
                "length_format": "ascii_decimal",
                "length_includes_header": True,
                "trailer_bytes": 1,
            }
        )
        msg_body = b"0001001         "  # 16 bytes -> total with 4B length = 20
        got = await _feed_trickle([b"0020" + msg_body + b"\x00"], f_lp_ascii)
        self.assertEqual(got, [msg_body])

        # 5. header_body (6-byte header where bytes[4:6] = u16be body_len)
        f_hb = FramingConfig.from_dict(
            {
                "mode": "header_body",
                "header_length": 6,
                "length_offset": 4,
                "length_size": 2,
                "byte_order": "big",
            }
        )
        body = struct.pack(">HfB", 7, 185.5, 1)
        pkt = struct.pack(">HHH", 0xAA55, 1, len(body)) + body
        got = await _feed_trickle([pkt[:4], pkt[4:]], f_hb)
        self.assertEqual(got, [pkt])

        # 6. raw_chunk
        f_raw = FramingConfig.from_dict({"mode": "raw_chunk"})
        got = await _feed_trickle([b"RAW_HELLO"], f_raw)
        self.assertEqual(got, [b"RAW_HELLO"])

    def test_all_five_parsers_and_symmetric_reply_builders(self) -> None:
        sample_yaml = REPO_ROOT / "examples" / "tcp-mes-bridge" / "tcp_protocols.yaml"
        channels = load_tcp_channels(sample_yaml)

        # 1. fixed_fields with nested groups + variants + auto-copy reply
        ls_cfg = channels["plc_linksynk"]
        req_raw = (
            "PLC1".ljust(20, "-")
            + "01IS001".ljust(20, "-")
            + "REQ-"
            + "0042"
            + "20261221190000"
            + "SK88".ljust(10, "-")
            + "BODY".ljust(6, "-")
            + "LSVAA123456789012".ljust(20, "-")
            + "-" * 44
        ).encode("utf-8")
        msg = parse_telegram_frame(ls_cfg, req_raw)
        self.assertEqual(msg.variant, "REQ")
        self.assertEqual(msg["plcName"], "PLC1")
        self.assertEqual(msg["seqNr"], 42)
        self.assertEqual(msg.get("skid.skidNo"), "SK88")
        self.assertEqual(msg.get("body.vin"), "LSVAA123456789012")

        reply_wire = msg.build_reply(
            {
                "rtnCode": "200",
                "telegramType": "RSP-",
                "body": {"orderId": "WO-999", "color": "BLUE", "model": "SUV"},
            }
        )
        self.assertEqual(len(reply_wire), 145)
        self.assertTrue(reply_wire.startswith(b"200PLC1----------------01IS001-------------RSP-0042"))
        self.assertIn(b"SK88------", reply_wire)
        self.assertIn(b"WO-999----------", reply_wire)

        # 2. fixed_fields binary struct (header_body)
        bin_cfg = channels["binary_sensor_socket"]
        bin_body = struct.pack(">HfB", 12, 192.25, 1)
        bin_pkt = struct.pack(">HHH", 0xCAFE, 1, len(bin_body)) + bin_body
        bin_msg = parse_telegram_frame(bin_cfg, bin_pkt)
        self.assertEqual(bin_msg.variant, "1")
        self.assertEqual(bin_msg["magic"], 0xCAFE)
        self.assertEqual(bin_msg["stationId"], 12)
        self.assertAlmostEqual(bin_msg["temperatureC"], 192.25, places=3)
        self.assertEqual(bin_msg["okFlag"], 1)

        # 3. fixed_fields Open Protocol with float scale
        op_cfg = channels["tightening_open_protocol"]
        op_raw = (
            "0060" + "0061" + "001" + " " * 9
            + "VIN-987654321".ljust(25)
            + "005"
            + "1"
            + "003450"  # 34.50 Nm
            + "01235"   # 123.5 deg
        ).encode("ascii")
        op_msg = parse_telegram_frame(op_cfg, op_raw)
        self.assertEqual(op_msg.variant, "0061")
        self.assertEqual(op_msg["vin"], "VIN-987654321")
        self.assertEqual(op_msg["pset"], 5)
        self.assertIs(op_msg["ok"], True)
        self.assertAlmostEqual(op_msg["torqueNm"], 34.50, places=2)
        self.assertAlmostEqual(op_msg["angleDeg"], 123.5, places=1)

        # 4. delimited_fields (positional + key=value)
        sc_cfg = channels["barcode_scanner"]
        sc_msg = parse_telegram_frame(sc_cfg, b"ST02, VIN-ABC , SK09")
        self.assertEqual(sc_msg.fields, {"station": "ST02", "vin": "VIN-ABC", "skidNo": "SK09"})
        sc_reply = sc_msg.build_reply({"status": "OK", "message": "DONE"})
        self.assertEqual(sc_reply, b"OK,VIN-ABC,DONE\r\n")

        kv_schema = TelegramSchema.from_dict(
            {
                "mode": "delimited_fields",
                "separator": ";",
                "key_value_sep": "=",
                "fields": [
                    {"name": "id", "type": "int"},
                    {"name": "wt", "type": "float"},
                    {"name": "ok", "type": "bool"},
                ],
            }
        )
        kv_fields, _, _ = kv_schema.parse(b"id=7;wt=45.6;ok=Y")
        self.assertEqual(kv_fields, {"id": 7, "wt": 45.6, "ok": True})

        # 5. regex parser
        rx_schema = TelegramSchema.from_dict(
            {
                "mode": "regex",
                "pattern": r"^SCAN:(?P<station>[A-Z0-9]+):(?P<seq>\d+):(?P<vin>[A-Z0-9]+)$",
                "types": {"seq": "int"},
            }
        )
        rx_fields, _, _ = rx_schema.parse(b"SCAN:ST09:15:LSV001")
        self.assertEqual(rx_fields, {"station": "ST09", "seq": 15, "vin": "LSV001"})

        # 6. json parser + length_prefixed outbound wrapping
        js_cfg = channels["custom_json_mes"]
        js_msg = parse_telegram_frame(js_cfg, b'{"type":"PASS","vin":"V1","ok":true}')
        self.assertEqual(js_msg.variant, "PASS")
        js_reply = js_msg.build_reply({"ack": True, "vin": "V1"})
        declared_len = struct.unpack(">I", js_reply[:4])[0]
        self.assertEqual(declared_len, len(js_reply) - 4)
        self.assertEqual(json.loads(js_reply[4:].decode()), {"ack": True, "vin": "V1"})


class _FakeMimiClient(MimiClient):
    """In-memory stub client for testing HostedScriptInstance TCP lifecycle without a server."""

    def __init__(self) -> None:
        super().__init__("http://127.0.0.1:1")
        self.declared: list[str] = []
        self.memory_writes: list[tuple[str, Any]] = []

    async def declare_memory_tag(self, path: str, **kwargs: Any) -> dict[str, Any]:
        self.declared.append(path)
        return {"path": path, "value": kwargs.get("initial_value")}

    async def write_memory_tag(self, path: str, value: Any, **kwargs: Any) -> dict[str, Any]:
        self.memory_writes.append((path, value))
        return {"path": path, "value": value}


class TestTcpRunnerAndWorkerE2E(unittest.IsolatedAsyncioTestCase):
    async def test_client_role_handshake_receive_and_active_tcp_send(self) -> None:
        received_from_client: list[bytes] = []
        server_got_active_send = asyncio.Event()

        async def _mock_device(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            # Expect connect_payload handshake
            hs = await reader.readuntil(b"\x00")
            received_from_client.append(hs)
            # Push a device result frame back to SureMimi client
            writer.write(b'{"type":"RESULT","torque":42.5}\n')
            await writer.drain()
            # Expect active outbound command sent via ctx.tcp_send(...)
            cmd = await reader.readline()
            received_from_client.append(cmd)
            server_got_active_send.set()
            writer.close()
            await writer.wait_closed()

        srv = await asyncio.start_server(_mock_device, "127.0.0.1", 0)
        port = srv.sockets[0].getsockname()[1]

        client_got_msg = asyncio.Event()
        seen_torque: list[float] = []

        cfg = TcpChannelConfig.from_dict(
            "mock_tool",
            {
                "role": "client",
                "host": "127.0.0.1",
                "port": port,
                "connect_payload": "HELLO_TOOL\\0",
                "framing": {"mode": "delimiter", "delimiter": "\\n"},
                "parser": {"mode": "json", "dispatch_field": "type"},
                "response": {"mode": "json"},
            },
        )

        async def _on_frame(msg: TelegramMessage) -> bytes | None:
            seen_torque.append(float(msg["torque"]))
            client_got_msg.set()
            return None

        runner = TcpChannelRunner(cfg, _on_frame)
        await runner.start()
        try:
            await asyncio.wait_for(client_got_msg.wait(), timeout=2.0)
            self.assertEqual(seen_torque, [42.5])
            sent = await runner.send({"cmd": "UNLOCK"})
            self.assertEqual(sent, 1)
            await asyncio.wait_for(server_got_active_send.wait(), timeout=2.0)
            self.assertEqual(received_from_client[0], b"HELLO_TOOL\x00")
            self.assertEqual(json.loads(received_from_client[1].decode()), {"cmd": "UNLOCK"})
        finally:
            await runner.stop()
            srv.close()
            await srv.wait_closed()

    async def test_hosted_worker_script_tcp_server_telemetry_and_same_port_hot_reload(self) -> None:
        fake_client = _FakeMimiClient()
        telemetry_events: list[dict[str, Any]] = []
        logs: list[tuple[str, str, str]] = []

        def _make_code(port: int, tag_prefix: str) -> str:
            return f'''
from suremimi import on_tcp_frame

CFG = r"""
channels:
  scanner:
    role: server
    host: "127.0.0.1"
    port: {port}
    status_tag: "Edge/Scanner/Online"
    framing:
      mode: delimiter
      delimiter: "\\r\\n"
    parser:
      mode: delimited_fields
      separator: ","
      fields:
        - {{ name: station, type: str }}
        - {{ name: vin, type: str }}
    response:
      mode: delimited_fields
      separator: ","
      fields:
        - {{ name: tag, type: str }}
        - {{ name: vin, type: str, copy_from: vin }}
"""

@on_tcp_frame(CFG, channel="scanner")
async def on_scan(ctx, msg):
    await ctx.set_memory("Edge/Scanner/LastVin", msg["vin"])
    return {{"tag": "{tag_prefix}"}}
'''

        # Version 1: bind ephemeral port 0
        inst1 = HostedScriptInstance(
            script_id="tcp_bridge",
            name="TCP Bridge",
            code=_make_code(0, "V1"),
            version=1,
            timeout_ms=3000,
            mode="coalesce",
            client=fake_client,
            shared_values={},
            emit_log=lambda sid, lvl, msg: logs.append((sid, lvl, msg)),
            emit_telemetry=lambda payload: telemetry_events.append(payload),
        )
        artifacts1 = await inst1.load_and_start(provision=True)
        self.assertIn("Edge/Scanner/Online", artifacts1.declared_memory_tags)
        self.assertIn("on_tcp_frame(scanner server", artifacts1.trigger_summary)

        bound_port = inst1._tcp_runners["scanner"].bound_port
        self.assertGreater(bound_port, 0)

        # Exchange frame with Version 1
        r1, w1 = await asyncio.open_connection("127.0.0.1", bound_port)
        w1.write(b"ST01,VIN-111\r\n")
        await w1.drain()
        rsp1 = await asyncio.wait_for(r1.readline(), timeout=2.0)
        self.assertEqual(rsp1, b"V1,VIN-111\r\n", f"unexpected reply, logs={logs}")
        self.assertEqual(inst1.runs, 1)
        self.assertEqual(inst1.errors, 0)
        w1.close()
        await w1.wait_closed()

        # Hot-reload: stop Version 1 -> immediately rebind EXACT SAME port in Version 2!
        await inst1.stop()
        inst2 = HostedScriptInstance(
            script_id="tcp_bridge",
            name="TCP Bridge",
            code=_make_code(bound_port, "V2"),
            version=2,
            timeout_ms=3000,
            mode="coalesce",
            client=fake_client,
            shared_values={},
            emit_log=lambda sid, lvl, msg: logs.append((sid, lvl, msg)),
            emit_telemetry=lambda payload: telemetry_events.append(payload),
        )
        await inst2.load_and_start(provision=True)
        try:
            r2, w2 = await asyncio.open_connection("127.0.0.1", bound_port)
            w2.write(b"ST01,VIN-222\r\n")
            await w2.drain()
            rsp2 = await asyncio.wait_for(r2.readline(), timeout=2.0)
            self.assertEqual(rsp2, b"V2,VIN-222\r\n", f"unexpected reply, logs={logs}")
            self.assertEqual(inst2.runs, 1)
            w2.close()
            await w2.wait_closed()
        finally:
            await inst2.stop()

    def test_compile_pure_on_tcp_frame_without_status_tag_or_memory_tags(self) -> None:
        from suremimi.worker import compile_script_artifacts

        code = '''
from suremimi import on_tcp_frame

@on_tcp_frame(channel="raw_tcp", role="server", host="127.0.0.1", port=0, framing={"mode": "fixed_length", "length": 16})
async def handle_raw(ctx, msg):
    return msg.raw
'''
        artifacts = compile_script_artifacts("pure_tcp_only", code)
        self.assertEqual(len(artifacts.tcp_bindings), 1)
        self.assertEqual(artifacts.tcp_bindings[0].config.name, "raw_tcp")
        self.assertIn("on_tcp_frame(raw_tcp server", artifacts.trigger_summary)


if __name__ == "__main__":
    unittest.main()
