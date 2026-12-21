"""Self-Contained Local Demo: YAML TCP Bridge <-> Mock Customer MES (with Outage & Replay).

Runs completely standalone without a physical PLC or external database:
    PYTHONPATH=python/sdk python3 examples/tcp-mes-bridge/mock_mes_and_plc_demo.py
"""

from __future__ import annotations

import asyncio
import http.server
import json
import tempfile
import threading
from pathlib import Path
from typing import Any

from suremimi import (
    TcpChannelRunner,
    TelegramMessage,
    encode_handler_reply,
    load_tcp_channels,
)

# Import the helper outbox & HTTP bridge logic from mes_bridge.py
import mes_bridge


class MockMesState:
    online: bool = True
    received_syncs: list[dict[str, Any]] = []
    received_scans: list[dict[str, Any]] = []


class _MockMesHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_POST(self) -> None:
        if not MockMesState.online:
            # Simulate customer MES crashing / refusing traffic
            self.send_response(503)
            self.end_headers()
            self.wfile.write(b'{"error":"MES restarting"}')
            return

        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8"))
        if self.path == "/api/mes/plc/req":
            vin = body.get("body", {}).get("vin", "")
            resp = {
                "rtnCode": "200",
                "skid": body.get("skid", {}),
                "body": {
                    "vin": vin,
                    "orderId": "WO-20261221",
                    "color": "PEARL_W",
                    "model": "EV_SUV_PRO",
                },
            }
        elif self.path == "/api/mes/plc/sync":
            MockMesState.received_syncs.append(body)
            resp = {"rtnCode": "200", "skid": body.get("skid", {}), "body": body.get("body", {})}
        else:
            MockMesState.received_scans.append(body)
            resp = {"rtnCode": "200"}

        raw = json.dumps(resp).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class _DummyCtx:
    """Minimal TagContext stub for running the sample demo without a live SureMimi server."""

    def __init__(self) -> None:
        self.state: dict[str, Any] = {}
        self.tags: dict[str, Any] = {}

    def log(self, message: str, level: str = "INFO") -> None:
        print(f"  [LOG {level}] {message}")

    async def set_memory(self, path: str, value: Any, **_: Any) -> None:
        self.tags[path] = value

    async def set_memory_batch(self, writes: list[dict[str, Any]]) -> None:
        for w in writes:
            self.tags[w["path"]] = w["value"]


def _pad(val: str, width: int, ch: str = "-") -> str:
    return val[:width].ljust(width, ch)


def build_linksynk_req_frame(seq: int, vin: str) -> bytes:
    header = (
        _pad("PLC_PAINT_01", 20)
        + _pad("01IS001", 20)
        + _pad("REQ", 4)
        + f"{seq:04d}"
        + "20261221185500"
    )
    body = (
        _pad("SKID-0088", 10)
        + _pad("BODY", 6)
        + _pad(vin, 20)
        + _pad("", 16)
        + _pad("", 8)
        + _pad("", 20)
    )
    return (header + body).encode("utf-8")


def build_linksynk_sync_frame(seq: int, vin: str) -> bytes:
    header = (
        _pad("PLC_PAINT_01", 20)
        + _pad("01IS001", 20)
        + _pad("SYNC", 4)
        + f"{seq:04d}"
        + "20261221185505"
    )
    body = (
        _pad("SKID-0088", 10)
        + _pad("BODY", 6)
        + _pad(vin, 20)
        + _pad("WO-20261221", 16)
        + _pad("PEARL_W", 8)
        + _pad("OK", 4)
        + _pad("", 16)
    )
    return (header + body).encode("utf-8")


async def run_demo() -> None:
    # 1. Start mock customer MES HTTP API on an ephemeral localhost port
    mes_server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MockMesHandler)
    mes_port = mes_server.server_address[1]
    mes_thread = threading.Thread(target=mes_server.serve_forever, daemon=True)
    mes_thread.start()
    mes_bridge.MES_API_BASE_URL = f"http://127.0.0.1:{mes_port}"

    with tempfile.TemporaryDirectory() as tmp:
        mes_bridge.OFFLINE_DB_PATH = str(Path(tmp) / "outbox.db")
        ctx = _DummyCtx()
        await mes_bridge.init_outbox(ctx)  # type: ignore[arg-type]

        # 2. Load YAML protocol configs (override ports to 0 for ephemeral binding)
        channels = load_tcp_channels(Path(__file__).with_name("tcp_protocols.yaml"))
        ls_cfg = channels["plc_linksynk"]
        ls_cfg.host = "127.0.0.1"
        ls_cfg.port = 0
        sc_cfg = channels["barcode_scanner"]
        sc_cfg.host = "127.0.0.1"
        sc_cfg.port = 0

        async def _on_ls(msg: TelegramMessage) -> bytes | None:
            res = await mes_bridge.handle_plc_linksynk(ctx, msg)  # type: ignore[arg-type]
            return encode_handler_reply(ls_cfg, msg, res)

        async def _on_sc(msg: TelegramMessage) -> bytes | None:
            res = await mes_bridge.handle_barcode_scanner(ctx, msg)  # type: ignore[arg-type]
            return encode_handler_reply(sc_cfg, msg, res)

        ls_runner = TcpChannelRunner(ls_cfg, _on_ls)
        sc_runner = TcpChannelRunner(sc_cfg, _on_sc)
        await ls_runner.start()
        await sc_runner.start()

        try:
            print(f"\n[DEMO] Mock Customer MES HTTP API : http://127.0.0.1:{mes_port}")
            print(f"[DEMO] LinkSynk TCP Server        : 127.0.0.1:{ls_runner.bound_port} (fixed_length=142)")
            print(f"[DEMO] Barcode Scanner TCP Server : 127.0.0.1:{sc_runner.bound_port} (delimiter=CRLF)\n")

            # 3. Simulated PLC sends REQ -> receives 145B RSP- enriched with orderId/color/model from MES
            r_plc, w_plc = await asyncio.open_connection("127.0.0.1", ls_runner.bound_port)
            w_plc.write(build_linksynk_req_frame(1, "LSVAA000001234567"))
            await w_plc.drain()
            rsp_req = await r_plc.readexactly(145)
            print(f"[1] PLC REQ  -> Reply ({len(rsp_req)}B): {rsp_req.decode()}")
            assert rsp_req.startswith(b"200") and b"WO-20261221" in rsp_req and b"EV_SUV_PRO" in rsp_req

            # 4. Simulated Barcode Scanner sends CRLF frame
            r_sc, w_sc = await asyncio.open_connection("127.0.0.1", sc_runner.bound_port)
            w_sc.write(b"ST01,LSVAA000001234567,SKID-0088\r\n")
            await w_sc.drain()
            rsp_sc = await r_sc.readline()
            print(f"[2] Scanner  -> Reply: {rsp_sc.decode().strip()}")
            assert rsp_sc.startswith(b"OK,LSVAA000001234567")

            # 5. Simulate Customer MES Crash/Restart!
            print("\n[3] >>> Simulating Customer MES crash / offline outage...")
            mes_server.shutdown()
            mes_server.server_close()

            # PLC sends SYNC while MES is down -> buffered locally in SQLite outbox!
            w_plc.write(build_linksynk_sync_frame(2, "LSVAA000001234567"))
            await w_plc.drain()
            rsp_sync_offline = await r_plc.readexactly(145)
            print(
                f"[4] PLC SYNC (MES DOWN) -> Reply ({len(rsp_sync_offline)}B): "
                f"code={rsp_sync_offline[:3].decode()}, outbox_depth={ctx.state['outbox'].depth()}"
            )
            assert rsp_sync_offline.startswith(b"200")
            assert ctx.state["outbox"].depth() == 1

            # PLC sends REQ while MES is down -> immediate non-blocking 503 reply!
            w_plc.write(build_linksynk_req_frame(3, "LSVAA000001234568"))
            await w_plc.drain()
            rsp_req_offline = await r_plc.readexactly(145)
            print(f"[5] PLC REQ  (MES DOWN) -> Reply code={rsp_req_offline[:3].decode()} (non-blocking)")
            assert rsp_req_offline.startswith(b"503")

            # 6. Bring Customer MES back online & run outbox replay!
            print("\n[6] >>> Customer MES back online! Replaying local SQLite outbox...")
            mes_server2 = http.server.ThreadingHTTPServer(("127.0.0.1", mes_port), _MockMesHandler)
            threading.Thread(target=mes_server2.serve_forever, daemon=True).start()
            await mes_bridge.replay_offline_outbox(ctx)  # type: ignore[arg-type]
            print(
                f"[7] Replay complete: outbox_depth={ctx.state['outbox'].depth()}, "
                f"mes_received_syncs={len(MockMesState.received_syncs)}"
            )
            assert ctx.state["outbox"].depth() == 0
            assert len(MockMesState.received_syncs) == 1
            mes_server2.shutdown()
            mes_server2.server_close()

            w_plc.close()
            w_sc.close()
            print("\n[DEMO] ALL CHECKS PASSED (Zero external DB, Zero pip deps)!")
        finally:
            await ls_runner.stop()
            await sc_runner.stop()
            await mes_bridge.close_outbox(ctx)  # type: ignore[arg-type]


if __name__ == "__main__":
    asyncio.run(run_demo())
