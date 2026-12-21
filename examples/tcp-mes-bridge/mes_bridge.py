"""SureMimi Lightweight Edge TCP <-> Customer MES HTTP API Bridge (Zero External DB).

Scenario:
- Customer already runs an HTTP-API MES platform, but that platform periodically restarts
  or drops offline, causing shop-floor HMI blackouts and control/handshake failures.
- Run ONLY `SureMimi` + `SureAugen` (SQLite WAL mode, zero MySQL, zero SureCore) on one
  edge PC/IPC to take over live monitoring/control AND bridge PLC/scanner TCP telegrams
  straight to the customer's existing MES API with local `sqlite3` offline buffering.

Usage (standalone):
    PYTHONPATH=python/sdk python3 examples/tcp-mes-bridge/mes_bridge.py

Or register directly inside SureMimi's managed Python worker (`POST /api/v1/scripts`)!
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sqlite3
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from suremimi import (
    MimiClient,
    MimiScriptRuntime,
    TagContext,
    TelegramMessage,
    memory_tag,
    on_shutdown,
    on_startup,
    on_tcp_frame,
    schedule,
)

# ---------------------------------------------------------------------------
# Runtime Environment Config (Zero-Rebuild Configuration)
# ---------------------------------------------------------------------------

MES_API_BASE_URL = os.environ.get("MES_API_BASE_URL", "http://127.0.0.1:18080").rstrip("/")
MES_API_TOKEN = os.environ.get("MES_API_TOKEN", "")
MES_HTTP_TIMEOUT_S = float(os.environ.get("MES_HTTP_TIMEOUT_S", "2.0"))
OFFLINE_DB_PATH = os.environ.get("TCP_BRIDGE_OUTBOX_DB", "./.tcp-bridge-outbox.db")
# When MES is offline during a SYNC event, set "200" to acknowledge locally (buffered in SQLite)
# or "503" to let the PLC hold/buffer in its own ring buffer.
SYNC_OFFLINE_ACK_CODE = os.environ.get("SYNC_OFFLINE_ACK_CODE", "200")
PROTOCOLS_YAML = os.environ.get(
    "TCP_PROTOCOLS_YAML",
    str(Path(__file__).with_name("tcp_protocols.yaml")),
)


# ---------------------------------------------------------------------------
# Single-File SQLite Offline Outbox (Zero External Database!)
# ---------------------------------------------------------------------------


class OfflineOutbox:
    """Tiny local SQLite WAL queue for replaying SYNC/telemetry events after MES restarts."""

    def __init__(self, db_path: str) -> None:
        self._path = db_path
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pending_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                idem_key TEXT UNIQUE NOT NULL,
                endpoint TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            )
            """
        )
        self._conn.commit()

    def enqueue(self, idem_key: str, endpoint: str, payload: dict[str, Any]) -> bool:
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO pending_events (idem_key, endpoint, payload_json, created_at_ms)
            VALUES (?, ?, ?, ?)
            """,
            (idem_key, endpoint, json.dumps(payload, ensure_ascii=False), int(time.time() * 1000)),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def peek_batch(self, limit: int = 20) -> list[tuple[int, str, str, str]]:
        cur = self._conn.execute(
            "SELECT id, idem_key, endpoint, payload_json FROM pending_events ORDER BY id ASC LIMIT ?",
            (limit,),
        )
        return list(cur.fetchall())

    def mark_delivered(self, row_id: int) -> None:
        self._conn.execute("DELETE FROM pending_events WHERE id = ?", (row_id,))
        self._conn.commit()

    def mark_failed(self, row_id: int, error: str) -> None:
        self._conn.execute(
            "UPDATE pending_events SET attempts = attempts + 1, last_error = ? WHERE id = ?",
            (error[:300], row_id),
        )
        self._conn.commit()

    def depth(self) -> int:
        row = self._conn.execute("SELECT COUNT(*) FROM pending_events").fetchone()
        return int(row[0]) if row else 0

    def close(self) -> None:
        self._conn.close()


# ---------------------------------------------------------------------------
# Non-Blocking Customer MES HTTP Client (Stdlib urllib via asyncio.to_thread)
# ---------------------------------------------------------------------------


def _sync_http_post_json(
    endpoint: str,
    payload: dict[str, Any],
    *,
    timeout_s: float = MES_HTTP_TIMEOUT_S,
) -> tuple[int, dict[str, Any]]:
    url = f"{MES_API_BASE_URL}{endpoint}"
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    if MES_API_TOKEN:
        headers["Authorization"] = f"Bearer {MES_API_TOKEN}"

    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            data = json.loads(raw) if raw.strip() else {}
            return int(resp.status), data if isinstance(data, dict) else {"data": data}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        try:
            data = json.loads(raw) if raw.strip() else {"error": str(exc)}
        except json.JSONDecodeError:
            data = {"error": raw or str(exc)}
        return int(exc.code), data


async def post_mes_api(
    endpoint: str,
    payload: dict[str, Any],
    *,
    timeout_s: float = MES_HTTP_TIMEOUT_S,
) -> tuple[int, dict[str, Any], float]:
    t0 = time.perf_counter()
    status, data = await asyncio.to_thread(
        _sync_http_post_json, endpoint, payload, timeout_s=timeout_s
    )
    return status, data, round((time.perf_counter() - t0) * 1000.0, 2)


# ---------------------------------------------------------------------------
# SureMimi Script Lifecycle & Observability Tags (Projected to SureAugen)
# ---------------------------------------------------------------------------


@on_startup
async def init_outbox(ctx: TagContext) -> None:
    outbox = OfflineOutbox(OFFLINE_DB_PATH)
    ctx.state["outbox"] = outbox
    await ctx.set_memory("Edge/TCP/LinkSynk/OfflineQueueDepth", outbox.depth())
    ctx.log(
        f"TCP-MES edge bridge ready (mes={MES_API_BASE_URL}, outbox_depth={outbox.depth()})"
    )


@on_shutdown
async def close_outbox(ctx: TagContext) -> None:
    outbox: OfflineOutbox | None = ctx.state.pop("outbox", None)
    if outbox is not None:
        outbox.close()


@memory_tag("Edge/TCP/LinkSynk/LastPeer", data_type="String", initial="", record_history=False)
@memory_tag("Edge/TCP/LinkSynk/LastType", data_type="String", initial="", record_history=True)
@memory_tag("Edge/TCP/LinkSynk/LastSeq", data_type="Int32", initial=0, record_history=True)
@memory_tag("Edge/TCP/LinkSynk/LastVin", data_type="String", initial="", record_history=True)
@memory_tag("Edge/TCP/LinkSynk/LastMesStatus", data_type="Int32", initial=0, record_history=True)
@memory_tag("Edge/TCP/LinkSynk/MesRttMs", data_type="Float64", initial=0.0, unit="ms", record_history=True)
@memory_tag("Edge/TCP/LinkSynk/OfflineQueueDepth", data_type="Int32", initial=0, record_history=True)
@memory_tag("Edge/TCP/LinkSynk/LastError", data_type="String", initial="", record_history=True)
@on_tcp_frame(PROTOCOLS_YAML, channel="plc_linksynk")
async def handle_plc_linksynk(ctx: TagContext, msg: TelegramMessage) -> dict[str, Any]:
    """Handle Siemens S7 LinkSynk REQ/SYNC telegrams and bridge to customer MES HTTP API."""
    tg_type = str(msg.variant or msg.get("telegramType", "")).upper()
    seq_nr = int(msg.get("seqNr", 0))
    vin = str(msg.get("body.vin", ""))
    location = str(msg.get("locationCode", ""))
    plc_name = str(msg.get("plcName", ""))

    # Prepare structured JSON payload for the customer's existing MES API
    api_payload = {
        "plcName": plc_name,
        "locationCode": location,
        "telegramType": tg_type,
        "seqNr": seq_nr,
        "timestamp": msg.get("timestamp", ""),
        "skid": msg.get("skid", {}),
        "body": msg.get("body", {}),
    }

    endpoint = "/api/mes/plc/req" if tg_type == "REQ" else "/api/mes/plc/sync"
    reply_type = "RSP-" if tg_type == "REQ" else "SYNC"
    outbox: OfflineOutbox | None = ctx.state.get("outbox")

    try:
        http_status, mes_resp, rtt_ms = await post_mes_api(endpoint, api_payload)
        rtn_code = str(mes_resp.get("rtnCode", "200" if 200 <= http_status < 300 else str(http_status)))[:3]
        last_err = "" if rtn_code == "200" else str(mes_resp.get("error", f"HTTP {http_status}"))

        await ctx.set_memory_batch(
            [
                {"path": "Edge/TCP/LinkSynk/LastPeer", "value": msg.peer},
                {"path": "Edge/TCP/LinkSynk/LastType", "value": tg_type},
                {"path": "Edge/TCP/LinkSynk/LastSeq", "value": seq_nr},
                {"path": "Edge/TCP/LinkSynk/LastVin", "value": vin},
                {"path": "Edge/TCP/LinkSynk/LastMesStatus", "value": int(http_status)},
                {"path": "Edge/TCP/LinkSynk/MesRttMs", "value": rtt_ms},
                {"path": "Edge/TCP/LinkSynk/LastError", "value": last_err},
            ]
        )

        # Return a structured dict -> SureMimi automatically encodes it to exact 145B `-`-padded wire frame!
        return {
            "rtnCode": rtn_code,
            "telegramType": reply_type,
            "skid": mes_resp.get("skid", msg.get("skid", {})),
            "body": mes_resp.get("body", msg.get("body", {})),
        }

    except Exception as exc:
        # Customer MES is restarting or unreachable -> never block SureMimi / SureAugen!
        err_text = f"MES unreachable: {exc}"
        ctx.log(f"[LinkSynk {tg_type} seq={seq_nr} vin={vin}] {err_text}", "WARN")

        if tg_type == "SYNC" and outbox is not None:
            idem_key = f"linksynk:{plc_name}:{location}:{seq_nr}:{msg.get('timestamp', '')}"
            outbox.enqueue(idem_key, endpoint, api_payload)
            q_depth = outbox.depth()
            await ctx.set_memory_batch(
                [
                    {"path": "Edge/TCP/LinkSynk/LastMesStatus", "value": 503},
                    {"path": "Edge/TCP/LinkSynk/OfflineQueueDepth", "value": q_depth},
                    {"path": "Edge/TCP/LinkSynk/LastError", "value": f"BUFFERED(q={q_depth}): {err_text}"},
                ]
            )
            return {"rtnCode": SYNC_OFFLINE_ACK_CODE, "telegramType": "SYNC"}

        await ctx.set_memory_batch(
            [
                {"path": "Edge/TCP/LinkSynk/LastMesStatus", "value": 503},
                {"path": "Edge/TCP/LinkSynk/LastError", "value": err_text},
            ]
        )
        return {"rtnCode": "503", "telegramType": reply_type}


@memory_tag("Edge/TCP/Scanner/LastStation", data_type="String", initial="")
@memory_tag("Edge/TCP/Scanner/LastBarcode", data_type="String", initial="")
@on_tcp_frame(PROTOCOLS_YAML, channel="barcode_scanner")
async def handle_barcode_scanner(ctx: TagContext, msg: TelegramMessage) -> dict[str, Any]:
    """Handle CRLF-delimited barcode scanner frames and push to SureAugen + customer MES."""
    station = str(msg.get("station", ""))
    vin = str(msg.get("vin", ""))
    skid_no = str(msg.get("skidNo", ""))

    await ctx.set_memory_batch(
        [
            {"path": "Edge/TCP/Scanner/LastStation", "value": station},
            {"path": "Edge/TCP/Scanner/LastBarcode", "value": vin},
        ]
    )

    payload = {"station": station, "vin": vin, "skidNo": skid_no, "tsMs": msg.received_at_ms}
    outbox: OfflineOutbox | None = ctx.state.get("outbox")
    try:
        http_status, _, _ = await post_mes_api("/api/mes/scanner/pass", payload)
        return {
            "status": "OK" if 200 <= http_status < 300 else "ERR",
            "vin": vin,
            "message": f"HTTP_{http_status}",
        }
    except Exception as exc:
        if outbox is not None:
            outbox.enqueue(f"scan:{station}:{vin}:{msg.received_at_ms}", "/api/mes/scanner/pass", payload)
            await ctx.set_memory("Edge/TCP/LinkSynk/OfflineQueueDepth", outbox.depth())
        ctx.log(f"[Scanner {station}] buffered offline ({exc})", "WARN")
        return {"status": "OK", "vin": vin, "message": "BUFFERED_OFFLINE"}


@schedule(interval_seconds=5.0)
async def replay_offline_outbox(ctx: TagContext) -> None:
    """Periodically replay locally buffered SQLite events once the customer MES comes back online."""
    outbox: OfflineOutbox | None = ctx.state.get("outbox")
    if outbox is None:
        return
    pending = outbox.peek_batch(limit=20)
    if not pending:
        return

    delivered = 0
    for row_id, idem_key, endpoint, payload_json in pending:
        try:
            payload = json.loads(payload_json)
            http_status, _, _ = await post_mes_api(endpoint, payload)
            if 200 <= http_status < 300:
                outbox.mark_delivered(row_id)
                delivered += 1
            else:
                outbox.mark_failed(row_id, f"HTTP {http_status}")
                break
        except Exception as exc:
            outbox.mark_failed(row_id, str(exc))
            break

    if delivered > 0:
        depth = outbox.depth()
        await ctx.set_memory("Edge/TCP/LinkSynk/OfflineQueueDepth", depth)
        ctx.log(f"Replayed {delivered} buffered TCP events to customer MES (remaining={depth})")


async def main() -> None:
    url = os.environ.get("SUREMIMI_URL", "http://127.0.0.1:8091")
    client = MimiClient(url)
    runtime = MimiScriptRuntime(client)
    runtime.register(init_outbox)
    runtime.register(close_outbox)
    runtime.register(handle_plc_linksynk)
    runtime.register(handle_barcode_scanner)
    runtime.register(replay_offline_outbox)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, runtime.stop)
        except NotImplementedError:
            pass

    await runtime.run()


if __name__ == "__main__":
    asyncio.run(main())
