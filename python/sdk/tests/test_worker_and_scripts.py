"""Unit tests for the SureMimi Managed Python Sidecar Worker, decorators, backpressure,
dry-run sandboxing, fault isolation, loop suppression, and script management client APIs."""

from __future__ import annotations

import asyncio
import http.server
import json
import sys
import threading
import unittest
from pathlib import Path
from typing import Any

SDK_ROOT = Path(__file__).resolve().parents[1]
if str(SDK_ROOT) not in sys.path:
    sys.path.insert(0, str(SDK_ROOT))

from suremimi import (
    DataType,
    MimiClient,
    MimiScriptRuntime,
    TagContext,
    TagEvent,
    derived_tag,
    is_good_quality,
    make_delta,
    on_shutdown,
    on_startup,
    on_tag_change,
)
from suremimi.worker import (
    DryRunTagContext,
    HostedScriptInstance,
    SidecarWorkerHost,
    execute_dry_run,
)


class _RecordingMockClient:
    """In-memory async fake MimiClient recording all REST calls without any network I/O."""

    def __init__(self) -> None:
        self.declared_memory: list[dict[str, Any]] = []
        self.memory_writes: list[dict[str, Any]] = []
        self.plc_writes: list[dict[str, Any]] = []
        self.derived_rules: list[dict[str, Any]] = []
        self.history_queries: list[dict[str, Any]] = []
        self.tags: dict[str, Any] = {}

    async def declare_memory_tag(self, path: str, **kwargs: Any) -> dict[str, Any]:
        rec = {"path": path, **kwargs}
        self.declared_memory.append(rec)
        if path not in self.tags:
            self.tags[path] = kwargs.get("initial_value", 0.0)
        return {"tag_id": 100 + len(self.declared_memory), "path": path, "value": self.tags[path]}

    async def upsert_derived_tag(self, rule_id: str, source_path: str, **kwargs: Any) -> dict[str, Any]:
        rec = {"id": rule_id, "source_path": source_path, **kwargs}
        self.derived_rules.append(rec)
        return rec

    async def write_memory_tag(
        self,
        path: str,
        value: Any,
        quality: str | int = "Good",
        *,
        timestamp_ns: int | None = None,
        origin: str | None = None,
        trigger_depth: int = 0,
    ) -> dict[str, Any]:
        rec = {
            "path": path,
            "value": value,
            "quality": quality,
            "origin": origin,
            "trigger_depth": trigger_depth,
        }
        self.memory_writes.append(rec)
        self.tags[path] = value
        return {"written": 1, "cov_emitted": 1, "results": [rec]}

    async def write_memory_tags_batch(
        self,
        writes: Any,
        *,
        origin: str | None = None,
        trigger_depth: int = 0,
    ) -> dict[str, Any]:
        for w in writes:
            item = dict(w)
            item.setdefault("origin", origin)
            item.setdefault("trigger_depth", trigger_depth)
            self.memory_writes.append(item)
            self.tags[item["path"]] = item["value"]
        return {"written": len(writes), "cov_emitted": len(writes)}

    async def write_tag(
        self,
        path: str,
        value: Any,
        quality: str | int | None = None,
        *,
        timestamp_ns: int | None = None,
        origin: str | None = None,
        trigger_depth: int = 0,
    ) -> dict[str, Any]:
        rec = {
            "path": path,
            "value": value,
            "quality": quality,
            "origin": origin,
            "trigger_depth": trigger_depth,
        }
        self.plc_writes.append(rec)
        self.tags[path] = value
        return {"ok": True, "path": path, "value": value}

    async def read_tags(self, paths: Any) -> list[dict[str, Any]]:
        out = []
        for p in paths:
            if p in self.tags:
                out.append({"path": p, "vtq": {"value": self.tags[p]}})
        return out

    async def query_history(
        self,
        path: str,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int = 500,
    ) -> dict[str, Any]:
        self.history_queries.append(
            {"path": path, "from_ms": from_ms, "to_ms": to_ms, "limit": limit}
        )
        return {
            "tagPath": path,
            "tagId": 1,
            "count": 2,
            "points": [
                {"timestampMs": 1000, "value": 180.0, "quality": "Good"},
                {"timestampMs": 2000, "value": 185.0, "quality": "Good"},
            ],
        }


class RuntimeDecoratorAndQualityTests(unittest.IsolatedAsyncioTestCase):
    def test_is_good_quality_supports_16bit_and_8bit(self) -> None:
        self.assertTrue(is_good_quality(0xC000))
        self.assertTrue(is_good_quality(0xC001))
        self.assertTrue(is_good_quality(192))
        self.assertFalse(is_good_quality(0))
        self.assertFalse(is_good_quality(0x0001))
        self.assertFalse(is_good_quality(0x4000))
        self.assertFalse(is_good_quality(64))

    async def test_multi_source_derived_tag_and_quality_filtering(self) -> None:
        mock = _RecordingMockClient()
        runtime = MimiScriptRuntime(mock)  # type: ignore[arg-type]

        @runtime.derived_tag(
            sources=["Plant/Oven/Temp", "Plant/Oven/SetPoint"],
            target="Virtual/Oven/DeltaT",
            round_decimals=2,
        )
        async def delta_t(ctx: TagContext, ev: TagEvent) -> float | None:
            temp = await ctx.read("Plant/Oven/Temp")
            sp = await ctx.read("Plant/Oven/SetPoint")
            if temp is None or sp is None:
                return None
            return float(temp) - float(sp)

        good_seen: list[Any] = []
        any_seen: list[Any] = []

        @runtime.on_tag_change(["Plant/Oven/Temp", "Plant/Oven/SetPoint"], quality="good_only")
        async def only_good(ctx: TagContext, ev: TagEvent) -> None:
            good_seen.append((ev.path, ev.value, ev.quality))

        @runtime.on_tag_change("Plant/Oven/Temp", quality="any")
        async def accept_any(ctx: TagContext, ev: TagEvent) -> None:
            any_seen.append((ev.path, ev.value, ev.quality))

        await runtime.provision_declarations()
        self.assertEqual(mock.declared_memory[0]["path"], "Virtual/Oven/DeltaT")

        runtime.seed_tag_map(
            [
                {"tag_id": 1, "path": "Plant/Oven/Temp", "value": 180.0},
                {"tag_id": 2, "path": "Plant/Oven/SetPoint", "value": 185.0},
            ]
        )

        # Trigger on SetPoint change -> DeltaT = 180 - 182.5 = -2.5
        await runtime.dispatch_delta(make_delta(2, DataType.F64, 182.5, quality=0xC000))
        self.assertEqual(mock.memory_writes[-1]["path"], "Virtual/Oven/DeltaT")
        self.assertEqual(mock.memory_writes[-1]["value"], -2.5)

        # Trigger on Temp change -> DeltaT = 190.126 - 182.5 = 7.63
        await runtime.dispatch_delta(make_delta(1, DataType.F64, 190.126, quality=0xC000))
        self.assertEqual(mock.memory_writes[-1]["value"], 7.63)

        # Bad quality delta -> skipped by quality="good_only", accepted by quality="any"
        good_before = len(good_seen)
        any_before = len(any_seen)
        await runtime.dispatch_delta(make_delta(1, DataType.F64, 999.0, quality=0x0001))
        self.assertEqual(len(good_seen), good_before)
        self.assertEqual(len(any_seen), any_before + 1)

    async def test_ctx_write_plc_state_and_query_history(self) -> None:
        mock = _RecordingMockClient()
        runtime = MimiScriptRuntime(mock)  # type: ignore[arg-type]

        @runtime.on_tag_change("Plant/Oven/Temp")
        async def control_plc(ctx: TagContext, ev: TagEvent) -> None:
            ctx.state["count"] = ctx.state.get("count", 0) + 1
            hist = await ctx.query_history("Plant/Oven/Temp", limit=10)
            ctx.state["last_hist_count"] = hist["count"]
            if ev.value > 200.0:
                await ctx.write_plc("Plant/PLC/AlarmCoil", True)

        runtime.seed_tag_map([{"tag_id": 1, "path": "Plant/Oven/Temp", "value": 180.0}])
        await runtime.dispatch_delta(make_delta(1, DataType.F64, 190.0))
        await runtime.dispatch_delta(make_delta(1, DataType.F64, 215.0))

        self.assertEqual(runtime.context.state["count"], 2)
        self.assertEqual(runtime.context.state["last_hist_count"], 2)
        self.assertEqual(len(mock.history_queries), 2)
        self.assertEqual(len(mock.plc_writes), 1)
        self.assertEqual(mock.plc_writes[0]["path"], "Plant/PLC/AlarmCoil")
        self.assertEqual(mock.plc_writes[0]["value"], True)


class WorkerBackpressureDryRunAndIsolationTests(unittest.IsolatedAsyncioTestCase):
    async def test_coalesce_vs_queue_backpressure(self) -> None:
        mock = _RecordingMockClient()
        logs_coalesce: list[tuple[str, str, str]] = []
        logs_queue: list[tuple[str, str, str]] = []

        # 1. Coalesce mode: rapid burst of 20 values while handler sleeps 40ms
        coalesce_code = """
import asyncio
from suremimi import on_tag_change

@on_tag_change("Plant/Burst/Val", mode="coalesce")
async def on_burst(ctx, ev):
    ctx.state.setdefault("seen", []).append(ev.value)
    await asyncio.sleep(0.04)
"""
        inst_c = HostedScriptInstance(
            script_id="coalesce_test",
            name="Coalesce",
            code=coalesce_code,
            version=1,
            timeout_ms=2000,
            mode="coalesce",
            client=mock,  # type: ignore[arg-type]
            shared_values={},
            emit_log=lambda sid, lvl, msg: logs_coalesce.append((sid, lvl, msg)),
            emit_telemetry=lambda _: None,
        )
        await inst_c.load_and_start(provision=False)
        for i in range(1, 21):
            inst_c.dispatch_event(
                TagEvent(tag_id=1, path="Plant/Burst/Val", value=i, previous_value=i - 1, timestamp_ns=i, quality=0xC000),
                incoming_depth=0,
            )
            await asyncio.sleep(0)  # yield so first event starts running
        await inst_c.wait_idle(timeout=3.0)
        seen_c = inst_c.script_state["seen"]
        self.assertEqual(seen_c[0], 1)
        self.assertEqual(seen_c[-1], 20)
        self.assertLessEqual(len(seen_c), 3, f"expected coalescing, got {seen_c}")
        self.assertEqual(inst_c.queue_dropped, 0)
        await inst_c.stop()

        # 2. Queue mode with maxsize=3: burst 8 events -> drops overflow & increments queue_dropped
        queue_code = """
import asyncio
from suremimi import on_tag_change

@on_tag_change("Plant/Burst/Val", mode="queue")
async def on_burst(ctx, ev):
    ctx.state.setdefault("seen", []).append(ev.value)
    await asyncio.sleep(0.03)
"""
        inst_q = HostedScriptInstance(
            script_id="queue_test",
            name="Queue",
            code=queue_code,
            version=1,
            timeout_ms=2000,
            mode="queue",
            client=mock,  # type: ignore[arg-type]
            shared_values={},
            emit_log=lambda sid, lvl, msg: logs_queue.append((sid, lvl, msg)),
            emit_telemetry=lambda _: None,
            queue_maxsize=3,
        )
        await inst_q.load_and_start(provision=False)
        for i in range(1, 9):
            inst_q.dispatch_event(
                TagEvent(tag_id=1, path="Plant/Burst/Val", value=i, previous_value=i - 1, timestamp_ns=i, quality=0xC000),
                incoming_depth=0,
            )
        await inst_q.wait_idle(timeout=3.0)
        seen_q = inst_q.script_state["seen"]
        # First 3 queued before consumer ran (or 1 active + 3 queued = 4 max), rest dropped
        self.assertGreaterEqual(inst_q.queue_dropped, 4)
        self.assertEqual(seen_q, list(range(1, len(seen_q) + 1)), "queue must preserve FIFO order")
        self.assertTrue(any(lvl == "WARN" and "queue full" in msg for _, lvl, msg in logs_queue))
        await inst_q.stop()

    async def test_dry_run_zero_side_effects_captures_writes_logs_and_print(self) -> None:
        mock = _RecordingMockClient()
        code = """
from suremimi import derived_tag, on_tag_change

@derived_tag(sources=["Plant/Oven/Temp", "Plant/Oven/SetPoint"], target="Virtual/Oven/DeltaT")
async def calc_delta(ctx, ev):
    t = await ctx.read("Plant/Oven/Temp")
    sp = await ctx.read("Plant/Oven/SetPoint")
    delta = round(float(t) - float(sp), 2)
    print(f"printed delta={delta}")
    ctx.log(f"logged delta={delta}", level="INFO")
    return delta

@on_tag_change("Plant/Oven/Temp")
async def alarm_check(ctx, ev):
    if ev.value > 190.0:
        await ctx.write_plc("Plant/PLC/AlarmCoil", True)
"""
        result = await execute_dry_run(
            script_id="dry_test",
            code=code,
            tag_path="Plant/Oven/Temp",
            value=196.5,
            previous_value=184.0,
            quality=192,
            mock_tags={"Plant/Oven/SetPoint": 185.0},
            timeout_ms=2000,
            live_mirror={"Plant/Other/Val": 42},
            client=mock,  # type: ignore[arg-type]
        )
        self.assertTrue(result["ok"], f"unexpected dry-run error: {result['error']}")
        self.assertEqual(result["script_id"], "dry_test")
        self.assertEqual(result["source"], "python-worker")
        self.assertEqual(result["handlers_invoked"], 2)
        self.assertEqual(result["memory_writes"][0]["path"], "Virtual/Oven/DeltaT")
        self.assertEqual(result["memory_writes"][0]["value"], 11.5)
        self.assertEqual(result["plc_writes"][0]["path"], "Plant/PLC/AlarmCoil")
        self.assertEqual(result["plc_writes"][0]["value"], True)
        self.assertIn("printed delta=11.5", result["logs"])
        self.assertIn("[INFO] logged delta=11.5", result["logs"])

        # Zero side effects on mock server!
        self.assertEqual(mock.declared_memory, [])
        self.assertEqual(mock.memory_writes, [])
        self.assertEqual(mock.plc_writes, [])

        # Timeout test in dry-run
        slow_code = """
import asyncio
from suremimi import on_tag_change

@on_tag_change("Plant/Oven/Temp")
async def slow(ctx, ev):
    await asyncio.sleep(5.0)
"""
        timed_out = await execute_dry_run(
            script_id="_scratch",
            code=slow_code,
            tag_path="Plant/Oven/Temp",
            value=10.0,
            timeout_ms=80,
        )
        self.assertFalse(timed_out["ok"])
        self.assertIn("timed out", timed_out["error"] or "")

    async def test_fault_isolation_timeout_lifecycle_and_origin_loop_suppression(self) -> None:
        mock = _RecordingMockClient()
        host = SidecarWorkerHost(
            http_base_url="http://127.0.0.1:1",
            ws_url="ws://127.0.0.1:1/ws/v1/worker",
            worker_token="test-token",
        )
        host.client = mock  # type: ignore[arg-type]
        host._id_to_path[1] = "Plant/Sensor/X"
        host._id_to_path[2] = "Virtual/SelfLoop/Out"

        emitted_logs: list[tuple[str, str, str]] = []
        emitted_telemetry: list[dict[str, Any]] = []

        buggy_code = """
from suremimi import on_tag_change

@on_tag_change("Plant/Sensor/X")
async def boom(ctx, ev):
    if ev.value == 0:
        _ = 1 / 0
    ctx.state["ok_runs"] = ctx.state.get("ok_runs", 0) + 1
"""
        timeout_code = """
import asyncio
from suremimi import on_tag_change

@on_tag_change("Plant/Sensor/X")
async def stall(ctx, ev):
    await asyncio.sleep(2.0)
"""
        healthy_code = """
from suremimi import on_tag_change, on_startup, on_shutdown

@on_startup
async def init_script(ctx):
    ctx.state["started"] = True

@on_shutdown
async def cleanup_script(ctx):
    ctx.state["stopped"] = True

@on_tag_change(["Plant/Sensor/X", "Virtual/SelfLoop/Out"])
async def healthy(ctx, ev):
    ctx.state["seen"] = ctx.state.get("seen", []) + [ev.value]
    if ev.path == "Plant/Sensor/X":
        await ctx.set_memory("Virtual/SelfLoop/Out", ev.value * 10)
"""

        buggy = HostedScriptInstance(
            script_id="buggy",
            name="Buggy",
            code=buggy_code,
            version=1,
            timeout_ms=1000,
            mode="coalesce",
            client=mock,  # type: ignore[arg-type]
            shared_values=host._values,
            emit_log=lambda s, l, m: emitted_logs.append((s, l, m)),
            emit_telemetry=lambda p: emitted_telemetry.append(p),
        )
        slow = HostedScriptInstance(
            script_id="slow",
            name="Slow",
            code=timeout_code,
            version=1,
            timeout_ms=80,
            mode="coalesce",
            client=mock,  # type: ignore[arg-type]
            shared_values=host._values,
            emit_log=lambda s, l, m: emitted_logs.append((s, l, m)),
            emit_telemetry=lambda p: emitted_telemetry.append(p),
        )
        healthy = HostedScriptInstance(
            script_id="healthy",
            name="Healthy",
            code=healthy_code,
            version=1,
            timeout_ms=1000,
            mode="coalesce",
            client=mock,  # type: ignore[arg-type]
            shared_values=host._values,
            emit_log=lambda s, l, m: emitted_logs.append((s, l, m)),
            emit_telemetry=lambda p: emitted_telemetry.append(p),
        )

        await buggy.load_and_start(provision=False)
        await slow.load_and_start(provision=False)
        await healthy.load_and_start(provision=False)
        self.assertTrue(healthy.script_state.get("started"))

        host._scripts = {"buggy": buggy, "slow": slow, "healthy": healthy}

        # Dispatch X = 0 -> buggy raises ZeroDivisionError, slow times out, healthy succeeds!
        host.handle_deltas([make_delta(1, DataType.I64, 0, timestamp_ns=1000)])
        await buggy.wait_idle()
        await slow.wait_idle()
        await healthy.wait_idle()

        self.assertEqual(buggy.state, "faulted")
        self.assertEqual(buggy.errors, 1)
        self.assertTrue(any(s == "buggy" and "ZeroDivisionError" in m for s, _, m in emitted_logs))

        self.assertEqual(slow.state, "faulted")
        self.assertEqual(slow.errors, 1)
        self.assertTrue(any(s == "slow" and "timed out" in m for s, _, m in emitted_logs))

        self.assertEqual(healthy.state, "running")
        self.assertEqual(healthy.errors, 0)
        self.assertEqual(healthy.script_state["seen"], [0])
        self.assertEqual(mock.memory_writes[-1]["origin"], "script:healthy")
        self.assertEqual(mock.memory_writes[-1]["trigger_depth"], 1)

        # Self-retrigger suppression: simulate Rust sending tag_origin + delta for healthy's own write
        host.record_tag_origin(
            tag_id=2,
            path="Virtual/SelfLoop/Out",
            origin="script:healthy",
            trigger_depth=1,
            timestamp_ns=2000,
        )
        host.handle_deltas([make_delta(2, DataType.I64, 0, timestamp_ns=2000)])
        await healthy.wait_idle()
        # healthy must NOT have retriggered on its own write!
        self.assertEqual(healthy.script_state["seen"], [0])

        # Buggy recovers back to `running` on next clean value (X = 5)
        host.handle_deltas([make_delta(1, DataType.I64, 5, timestamp_ns=3000)])
        await buggy.wait_idle()
        await healthy.wait_idle()
        self.assertEqual(buggy.state, "running")
        self.assertEqual(buggy.script_state["ok_runs"], 1)
        self.assertEqual(healthy.script_state["seen"], [0, 5])

        await host.stop_all_scripts()
        self.assertTrue(healthy.script_state.get("stopped"))


class ClientScriptApiTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.calls: list[tuple[str, str, Any]] = []
        calls = self.calls

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: object) -> None:
                return

            def _send(self, code: int, obj: object) -> None:
                raw = json.dumps(obj).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def _read(self) -> Any:
                n = int(self.headers.get("Content-Length", "0"))
                return json.loads(self.rfile.read(n).decode("utf-8")) if n > 0 else None

            def do_GET(self) -> None:
                calls.append(("GET", self.path, None))
                if self.path == "/api/v1/scripts":
                    self._send(200, {"worker": {"state": "connected", "connected": True}, "scripts": []})
                elif self.path == "/api/v1/scripts/worker/status":
                    self._send(200, {"state": "connected", "connected": True, "pid": 42})
                elif self.path == "/api/v1/scripts/s1":
                    self._send(200, {"id": "s1", "name": "S1", "state": "running"})
                elif self.path.startswith("/api/v1/scripts/s1/logs"):
                    self._send(200, {"script_id": "s1", "logs": []})
                else:
                    self._send(404, {"error": "not found"})

            def do_POST(self) -> None:
                body = self._read()
                calls.append(("POST", self.path, body))
                if self.path == "/api/v1/scripts":
                    self._send(200, {"id": body.get("id", "s1"), "name": body["name"], "state": "running"})
                elif self.path == "/api/v1/scripts/worker/restart":
                    self._send(200, {"state": "restarting", "connected": False})
                elif self.path in ("/api/v1/scripts/s1/enable", "/api/v1/scripts/s1/disable"):
                    self._send(200, {"id": "s1", "enabled": self.path.endswith("enable")})
                elif self.path in ("/api/v1/scripts/dry-run", "/api/v1/scripts/s1/dry-run"):
                    self._send(200, {"ok": True, "script_id": "s1", "handlers_invoked": 1, "memory_writes": [], "plc_writes": [], "logs": [], "error": None, "source": "python-worker"})
                elif self.path in ("/api/v1/tags/write", "/api/v1/memory-tags/write"):
                    self._send(200, {"ok": True})
                else:
                    self._send(404, {"error": "not found"})

            def do_DELETE(self) -> None:
                calls.append(("DELETE", self.path, None))
                self._send(200, {"deleted": True, "id": "s1"})

        self._srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._port = self._srv.server_address[1]
        self._t = threading.Thread(target=self._srv.serve_forever, daemon=True)
        self._t.start()

    def tearDown(self) -> None:
        self._srv.shutdown()
        self._srv.server_close()

    async def test_all_script_client_methods_and_origin_kwargs(self) -> None:
        client = MimiClient(f"http://127.0.0.1:{self._port}")
        self.assertTrue((await client.list_scripts())["worker"]["connected"])
        self.assertEqual((await client.worker_status())["pid"], 42)
        self.assertEqual((await client.restart_worker())["state"], "restarting")
        self.assertEqual((await client.upsert_script("S1", "pass", id="s1"))["id"], "s1")
        self.assertEqual((await client.get_script("s1"))["state"], "running")
        self.assertTrue((await client.enable_script("s1"))["enabled"])
        self.assertFalse((await client.disable_script("s1"))["enabled"])
        self.assertTrue((await client.dry_run_script("s1", tag_path="A", value=1))["ok"])
        self.assertTrue((await client.dry_run_script(None, tag_path="A", value=1, code="pass"))["ok"])
        self.assertEqual((await client.get_script_logs("s1", limit=50))["script_id"], "s1")
        self.assertTrue((await client.delete_script("s1"))["deleted"])

        await client.write_tag("Plant/X", 1, origin="script:s1", trigger_depth=2)
        await client.write_memory_tag("Virtual/Y", 2, origin="script:s1", trigger_depth=2)
        await client.write_memory_tags_batch([{"path": "Virtual/Z", "value": 3}], origin="script:s1", trigger_depth=3)

        write_payloads = [body for m, p, body in self.calls if m == "POST" and p.endswith("/write")]
        self.assertEqual(write_payloads[0]["origin"], "script:s1")
        self.assertEqual(write_payloads[0]["trigger_depth"], 2)
        self.assertEqual(write_payloads[1]["origin"], "script:s1")
        self.assertEqual(write_payloads[1]["trigger_depth"], 2)
        self.assertEqual(write_payloads[2]["writes"][0]["origin"], "script:s1")
        self.assertEqual(write_payloads[2]["writes"][0]["trigger_depth"], 3)


if __name__ == "__main__":
    unittest.main()
