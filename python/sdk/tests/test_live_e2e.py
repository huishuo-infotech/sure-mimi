"""Live End-to-End tests driving the real compiled `suremimi serve` Rust daemon."""

from __future__ import annotations

import asyncio
import json
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SDK_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SDK_ROOT) not in sys.path:
    sys.path.insert(0, str(SDK_ROOT))

from suremimi import (
    MimiClient,
    MimiScriptRuntime,
    TagContext,
    TagEvent,
    derived_tag,
    memory_tag,
    on_tag_change,
    schedule,
)

SUREMIMI_BIN = REPO_ROOT / "target" / "debug" / "suremimi"
LIVE_PORT = 18091
LIVE_URL = f"http://127.0.0.1:{LIVE_PORT}"


async def _wait_for_health(client: MimiClient, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        try:
            res = await client.health()
            if res.get("status") == "ok":
                return res
        except Exception as err:
            last_err = err
        await asyncio.sleep(0.1)
    raise RuntimeError(f"suremimi serve did not become healthy in {timeout}s: {last_err}")


async def _wait_tag_predicate(
    client: MimiClient,
    path: str,
    predicate,
    timeout: float = 5.0,
):
    deadline = time.monotonic() + timeout
    last_val = None
    while time.monotonic() < deadline:
        snaps = await client.read_tags([path])
        if snaps and isinstance(snaps[0].get("vtq"), dict):
            val = snaps[0]["vtq"].get("value")
            last_val = val
            if predicate(val):
                return val
        await asyncio.sleep(0.08)
    raise AssertionError(f"tag `{path}` did not satisfy predicate within {timeout}s (last={last_val!r})")


@unittest.skipUnless(
    SUREMIMI_BIN.exists(),
    f"build Rust binary first (`cargo build -p suremimi-cli`): missing {SUREMIMI_BIN}",
)
class LiveSureMimiE2ETests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._wal_dir = tempfile.mkdtemp(prefix="suremimi-live-e2e-wal-")
        self._proc = subprocess.Popen(
            [
                str(SUREMIMI_BIN),
                "serve",
                "--bind",
                f"127.0.0.1:{LIVE_PORT}",
                "--instance-id",
                "mimi-e2e-01",
                "--display-name",
                "SureMimi E2E 测试节点",
                "--site",
                "Plant-E2E",
                "--workshop",
                "Paint-Line1",
                "--sim-interval-ms",
                "150",
                "--wal-dir",
                self._wal_dir,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self.client = MimiClient(LIVE_URL)
        await _wait_for_health(self.client)

    async def asyncTearDown(self) -> None:
        if self._proc.poll() is None:
            self._proc.terminate()
            try:
                self._proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._proc.kill()
                self._proc.wait(timeout=5)
        if self._proc.stdout:
            self._proc.stdout.close()
        if self._proc.stderr:
            self._proc.stderr.close()
        shutil.rmtree(self._wal_dir, ignore_errors=True)

    async def test_live_json_extract_rounding_bit_valuemap_and_python_runtime(self) -> None:
        health = await self.client.health()
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["driver_count"], 1)
        self.assertTrue(health["historian"]["enabled"])

        # 1. Declare a String Memory Tag holding raw JSON payload, then attach a Rust-native
        #    derived rule with json_path="$.readings.temp" + round_decimals=2 -> 188.46!
        await self.client.declare_memory_tag(
            "Virtual/E2E/OvenRawJson",
            data_type="String",
            initial_value=json.dumps({"device": "OVEN1", "readings": {"temp": 180.001, "ok": True}}),
            description="Raw JSON sensor feed",
        )
        await self.client.upsert_derived_tag(
            "e2e_json_temp_2dp",
            "Virtual/E2E/OvenRawJson",
            target_path="Virtual/E2E/OvenParsedTemp",
            json_path="$.readings.temp",
            round_decimals=2,
            unit="°C",
        )
        await self.client.write_memory_tag(
            "Virtual/E2E/OvenRawJson",
            json.dumps({"device": "OVEN1", "readings": {"temp": 188.4567, "ok": True}}),
        )
        parsed_val = await _wait_tag_predicate(
            self.client,
            "Virtual/E2E/OvenParsedTemp",
            lambda v: v == 188.46,
        )
        self.assertEqual(parsed_val, 188.46)

        # 2. Drive MimiScriptRuntime with Rust-pushed derived rules + Python @memory_tag/@on_tag_change/@schedule
        runtime = MimiScriptRuntime(self.client)

        # 2a. Round live simulated PLC Float64 tag to 1 decimal place
        runtime.derived_tag(
            "Plant/Paint/Oven/Zone1/ActTemp",
            "Virtual/E2E/OvenZ1Rounded1dp",
            rule_id="e2e_oven_1dp",
            round_decimals=1,
            unit="°C",
        )

        # 2b. Live simulated JSON tag extraction + rounding
        runtime.derived_tag(
            "Plant/Paint/Oven/Zone1/SensorJson",
            "Virtual/E2E/SimJsonTemp2dp",
            rule_id="e2e_sim_json_2dp",
            json_path="$.readings.temp",
            round_decimals=2,
            unit="°C",
        )

        # 2c. Live PLC StatusWord bit extraction (bit 1 = running) & ModeCode value_map
        runtime.derived_tag(
            "Plant/Trim/Line1/Conveyor/StatusWord",
            "Virtual/E2E/ConveyorRunningBit",
            rule_id="e2e_conv_run_bit",
            bit_index=1,
        )
        runtime.derived_tag(
            "Plant/Trim/Line1/Conveyor/ModeCode",
            "Virtual/E2E/ConveyorModeLabel",
            rule_id="e2e_conv_mode_label",
            value_map={"0": "IDLE", "1": "RUNNING", "2": "FAULT"},
        )

        # 2d. Python-side @derived_tag transform (Oven Zone1 °C -> Kelvin)
        @runtime.derived_tag(
            "Plant/Paint/Oven/Zone1/ActTemp",
            "Virtual/E2E/OvenZ1Kelvin",
            unit="K",
            round_decimals=2,
        )
        async def oven_to_kelvin(ctx: TagContext, ev: TagEvent) -> float:
            return float(ev.value) + 273.15

        # 2e. Python @memory_tag + @on_tag_change writing multi-tag KPI via set_memory()
        delta_writes: list[float] = []

        @memory_tag(
            "Virtual/E2E/OvenZoneDelta",
            data_type="Float64",
            initial=0.0,
            unit="°C",
            description="Zone1 - Zone2 delta",
        )
        @on_tag_change("Plant/Paint/Oven/*/ActTemp")
        async def on_oven_temp(ctx: TagContext, ev: TagEvent) -> None:
            vals = await ctx.read_many(
                [
                    "Plant/Paint/Oven/Zone1/ActTemp",
                    "Plant/Paint/Oven/Zone2/ActTemp",
                ]
            )
            z1 = vals.get("Plant/Paint/Oven/Zone1/ActTemp")
            z2 = vals.get("Plant/Paint/Oven/Zone2/ActTemp")
            if isinstance(z1, (int, float)) and isinstance(z2, (int, float)):
                d = round(float(z1) - float(z2), 2)
                await ctx.set_memory("Virtual/E2E/OvenZoneDelta", d)
                delta_writes.append(d)

        # 2f. Scheduled KPI memory point
        kpi_ticks: list[float] = []

        @memory_tag("Virtual/E2E/AvgDriveCurrent", unit="A", initial=0.0)
        @schedule(interval_seconds=0.2)
        async def avg_drive_current(ctx: TagContext) -> None:
            snap = await ctx.read_many(
                [f"Plant/Trim/Line1/SEW3P_{i:02}/ActCurrent" for i in range(4)]
            )
            nums = [float(v) for v in snap.values() if isinstance(v, (int, float))]
            if nums:
                avg = round(sum(nums) / len(nums), 2)
                await ctx.set_memory("Virtual/E2E/AvgDriveCurrent", avg)
                kpi_ticks.append(avg)
                if len(delta_writes) >= 2 and len(kpi_ticks) >= 2:
                    runtime.stop()

        runtime.register(on_oven_temp)
        runtime.register(avg_drive_current)

        # Run live against the real Rust Binary WS stream until both handlers fire >= 2 times
        await asyncio.wait_for(runtime.run(), timeout=8.0)

        self.assertGreaterEqual(len(delta_writes), 2)
        self.assertGreaterEqual(len(kpi_ticks), 2)

        # Verify all Rust-native derived tags & Python memory tags on the live server!
        rounded_1dp = await _wait_tag_predicate(
            self.client,
            "Virtual/E2E/OvenZ1Rounded1dp",
            lambda v: isinstance(v, (int, float)) and round(float(v), 1) == float(v) and v > 150.0,
        )
        self.assertAlmostEqual(rounded_1dp, round(rounded_1dp, 1), places=6)

        sim_json_temp = await _wait_tag_predicate(
            self.client,
            "Virtual/E2E/SimJsonTemp2dp",
            lambda v: isinstance(v, (int, float)) and v > 150.0,
        )
        self.assertAlmostEqual(sim_json_temp, round(sim_json_temp, 2), places=6)

        run_bit = await _wait_tag_predicate(
            self.client,
            "Virtual/E2E/ConveyorRunningBit",
            lambda v: v is True,
        )
        self.assertTrue(run_bit)

        mode_label = await _wait_tag_predicate(
            self.client,
            "Virtual/E2E/ConveyorModeLabel",
            lambda v: v == "RUNNING",
        )
        self.assertEqual(mode_label, "RUNNING")

        kelvin = await _wait_tag_predicate(
            self.client,
            "Virtual/E2E/OvenZ1Kelvin",
            lambda v: isinstance(v, (int, float)) and v > 420.0,
        )
        self.assertGreater(kelvin, 420.0)

        delta_snap = await self.client.read_tags(["Virtual/E2E/OvenZoneDelta"])
        self.assertEqual(delta_snap[0]["vtq"]["value"], delta_writes[-1])

        avg_snap = await self.client.read_tags(["Virtual/E2E/AvgDriveCurrent"])
        self.assertEqual(avg_snap[0]["vtq"]["value"], kpi_ticks[-1])
        self.assertGreater(kpi_ticks[-1], 5.0)

        # Verify metrics & historian recorded live traffic
        metrics = await self.client.metrics()
        self.assertGreaterEqual(metrics["memory_tags"], 4)
        self.assertGreaterEqual(metrics["derived_tags"], 5)
        self.assertGreaterEqual(metrics["secondary_config_rules"], 5)
        self.assertGreater(metrics["total_cov"], 20)

        hist = await self.client.historian_stats()
        self.assertTrue(hist["enabled"])
        self.assertGreater(hist["points_ingested"], 0)

    async def test_single_ws_stream_deltas_receives_device_memory_and_derived_tags(self) -> None:
        # 1. Verify GET /api/v1/instance reports the configured multi-Mimi node identity
        inst = await self.client.instance_info()
        self.assertEqual(inst["instance_id"], "mimi-e2e-01")
        self.assertEqual(inst["display_name"], "SureMimi E2E 测试节点")
        self.assertEqual(inst["role"], "SURE_MIMI")
        self.assertEqual(inst["site"], "Plant-E2E")
        self.assertEqual(inst["workshop"], "Paint-Line1")
        self.assertEqual(inst["ws_endpoint"], "/ws/v1/tags")
        self.assertEqual(inst["tags_endpoint"], "/api/v1/tags")
        self.assertGreater(inst["device_tag_count"], 10)

        # 2. Verify POST /api/v1/derived-tags/preview dry-run endpoint against real Rust server
        preview_json = await self.client.preview_derived_tag(
            json.dumps({"readings": {"temp": 188.4567}}),
            json_path="$.readings.temp",
            round_decimals=2,
            unit="°C",
            alias="炉温2位小数",
        )
        self.assertTrue(preview_json["ok"])
        self.assertEqual(preview_json["output_value"], 188.46)
        self.assertEqual(len(preview_json["stages"]), 2)

        preview_expr = await self.client.preview_derived_tag(
            100.0,
            expression="x * 1.8 + 32.0",
            round_decimals=1,
            unit="°F",
        )
        self.assertTrue(preview_expr["ok"])
        self.assertEqual(preview_expr["output_value"], 212.0)

        device_path = "Plant/Paint/Oven/Zone1/ActTemp"
        memory_path = "Virtual/Unified/KpiValue"
        derived_path = "Virtual/Unified/SensorTemp2dp"

        device_snap = await self.client.read_tags([device_path])
        self.assertEqual(len(device_snap), 1)
        device_tag_id = int(device_snap[0]["tag_id"])

        # 3. Open ONE stream_deltas([device_path, memory_path, derived_path]) over /ws/v1/tags
        #    BEFORE memory_path and derived_path even exist (proving late-binding + single endpoint!)
        device_ready = asyncio.Event()
        all_three_ready = asyncio.Event()
        seen_by_id: dict[int, list[object]] = {}
        tag_ids: dict[str, int] = {"device": device_tag_id}

        async def consume_single_ws() -> None:
            async for batch in self.client.stream_deltas([device_path, memory_path, derived_path]):
                for d in batch:
                    seen_by_id.setdefault(d.tag_id, []).append(d.value)
                    if d.tag_id == device_tag_id:
                        device_ready.set()
                mem_id = tag_ids.get("memory")
                der_id = tag_ids.get("derived")
                if (
                    device_tag_id in seen_by_id
                    and mem_id is not None
                    and 77.88 in seen_by_id.get(mem_id, [])
                    and der_id is not None
                    and len(seen_by_id.get(der_id, [])) >= 1
                ):
                    all_three_ready.set()
                    return

        consumer = asyncio.create_task(consume_single_ws())
        try:
            # Wait for the live device delta to confirm the single WS connection & subscription are active
            await asyncio.wait_for(device_ready.wait(), timeout=5.0)

            # 4. Dynamically create memory tag & derived tag WHILE the single WS stays connected
            mem_res = await self.client.declare_memory_tag(
                memory_path,
                data_type="Float64",
                initial_value=10.5,
                alias="统一测试KPI",
                unit="kWh",
                description="Live single-WS E2E memory tag",
            )
            tag_ids["memory"] = int(mem_res["tag_id"])

            der_res = await self.client.upsert_derived_tag(
                "unified_e2e_sensor_2dp",
                "Plant/Paint/Oven/Zone1/SensorJson",
                target_path=derived_path,
                alias="统一测试JSON炉温",
                unit="°C",
                json_path="$.readings.temp",
                round_decimals=2,
            )
            tag_ids["derived"] = int(der_res["target_tag_id"])

            # Write memory tag -> emits live binary delta on the same WS socket
            await self.client.write_memory_tag(memory_path, 77.88)

            # Wait until ALL 3 kinds (`device`, `memory`, `derived`) have been received on the single WS!
            await asyncio.wait_for(all_three_ready.wait(), timeout=5.0)
        finally:
            if not consumer.done():
                consumer.cancel()
            try:
                await consumer
            except asyncio.CancelledError:
                pass

        self.assertGreaterEqual(len(seen_by_id[tag_ids["device"]]), 1)
        self.assertIn(77.88, seen_by_id[tag_ids["memory"]])
        derived_vals = [v for v in seen_by_id[tag_ids["derived"]] if isinstance(v, (int, float))]
        self.assertGreaterEqual(len(derived_vals), 1)
        self.assertAlmostEqual(derived_vals[-1], round(derived_vals[-1], 2), places=6)

        # 5. Verify GET /api/v1/tags & POST /api/v1/tags/read expose all 3 kinds uniformly with instance_id
        listed = await self.client.list_tags(limit=200)
        by_path = {t["path"]: t for t in listed}
        self.assertEqual(by_path[device_path]["kind"], "device")
        self.assertEqual(by_path[device_path]["instance_id"], "mimi-e2e-01")
        self.assertEqual(by_path[memory_path]["kind"], "memory")
        self.assertEqual(by_path[memory_path]["instance_id"], "mimi-e2e-01")
        self.assertEqual(by_path[memory_path]["alias"], "统一测试KPI")
        self.assertEqual(by_path[memory_path]["unit"], "kWh")
        self.assertEqual(by_path[derived_path]["kind"], "derived")
        self.assertEqual(by_path[derived_path]["instance_id"], "mimi-e2e-01")
        self.assertEqual(by_path[derived_path]["alias"], "统一测试JSON炉温")
        self.assertEqual(by_path[derived_path]["unit"], "°C")

        snaps = await self.client.read_tags([device_path, memory_path, derived_path])
        self.assertEqual([s["kind"] for s in snaps], ["device", "memory", "derived"])
        self.assertTrue(all(s["instance_id"] == "mimi-e2e-01" for s in snaps))
        self.assertEqual(snaps[1]["vtq"]["value"], 77.88)

        # 6. Verify updated tag counts on GET /api/v1/instance
        inst_after = await self.client.instance_info()
        self.assertEqual(inst_after["memory_tag_count"], 1)
        self.assertEqual(inst_after["derived_tag_count"], 1)

        # 7. Verify live /api/v1/drivers, /api/v1/tags/write, /api/v1/historian/query, /api/v1/sync/status
        drivers = await self.client.list_drivers()
        self.assertEqual(len(drivers), 1)
        self.assertEqual(drivers[0]["id"], "builtin-sim")
        self.assertTrue(drivers[0]["connected"])
        self.assertGreater(drivers[0]["polls"], 0)

        wr_res = await self.client.write_tag("Plant/Paint/Oven/Zone1/SetTemp", 192.5)
        self.assertTrue(wr_res["ok"])
        self.assertEqual(wr_res["value"], 192.5)

        await asyncio.sleep(0.35)
        hist_q = await self.client.query_history("Plant/Paint/Oven/Zone1/ActTemp", limit=50)
        self.assertEqual(hist_q["tagPath"], "Plant/Paint/Oven/Zone1/ActTemp")
        self.assertGreaterEqual(hist_q["count"], 1)

        sync_st = await self.client.sync_status()
        self.assertEqual(sync_st["instanceId"], "mimi-e2e-01")
        self.assertIsInstance(sync_st["appliedRevisions"], dict)

    async def test_hot_deploy_and_delete_modbus_driver_via_sdk(self) -> None:
        reg_state = {"val": 1985}

        async def handle_modbus(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                while True:
                    mbap = await reader.readexactly(7)
                    tx_id, _proto, length, unit_id = struct.unpack(">HHHB", mbap)
                    if length < 2:
                        break
                    pdu = await reader.readexactly(length - 1)
                    fc = pdu[0]
                    if fc == 0x03:
                        qty = struct.unpack(">H", pdu[3:5])[0]
                        payload = b"".join(struct.pack(">H", reg_state["val"]) for _ in range(qty))
                        resp_pdu = bytes([0x03, len(payload)]) + payload
                    else:
                        resp_pdu = bytes([fc | 0x80, 0x01])
                    frame = struct.pack(">HHHB", tx_id, 0, 1 + len(resp_pdu), unit_id) + resp_pdu
                    writer.write(frame)
                    await writer.drain()
            except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
                pass
            finally:
                writer.close()

        modbus_server = await asyncio.start_server(handle_modbus, "127.0.0.1", 0)
        modbus_port = modbus_server.sockets[0].getsockname()[1]
        tag_path = "Plant/E2E/HotModbus/PowerW"

        try:
            created = await self.client.upsert_driver(
                {
                    "id": "e2e-hot-modbus",
                    "name": "E2E Hot Modbus Meter",
                    "protocol": "modbus_tcp",
                    "endpoint": f"modbus://127.0.0.1:{modbus_port}",
                    "poll_interval_ms": 50,
                    "enabled": True,
                    "params": {"unit_id": 1},
                    "tags": [
                        {
                            "path": tag_path,
                            "address": "hr:100:u16",
                            "data_type": "Float64",
                            "unit": "W",
                            "writable": False,
                            "history_enabled": True,
                        }
                    ],
                }
            )
            self.assertEqual(created["id"], "e2e-hot-modbus")
            self.assertEqual(created["tagCount"], 1)

            v1 = await _wait_tag_predicate(self.client, tag_path, lambda v: v == 1985.0)
            self.assertEqual(v1, 1985.0)

            reg_state["val"] = 2740
            v2 = await _wait_tag_predicate(self.client, tag_path, lambda v: v == 2740.0)
            self.assertEqual(v2, 2740.0)

            drivers = await self.client.list_drivers()
            hot = next(d for d in drivers if d["id"] == "e2e-hot-modbus")
            self.assertTrue(hot["connected"])
            self.assertEqual(hot["tagCount"], 1)
            self.assertGreaterEqual(hot["polls"], 2)

            deleted = await self.client.delete_driver("e2e-hot-modbus")
            self.assertTrue(deleted["deleted"])
            self.assertEqual(deleted["id"], "e2e-hot-modbus")

            drivers_after = await self.client.list_drivers()
            self.assertFalse(any(d["id"] == "e2e-hot-modbus" for d in drivers_after))

            # Stopped driver must not poll subsequent register changes
            reg_state["val"] = 9999
            await asyncio.sleep(0.2)
            snaps = await self.client.read_tags([tag_path])
            self.assertEqual(snaps[0]["vtq"]["value"], 2740.0)
        finally:
            modbus_server.close()
            await modbus_server.wait_closed()

    async def test_live_string_delta_frame_type_2_streaming(self) -> None:
        barcode_path = "Virtual/E2E/BarcodeScanner"
        received: list[str] = []
        done = asyncio.Event()

        async def consume_strings() -> None:
            async for batch in self.client.stream_deltas([barcode_path]):
                for d in batch:
                    if isinstance(d.value, str):
                        received.append(d.value)
                        if "VIN-E2E-涂装-99" in received:
                            done.set()
                            return

        consumer = asyncio.create_task(consume_strings())
        try:
            await asyncio.sleep(0.15)
            await self.client.declare_memory_tag(
                barcode_path,
                data_type="String",
                initial_value="VIN-E2E-INIT",
                description="E2E live FrameType=2 barcode test",
            )
            await self.client.write_memory_tag(barcode_path, "VIN-E2E-涂装-99")
            await asyncio.wait_for(done.wait(), timeout=5.0)
        finally:
            if not consumer.done():
                consumer.cancel()
            try:
                await consumer
            except asyncio.CancelledError:
                pass

        self.assertIn("VIN-E2E-涂装-99", received)


if __name__ == "__main__":
    unittest.main()
