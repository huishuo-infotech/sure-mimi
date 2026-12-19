"""Example SureMimi Python 3.12 Async Analytics Script: Paint Oven & Trim Line KPIs.

Demonstrates all core SureMimi capabilities with ZERO external pip dependencies:
1. Server-side Derived Tag (Rust-native push via `derived_tag`):
   - Linear calibration & rounding: `Plant/Paint/Oven/Zone1/ActTemp` (°C) -> `Virtual/Paint/Oven/Zone1/ActTempF` (°F, 1 decimal)
   - JSON payload field extraction + rounding: `Plant/Paint/Oven/Zone1/SensorJson` (`$.readings.temp`) -> `Virtual/Paint/Oven/Zone1/JsonParsedTemp` (2 decimals)
   - PLC status word bit extraction: `Plant/Trim/Line1/Conveyor/StatusWord` (bit 1) -> `Virtual/Trim/Line1/Conveyor/IsRunning`
   - Discrete state mapping: `Plant/Trim/Line1/Conveyor/ModeCode` -> `Virtual/Trim/Line1/Conveyor/ModeLabel` (`0:IDLE, 1:RUNNING, 2:FAULT`)
2. Python-side multi-tag Memory Tag (`@memory_tag` + `@on_tag_change` + `ctx.set_memory`):
   - `Virtual/Paint/Oven/ZoneDeltaTemp` = `round(Zone1.ActTemp - Zone2.ActTemp, 2)`
3. Scheduled KPI Memory Tag (`@memory_tag` + `@schedule` + `ctx.set_memory`):
   - `Virtual/KPI/TrimLine1/AvgCurrent` = average current across `SEW3P_00..03`

Run against a live collector started with:
    cargo run -p suremimi-cli -- serve --bind 127.0.0.1:8091 --sim-interval-ms 250

Then execute:
    PYTHONPATH=python/sdk python3 python/sdk/examples/oven_secondary_analytics.py
"""

from __future__ import annotations

import asyncio
import os
import signal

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

# ---------------------------------------------------------------------------
# 1. Server-Side Derived Tags (pushed directly to Rust engine on startup)
# ---------------------------------------------------------------------------

oven_z1_temp_f = derived_tag(
    "Plant/Paint/Oven/Zone1/ActTemp",
    "Virtual/Paint/Oven/Zone1/ActTempF",
    rule_id="oven_z1_temp_f",
    alias="涂装烘房1区华氏温度",
    unit="°F",
    scale=1.8,
    offset=32.0,
    round_decimals=1,
    deadband=0.1,
    record_history=True,
    sdt_deviation=0.2,
)

oven_z1_json_temp = derived_tag(
    "Plant/Paint/Oven/Zone1/SensorJson",
    "Virtual/Paint/Oven/Zone1/JsonParsedTemp",
    rule_id="oven_z1_json_temp",
    alias="JSON报文提取炉温(保留2位小数)",
    unit="°C",
    json_path="$.readings.temp",
    round_decimals=2,
    record_history=True,
)

conveyor_running_bit = derived_tag(
    "Plant/Trim/Line1/Conveyor/StatusWord",
    "Virtual/Trim/Line1/Conveyor/IsRunning",
    rule_id="conveyor_is_running",
    alias="输送线运行标志位(Bit1)",
    bit_index=1,
    record_history=True,
)

conveyor_mode_label = derived_tag(
    "Plant/Trim/Line1/Conveyor/ModeCode",
    "Virtual/Trim/Line1/Conveyor/ModeLabel",
    rule_id="conveyor_mode_label",
    alias="输送线模式文本",
    value_map={"0": "IDLE", "1": "RUNNING", "2": "FAULT"},
    record_history=True,
)

# ---------------------------------------------------------------------------
# 2. Python-Side Multi-Tag Memory Point (`Zone1 - Zone2` temperature delta)
# ---------------------------------------------------------------------------


@memory_tag(
    "Virtual/Paint/Oven/ZoneDeltaTemp",
    data_type="Float64",
    initial=0.0,
    unit="°C",
    description="Real-time temperature delta between Oven Zone1 and Zone2",
    record_history=True,
    sdt_deviation=0.05,
)
@on_tag_change("Plant/Paint/Oven/*/ActTemp")
async def compute_oven_zone_delta(ctx: TagContext, event: TagEvent) -> None:
    vals = await ctx.read_many(
        [
            "Plant/Paint/Oven/Zone1/ActTemp",
            "Plant/Paint/Oven/Zone2/ActTemp",
        ]
    )
    z1 = vals.get("Plant/Paint/Oven/Zone1/ActTemp")
    z2 = vals.get("Plant/Paint/Oven/Zone2/ActTemp")
    if isinstance(z1, (int, float)) and isinstance(z2, (int, float)):
        delta = round(float(z1) - float(z2), 2)
        await ctx.set_memory("Virtual/Paint/Oven/ZoneDeltaTemp", delta)
        print(f"[OVEN-DELTA] trigger={event.path} -> Zone1={z1:.2f}°C Zone2={z2:.2f}°C Delta={delta:.2f}°C")


# ---------------------------------------------------------------------------
# 3. Scheduled KPI Memory Point (Trim Line 1 Average SEW Drive Current)
# ---------------------------------------------------------------------------

SEW_CURRENT_PATHS = [f"Plant/Trim/Line1/SEW3P_{i:02}/ActCurrent" for i in range(4)]


@memory_tag(
    "Virtual/KPI/TrimLine1/AvgCurrent",
    data_type="Float64",
    initial=0.0,
    unit="A",
    description="Rolling average current across Trim Line 1 SEW3P drives 00..03",
    record_history=True,
)
@schedule(interval_seconds=2.0)
async def compute_trim_avg_current(ctx: TagContext) -> None:
    snap = await ctx.read_many(SEW_CURRENT_PATHS)
    nums = [float(v) for v in snap.values() if isinstance(v, (int, float))]
    if not nums:
        return
    avg_current = round(sum(nums) / len(nums), 2)
    await ctx.set_memory("Virtual/KPI/TrimLine1/AvgCurrent", avg_current)
    derived_snap = await ctx.read_many(
        [
            "Virtual/Paint/Oven/Zone1/ActTempF",
            "Virtual/Paint/Oven/Zone1/JsonParsedTemp",
            "Virtual/Trim/Line1/Conveyor/ModeLabel",
        ]
    )
    print(
        "[KPI] "
        f"AvgCurrent={avg_current:.2f}A | "
        f"OvenZ1F={derived_snap.get('Virtual/Paint/Oven/Zone1/ActTempF')}°F | "
        f"JsonTemp={derived_snap.get('Virtual/Paint/Oven/Zone1/JsonParsedTemp')}°C | "
        f"Mode={derived_snap.get('Virtual/Trim/Line1/Conveyor/ModeLabel')}"
    )


async def main() -> None:
    collector_url = os.environ.get("SUREMIMI_URL", "http://127.0.0.1:8091")
    client = MimiClient(collector_url)
    health = await client.health()
    print(
        f"Connected to SureMimi at {collector_url} "
        f"(status={health.get('status')}, tags={health.get('tag_count')})"
    )

    runtime = MimiScriptRuntime(client)
    runtime.register(oven_z1_temp_f)
    runtime.register(oven_z1_json_temp)
    runtime.register(conveyor_running_bit)
    runtime.register(conveyor_mode_label)
    runtime.register(compute_oven_zone_delta)
    runtime.register(compute_trim_avg_current)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, runtime.stop)
        except NotImplementedError:
            pass

    await runtime.run()


if __name__ == "__main__":
    asyncio.run(main())
