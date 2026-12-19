"""Starter SureMimi Python 3.12 Analytics Script (zero external pip dependencies).

Run against a live SureMimi instance:
    suremimi serve --bind 127.0.0.1:8091 --config-dir examples/starter-line
    PYTHONPATH=python/sdk python3 examples/starter-line/analytics.py

If `--api-token` is enabled on SureMimi, simply export `SUREMIMI_API_TOKEN=...`.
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

# Push a server-side Rust derived rule (Fahrenheit rounded to 1 decimal place)
temp_celsius_rounded = derived_tag(
    "Virtual/Paint/Oven/Zone1/SimulatedTempC",
    "Virtual/Paint/Oven/Zone1/RoundedTempC",
    rule_id="starter_temp_rounded",
    alias="Zone 1 Temp (Rounded 1 Decimal)",
    unit="°C",
    round_decimals=1,
    record_history=True,
)


@memory_tag(
    "Virtual/Paint/Oven/Zone1/OverTempAlarm",
    data_type="Bool",
    initial=False,
    description="High-temperature edge flag computed in Python (> 190°C)",
    record_history=True,
)
@on_tag_change("Virtual/Paint/Oven/Zone1/SimulatedTempC")
async def monitor_overtemp(ctx: TagContext, event: TagEvent) -> None:
    if isinstance(event.value, (int, float)):
        alarm = float(event.value) > 190.0
        await ctx.set_memory("Virtual/Paint/Oven/Zone1/OverTempAlarm", alarm)
        print(f"[TEMP] {event.path}={event.value:.2f}°C -> OverTempAlarm={alarm}")


@schedule(interval_seconds=2.0)
async def simulate_temp_wave(ctx: TagContext) -> None:
    """Gentle temperature oscillation on the seeded virtual tag so the demo stays alive."""
    cur = await ctx.read("Virtual/Paint/Oven/Zone1/SimulatedTempC")
    next_val = 185.0 if not isinstance(cur, (int, float)) or cur >= 195.0 else round(float(cur) + 1.25, 2)
    await ctx.write_tag("Virtual/Paint/Oven/Zone1/SimulatedTempC", next_val)


async def main() -> None:
    url = os.environ.get("SUREMIMI_URL", "http://127.0.0.1:8091")
    client = MimiClient(url)
    health = await client.health()
    print(f"Connected to SureMimi {url} (tags={health.get('tag_count')})")

    runtime = MimiScriptRuntime(client)
    runtime.register(temp_celsius_rounded)
    runtime.register(monitor_overtemp)
    runtime.register(simulate_temp_wave)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, runtime.stop)
        except NotImplementedError:
            pass

    await runtime.run()


if __name__ == "__main__":
    asyncio.run(main())
