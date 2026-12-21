"""Zero-dependency Python 3.11+ Async Industrial Scripting Runtime for SureMimi.

First-class declarative primitives:
- ``@on_tag_change(pattern_or_patterns, edge="any"|"rising"|"falling", quality="good_only"|"any", mode="coalesce"|"queue")``
- ``@schedule(cron=..., interval_seconds=...)``
- ``@memory_tag(path, data_type="Float64", initial=0.0, unit="", description="", record_history=True)``
- ``@derived_tag(source=..., target=..., sources=[...], json_path=..., round_decimals=..., bit_index=..., value_map=..., scale=..., offset=..., clamp_min=..., clamp_max=..., deadband=..., expression=..., transform=..., mode="coalesce"|"queue")``
- ``@on_startup`` / ``@on_shutdown``
"""

from __future__ import annotations

import asyncio
import fnmatch
import inspect
import logging
import re
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Iterable, Literal, Mapping, Protocol, Sequence

from .binary_proto import DecodedTagDelta
from .client import MimiClient
from .tcp_protocol import (
    TcpChannelConfig,
    TcpChannelRunner,
    TelegramMessage,
    encode_handler_reply,
    resolve_tcp_channel_config,
)

EdgeMode = Literal["any", "rising", "falling"]
QualityFilter = Literal["good_only", "any"]
BackpressureMode = Literal["coalesce", "queue"]

_SCRIPT_LOGGER = logging.getLogger("suremimi.script")


def is_good_quality(quality: int) -> bool:
    """Return ``True`` if ``quality`` represents Good industrial quality.

    Supports both 16-bit OPC UA / SureMimi quality codes (``0xC000..=0xFFFF``)
    and classic 8-bit OPC DA quality codes (``192..=255``, i.e. ``0xC0..=0xFF``).
    """
    q = int(quality)
    if q <= 0xFF:
        return (q & 0xC0) == 0xC0
    return (q & 0xC000) == 0xC000


def _normalize_patterns(pattern_or_patterns: str | Sequence[str]) -> tuple[str, ...]:
    if isinstance(pattern_or_patterns, str):
        p = pattern_or_patterns.strip()
        if not p:
            raise ValueError("tag pattern cannot be empty")
        return (p,)
    out: list[str] = []
    for item in pattern_or_patterns:
        p = str(item).strip()
        if p and p not in out:
            out.append(p)
    if not out:
        raise ValueError("at least one non-empty tag pattern is required")
    return tuple(out)


def _validate_quality_and_mode(quality: str, mode: str) -> None:
    if quality not in ("good_only", "any"):
        raise ValueError(f"invalid quality filter {quality!r}: expected 'good_only' or 'any'")
    if mode not in ("coalesce", "queue"):
        raise ValueError(f"invalid backpressure mode {mode!r}: expected 'coalesce' or 'queue'")


def _invoke_transform_callable(fn: Callable[..., Any], ctx: Any, event: "TagEvent") -> Any:
    """Invoke a sync/async transform accepting either ``(ctx, event)`` or ``(ctx,)``."""
    try:
        sig = inspect.signature(fn)
        params = [
            p
            for p in sig.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(
            p.kind == inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values()
        )
        if not has_varargs and len(params) == 1:
            return fn(ctx)
    except (TypeError, ValueError):
        pass
    return fn(ctx, event)


@dataclass(slots=True, frozen=True)
class TagEvent:
    """Event delivered to ``@on_tag_change`` and Python-transform ``@derived_tag`` handlers."""

    tag_id: int
    path: str
    value: Any
    previous_value: Any
    timestamp_ns: int
    quality: int


class TagContext(Protocol):
    state: dict[str, Any]

    def log(self, message: str, level: str = "INFO") -> None: ...
    async def read(self, path: str) -> Any: ...
    async def read_many(self, paths: Iterable[str]) -> dict[str, Any]: ...
    async def set_memory(self, path: str, value: Any, *, quality: str | int = "Good") -> Any: ...
    async def set_memory_batch(self, writes: Sequence[Mapping[str, Any]]) -> Any: ...
    async def write_plc(self, path: str, value: Any, *, quality: str | int | None = None) -> Any: ...
    async def query_history(
        self,
        path: str,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int = 500,
    ) -> Any: ...
    async def tcp_send(
        self,
        channel: str,
        payload: bytes | str | Mapping[str, Any],
        *,
        peer: str | None = None,
        template: str | None = None,
    ) -> int: ...


TagChangeHandler = Callable[[TagContext, TagEvent], Awaitable[None]]
ScheduledHandler = Callable[[TagContext], Awaitable[None]]
TcpFrameHandler = Callable[[TagContext, TelegramMessage], Any]
LifecycleHandler = Callable[[TagContext], Any]
DerivedTransform = Callable[..., Any]
Handler = TagChangeHandler


@dataclass(slots=True)
class MemoryTagSpec:
    """Declarative specification for a script Memory Tag auto-provisioned on runtime startup."""

    path: str
    data_type: str = "Float64"
    initial: Any = 0.0
    unit: str = ""
    description: str = ""
    record_history: bool = True
    sdt_deviation: float | None = None


@dataclass(slots=True)
class DerivedTagSpec:
    """Declarative specification for a Derived Tag / Secondary Tag Configuration.

    - When ``transform is None`` and a single ``source`` is provided: pushed directly to the Rust
      server (``POST /api/v1/derived-tags``) for zero-latency Rust-native evaluation.
    - When ``transform`` is a Python sync/async callable (or multi-source ``sources=[...]``):
      declares ``target`` as a Memory Tag and binds an internal ``@on_tag_change(sources)``
      handler writing computed values via ``set_memory()``.
    """

    source: str
    target: str | None = None
    sources: tuple[str, ...] = field(default_factory=tuple)
    rule_id: str | None = None
    alias: str = ""
    unit: str = ""
    json_path: str | None = None
    bit_index: int | None = None
    value_map: dict[str, Any] | None = None
    scale: float = 1.0
    offset: float = 0.0
    clamp_min: float | None = None
    clamp_max: float | None = None
    round_decimals: int | None = None
    deadband: float | None = None
    expression: str | None = None
    target_data_type: str | None = None
    transform: DerivedTransform | None = None
    record_history: bool = True
    sdt_deviation: float | None = None
    data_type: str = "Float64"
    initial: Any = 0.0
    mode: BackpressureMode = "coalesce"
    quality: QualityFilter = "good_only"
    _bound_runtime: "MimiScriptRuntime | None" = None
    _handler_bound: bool = False

    def __post_init__(self) -> None:
        if not self.sources and self.source:
            self.sources = (self.source,)
        elif self.sources and not self.source:
            self.source = self.sources[0]

    def resolved_rule_id(self) -> str:
        if self.rule_id:
            return self.rule_id
        seed = self.target or self.source
        return "derived_" + re.sub(r"[^A-Za-z0-9_]+", "_", seed).strip("_").lower()

    def __call__(self, fn: DerivedTransform) -> DerivedTransform:
        """Allow ``@derived_tag(...)`` or ``@runtime.derived_tag(...)`` decorator syntax."""
        self.transform = fn
        existing = list(getattr(fn, "__suremimi_derived_tags__", []))
        existing.append(self)
        setattr(fn, "__suremimi_derived_tags__", existing)
        if self._bound_runtime is not None and not self._handler_bound:
            self._bound_runtime._bind_python_derived_handler(self)
        return fn


@dataclass(slots=True)
class _TagChangeBinding:
    patterns: tuple[str, ...]
    edge: EdgeMode
    handler: TagChangeHandler
    quality: QualityFilter = "good_only"
    mode: BackpressureMode = "coalesce"

    @property
    def pattern(self) -> str:
        return self.patterns[0]

    def matches_path(self, path: str) -> bool:
        return any(fnmatch.fnmatchcase(path, pat) for pat in self.patterns)


@dataclass(slots=True)
class _ScheduledBinding:
    interval_seconds: float
    cron: str | None
    handler: ScheduledHandler


@dataclass(slots=True)
class _TcpBinding:
    config: TcpChannelConfig
    handler: TcpFrameHandler


def _parse_cron_interval_seconds(cron: str) -> float:
    """Best-effort parser converting simple 5-field cron expressions into seconds."""
    expr = cron.strip()
    parts = expr.split()
    if len(parts) == 5:
        minute_field = parts[0]
        m = re.fullmatch(r"\*/(\d+)", minute_field)
        if m:
            return max(1.0, float(int(m.group(1)) * 60))
        if minute_field == "*":
            return 60.0
    m_sec = re.fullmatch(r"(\d+(?:\.\d+)?)s", expr)
    if m_sec:
        return max(0.05, float(m_sec.group(1)))
    return 60.0


def on_tag_change(
    pattern_or_patterns: str | Sequence[str],
    *,
    edge: EdgeMode = "any",
    quality: QualityFilter = "good_only",
    mode: BackpressureMode = "coalesce",
) -> Callable[[TagChangeHandler], TagChangeHandler]:
    """Register an async/sync handler invoked when tags matching ``pattern_or_patterns`` change."""
    patterns = _normalize_patterns(pattern_or_patterns)
    _validate_quality_and_mode(quality, mode)

    def decorator(fn: TagChangeHandler) -> TagChangeHandler:
        setattr(fn, "__suremimi_tag_pattern__", patterns[0])
        setattr(fn, "__suremimi_tag_patterns__", patterns)
        setattr(fn, "__suremimi_edge__", edge)
        setattr(fn, "__suremimi_quality__", quality)
        setattr(fn, "__suremimi_mode__", mode)
        bindings = list(getattr(fn, "__suremimi_tag_bindings__", []))
        bindings.append((patterns, edge, quality, mode))
        setattr(fn, "__suremimi_tag_bindings__", bindings)
        return fn

    return decorator


def on_startup(fn: LifecycleHandler | None = None) -> Any:
    """Register an optional sync/async lifecycle hook invoked when a script is loaded."""

    def decorator(f: LifecycleHandler) -> LifecycleHandler:
        setattr(f, "__suremimi_on_startup__", True)
        return f

    return decorator(fn) if fn is not None else decorator


def on_shutdown(fn: LifecycleHandler | None = None) -> Any:
    """Register an optional sync/async lifecycle hook invoked when a script is unloaded."""

    def decorator(f: LifecycleHandler) -> LifecycleHandler:
        setattr(f, "__suremimi_on_shutdown__", True)
        return f

    return decorator(fn) if fn is not None else decorator


def schedule(
    cron: str | None = None,
    *,
    interval_seconds: float | None = None,
) -> Callable[[ScheduledHandler], ScheduledHandler]:
    """Register a periodic scheduled script handler.

    Accepts either ``@schedule(interval_seconds=2.5)`` or ``@schedule("*/5 * * * *")``.
    """
    if interval_seconds is None and cron is None:
        raise ValueError("schedule() requires either interval_seconds or cron")
    resolved_interval = (
        float(interval_seconds)
        if interval_seconds is not None
        else _parse_cron_interval_seconds(cron or "* * * * *")
    )
    if resolved_interval <= 0:
        raise ValueError("interval_seconds must be > 0")

    def decorator(fn: ScheduledHandler) -> ScheduledHandler:
        setattr(fn, "__suremimi_cron__", cron)
        setattr(fn, "__suremimi_interval_seconds__", resolved_interval)
        return fn

    return decorator


def on_tcp_frame(
    config: str | Any | None = None,
    *,
    channel: str | None = None,
    **kwargs: Any,
) -> Callable[[TcpFrameHandler], TcpFrameHandler]:
    """Register a YAML-driven TCP telegram handler (server or client, multi-framing, structured object).

    Usage patterns:
    1. External YAML file (recommended):
       ``@on_tcp_frame("tcp_protocols.yaml", channel="plc_linksynk")``
    2. Inline YAML / dict / ``TcpChannelConfig``:
       ``@on_tcp_frame({"role": "server", "port": 9000, "framing": {"mode": "delimiter"}})``
    3. Inline keyword parameters:
       ``@on_tcp_frame(channel="scanner", role="server", port=9100, framing={"mode": "delimiter"})``
    """
    import os
    from pathlib import Path

    base_dir_env = os.environ.get("SUREMIMI_CONFIG_DIR")
    base_dir: Path | None = Path(base_dir_env) if base_dir_env else None
    if base_dir is None:
        caller_frame = inspect.currentframe()
        caller_file = (
            caller_frame.f_back.f_code.co_filename
            if caller_frame is not None and caller_frame.f_back is not None
            else ""
        )
        if caller_file and not caller_file.startswith("<"):
            p_caller = Path(caller_file)
            if p_caller.exists():
                base_dir = p_caller.parent
    resolved_cfg = resolve_tcp_channel_config(
        config=config,
        channel=channel,
        inline_kwargs=kwargs,
        base_dir=base_dir,
    )

    def decorator(fn: TcpFrameHandler) -> TcpFrameHandler:
        bindings = list(getattr(fn, "__suremimi_tcp_bindings__", []))
        bindings.append(resolved_cfg)
        setattr(fn, "__suremimi_tcp_bindings__", bindings)
        if resolved_cfg.status_tag:
            specs = list(getattr(fn, "__suremimi_memory_tags__", []))
            if not any(s.path == resolved_cfg.status_tag for s in specs):
                specs.append(
                    MemoryTagSpec(
                        path=resolved_cfg.status_tag,
                        data_type="Bool",
                        initial=False,
                        description=f"TCP channel `{resolved_cfg.name}` ({resolved_cfg.role}) online status",
                    )
                )
                setattr(fn, "__suremimi_memory_tags__", specs)
        return fn

    return decorator


def memory_tag(
    path: str,
    *,
    data_type: str = "Float64",
    initial: Any = 0.0,
    unit: str = "",
    description: str = "",
    record_history: bool = True,
    sdt_deviation: float | None = None,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Declaratively attach a script Memory Tag specification to a script handler.

    Can be stacked above or below ``@on_tag_change`` / ``@schedule`` in any order.
    The memory tag is automatically provisioned via ``POST /api/v1/memory-tags``
    when ``MimiScriptRuntime.run()`` or the hosted Python worker loads the script.
    """
    spec = MemoryTagSpec(
        path=path,
        data_type=data_type,
        initial=initial,
        unit=unit,
        description=description,
        record_history=record_history,
        sdt_deviation=sdt_deviation,
    )

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        specs = list(getattr(fn, "__suremimi_memory_tags__", []))
        specs.append(spec)
        setattr(fn, "__suremimi_memory_tags__", specs)
        return fn

    return decorator


def derived_tag(
    source: str | Sequence[str] | None = None,
    target: str | None = None,
    *,
    sources: Sequence[str] | None = None,
    rule_id: str | None = None,
    alias: str = "",
    unit: str = "",
    json_path: str | None = None,
    bit_index: int | None = None,
    value_map: Mapping[str, Any] | None = None,
    scale: float = 1.0,
    offset: float = 0.0,
    clamp_min: float | None = None,
    clamp_max: float | None = None,
    round_decimals: int | None = None,
    decimal_places: int | None = None,
    deadband: float | None = None,
    expression: str | None = None,
    target_data_type: str | None = None,
    transform: DerivedTransform | None = None,
    record_history: bool = True,
    sdt_deviation: float | None = None,
    data_type: str = "Float64",
    initial: Any = 0.0,
    mode: BackpressureMode = "coalesce",
    quality: QualityFilter = "good_only",
) -> DerivedTagSpec:
    """Declare a Derived Tag / Secondary Tag Configuration (Rust-native push OR Python transform).

    Usage patterns:
    1. Rust-native push (zero Python round-trip):
       ``temp_f = derived_tag("Plant/Oven/Temp", "Virtual/Oven/TempF", scale=1.8, offset=32.0, round_decimals=1)``
    2. Single-source Python decorator:
       ``@derived_tag("Plant/Oven/Temp", "Virtual/Oven/TempK")``
    3. Multi-source Python decorator (auto-registers target Memory Tag & triggers on ANY source change):
       ``@derived_tag(sources=["Plant/Oven/Temp", "Plant/Oven/SetPoint"], target="Virtual/Oven/DeltaT")``
    """
    _validate_quality_and_mode(quality, mode)
    if sources is not None:
        resolved_sources = _normalize_patterns(sources)
    elif source is not None:
        resolved_sources = _normalize_patterns(source)
    else:
        raise ValueError("derived_tag() requires `source` or `sources`")

    resolved_decimals = round_decimals if round_decimals is not None else decimal_places
    return DerivedTagSpec(
        source=resolved_sources[0],
        target=target,
        sources=resolved_sources,
        rule_id=rule_id,
        alias=alias,
        unit=unit,
        json_path=json_path,
        bit_index=bit_index,
        value_map={str(k): v for k, v in value_map.items()} if value_map is not None else None,
        scale=float(scale),
        offset=float(offset),
        clamp_min=clamp_min,
        clamp_max=clamp_max,
        round_decimals=resolved_decimals,
        deadband=deadband,
        expression=expression,
        target_data_type=target_data_type,
        transform=transform,
        record_history=record_history,
        sdt_deviation=sdt_deviation,
        data_type=data_type,
        initial=initial,
        mode=mode,
        quality=quality,
    )


def matches_edge(edge: EdgeMode, previous_value: Any, new_value: Any) -> bool:
    """Evaluate ``any``, ``rising``, or ``falling`` transition semantics."""
    if edge == "any":
        return True
    if previous_value is None:
        return False

    if isinstance(previous_value, bool) or isinstance(new_value, bool):
        prev_b = bool(previous_value)
        curr_b = bool(new_value)
        if edge == "rising":
            return (not prev_b) and curr_b
        if edge == "falling":
            return prev_b and (not curr_b)
        return False

    if isinstance(previous_value, (int, float)) and isinstance(new_value, (int, float)):
        if edge == "rising":
            return new_value > previous_value
        if edge == "falling":
            return new_value < previous_value
        return False

    return False


class MimiTagContext:
    """Concrete ``TagContext`` backed by ``MimiClient``, live local mirror cache, and per-script state."""

    def __init__(
        self,
        client: MimiClient,
        cache: dict[str, Any] | None = None,
        live_paths: set[str] | None = None,
        *,
        state: dict[str, Any] | None = None,
        log_fn: Callable[[str, str], None] | None = None,
        origin: str | None = None,
        trigger_depth: int = 0,
        ws_active: bool = False,
        subscribe_all: bool = False,
        tcp_runners: dict[str, TcpChannelRunner] | None = None,
    ) -> None:
        self.client = client
        self._cache: dict[str, Any] = cache if cache is not None else {}
        self._live_paths: set[str] = live_paths if live_paths is not None else set()
        self.state: dict[str, Any] = state if state is not None else {}
        self._log_fn = log_fn
        self._origin = origin
        self._trigger_depth = int(trigger_depth)
        self._ws_active: bool = ws_active
        self._subscribe_all: bool = subscribe_all
        self._tcp_runners: dict[str, TcpChannelRunner] = (
            tcp_runners if tcp_runners is not None else {}
        )

    def with_trigger_depth(self, trigger_depth: int) -> "MimiTagContext":
        """Create a lightweight invocation-scoped view sharing state & live cache with a new ``trigger_depth``."""
        return MimiTagContext(
            self.client,
            cache=self._cache,
            live_paths=self._live_paths,
            state=self.state,
            log_fn=self._log_fn,
            origin=self._origin,
            trigger_depth=trigger_depth,
            ws_active=self._ws_active,
            subscribe_all=self._subscribe_all,
            tcp_runners=self._tcp_runners,
        )

    def log(self, message: str, level: str = "INFO") -> None:
        """Emit a structured log message captured by the hosted Python worker (or stdlib logging)."""
        lvl = str(level).upper()
        msg = str(message)
        if self._log_fn is not None:
            self._log_fn(lvl, msg)
        else:
            py_lvl = getattr(logging, lvl, logging.INFO)
            _SCRIPT_LOGGER.log(py_lvl, msg)

    def _is_cached_live(self, path: str) -> bool:
        if path not in self._cache:
            return False
        if not self._ws_active:
            return True
        return self._subscribe_all or (path in self._live_paths)

    def update_cache(self, path: str, value: Any) -> None:
        self._cache[path] = value

    async def read(self, path: str, *, fresh: bool = False) -> Any:
        if not fresh and self._is_cached_live(path):
            return self._cache[path]
        snaps = await self.client.read_tags([path])
        if snaps:
            vtq = snaps[0].get("vtq")
            val = vtq.get("value") if isinstance(vtq, dict) else snaps[0].get("value")
            self._cache[path] = val
            return val
        return self._cache.get(path)

    async def read_many(self, paths: Iterable[str], *, fresh: bool = False) -> dict[str, Any]:
        path_list = list(paths)
        missing = path_list if fresh else [p for p in path_list if not self._is_cached_live(p)]
        if missing:
            snaps = await self.client.read_tags(missing)
            for item in snaps:
                p = item.get("path")
                if not p:
                    continue
                vtq = item.get("vtq")
                val = vtq.get("value") if isinstance(vtq, dict) else item.get("value")
                self._cache[p] = val
        return {p: self._cache.get(p) for p in path_list}

    async def set_memory(
        self,
        path: str,
        value: Any,
        *,
        quality: str | int = "Good",
    ) -> dict[str, Any]:
        """Write a new value to a declared script Memory Tag with loop-prevention origin & depth."""
        res = await self.client.write_memory_tag(
            path,
            value,
            quality=quality,
            origin=self._origin,
            trigger_depth=self._trigger_depth,
        )
        self._cache[path] = value
        return res

    async def set_memory_batch(
        self,
        writes: Sequence[Mapping[str, Any]],
    ) -> dict[str, Any]:
        """Batch-write multiple script Memory Tags with loop-prevention origin & depth."""
        res = await self.client.write_memory_tags_batch(
            writes,
            origin=self._origin,
            trigger_depth=self._trigger_depth,
        )
        for item in writes:
            if "path" in item and "value" in item:
                self._cache[str(item["path"])] = item["value"]
        return res

    async def write_plc(
        self,
        path: str,
        value: Any,
        *,
        quality: str | int | None = None,
    ) -> dict[str, Any]:
        """Write a value to a writable PLC/device or memory tag via ``POST /api/v1/tags/write``."""
        res = await self.client.write_tag(
            path,
            value,
            quality=quality,
            origin=self._origin,
            trigger_depth=self._trigger_depth,
        )
        self._cache[path] = value
        return res

    async def query_history(
        self,
        path: str,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int = 500,
    ) -> dict[str, Any]:
        """Query archived Historian points for ``path`` via ``GET /api/v1/historian/query``."""
        return await self.client.query_history(
            path,
            from_ms=from_ms,
            to_ms=to_ms,
            limit=limit,
        )

    async def tcp_send(
        self,
        channel: str,
        payload: bytes | str | Mapping[str, Any],
        *,
        peer: str | None = None,
        template: str | None = None,
    ) -> int:
        """Actively transmit a frame on a registered ``@on_tcp_frame`` channel.

        Returns the number of active TCP peer connections the frame was written to.
        """
        runner = self._tcp_runners.get(channel)
        if runner is None:
            raise KeyError(
                f"TCP channel `{channel}` is not running (active: {', '.join(sorted(self._tcp_runners))})"
            )
        return await runner.send(payload, peer=peer, template=template)


class MimiScriptRuntime:
    """Async execution engine dispatching live Binary WS deltas, timers, TCP telegrams, memory tags, and derived tags."""

    def __init__(self, client: MimiClient) -> None:
        self.client = client
        self._tag_handlers: list[_TagChangeBinding] = []
        self._scheduled_handlers: list[_ScheduledBinding] = []
        self._tcp_bindings: list[_TcpBinding] = []
        self._tcp_runners: dict[str, TcpChannelRunner] = {}
        self._startup_handlers: list[LifecycleHandler] = []
        self._shutdown_handlers: list[LifecycleHandler] = []
        self._memory_tags: list[MemoryTagSpec] = []
        self._derived_tags: list[DerivedTagSpec] = []
        self._id_to_path: dict[int, str] = {}
        self._values: dict[str, Any] = {}
        self._live_paths: set[str] = set()
        self._ctx = MimiTagContext(
            client,
            self._values,
            self._live_paths,
            tcp_runners=self._tcp_runners,
        )
        self._stop_event = asyncio.Event()

    @property
    def context(self) -> MimiTagContext:
        return self._ctx

    @property
    def tcp_runners(self) -> dict[str, TcpChannelRunner]:
        return self._tcp_runners

    @property
    def memory_tag_specs(self) -> list[MemoryTagSpec]:
        return list(self._memory_tags)

    @property
    def derived_tag_specs(self) -> list[DerivedTagSpec]:
        return list(self._derived_tags)

    def add_memory_tag(self, spec: MemoryTagSpec) -> MemoryTagSpec:
        for idx, existing in enumerate(self._memory_tags):
            if existing.path == spec.path:
                self._memory_tags[idx] = spec
                return spec
        self._memory_tags.append(spec)
        return spec

    def memory_tag(
        self,
        path: str,
        *,
        data_type: str = "Float64",
        initial: Any = 0.0,
        unit: str = "",
        description: str = "",
        record_history: bool = True,
        sdt_deviation: float | None = None,
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Decorator registering a Memory Tag directly on this runtime."""
        spec = MemoryTagSpec(
            path=path,
            data_type=data_type,
            initial=initial,
            unit=unit,
            description=description,
            record_history=record_history,
            sdt_deviation=sdt_deviation,
        )
        self.add_memory_tag(spec)

        def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
            specs = list(getattr(fn, "__suremimi_memory_tags__", []))
            specs.append(spec)
            setattr(fn, "__suremimi_memory_tags__", specs)
            return fn

        return decorator

    def derived_tag(
        self,
        source: str | Sequence[str] | None = None,
        target: str | None = None,
        *,
        sources: Sequence[str] | None = None,
        rule_id: str | None = None,
        alias: str = "",
        unit: str = "",
        json_path: str | None = None,
        bit_index: int | None = None,
        value_map: Mapping[str, Any] | None = None,
        scale: float = 1.0,
        offset: float = 0.0,
        clamp_min: float | None = None,
        clamp_max: float | None = None,
        round_decimals: int | None = None,
        decimal_places: int | None = None,
        deadband: float | None = None,
        expression: str | None = None,
        target_data_type: str | None = None,
        transform: DerivedTransform | None = None,
        record_history: bool = True,
        sdt_deviation: float | None = None,
        data_type: str = "Float64",
        initial: Any = 0.0,
        mode: BackpressureMode = "coalesce",
        quality: QualityFilter = "good_only",
    ) -> DerivedTagSpec:
        """Register a Derived Tag directly on this runtime (supports both imperative call and ``@runtime.derived_tag(...)`` decorator)."""
        spec = derived_tag(
            source,
            target,
            sources=sources,
            rule_id=rule_id,
            alias=alias,
            unit=unit,
            json_path=json_path,
            bit_index=bit_index,
            value_map=value_map,
            scale=scale,
            offset=offset,
            clamp_min=clamp_min,
            clamp_max=clamp_max,
            round_decimals=round_decimals,
            decimal_places=decimal_places,
            deadband=deadband,
            expression=expression,
            target_data_type=target_data_type,
            transform=transform,
            record_history=record_history,
            sdt_deviation=sdt_deviation,
            data_type=data_type,
            initial=initial,
            mode=mode,
            quality=quality,
        )
        spec._bound_runtime = self
        self._derived_tags.append(spec)
        if spec.transform is not None:
            self._bind_python_derived_handler(spec)
        return spec

    def _bind_python_derived_handler(self, spec: DerivedTagSpec) -> None:
        if spec._handler_bound or spec.transform is None:
            return
        if not spec.target:
            raise ValueError("Python transform @derived_tag requires a non-empty `target` path")
        target_path = spec.target
        transform_fn = spec.transform
        src_desc = ", ".join(spec.sources)

        self.add_memory_tag(
            MemoryTagSpec(
                path=target_path,
                data_type=spec.target_data_type or spec.data_type,
                initial=spec.initial,
                unit=spec.unit,
                description=spec.alias or f"Python-derived from {src_desc}",
                record_history=spec.record_history,
                sdt_deviation=spec.sdt_deviation,
            )
        )

        async def _python_derived_handler(ctx: TagContext, event: TagEvent) -> None:
            result = _invoke_transform_callable(transform_fn, ctx, event)
            if inspect.isawaitable(result):
                result = await result
            if result is None:
                return
            if (
                spec.round_decimals is not None
                and isinstance(result, (int, float))
                and not isinstance(result, bool)
            ):
                result = round(float(result), spec.round_decimals)
            await ctx.set_memory(target_path, result)

        self._tag_handlers.append(
            _TagChangeBinding(
                patterns=spec.sources,
                edge="any",
                handler=_python_derived_handler,
                quality=spec.quality,
                mode=spec.mode,
            )
        )
        spec._handler_bound = True

    def on_tag_change(
        self,
        pattern_or_patterns: str | Sequence[str],
        *,
        edge: EdgeMode = "any",
        quality: QualityFilter = "good_only",
        mode: BackpressureMode = "coalesce",
    ) -> Callable[[TagChangeHandler], TagChangeHandler]:
        """Decorator registering a tag-change handler directly on this runtime."""

        def decorator(fn: TagChangeHandler) -> TagChangeHandler:
            on_tag_change(pattern_or_patterns, edge=edge, quality=quality, mode=mode)(fn)
            self.register(fn)
            return fn

        return decorator

    def on_startup(self, fn: LifecycleHandler | None = None) -> Any:
        """Decorator registering a startup lifecycle hook directly on this runtime."""

        def decorator(f: LifecycleHandler) -> LifecycleHandler:
            on_startup(f)
            self.register(f)
            return f

        return decorator(fn) if fn is not None else decorator

    def on_shutdown(self, fn: LifecycleHandler | None = None) -> Any:
        """Decorator registering a shutdown lifecycle hook directly on this runtime."""

        def decorator(f: LifecycleHandler) -> LifecycleHandler:
            on_shutdown(f)
            self.register(f)
            return f

        return decorator(fn) if fn is not None else decorator

    def schedule(
        self,
        cron: str | None = None,
        *,
        interval_seconds: float | None = None,
    ) -> Callable[[ScheduledHandler], ScheduledHandler]:
        """Decorator registering a periodic handler directly on this runtime."""

        def decorator(fn: ScheduledHandler) -> ScheduledHandler:
            schedule(cron, interval_seconds=interval_seconds)(fn)
            self.register(fn)
            return fn

        return decorator

    def on_tcp_frame(
        self,
        config: str | Any | None = None,
        *,
        channel: str | None = None,
        **kwargs: Any,
    ) -> Callable[[TcpFrameHandler], TcpFrameHandler]:
        """Decorator registering a YAML-driven TCP frame handler directly on this runtime."""

        def decorator(fn: TcpFrameHandler) -> TcpFrameHandler:
            on_tcp_frame(config, channel=channel, **kwargs)(fn)
            self.register(fn)
            return fn

        return decorator

    def register(self, obj: Any) -> None:
        """Register a decorated handler, ``MemoryTagSpec``, or ``DerivedTagSpec``."""
        if isinstance(obj, MemoryTagSpec):
            self.add_memory_tag(obj)
            return
        if isinstance(obj, DerivedTagSpec):
            self._derived_tags.append(obj)
            if obj.transform is not None:
                self._bind_python_derived_handler(obj)
            return

        registered = False
        mem_specs: list[MemoryTagSpec] = getattr(obj, "__suremimi_memory_tags__", [])
        for spec in mem_specs:
            self.add_memory_tag(spec)
            registered = True

        der_specs: list[DerivedTagSpec] = getattr(obj, "__suremimi_derived_tags__", [])
        for dspec in der_specs:
            if dspec not in self._derived_tags:
                self._derived_tags.append(dspec)
            if dspec.transform is not None:
                self._bind_python_derived_handler(dspec)
            registered = True

        tag_bindings = getattr(obj, "__suremimi_tag_bindings__", None)
        if tag_bindings:
            for patterns, edge, quality, mode in tag_bindings:
                self._tag_handlers.append(
                    _TagChangeBinding(
                        patterns=tuple(patterns),
                        edge=edge,
                        handler=obj,
                        quality=quality,
                        mode=mode,
                    )
                )
            registered = True
        else:
            pattern = getattr(obj, "__suremimi_tag_pattern__", None)
            if pattern is not None:
                patterns = getattr(obj, "__suremimi_tag_patterns__", (pattern,))
                edge: EdgeMode = getattr(obj, "__suremimi_edge__", "any")
                quality: QualityFilter = getattr(obj, "__suremimi_quality__", "good_only")
                mode: BackpressureMode = getattr(obj, "__suremimi_mode__", "coalesce")
                self._tag_handlers.append(
                    _TagChangeBinding(
                        patterns=tuple(patterns),
                        edge=edge,
                        handler=obj,
                        quality=quality,
                        mode=mode,
                    )
                )
                registered = True

        interval = getattr(obj, "__suremimi_interval_seconds__", None)
        cron = getattr(obj, "__suremimi_cron__", None)
        if interval is not None or cron is not None:
            resolved = (
                float(interval)
                if interval is not None
                else _parse_cron_interval_seconds(cron or "* * * * *")
            )
            self._scheduled_handlers.append(
                _ScheduledBinding(interval_seconds=resolved, cron=cron, handler=obj)
            )
            registered = True

        tcp_cfgs: list[TcpChannelConfig] = getattr(obj, "__suremimi_tcp_bindings__", [])
        if tcp_cfgs:
            for tcfg in tcp_cfgs:
                self._tcp_bindings.append(_TcpBinding(config=tcfg, handler=obj))
            registered = True

        if getattr(obj, "__suremimi_on_startup__", False):
            if obj not in self._startup_handlers:
                self._startup_handlers.append(obj)
            registered = True

        if getattr(obj, "__suremimi_on_shutdown__", False):
            if obj not in self._shutdown_handlers:
                self._shutdown_handlers.append(obj)
            registered = True

        if not registered:
            raise ValueError(
                f"object {obj!r} is not decorated with @on_tag_change, @on_tcp_frame, @schedule, @memory_tag, @derived_tag, @on_startup, or @on_shutdown"
            )

    def register_module(self, module_or_ns: Any) -> int:
        """Discover and register all decorated callables and specs from a module or dict namespace."""
        items = (
            module_or_ns.values()
            if isinstance(module_or_ns, dict)
            else vars(module_or_ns).values()
        )
        seen_ids: set[int] = set()
        count = 0
        for obj in items:
            if id(obj) in seen_ids:
                continue
            if isinstance(obj, (MemoryTagSpec, DerivedTagSpec)):
                seen_ids.add(id(obj))
                self.register(obj)
                count += 1
            elif callable(obj) and (
                hasattr(obj, "__suremimi_tag_pattern__")
                or hasattr(obj, "__suremimi_tag_bindings__")
                or hasattr(obj, "__suremimi_interval_seconds__")
                or hasattr(obj, "__suremimi_cron__")
                or hasattr(obj, "__suremimi_tcp_bindings__")
                or hasattr(obj, "__suremimi_memory_tags__")
                or hasattr(obj, "__suremimi_derived_tags__")
                or getattr(obj, "__suremimi_on_startup__", False)
                or getattr(obj, "__suremimi_on_shutdown__", False)
            ):
                seen_ids.add(id(obj))
                self.register(obj)
                count += 1
        return count

    def seed_tag_map(self, tags: Iterable[dict[str, Any]]) -> None:
        """Populate internal ``tag_id -> path`` and initial value cache from ``list_tags()`` items."""
        for item in tags:
            tag_id = item.get("tag_id")
            if tag_id is None:
                tag_id = item.get("tagId")
            path = item.get("path")
            if tag_id is None or not path:
                continue
            self._id_to_path[int(tag_id)] = str(path)
            if "value" in item:
                self._values[str(path)] = item["value"]
            elif isinstance(item.get("vtq"), dict):
                self._values[str(path)] = item["vtq"].get("value")

    def matching_paths(self) -> list[str]:
        """Return sorted unique known UNS paths matching any registered ``@on_tag_change`` pattern."""
        matched: set[str] = set()
        for path in self._id_to_path.values():
            for binding in self._tag_handlers:
                if binding.matches_path(path):
                    matched.add(path)
                    break
        return sorted(matched)

    async def provision_declarations(self) -> None:
        """Auto-provision all ``@memory_tag`` and ``@derived_tag`` declarations against the server."""
        for dspec in self._derived_tags:
            if dspec.transform is not None and not dspec._handler_bound:
                self._bind_python_derived_handler(dspec)

        for mspec in self._memory_tags:
            res = await self.client.declare_memory_tag(
                mspec.path,
                data_type=mspec.data_type,
                initial_value=mspec.initial,
                unit=mspec.unit,
                description=mspec.description,
                record_history=mspec.record_history,
                sdt_deviation=mspec.sdt_deviation,
            )
            if isinstance(res, dict) and "tag_id" in res:
                self._id_to_path[int(res["tag_id"])] = mspec.path
                if "value" in res:
                    self._values[mspec.path] = res["value"]

        for dspec in self._derived_tags:
            if dspec.transform is not None:
                continue
            res = await self.client.upsert_derived_tag(
                dspec.resolved_rule_id(),
                dspec.source,
                target_path=dspec.target,
                alias=dspec.alias,
                unit=dspec.unit,
                json_path=dspec.json_path,
                bit_index=dspec.bit_index,
                value_map=dspec.value_map,
                scale=dspec.scale,
                offset=dspec.offset,
                clamp_min=dspec.clamp_min,
                clamp_max=dspec.clamp_max,
                round_decimals=dspec.round_decimals,
                deadband=dspec.deadband,
                expression=dspec.expression,
                target_data_type=dspec.target_data_type,
                record_history=dspec.record_history,
                sdt_deviation=dspec.sdt_deviation,
            )
            if isinstance(res, dict) and res.get("target_tag_id") is not None and dspec.target:
                self._id_to_path[int(res["target_tag_id"])] = dspec.target

    async def dispatch_delta(self, delta: DecodedTagDelta, *, path: str | None = None) -> int:
        """Dispatch a single ``DecodedTagDelta`` to matching handlers. Returns handlers invoked."""
        resolved_path = path or self._id_to_path.get(delta.tag_id)
        if not resolved_path:
            return 0

        previous_value = self._values.get(resolved_path)
        self._values[resolved_path] = delta.value

        event = TagEvent(
            tag_id=delta.tag_id,
            path=resolved_path,
            value=delta.value,
            previous_value=previous_value,
            timestamp_ns=delta.timestamp_ns,
            quality=delta.quality,
        )

        invoked = 0
        for binding in self._tag_handlers:
            if not binding.matches_path(resolved_path):
                continue
            if binding.quality == "good_only" and not is_good_quality(delta.quality):
                continue
            if not matches_edge(binding.edge, previous_value, delta.value):
                continue
            res = binding.handler(self._ctx, event)
            if inspect.isawaitable(res):
                await res
            invoked += 1
        return invoked

    def stop(self) -> None:
        """Signal the runtime loop and all scheduled tasks to stop gracefully."""
        self._stop_event.set()

    async def _run_scheduler(self, binding: _ScheduledBinding) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=binding.interval_seconds)
                break
            except asyncio.TimeoutError:
                if self._stop_event.is_set():
                    break
                res = binding.handler(self._ctx)
                if inspect.isawaitable(res):
                    await res

    async def _run_ws_consumer(self, paths: list[str], *, subscribe_all: bool = False) -> None:
        if not subscribe_all and not paths:
            await self._stop_event.wait()
            return

        stream = self.client.stream_deltas(paths, subscribe_all=subscribe_all)
        stream_iter = stream.__aiter__()
        try:
            while not self._stop_event.is_set():
                next_task = asyncio.create_task(stream_iter.__anext__())
                stop_task = asyncio.create_task(self._stop_event.wait())
                done, pending = await asyncio.wait(
                    {next_task, stop_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                    try:
                        await p
                    except asyncio.CancelledError:
                        pass

                if stop_task in done:
                    break

                try:
                    batch = next_task.result()
                except StopAsyncIteration:
                    break

                for delta in batch:
                    await self.dispatch_delta(delta)
        finally:
            await stream.aclose()

    async def run(
        self,
        *,
        subscribe_paths: Iterable[str] | None = None,
        subscribe_all: bool = False,
    ) -> None:
        """Provision declarations, connect Binary WS, and run until ``stop()`` is called."""
        self._stop_event.clear()

        if self._memory_tags or self._derived_tags:
            await self.provision_declarations()

        if self._tag_handlers or subscribe_all:
            catalog = await self.client.list_tags(limit=10_000)
            self.seed_tag_map(catalog)

        paths = list(subscribe_paths) if subscribe_paths is not None else self.matching_paths()
        self._live_paths.clear()
        self._live_paths.update(paths)
        self._ctx._ws_active = True
        self._ctx._subscribe_all = subscribe_all

        for hook in self._startup_handlers:
            res = hook(self._ctx)
            if inspect.isawaitable(res):
                await res

        # Start YAML-driven TCP channels (server & client roles)
        self._tcp_runners.clear()
        for tbinding in self._tcp_bindings:
            cfg = tbinding.config

            async def _invoke_tcp(
                msg: TelegramMessage,
                _binding: _TcpBinding = tbinding,
            ) -> bytes | None:
                res = _binding.handler(self._ctx, msg)
                if inspect.isawaitable(res):
                    res = await res
                return encode_handler_reply(_binding.config, msg, res)

            async def _on_status(
                online: bool,
                detail: str,
                _cfg: TcpChannelConfig = cfg,
            ) -> None:
                if _cfg.status_tag:
                    try:
                        await self._ctx.set_memory(_cfg.status_tag, bool(online))
                    except Exception:
                        pass

            runner = TcpChannelRunner(
                cfg,
                _invoke_tcp,
                on_status=_on_status,
                on_error=lambda err, _name=cfg.name: self._ctx.log(
                    f"[tcp:{_name}] {err}", "WARN"
                ),
            )
            await runner.start()
            self._tcp_runners[cfg.name] = runner

        tasks: list[asyncio.Task[Any]] = []
        if self._tag_handlers or subscribe_all:
            tasks.append(
                asyncio.create_task(
                    self._run_ws_consumer(paths, subscribe_all=subscribe_all)
                )
            )
        for binding in self._scheduled_handlers:
            tasks.append(asyncio.create_task(self._run_scheduler(binding)))

        try:
            if not tasks:
                await self._stop_event.wait()
            else:
                await asyncio.gather(*tasks)
        finally:
            self._ctx._ws_active = False
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            for runner in list(self._tcp_runners.values()):
                await runner.stop()
            self._tcp_runners.clear()
            for hook in self._shutdown_handlers:
                res = hook(self._ctx)
                if inspect.isawaitable(res):
                    await res
