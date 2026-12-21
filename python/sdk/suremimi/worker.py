"""Managed Cross-Platform Python 3.11+ Sidecar Script Worker (`python3 -m suremimi.worker`).

Features:
- Cross-platform stdin EOF death-sentinel thread (zero orphan processes even on parent SIGKILL)
- Authenticated loopback WebSocket (`/ws/v1/worker` with `X-Worker-Token`)
- Zero-polling `"SA"` binary delta (`FrameType=1` & `FrameType=2`) shared in-memory tag mirror
- Loop prevention via `tag_origin` self-suppression & `trigger_depth` propagation
- Per-script isolated module namespace, state dict, `coalesce` / `queue(1024)` backpressure,
  per-run timeout enforcement, fault isolation, rolling `p95_ms` telemetry, and structured logs
- Sandboxed zero-side-effect `script_dry_run` executor capturing memory writes, PLC writes,
  `ctx.log(...)`, and redirected `print(...)` output
"""

from __future__ import annotations

import asyncio
import collections
import contextvars
import fnmatch
import inspect
import json
import math
import os
import platform
import sys
import threading
import time
import traceback
import types
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping, Sequence

from .binary_proto import DecodedTagDelta, decode_delta_frame
from .client import MimiClient
from .runtime import (
    BackpressureMode,
    DerivedTagSpec,
    EdgeMode,
    LifecycleHandler,
    MemoryTagSpec,
    MimiTagContext,
    QualityFilter,
    TagChangeHandler,
    TagContext,
    TagEvent,
    _ScheduledBinding,
    _TagChangeBinding,
    _TcpBinding,
    _invoke_transform_callable,
    _parse_cron_interval_seconds,
    is_good_quality,
    matches_edge,
)
from .tcp_protocol import (
    TcpChannelConfig,
    TcpChannelRunner,
    TelegramMessage,
    encode_handler_reply,
)
from .ws_client import OPCODE_BINARY, OPCODE_TEXT, AsyncWsClient

DEFAULT_QUEUE_MAXSIZE = 1024
TELEMETRY_THROTTLE_SECS = 0.2
ORIGIN_TTL_SECS = 30.0
ORIGIN_MAX_ENTRIES = 4096

# Per-async-task log sink for capturing `print(...)` inside sandboxed dry-runs without race conditions
_DRY_RUN_LOG_SINK: contextvars.ContextVar[list[str] | None] = contextvars.ContextVar(
    "suremimi_dry_run_log_sink",
    default=None,
)


class _ContextualStdoutProxy:
    """Thread/async-safe ``sys.stdout`` wrapper that routes ``print()`` during dry-runs into the
    active task's ``_DRY_RUN_LOG_SINK`` while forwarding normal stdout untouched."""

    def __init__(self, wrapped: Any) -> None:
        self._wrapped = wrapped
        self._line_bufs: dict[int, str] = {}

    def write(self, text: str) -> int:
        sink = _DRY_RUN_LOG_SINK.get()
        if sink is not None:
            key = id(sink)
            buf = self._line_bufs.get(key, "") + text
            while "\n" in buf:
                line, buf = buf.split("\n", 1)
                sink.append(line)
            if buf:
                self._line_bufs[key] = buf
            else:
                self._line_bufs.pop(key, None)
            return len(text)
        return self._wrapped.write(text)

    def flush_sink(self, sink: list[str]) -> None:
        rem = self._line_bufs.pop(id(sink), "")
        if rem:
            sink.append(rem)

    def flush(self) -> None:
        sink = _DRY_RUN_LOG_SINK.get()
        if sink is not None:
            self.flush_sink(sink)
            return
        self._wrapped.flush()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._wrapped, name)


_STDOUT_PROXY_LOCK = threading.Lock()
_STDOUT_PROXY: _ContextualStdoutProxy | None = None


def _ensure_stdout_proxy() -> _ContextualStdoutProxy:
    global _STDOUT_PROXY
    with _STDOUT_PROXY_LOCK:
        if _STDOUT_PROXY is None:
            proxy = _ContextualStdoutProxy(sys.stdout)
            sys.stdout = proxy  # type: ignore[assignment]
            _STDOUT_PROXY = proxy
        return _STDOUT_PROXY


def _now_ms() -> int:
    return int(time.time() * 1000)


def _compute_p95(samples: Sequence[float]) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    idx = min(len(ordered) - 1, max(0, int(math.ceil(0.95 * len(ordered))) - 1))
    return round(float(ordered[idx]), 3)


# ---------------------------------------------------------------------------
# Module Compilation & Declarative Discovery
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class CompiledScriptArtifacts:
    module: types.ModuleType
    memory_tags: list[MemoryTagSpec]
    derived_tags: list[DerivedTagSpec]
    tag_bindings: list[_TagChangeBinding]
    scheduled_bindings: list[_ScheduledBinding]
    tcp_bindings: list[_TcpBinding]
    startup_handlers: list[LifecycleHandler]
    shutdown_handlers: list[LifecycleHandler]
    trigger_summary: str
    declared_memory_tags: list[str]
    declared_derived_tags: list[dict[str, Any]]


def _add_unique_memory_tag(items: list[MemoryTagSpec], spec: MemoryTagSpec) -> None:
    for idx, existing in enumerate(items):
        if existing.path == spec.path:
            items[idx] = spec
            return
    items.append(spec)


def _build_python_derived_handler(spec: DerivedTagSpec) -> TagChangeHandler:
    assert spec.target is not None
    assert spec.transform is not None
    target_path = spec.target
    transform_fn = spec.transform
    round_decimals = spec.round_decimals

    async def _derived_handler(ctx: TagContext, event: TagEvent) -> None:
        result = _invoke_transform_callable(transform_fn, ctx, event)
        if inspect.isawaitable(result):
            result = await result
        if result is None:
            return
        if (
            round_decimals is not None
            and isinstance(result, (int, float))
            and not isinstance(result, bool)
        ):
            result = round(float(result), round_decimals)
        await ctx.set_memory(target_path, result)

    return _derived_handler


def compile_script_artifacts(
    script_id: str,
    code: str,
    *,
    module_prefix: str = "suremimi_script",
) -> CompiledScriptArtifacts:
    """Compile and execute ``code`` in a fresh isolated module namespace and extract all
    SureMimi declarative handlers and tag specifications."""
    mod_name = f"{module_prefix}_{script_id}"
    module = types.ModuleType(mod_name)
    module.__file__ = f"<script:{script_id}>"

    compiled = compile(code, f"<script:{script_id}>", "exec")
    exec(compiled, module.__dict__)

    memory_tags: list[MemoryTagSpec] = []
    derived_tags: list[DerivedTagSpec] = []
    tag_bindings: list[_TagChangeBinding] = []
    scheduled_bindings: list[_ScheduledBinding] = []
    tcp_bindings: list[_TcpBinding] = []
    startup_handlers: list[LifecycleHandler] = []
    shutdown_handlers: list[LifecycleHandler] = []

    seen_ids: set[int] = set()
    for obj in list(module.__dict__.values()):
        obj_id = id(obj)
        if obj_id in seen_ids:
            continue

        if isinstance(obj, MemoryTagSpec):
            seen_ids.add(obj_id)
            _add_unique_memory_tag(memory_tags, obj)
            continue

        if isinstance(obj, DerivedTagSpec):
            seen_ids.add(obj_id)
            if obj not in derived_tags:
                derived_tags.append(obj)
            continue

        if not callable(obj):
            continue

        has_any = (
            hasattr(obj, "__suremimi_memory_tags__")
            or hasattr(obj, "__suremimi_derived_tags__")
            or hasattr(obj, "__suremimi_tag_bindings__")
            or hasattr(obj, "__suremimi_tag_pattern__")
            or hasattr(obj, "__suremimi_interval_seconds__")
            or hasattr(obj, "__suremimi_cron__")
            or hasattr(obj, "__suremimi_tcp_bindings__")
            or getattr(obj, "__suremimi_on_startup__", False)
            or getattr(obj, "__suremimi_on_shutdown__", False)
        )
        if not has_any:
            continue
        seen_ids.add(obj_id)

        for mspec in getattr(obj, "__suremimi_memory_tags__", []):
            _add_unique_memory_tag(memory_tags, mspec)

        for dspec in getattr(obj, "__suremimi_derived_tags__", []):
            if dspec not in derived_tags:
                derived_tags.append(dspec)

        raw_bindings = getattr(obj, "__suremimi_tag_bindings__", None)
        if raw_bindings:
            for patterns, edge, quality, mode in raw_bindings:
                tag_bindings.append(
                    _TagChangeBinding(
                        patterns=tuple(patterns),
                        edge=edge,
                        handler=obj,
                        quality=quality,
                        mode=mode,
                    )
                )
        elif hasattr(obj, "__suremimi_tag_pattern__"):
            pat = getattr(obj, "__suremimi_tag_pattern__")
            pats = tuple(getattr(obj, "__suremimi_tag_patterns__", (pat,)))
            edge: EdgeMode = getattr(obj, "__suremimi_edge__", "any")
            quality: QualityFilter = getattr(obj, "__suremimi_quality__", "good_only")
            mode: BackpressureMode = getattr(obj, "__suremimi_mode__", "coalesce")
            tag_bindings.append(
                _TagChangeBinding(
                    patterns=pats,
                    edge=edge,
                    handler=obj,
                    quality=quality,
                    mode=mode,
                )
            )

        interval = getattr(obj, "__suremimi_interval_seconds__", None)
        cron = getattr(obj, "__suremimi_cron__", None)
        if interval is not None or cron is not None:
            resolved_interval = (
                float(interval)
                if interval is not None
                else _parse_cron_interval_seconds(cron or "* * * * *")
            )
            scheduled_bindings.append(
                _ScheduledBinding(
                    interval_seconds=resolved_interval,
                    cron=cron,
                    handler=obj,
                )
            )

        tcp_cfgs: list[TcpChannelConfig] = getattr(obj, "__suremimi_tcp_bindings__", [])
        for tcfg in tcp_cfgs:
            tcp_bindings.append(_TcpBinding(config=tcfg, handler=obj))

        if getattr(obj, "__suremimi_on_startup__", False):
            startup_handlers.append(obj)
        if getattr(obj, "__suremimi_on_shutdown__", False):
            shutdown_handlers.append(obj)

    # Bind Python-transform `@derived_tag` specs (adds target MemoryTagSpec & tag binding)
    summary_parts: list[str] = []
    for binding in tag_bindings:
        summary_parts.append(f"on_tag_change({', '.join(binding.patterns)})")

    for dspec in derived_tags:
        if dspec.transform is not None:
            if not dspec.target:
                raise ValueError("Python @derived_tag requires a non-empty `target` path")
            _add_unique_memory_tag(
                memory_tags,
                MemoryTagSpec(
                    path=dspec.target,
                    data_type=dspec.target_data_type or dspec.data_type,
                    initial=dspec.initial,
                    unit=dspec.unit,
                    description=dspec.alias or f"Python-derived from {', '.join(dspec.sources)}",
                    record_history=dspec.record_history,
                    sdt_deviation=dspec.sdt_deviation,
                ),
            )
            tag_bindings.append(
                _TagChangeBinding(
                    patterns=dspec.sources,
                    edge="any",
                    handler=_build_python_derived_handler(dspec),
                    quality=dspec.quality,
                    mode=dspec.mode,
                )
            )
            summary_parts.append(
                f"derived_tag({', '.join(dspec.sources)} -> {dspec.target})"
            )
        elif dspec.target:
            summary_parts.append(f"rust_derived({dspec.source} -> {dspec.target})")

    for sb in scheduled_bindings:
        label = sb.cron if sb.cron else f"{sb.interval_seconds:g}s"
        summary_parts.append(f"schedule({label})")

    for tb in tcp_bindings:
        c = tb.config
        summary_parts.append(f"on_tcp_frame({c.name} {c.role} {c.host}:{c.port} {c.framing.mode})")

    declared_memory_tags = sorted({m.path for m in memory_tags})
    declared_derived_tags = [
        {"sources": list(d.sources), "target": d.target}
        for d in derived_tags
        if d.target
    ]
    trigger_summary = "; ".join(summary_parts) if summary_parts else "idle"

    return CompiledScriptArtifacts(
        module=module,
        memory_tags=memory_tags,
        derived_tags=derived_tags,
        tag_bindings=tag_bindings,
        scheduled_bindings=scheduled_bindings,
        tcp_bindings=tcp_bindings,
        startup_handlers=startup_handlers,
        shutdown_handlers=shutdown_handlers,
        trigger_summary=trigger_summary,
        declared_memory_tags=declared_memory_tags,
        declared_derived_tags=declared_derived_tags,
    )


# ---------------------------------------------------------------------------
# Sandboxed Dry-Run Context & Executor (Zero Side Effects)
# ---------------------------------------------------------------------------


class DryRunTagContext:
    """Zero-side-effect ``TagContext`` used exclusively by ``script_dry_run``.

    Reads ``mock_tags`` first (falling back read-only to the Worker's live mirror),
    captures all ``set_memory`` / ``set_memory_batch`` intents into ``memory_writes``,
    captures all ``write_plc`` intents into ``plc_writes``, and records ``ctx.log(...)``
    entries into ``logs`` without ever mutating the Rust server or any PLC.
    """

    def __init__(
        self,
        *,
        mock_tags: Mapping[str, Any] | None = None,
        live_mirror: Mapping[str, Any] | None = None,
        client: MimiClient | None = None,
    ) -> None:
        self.state: dict[str, Any] = {}
        self._local: dict[str, Any] = dict(mock_tags or {})
        self._live_mirror: Mapping[str, Any] = live_mirror if live_mirror is not None else {}
        self._client = client
        self.memory_writes: list[dict[str, Any]] = []
        self.plc_writes: list[dict[str, Any]] = []
        self.logs: list[str] = []

    def log(self, message: str, level: str = "INFO") -> None:
        self.logs.append(f"[{str(level).upper()}] {message}")

    async def read(self, path: str, *, fresh: bool = False) -> Any:
        if path in self._local:
            return self._local[path]
        if path in self._live_mirror:
            return self._live_mirror[path]
        return None

    async def read_many(self, paths: Iterable[str], *, fresh: bool = False) -> dict[str, Any]:
        return {p: await self.read(p) for p in paths}

    async def set_memory(
        self,
        path: str,
        value: Any,
        *,
        quality: str | int = "Good",
    ) -> dict[str, Any]:
        self._local[path] = value
        intent: dict[str, Any] = {"path": path, "value": value, "quality": str(quality)}
        self.memory_writes.append(intent)
        return {"ok": True, "dry_run": True, "path": path, "value": value}

    async def set_memory_batch(self, writes: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
        for item in writes:
            path = str(item["path"])
            val = item["value"]
            qual = str(item.get("quality", "Good"))
            self._local[path] = val
            self.memory_writes.append({"path": path, "value": val, "quality": qual})
        return {"ok": True, "dry_run": True, "written": len(writes)}

    async def write_plc(
        self,
        path: str,
        value: Any,
        *,
        quality: str | int | None = None,
    ) -> dict[str, Any]:
        self._local[path] = value
        intent: dict[str, Any] = {"path": path, "value": value}
        if quality is not None:
            intent["quality"] = str(quality)
        self.plc_writes.append(intent)
        return {"ok": True, "dry_run": True, "path": path, "value": value}

    async def query_history(
        self,
        path: str,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int = 500,
    ) -> dict[str, Any]:
        if self._client is not None:
            return await self._client.query_history(
                path,
                from_ms=from_ms,
                to_ms=to_ms,
                limit=limit,
            )
        return {"tagPath": path, "tagId": None, "count": 0, "points": []}


async def execute_dry_run(
    *,
    script_id: str,
    code: str,
    tag_path: str,
    value: Any,
    previous_value: Any = None,
    quality: int = 192,
    mock_tags: Mapping[str, Any] | None = None,
    timeout_ms: int = 3000,
    live_mirror: Mapping[str, Any] | None = None,
    client: MimiClient | None = None,
) -> dict[str, Any]:
    """Execute a sandboxed, zero-side-effect dry-run of ``code`` against a synthetic ``TagEvent``."""
    t0 = time.perf_counter()
    merged_mock = dict(mock_tags or {})
    merged_mock[tag_path] = value

    ctx = DryRunTagContext(
        mock_tags=merged_mock,
        live_mirror=live_mirror,
        client=client,
    )
    proxy = _ensure_stdout_proxy()
    token = _DRY_RUN_LOG_SINK.set(ctx.logs)
    handlers_invoked = 0
    error: str | None = None

    try:
        artifacts = compile_script_artifacts(
            script_id,
            code,
            module_prefix="suremimi_dryrun",
        )
        event = TagEvent(
            tag_id=0,
            path=tag_path,
            value=value,
            previous_value=previous_value,
            timestamp_ns=time.time_ns(),
            quality=int(quality),
        )

        async def _run_matching() -> int:
            invoked = 0
            for binding in artifacts.tag_bindings:
                if not binding.matches_path(tag_path):
                    continue
                if binding.quality == "good_only" and not is_good_quality(event.quality):
                    continue
                if not matches_edge(binding.edge, previous_value, value):
                    continue
                res = binding.handler(ctx, event)
                if inspect.isawaitable(res):
                    await res
                invoked += 1
            return invoked

        handlers_invoked = await asyncio.wait_for(
            _run_matching(),
            timeout=max(0.01, float(timeout_ms) / 1000.0),
        )
    except asyncio.TimeoutError:
        error = f"dry-run timed out after {timeout_ms}ms"
    except Exception:
        error = traceback.format_exc().strip()
    finally:
        proxy.flush_sink(ctx.logs)
        _DRY_RUN_LOG_SINK.reset(token)

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    return {
        "ok": error is None,
        "script_id": script_id,
        "duration_ms": duration_ms,
        "handlers_invoked": handlers_invoked,
        "memory_writes": ctx.memory_writes,
        "plc_writes": ctx.plc_writes,
        "logs": ctx.logs,
        "error": error,
        "source": "python-worker",
    }


# ---------------------------------------------------------------------------
# Per-Handler Backpressure Dispatcher & Per-Script Isolated Instance
# ---------------------------------------------------------------------------


class HandlerDispatcher:
    """Per-handler async backpressure dispatcher supporting ``coalesce`` and bounded ``queue`` modes."""

    def __init__(
        self,
        binding: _TagChangeBinding,
        *,
        mode: BackpressureMode,
        execute_fn: Callable[[_TagChangeBinding, TagEvent, int], Any],
        on_drop: Callable[[str], None],
        queue_maxsize: int = DEFAULT_QUEUE_MAXSIZE,
    ) -> None:
        self.binding = binding
        self.mode: BackpressureMode = mode
        self._execute_fn = execute_fn
        self._on_drop = on_drop
        self._closed = False

        # Coalesce state
        self._coalesce_running = False
        self._coalesce_pending: tuple[TagEvent, int] | None = None
        self._coalesce_task: asyncio.Task[None] | None = None

        # Queue state
        self._queue: asyncio.Queue[tuple[TagEvent, int]] | None = None
        self._queue_task: asyncio.Task[None] | None = None
        if self.mode == "queue":
            self._queue = asyncio.Queue(maxsize=max(1, int(queue_maxsize)))
            self._queue_task = asyncio.create_task(self._drain_queue())

    def enqueue(self, event: TagEvent, incoming_depth: int) -> None:
        if self._closed:
            return
        if self.mode == "queue":
            assert self._queue is not None
            try:
                self._queue.put_nowait((event, incoming_depth))
            except asyncio.QueueFull:
                self._on_drop(event.path)
            return

        # Coalesce mode: at most 1 active execution + 1 latest pending event slot
        if self._coalesce_running:
            self._coalesce_pending = (event, incoming_depth)
        else:
            self._coalesce_running = True
            self._coalesce_task = asyncio.create_task(
                self._drain_coalesce(event, incoming_depth)
            )

    async def _drain_coalesce(self, first_event: TagEvent, first_depth: int) -> None:
        current: tuple[TagEvent, int] | None = (first_event, first_depth)
        try:
            while current is not None and not self._closed:
                ev, depth = current
                await self._execute_fn(self.binding, ev, depth)
                current = self._coalesce_pending
                self._coalesce_pending = None
        except asyncio.CancelledError:
            raise
        finally:
            self._coalesce_running = False
            self._coalesce_pending = None

    async def _drain_queue(self) -> None:
        assert self._queue is not None
        try:
            while not self._closed:
                ev, depth = await self._queue.get()
                try:
                    await self._execute_fn(self.binding, ev, depth)
                finally:
                    self._queue.task_done()
        except asyncio.CancelledError:
            raise

    async def close(self) -> None:
        self._closed = True
        tasks: list[asyncio.Task[None]] = []
        if self._coalesce_task is not None and not self._coalesce_task.done():
            self._coalesce_task.cancel()
            tasks.append(self._coalesce_task)
        if self._queue_task is not None and not self._queue_task.done():
            self._queue_task.cancel()
            tasks.append(self._queue_task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def wait_idle(self, timeout: float = 5.0) -> None:
        """Wait until all queued/in-flight events for this dispatcher finish (primarily for tests)."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.mode == "queue":
                assert self._queue is not None
                if self._queue.empty() and getattr(self._queue, "_unfinished_tasks", 0) == 0:
                    return
            else:
                if not self._coalesce_running and self._coalesce_pending is None:
                    return
            await asyncio.sleep(0.005)


class HostedScriptInstance:
    """Isolated runtime container for a single hosted Python script inside the sidecar worker."""

    def __init__(
        self,
        *,
        script_id: str,
        name: str,
        code: str,
        version: int,
        timeout_ms: int,
        mode: BackpressureMode,
        client: MimiClient,
        shared_values: dict[str, Any],
        emit_log: Callable[[str, str, str], None],
        emit_telemetry: Callable[[dict[str, Any]], None],
        queue_maxsize: int = DEFAULT_QUEUE_MAXSIZE,
    ) -> None:
        self.script_id = script_id
        self.name = name
        self.code = code
        self.version = version
        self.timeout_ms = max(10, int(timeout_ms))
        self.mode: BackpressureMode = mode
        self.client = client
        self._shared_values = shared_values
        self._emit_log = emit_log
        self._emit_telemetry = emit_telemetry
        self._queue_maxsize = queue_maxsize

        self.state: str = "running"
        self.runs: int = 0
        self.errors: int = 0
        self.queue_dropped: int = 0
        self.last_run_ms: int | None = None
        self.last_error: str | None = None
        self._latencies_ms: collections.deque[float] = collections.deque(maxlen=100)
        self._last_telemetry_sent: float = 0.0

        self.script_state: dict[str, Any] = {}
        self._tcp_runners: dict[str, TcpChannelRunner] = {}
        self.base_ctx = MimiTagContext(
            client,
            cache=shared_values,
            state=self.script_state,
            log_fn=self._on_ctx_log,
            origin=f"script:{script_id}",
            trigger_depth=1,
            ws_active=True,
            subscribe_all=True,
            tcp_runners=self._tcp_runners,
        )

        self.artifacts: CompiledScriptArtifacts | None = None
        self._dispatchers: list[HandlerDispatcher] = []
        self._scheduler_tasks: list[asyncio.Task[None]] = []
        self._stopped = False

    def _on_ctx_log(self, level: str, message: str) -> None:
        self._emit_log(self.script_id, level, message)

    def telemetry_payload(self) -> dict[str, Any]:
        return {
            "op": "script_telemetry",
            "script_id": self.script_id,
            "state": self.state,
            "runs": self.runs,
            "errors": self.errors,
            "queue_dropped": self.queue_dropped,
            "p95_ms": _compute_p95(self._latencies_ms),
            "last_run_ms": self.last_run_ms,
            "last_error": self.last_error,
        }

    def _maybe_send_telemetry(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if force or (now - self._last_telemetry_sent) >= TELEMETRY_THROTTLE_SECS:
            self._last_telemetry_sent = now
            self._emit_telemetry(self.telemetry_payload())

    def _record_success(self, elapsed_ms: float) -> None:
        prev_state = self.state
        self.runs += 1
        self.last_run_ms = _now_ms()
        self._latencies_ms.append(elapsed_ms)
        self.state = "running"
        self.last_error = None
        self._maybe_send_telemetry(force=(self.runs <= 2 or prev_state != "running"))

    def _record_error(self, elapsed_ms: float, summary: str, detail: str) -> None:
        self.runs += 1
        self.errors += 1
        self.last_run_ms = _now_ms()
        self._latencies_ms.append(elapsed_ms)
        self.state = "faulted"
        self.last_error = summary
        self._emit_log(self.script_id, "ERROR", detail)
        self._maybe_send_telemetry(force=True)

    def _on_queue_drop(self, path: str) -> None:
        self.queue_dropped += 1
        self._emit_log(
            self.script_id,
            "WARN",
            f"queue full ({self._queue_maxsize}); dropped event for `{path}`",
        )
        self._maybe_send_telemetry(force=(self.queue_dropped == 1))

    async def load_and_start(self, *, provision: bool = True) -> CompiledScriptArtifacts:
        """Compile module, auto-provision declared memory/derived tags, run startup hooks, and arm handlers."""
        artifacts = compile_script_artifacts(self.script_id, self.code)
        self.artifacts = artifacts

        if provision:
            for mspec in artifacts.memory_tags:
                res = await self.client.declare_memory_tag(
                    mspec.path,
                    data_type=mspec.data_type,
                    initial_value=mspec.initial,
                    unit=mspec.unit,
                    description=mspec.description,
                    record_history=mspec.record_history,
                    sdt_deviation=mspec.sdt_deviation,
                )
                if isinstance(res, dict) and "value" in res and res["value"] is not None:
                    self._shared_values[mspec.path] = res["value"]

            for dspec in artifacts.derived_tags:
                if dspec.transform is not None:
                    continue
                await self.client.upsert_derived_tag(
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

        # Invoke optional @on_startup hooks with timeout protection
        for hook in artifacts.startup_handlers:
            res = hook(self.base_ctx)
            if inspect.isawaitable(res):
                await asyncio.wait_for(res, timeout=self.timeout_ms / 1000.0)

        # Arm per-handler backpressure dispatchers
        self._dispatchers = []
        for binding in artifacts.tag_bindings:
            effective_mode: BackpressureMode = (
                binding.mode if binding.mode != "coalesce" else self.mode
            )
            self._dispatchers.append(
                HandlerDispatcher(
                    binding,
                    mode=effective_mode,
                    execute_fn=self._execute_tag_handler,
                    on_drop=self._on_queue_drop,
                    queue_maxsize=self._queue_maxsize,
                )
            )

        # Start YAML-driven @on_tcp_frame channels (server/client)
        self._tcp_runners.clear()
        for tbinding in artifacts.tcp_bindings:
            cfg = tbinding.config

            async def _run_tcp_frame(
                msg: TelegramMessage,
                _binding: _TcpBinding = tbinding,
            ) -> bytes | None:
                return await self._execute_tcp_handler(_binding, msg)

            async def _on_tcp_status(
                online: bool,
                detail: str,
                _cfg: TcpChannelConfig = cfg,
            ) -> None:
                if _cfg.status_tag and not self._stopped:
                    try:
                        await self.base_ctx.set_memory(_cfg.status_tag, bool(online))
                    except Exception:
                        pass

            runner = TcpChannelRunner(
                cfg,
                _run_tcp_frame,
                on_status=_on_tcp_status,
                on_error=lambda err, _name=cfg.name: self._emit_log(
                    self.script_id, "WARN", f"[tcp:{_name}] {err}"
                ),
            )
            await runner.start()
            self._tcp_runners[cfg.name] = runner

        # Start @schedule tasks
        self._scheduler_tasks = [
            asyncio.create_task(self._run_scheduler(sb))
            for sb in artifacts.scheduled_bindings
        ]
        self.state = "running"
        return artifacts

    def dispatch_event(self, event: TagEvent, incoming_depth: int) -> int:
        """Route ``event`` into all matching backpressure dispatchers. Returns matched count."""
        if self._stopped or self.artifacts is None:
            return 0
        matched = 0
        for disp in self._dispatchers:
            b = disp.binding
            if not b.matches_path(event.path):
                continue
            if b.quality == "good_only" and not is_good_quality(event.quality):
                continue
            if not matches_edge(b.edge, event.previous_value, event.value):
                continue
            disp.enqueue(event, incoming_depth)
            matched += 1
        return matched

    async def _execute_tag_handler(
        self,
        binding: _TagChangeBinding,
        event: TagEvent,
        incoming_depth: int,
    ) -> None:
        invocation_ctx = self.base_ctx.with_trigger_depth(incoming_depth + 1)
        t0 = time.perf_counter()
        try:
            res = binding.handler(invocation_ctx, event)
            if inspect.isawaitable(res):
                await asyncio.wait_for(res, timeout=self.timeout_ms / 1000.0)
        except asyncio.TimeoutError:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            msg = f"script `{self.script_id}` timed out after {self.timeout_ms}ms on `{event.path}`"
            self._record_error(elapsed_ms, msg, msg)
        except asyncio.CancelledError:
            raise
        except Exception:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            tb = traceback.format_exc().strip()
            last_line = tb.splitlines()[-1] if tb else "script execution error"
            self._record_error(elapsed_ms, last_line, tb)
        else:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self._record_success(elapsed_ms)

    async def _execute_tcp_handler(
        self,
        binding: _TcpBinding,
        msg: TelegramMessage,
    ) -> bytes | None:
        t0 = time.perf_counter()
        try:
            res = binding.handler(self.base_ctx, msg)
            if inspect.isawaitable(res):
                res = await asyncio.wait_for(res, timeout=self.timeout_ms / 1000.0)
            wire = encode_handler_reply(binding.config, msg, res)
        except asyncio.TimeoutError:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            err = (
                f"script `{self.script_id}` TCP handler `{binding.config.name}` "
                f"timed out after {self.timeout_ms}ms"
            )
            self._record_error(elapsed_ms, err, err)
            return None
        except asyncio.CancelledError:
            raise
        except Exception:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            tb = traceback.format_exc().strip()
            last_line = tb.splitlines()[-1] if tb else "tcp handler error"
            self._record_error(elapsed_ms, last_line, tb)
            return None
        else:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self._record_success(elapsed_ms)
            return wire

    async def _run_scheduler(self, binding: _ScheduledBinding) -> None:
        while not self._stopped:
            try:
                await asyncio.sleep(binding.interval_seconds)
            except asyncio.CancelledError:
                return
            if self._stopped:
                return
            t0 = time.perf_counter()
            try:
                res = binding.handler(self.base_ctx)
                if inspect.isawaitable(res):
                    await asyncio.wait_for(res, timeout=self.timeout_ms / 1000.0)
            except asyncio.TimeoutError:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                msg = f"scheduled handler in `{self.script_id}` timed out after {self.timeout_ms}ms"
                self._record_error(elapsed_ms, msg, msg)
            except asyncio.CancelledError:
                return
            except Exception:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                tb = traceback.format_exc().strip()
                last_line = tb.splitlines()[-1] if tb else "scheduled script error"
                self._record_error(elapsed_ms, last_line, tb)
            else:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                self._record_success(elapsed_ms)

    async def wait_idle(self, timeout: float = 5.0) -> None:
        for disp in self._dispatchers:
            await disp.wait_idle(timeout=timeout)

    async def stop(self) -> None:
        self._stopped = True
        for runner in list(self._tcp_runners.values()):
            await runner.stop()
        self._tcp_runners.clear()

        for task in self._scheduler_tasks:
            if not task.done():
                task.cancel()
        if self._scheduler_tasks:
            await asyncio.gather(*self._scheduler_tasks, return_exceptions=True)
        self._scheduler_tasks.clear()

        for disp in self._dispatchers:
            await disp.close()
        self._dispatchers.clear()

        if self.artifacts is not None:
            for hook in self.artifacts.shutdown_handlers:
                try:
                    res = hook(self.base_ctx)
                    if inspect.isawaitable(res):
                        await asyncio.wait_for(res, timeout=1.0)
                except Exception:
                    tb = traceback.format_exc().strip()
                    self._emit_log(self.script_id, "ERROR", f"on_shutdown error:\n{tb}")


# ---------------------------------------------------------------------------
# Sidecar Worker Host & Loopback WS Multiplexer
# ---------------------------------------------------------------------------


class SidecarWorkerHost:
    """Loopback WebSocket worker host managing all isolated ``HostedScriptInstance``s."""

    def __init__(
        self,
        *,
        http_base_url: str,
        ws_url: str,
        worker_token: str,
    ) -> None:
        self.http_base_url = http_base_url.rstrip("/")
        self.ws_url = ws_url
        self.worker_token = worker_token
        self.client = MimiClient(
            self.http_base_url,
            timeout=10.0,
            worker_token=self.worker_token,
        )

        self._id_to_path: dict[int, str] = {}
        self._values: dict[str, Any] = {}
        self._qualities: dict[str, int] = {}
        self._timestamps: dict[str, int] = {}

        # Loop-prevention origin cache: `(path, timestamp_ns)` and `(tag_id, timestamp_ns)` -> `(origin, depth, monotonic)`
        self._origins_by_path: dict[tuple[str, int], tuple[str | None, int, float]] = {}
        self._origins_by_id: dict[tuple[int, int], tuple[str | None, int, float]] = {}

        self._scripts: dict[str, HostedScriptInstance] = {}
        self._script_locks: dict[str, asyncio.Lock] = {}
        self._ws: AsyncWsClient | None = None
        self._shutdown_event = asyncio.Event()
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def _spawn_bg(self, coro: Any) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    def _script_lock(self, script_id: str) -> asyncio.Lock:
        lock = self._script_locks.get(script_id)
        if lock is None:
            lock = asyncio.Lock()
            self._script_locks[script_id] = lock
        return lock

    def _send_json_soon(self, obj: dict[str, Any]) -> None:
        ws = self._ws
        if ws is None or not ws.is_connected:
            return

        async def _send() -> None:
            try:
                if ws.is_connected:
                    await ws.send_json(obj)
            except Exception:
                pass

        self._spawn_bg(_send())

    def _emit_log(self, script_id: str, level: str, message: str) -> None:
        self._send_json_soon(
            {
                "op": "script_log",
                "script_id": script_id,
                "timestamp_ms": _now_ms(),
                "level": level,
                "message": message,
            }
        )

    def _emit_telemetry(self, payload: dict[str, Any]) -> None:
        self._send_json_soon(payload)

    def record_tag_origin(
        self,
        *,
        tag_id: int | None,
        path: str | None,
        origin: str | None,
        trigger_depth: int,
        timestamp_ns: int,
    ) -> None:
        now = time.monotonic()
        entry = (origin, int(trigger_depth), now)
        if path:
            self._origins_by_path[(path, int(timestamp_ns))] = entry
        if tag_id is not None:
            self._origins_by_id[(int(tag_id), int(timestamp_ns))] = entry
        if len(self._origins_by_path) > ORIGIN_MAX_ENTRIES:
            self._prune_origins(now)

    def _prune_origins(self, now: float) -> None:
        cutoff = now - ORIGIN_TTL_SECS
        self._origins_by_path = {
            k: v for k, v in self._origins_by_path.items() if v[2] >= cutoff
        }
        self._origins_by_id = {
            k: v for k, v in self._origins_by_id.items() if v[2] >= cutoff
        }

    def lookup_tag_origin(
        self,
        tag_id: int,
        path: str,
        timestamp_ns: int,
    ) -> tuple[str | None, int]:
        found = self._origins_by_path.get((path, timestamp_ns))
        if found is None:
            found = self._origins_by_id.get((tag_id, timestamp_ns))
        if found is None:
            return None, 0
        return found[0], found[1]

    def handle_deltas(self, deltas: Sequence[DecodedTagDelta]) -> None:
        for delta in deltas:
            path = self._id_to_path.get(delta.tag_id)
            if not path:
                continue

            previous_value = self._values.get(path)
            self._values[path] = delta.value
            self._qualities[path] = delta.quality
            self._timestamps[path] = delta.timestamp_ns

            origin, incoming_depth = self.lookup_tag_origin(
                delta.tag_id,
                path,
                delta.timestamp_ns,
            )

            event = TagEvent(
                tag_id=delta.tag_id,
                path=path,
                value=delta.value,
                previous_value=previous_value,
                timestamp_ns=delta.timestamp_ns,
                quality=delta.quality,
            )

            for inst in list(self._scripts.values()):
                # Loop suppression: never allow a script to self-retrigger from its own writes
                if origin is not None and origin == f"script:{inst.script_id}":
                    continue
                inst.dispatch_event(event, incoming_depth)

    async def _handle_script_reload(self, msg: dict[str, Any]) -> None:
        req_id = str(msg.get("req_id", ""))
        script_id = str(msg.get("script_id", ""))
        name = str(msg.get("name", script_id))
        code = str(msg.get("code", ""))
        version = int(msg.get("version", 1))
        timeout_ms = int(msg.get("timeout_ms", 5000))
        raw_mode = str(msg.get("mode", "coalesce"))
        mode: BackpressureMode = "queue" if raw_mode == "queue" else "coalesce"

        async with self._script_lock(script_id):
            old = self._scripts.pop(script_id, None)
            if old is not None:
                await old.stop()

            inst = HostedScriptInstance(
                script_id=script_id,
                name=name,
                code=code,
                version=version,
                timeout_ms=timeout_ms,
                mode=mode,
                client=self.client,
                shared_values=self._values,
                emit_log=self._emit_log,
                emit_telemetry=self._emit_telemetry,
            )
            try:
                artifacts = await inst.load_and_start(provision=True)
                self._scripts[script_id] = inst
                ack = {
                    "op": "script_reload_ack",
                    "req_id": req_id,
                    "script_id": script_id,
                    "ok": True,
                    "state": "running",
                    "trigger_summary": artifacts.trigger_summary,
                    "declared_memory_tags": artifacts.declared_memory_tags,
                    "declared_derived_tags": artifacts.declared_derived_tags,
                    "error": None,
                }
            except Exception:
                await inst.stop()
                tb = traceback.format_exc().strip()
                ack = {
                    "op": "script_reload_ack",
                    "req_id": req_id,
                    "script_id": script_id,
                    "ok": False,
                    "state": "faulted",
                    "trigger_summary": "load_error",
                    "declared_memory_tags": [],
                    "declared_derived_tags": [],
                    "error": tb,
                }
            self._send_json_soon(ack)

    async def _handle_script_unload(self, msg: dict[str, Any]) -> None:
        req_id = str(msg.get("req_id", ""))
        script_id = str(msg.get("script_id", ""))
        async with self._script_lock(script_id):
            old = self._scripts.pop(script_id, None)
            if old is not None:
                await old.stop()
        self._send_json_soon(
            {
                "op": "script_unload_ack",
                "req_id": req_id,
                "script_id": script_id,
                "ok": True,
                "error": None,
            }
        )

    async def _handle_script_dry_run(self, msg: dict[str, Any]) -> None:
        req_id = str(msg.get("req_id", ""))
        script_id = str(msg.get("script_id", "_scratch"))
        result = await execute_dry_run(
            script_id=script_id,
            code=str(msg.get("code", "")),
            tag_path=str(msg.get("tag_path", "")),
            value=msg.get("value"),
            previous_value=msg.get("previous_value"),
            quality=int(msg.get("quality", 192)),
            mock_tags=msg.get("mock_tags") or {},
            timeout_ms=int(msg.get("timeout_ms", 3000)),
            live_mirror=self._values,
            client=self.client,
        )
        result["op"] = "script_dry_run_result"
        result["req_id"] = req_id
        self._send_json_soon(result)

    async def _handle_control_message(self, msg: dict[str, Any]) -> None:
        op = msg.get("op")
        if op == "tag_catalog":
            for item in msg.get("tags", []):
                tid = item.get("tag_id")
                path = item.get("path")
                if tid is None or not path:
                    continue
                path_str = str(path)
                self._id_to_path[int(tid)] = path_str
                if item.get("value") is not None:
                    self._values[path_str] = item["value"]
                if item.get("quality") is not None:
                    self._qualities[path_str] = int(item["quality"])
        elif op == "tag_registered":
            tid = msg.get("tag_id")
            path = msg.get("path")
            if tid is not None and path:
                self._id_to_path[int(tid)] = str(path)
        elif op == "tag_origin":
            self.record_tag_origin(
                tag_id=msg.get("tag_id"),
                path=msg.get("path"),
                origin=msg.get("origin"),
                trigger_depth=int(msg.get("trigger_depth", 0)),
                timestamp_ns=int(msg.get("timestamp_ns", 0)),
            )
        elif op == "script_reload":
            self._spawn_bg(self._handle_script_reload(msg))
        elif op == "script_unload":
            self._spawn_bg(self._handle_script_unload(msg))
        elif op == "script_dry_run":
            self._spawn_bg(self._handle_script_dry_run(msg))
        elif op == "worker_shutdown":
            self._shutdown_event.set()

    async def stop_all_scripts(self) -> None:
        scripts = list(self._scripts.values())
        self._scripts.clear()
        for inst in scripts:
            await inst.stop()

    async def run_forever(self) -> None:
        backoff = 0.25
        while not self._shutdown_event.is_set():
            ws = AsyncWsClient(
                self.ws_url,
                extra_headers={"X-Worker-Token": self.worker_token},
                connect_timeout=5.0,
            )
            try:
                await ws.connect()
                self._ws = ws
                backoff = 0.25
                await ws.send_json(
                    {
                        "op": "worker_hello",
                        "pid": os.getpid(),
                        "python_version": platform.python_version(),
                    }
                )

                while not self._shutdown_event.is_set():
                    recv_task = asyncio.create_task(ws.recv())
                    stop_task = asyncio.create_task(self._shutdown_event.wait())
                    done, pending = await asyncio.wait(
                        {recv_task, stop_task},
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

                    frame = recv_task.result()
                    if frame is None:
                        break
                    opcode, payload = frame
                    if opcode == OPCODE_BINARY:
                        try:
                            deltas = decode_delta_frame(payload)
                        except Exception:
                            continue
                        if deltas:
                            self.handle_deltas(deltas)
                    elif opcode == OPCODE_TEXT:
                        try:
                            msg = json.loads(payload.decode("utf-8"))
                        except Exception:
                            continue
                        if isinstance(msg, dict):
                            await self._handle_control_message(msg)
            except asyncio.CancelledError:
                break
            except Exception as err:
                sys.stderr.write(f"[suremimi.worker] WS error: {err}\n")
                sys.stderr.flush()
            finally:
                self._ws = None
                await ws.close()

            if self._shutdown_event.is_set():
                break

            try:
                await asyncio.wait_for(self._shutdown_event.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                backoff = min(backoff * 2.0, 5.0)

        await self.stop_all_scripts()
        if self._bg_tasks:
            for t in list(self._bg_tasks):
                t.cancel()
            await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)


def _start_stdin_death_sentinel() -> None:
    """Start a daemon thread blocking on ``sys.stdin.buffer.read(1)``.

    The moment the parent Rust process exits or crashes (even via SIGKILL), the OS kernel
    closes the stdin pipe, EOF is observed immediately, and this worker exits with zero orphans.
    """

    def _watch() -> None:
        try:
            stdin_buf = sys.stdin.buffer
            while True:
                chunk = stdin_buf.read(1)
                if not chunk:
                    break
        except Exception:
            pass
        os._exit(0)

    thread = threading.Thread(
        target=_watch,
        name="suremimi-stdin-sentinel",
        daemon=True,
    )
    thread.start()


def main() -> None:
    _start_stdin_death_sentinel()
    _ensure_stdout_proxy()

    http_url = os.environ.get("SUREMIMI_WORKER_URL", "http://127.0.0.1:8091")
    ws_url = os.environ.get("SUREMIMI_WORKER_WS_URL", "ws://127.0.0.1:8091/ws/v1/worker")
    token = os.environ.get("SUREMIMI_WORKER_TOKEN", "")
    if not token:
        sys.stderr.write("[suremimi.worker] missing SUREMIMI_WORKER_TOKEN environment variable\n")
        sys.stderr.flush()
        sys.exit(2)

    host = SidecarWorkerHost(
        http_base_url=http_url,
        ws_url=ws_url,
        worker_token=token,
    )
    try:
        asyncio.run(host.run_forever())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
