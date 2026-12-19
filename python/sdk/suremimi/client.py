"""Zero-dependency async HTTP + Binary WebSocket client for SureMimi Collector Server."""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import socket
import ssl
import threading
import urllib.parse
from typing import Any, AsyncIterator, Mapping, Sequence

from .binary_proto import DecodedTagDelta, decode_delta_frame
from .ws_client import OPCODE_BINARY, OPCODE_TEXT, AsyncWsClient


class MimiError(RuntimeError):
    """Raised when the SureMimi Collector Server returns an unexpected HTTP error."""

    def __init__(self, status_code: int, message: str, body: Any = None) -> None:
        super().__init__(f"HTTP {status_code}: {message}")
        self.status_code = status_code
        self.body = body


class _NoDelayHTTPConnection(http.client.HTTPConnection):
    """HTTP/1.1 keep-alive connection with TCP_NODELAY enabled to avoid 40ms Nagle/Delayed-ACK stalls."""

    def connect(self) -> None:
        super().connect()
        if self.sock is not None:
            try:
                self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass


class _NoDelayHTTPSConnection(http.client.HTTPSConnection):
    """HTTPS/1.1 keep-alive connection with TCP_NODELAY enabled."""

    def connect(self) -> None:
        super().connect()
        if self.sock is not None:
            try:
                self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass


class MimiClient:
    """Async REST & Binary WebSocket client for SureMimi Collector Server (Python stdlib only)."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8091",
        *,
        timeout: float = 10.0,
        api_token: str | None = None,
        worker_token: str | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        if api_token is None and worker_token is None:
            env_token = os.environ.get("SUREMIMI_API_TOKEN", "").strip()
            api_token = env_token or None
        self.api_token = api_token.strip() if isinstance(api_token, str) and api_token.strip() else None
        self.worker_token = (
            worker_token.strip() if isinstance(worker_token, str) and worker_token.strip() else None
        )
        self._tls_conns = threading.local()
        self._all_conns: set[http.client.HTTPConnection] = set()
        self._conns_lock = threading.Lock()

    def _auth_headers(self) -> dict[str, str]:
        headers: dict[str, str] = {}
        if self.api_token:
            headers["Authorization"] = f"Bearer {self.api_token}"
        if self.worker_token:
            headers["X-Worker-Token"] = self.worker_token
        return headers

    def _get_conn(self, scheme: str, host: str, port: int) -> http.client.HTTPConnection:
        key = (scheme, host, port)
        cache: dict[tuple[str, str, int], http.client.HTTPConnection] = getattr(
            self._tls_conns, "conns", None
        )
        if cache is None:
            cache = {}
            self._tls_conns.conns = cache
        conn = cache.get(key)
        if conn is None:
            if scheme == "https":
                conn = _NoDelayHTTPSConnection(
                    host, port, timeout=self.timeout, context=ssl.create_default_context()
                )
            else:
                conn = _NoDelayHTTPConnection(host, port, timeout=self.timeout)
            cache[key] = conn
            with self._conns_lock:
                self._all_conns.add(conn)
        return conn

    def _drop_conn(self, scheme: str, host: str, port: int) -> None:
        cache: dict[tuple[str, str, int], http.client.HTTPConnection] | None = getattr(
            self._tls_conns, "conns", None
        )
        if cache is not None:
            old = cache.pop((scheme, host, port), None)
            if old is not None:
                with self._conns_lock:
                    self._all_conns.discard(old)
                try:
                    old.close()
                except Exception:
                    pass

    def close(self) -> None:
        """Close all pooled keep-alive HTTP connections cleanly."""
        with self._conns_lock:
            conns = list(self._all_conns)
            self._all_conns.clear()
        for conn in conns:
            try:
                conn.close()
            except Exception:
                pass
        cache: dict[tuple[str, str, int], http.client.HTTPConnection] | None = getattr(
            self._tls_conns, "conns", None
        )
        if cache is not None:
            cache.clear()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def _ws_url(self) -> str:
        parsed = urllib.parse.urlsplit(self.base_url)
        ws_scheme = "wss" if parsed.scheme == "https" else "ws"
        base_path = parsed.path.rstrip("/")
        ws_path = f"{base_path}/ws/v1/tags"
        return urllib.parse.urlunsplit((ws_scheme, parsed.netloc, ws_path, "", ""))

    def _http_request_sync(
        self,
        method: str,
        path: str,
        *,
        payload: Any = None,
        query: dict[str, Any] | None = None,
        allow_statuses: tuple[int, ...] = (),
    ) -> tuple[int, Any]:
        parsed_url = urllib.parse.urlsplit(f"{self.base_url}{path}")
        scheme = (parsed_url.scheme or "http").lower()
        host = parsed_url.hostname or "127.0.0.1"
        port = parsed_url.port or (443 if scheme == "https" else 80)
        req_target = parsed_url.path or "/"
        qs_parts: list[str] = []
        if parsed_url.query:
            qs_parts.append(parsed_url.query)
        if query:
            filtered = {k: v for k, v in query.items() if v is not None}
            if filtered:
                qs_parts.append(urllib.parse.urlencode(filtered))
        if qs_parts:
            req_target = f"{req_target}?{'&'.join(qs_parts)}"

        headers: dict[str, str] = {
            "Accept": "application/json",
            "Connection": "keep-alive",
            **self._auth_headers(),
        }
        data: bytes | None = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
            headers["Content-Length"] = str(len(data))

        last_exc: Exception | None = None
        for attempt in range(2):
            conn = self._get_conn(scheme, host, port)
            try:
                conn.request(method, req_target, body=data, headers=headers)
                resp = conn.getresponse()
                raw = resp.read()
                status_code = int(resp.status)
                reason = resp.reason
                if resp.will_close:
                    self._drop_conn(scheme, host, port)
            except (
                http.client.RemoteDisconnected,
                http.client.BadStatusLine,
                http.client.CannotSendRequest,
                http.client.ResponseNotReady,
                BrokenPipeError,
                ConnectionResetError,
            ) as exc:
                self._drop_conn(scheme, host, port)
                last_exc = exc
                if attempt == 0:
                    continue
                raise MimiError(0, f"connection error: {exc}") from None
            except (OSError, http.client.HTTPException) as exc:
                self._drop_conn(scheme, host, port)
                raise MimiError(0, f"connection error: {exc}") from None

            body: Any = None
            if raw:
                try:
                    body = json.loads(raw.decode("utf-8"))
                except Exception:
                    body = raw.decode("utf-8", errors="replace")

            if 200 <= status_code < 300 or status_code in allow_statuses:
                return status_code, body

            msg = (
                body.get("error")
                if isinstance(body, dict) and "error" in body
                else str(body or reason)
            )
            raise MimiError(status_code, str(msg), body=body) from None

        raise MimiError(0, f"connection error: {last_exc}") from None

    async def _request(
        self,
        method: str,
        path: str,
        *,
        payload: Any = None,
        query: dict[str, Any] | None = None,
        allow_statuses: tuple[int, ...] = (),
    ) -> tuple[int, Any]:
        return await asyncio.to_thread(
            self._http_request_sync,
            method,
            path,
            payload=payload,
            query=query,
            allow_statuses=allow_statuses,
        )

    # ------------------------------------------------------------------
    # Health, Metrics & Historian
    # ------------------------------------------------------------------

    async def health(self) -> dict[str, Any]:
        _, data = await self._request("GET", "/health")
        return data

    async def instance_info(self) -> dict[str, Any]:
        """Return multi-Mimi node identity, endpoints, and live tag/historian counts (`GET /api/v1/instance`)."""
        _, data = await self._request("GET", "/api/v1/instance")
        return data

    async def metrics(self) -> dict[str, Any]:
        _, data = await self._request("GET", "/api/v1/metrics")
        return data

    async def historian_stats(self) -> dict[str, Any]:
        _, data = await self._request("GET", "/api/v1/historian/stats")
        return data

    async def query_history(
        self,
        tag_path: str,
        from_ms: int | None = None,
        to_ms: int | None = None,
        limit: int = 500,
    ) -> dict[str, Any]:
        """Query historical archived points for ``tag_path`` (`GET /api/v1/historian/query`)."""
        query: dict[str, Any] = {
            "tagPath": tag_path,
            "limit": int(limit),
        }
        if from_ms is not None:
            query["fromMs"] = int(from_ms)
        if to_ms is not None:
            query["toMs"] = int(to_ms)
        _, data = await self._request("GET", "/api/v1/historian/query", query=query)
        return data

    async def list_drivers(self) -> list[dict[str, Any]]:
        """List live southbound protocol driver statuses and specs (`GET /api/v1/drivers`)."""
        _, data = await self._request("GET", "/api/v1/drivers")
        if isinstance(data, dict) and "drivers" in data:
            return list(data["drivers"])
        if isinstance(data, list):
            return data
        return []

    async def upsert_driver(self, spec: Mapping[str, Any]) -> dict[str, Any]:
        """Hot-register or update a southbound protocol driver (`POST /api/v1/drivers`)."""
        _, data = await self._request("POST", "/api/v1/drivers", payload=dict(spec))
        return data

    async def delete_driver(self, driver_id: str) -> dict[str, Any]:
        """Stop and remove a dynamically registered southbound driver (`DELETE /api/v1/drivers/{id}`)."""
        encoded = urllib.parse.quote(str(driver_id), safe="")
        _, data = await self._request("DELETE", f"/api/v1/drivers/{encoded}")
        return data

    async def sync_status(self) -> dict[str, Any]:
        """Return latest applied SureCore sync manifest revisions per scope (`GET /api/v1/sync/status`)."""
        _, data = await self._request("GET", "/api/v1/sync/status")
        return data

    # ------------------------------------------------------------------
    # Tag Read & Browse
    # ------------------------------------------------------------------

    async def list_tags(
        self,
        prefix: str = "",
        limit: int = 200,
        *,
        kind: str = "all",
    ) -> list[dict[str, Any]]:
        _, data = await self._request(
            "GET",
            "/api/v1/tags",
            query={"prefix": prefix, "limit": limit, "kind": kind},
        )
        if isinstance(data, dict) and "tags" in data:
            return list(data["tags"])
        if isinstance(data, list):
            return data
        return []

    async def get_tag(self, tag_id: int | str) -> dict[str, Any]:
        encoded = urllib.parse.quote(str(tag_id), safe="")
        _, data = await self._request("GET", f"/api/v1/tags/{encoded}")
        return data

    async def read_tags(self, paths: Sequence[str]) -> list[dict[str, Any]]:
        _, data = await self._request(
            "POST",
            "/api/v1/tags/read",
            payload={"paths": list(paths)},
        )
        return list(data) if isinstance(data, list) else []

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
        """Write a value to any registered memory or writable device tag (`POST /api/v1/tags/write`)."""
        body: dict[str, Any] = {
            "path": path,
            "value": value,
        }
        if quality is not None:
            body["quality"] = quality
        if timestamp_ns is not None:
            body["timestamp_ns"] = int(timestamp_ns)
        if origin is not None:
            body["origin"] = origin
        if trigger_depth:
            body["trigger_depth"] = int(trigger_depth)
        _, data = await self._request("POST", "/api/v1/tags/write", payload=body)
        return data

    # ------------------------------------------------------------------
    # Script Memory Tags
    # ------------------------------------------------------------------

    async def declare_memory_tag(
        self,
        path: str,
        *,
        data_type: str = "Float64",
        initial_value: Any = 0.0,
        alias: str = "",
        unit: str = "",
        description: str = "",
        record_history: bool = True,
        sdt_deviation: float | None = None,
    ) -> dict[str, Any]:
        """Declare or upsert a virtual script Memory Tag on the collector server."""
        body: dict[str, Any] = {
            "path": path,
            "data_type": data_type,
            "alias": alias,
            "unit": unit,
            "description": description,
            "record_history": bool(record_history),
        }
        if initial_value is not None:
            body["initial_value"] = initial_value
        if sdt_deviation is not None:
            body["sdt_deviation"] = float(sdt_deviation)
        _, data = await self._request("POST", "/api/v1/memory-tags", payload=body)
        return data

    async def list_memory_tags(self, *, include_derived: bool = False) -> list[dict[str, Any]]:
        query = {"include_derived": "true"} if include_derived else None
        _, data = await self._request("GET", "/api/v1/memory-tags", query=query)
        if isinstance(data, dict) and "tags" in data:
            return list(data["tags"])
        if isinstance(data, list):
            return data
        return []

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
        """High-speed write to a single declared script Memory Tag."""
        body: dict[str, Any] = {
            "path": path,
            "value": value,
            "quality": quality,
        }
        if timestamp_ns is not None:
            body["timestamp_ns"] = int(timestamp_ns)
        if origin is not None:
            body["origin"] = origin
        if trigger_depth:
            body["trigger_depth"] = int(trigger_depth)
        _, data = await self._request("POST", "/api/v1/memory-tags/write", payload=body)
        return data

    async def write_memory_tags_batch(
        self,
        writes: Sequence[Mapping[str, Any]],
        *,
        origin: str | None = None,
        trigger_depth: int = 0,
    ) -> dict[str, Any]:
        """Batch write to multiple declared script Memory Tags in one round-trip."""
        prepared: list[dict[str, Any]] = []
        for w in writes:
            item = dict(w)
            if origin is not None and "origin" not in item:
                item["origin"] = origin
            if trigger_depth and "trigger_depth" not in item:
                item["trigger_depth"] = int(trigger_depth)
            prepared.append(item)
        _, data = await self._request(
            "POST",
            "/api/v1/memory-tags/write",
            payload={"writes": prepared},
        )
        return data

    async def delete_memory_tag(self, tag_id_or_path: int | str) -> dict[str, Any]:
        encoded = urllib.parse.quote(str(tag_id_or_path), safe="")
        _, data = await self._request("DELETE", f"/api/v1/memory-tags/{encoded}")
        return data

    # ------------------------------------------------------------------
    # Derived Tags & Secondary Tag Configurations
    # ------------------------------------------------------------------

    async def upsert_derived_tag(
        self,
        rule_id: str,
        source_path: str,
        *,
        target_path: str | None = None,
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
        record_history: bool = True,
        sdt_deviation: float | None = None,
        enabled: bool = True,
    ) -> dict[str, Any]:
        """Hot-register or update a Derived Tag / Secondary Tag Configuration rule."""
        resolved_decimals = round_decimals if round_decimals is not None else decimal_places
        body: dict[str, Any] = {
            "id": rule_id,
            "source_path": source_path,
            "target_path": target_path,
            "alias": alias,
            "unit": unit,
            "scale": float(scale),
            "offset": float(offset),
            "record_history": bool(record_history),
            "enabled": bool(enabled),
        }
        if json_path is not None:
            body["json_path"] = json_path
        if bit_index is not None:
            body["bit_index"] = int(bit_index)
        if value_map is not None:
            body["value_map"] = {str(k): v for k, v in value_map.items()}
        if clamp_min is not None:
            body["clamp_min"] = float(clamp_min)
        if clamp_max is not None:
            body["clamp_max"] = float(clamp_max)
        if resolved_decimals is not None:
            body["round_decimals"] = int(resolved_decimals)
        if deadband is not None:
            body["deadband"] = float(deadband)
        if expression is not None:
            body["expression"] = expression
        if target_data_type is not None:
            body["target_data_type"] = target_data_type
        if sdt_deviation is not None:
            body["sdt_deviation"] = float(sdt_deviation)

        _, data = await self._request("POST", "/api/v1/derived-tags", payload=body)
        return data

    async def upsert_tag_config(
        self,
        rule_id: str,
        source_path: str,
        *,
        target_path: str | None = None,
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
        record_history: bool = True,
        sdt_deviation: float | None = None,
        enabled: bool = True,
    ) -> dict[str, Any]:
        """Alias for ``upsert_derived_tag()`` targeting ``/api/v1/tag-configs`` semantics."""
        return await self.upsert_derived_tag(
            rule_id,
            source_path,
            target_path=target_path,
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
            record_history=record_history,
            sdt_deviation=sdt_deviation,
            enabled=enabled,
        )

    async def list_derived_tags(self) -> list[dict[str, Any]]:
        _, data = await self._request("GET", "/api/v1/derived-tags")
        if isinstance(data, dict):
            if "derived_tags" in data:
                return list(data["derived_tags"])
            if "configs" in data:
                return list(data["configs"])
        if isinstance(data, list):
            return data
        return []

    async def list_tag_configs(self) -> list[dict[str, Any]]:
        _, data = await self._request("GET", "/api/v1/tag-configs")
        if isinstance(data, dict):
            if "configs" in data:
                return list(data["configs"])
            if "derived_tags" in data:
                return list(data["derived_tags"])
        if isinstance(data, list):
            return data
        return []

    async def preview_derived_tag(
        self,
        sample_value: Any = None,
        *,
        source_path: str | None = None,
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
        expression: str | None = None,
        target_data_type: str | None = None,
    ) -> dict[str, Any]:
        """Dry-run a derived tag pipeline (`POST /api/v1/derived-tags/preview`) without saving."""
        resolved_decimals = round_decimals if round_decimals is not None else decimal_places
        body: dict[str, Any] = {
            "alias": alias,
            "unit": unit,
            "scale": float(scale),
            "offset": float(offset),
        }
        if sample_value is not None:
            body["sample_value"] = sample_value
        if source_path is not None:
            body["source_path"] = source_path
        if json_path is not None:
            body["json_path"] = json_path
        if bit_index is not None:
            body["bit_index"] = int(bit_index)
        if value_map is not None:
            body["value_map"] = {str(k): v for k, v in value_map.items()}
        if clamp_min is not None:
            body["clamp_min"] = float(clamp_min)
        if clamp_max is not None:
            body["clamp_max"] = float(clamp_max)
        if resolved_decimals is not None:
            body["round_decimals"] = int(resolved_decimals)
        if expression is not None:
            body["expression"] = expression
        if target_data_type is not None:
            body["target_data_type"] = target_data_type

        _, data = await self._request("POST", "/api/v1/derived-tags/preview", payload=body)
        return data

    async def delete_derived_tag(self, rule_id: str) -> dict[str, Any]:
        encoded = urllib.parse.quote(rule_id, safe="")
        _, data = await self._request("DELETE", f"/api/v1/derived-tags/{encoded}")
        return data

    async def delete_tag_config(self, rule_id: str) -> dict[str, Any]:
        encoded = urllib.parse.quote(rule_id, safe="")
        _, data = await self._request("DELETE", f"/api/v1/tag-configs/{encoded}")
        return data

    # ------------------------------------------------------------------
    # Managed Python Sidecar Scripts
    # ------------------------------------------------------------------

    async def list_scripts(self) -> dict[str, Any]:
        """List all hosted Python scripts and managed worker status (`GET /api/v1/scripts`)."""
        _, data = await self._request("GET", "/api/v1/scripts")
        return data

    async def upsert_script(
        self,
        name: str,
        code: str,
        *,
        id: str | None = None,
        script_id: str | None = None,
        description: str = "",
        enabled: bool = True,
        timeout_ms: int = 5000,
        mode: str = "coalesce",
    ) -> dict[str, Any]:
        """Create or update a hosted Python script (`POST /api/v1/scripts`)."""
        resolved_id = id if id is not None else script_id
        body: dict[str, Any] = {
            "name": name,
            "code": code,
            "description": description,
            "enabled": bool(enabled),
            "timeout_ms": int(timeout_ms),
            "mode": mode,
        }
        if resolved_id is not None:
            body["id"] = resolved_id
        _, data = await self._request("POST", "/api/v1/scripts", payload=body)
        return data

    async def get_script(self, script_id: str) -> dict[str, Any]:
        """Fetch status and source code of a single hosted script (`GET /api/v1/scripts/{id}`)."""
        encoded = urllib.parse.quote(str(script_id), safe="")
        _, data = await self._request("GET", f"/api/v1/scripts/{encoded}")
        return data

    async def delete_script(self, script_id: str) -> dict[str, Any]:
        """Unload and delete a hosted script (`DELETE /api/v1/scripts/{id}`)."""
        encoded = urllib.parse.quote(str(script_id), safe="")
        _, data = await self._request("DELETE", f"/api/v1/scripts/{encoded}")
        return data

    async def enable_script(self, script_id: str) -> dict[str, Any]:
        """Enable a hosted script (`POST /api/v1/scripts/{id}/enable`)."""
        encoded = urllib.parse.quote(str(script_id), safe="")
        _, data = await self._request("POST", f"/api/v1/scripts/{encoded}/enable")
        return data

    async def disable_script(self, script_id: str) -> dict[str, Any]:
        """Disable and unload a hosted script (`POST /api/v1/scripts/{id}/disable`)."""
        encoded = urllib.parse.quote(str(script_id), safe="")
        _, data = await self._request("POST", f"/api/v1/scripts/{encoded}/disable")
        return data

    async def dry_run_script(
        self,
        script_id: str | None = None,
        *,
        tag_path: str,
        value: Any,
        previous_value: Any = None,
        quality: int = 192,
        mock_tags: Mapping[str, Any] | None = None,
        timeout_ms: int = 3000,
        code: str | None = None,
    ) -> dict[str, Any]:
        """Execute a sandboxed zero-side-effect dry-run (`POST /api/v1/scripts/[{id}/]dry-run`)."""
        body: dict[str, Any] = {
            "tag_path": tag_path,
            "value": value,
            "quality": int(quality),
            "mock_tags": dict(mock_tags or {}),
            "timeout_ms": int(timeout_ms),
        }
        if previous_value is not None:
            body["previous_value"] = previous_value
        if code is not None:
            body["code"] = code
        if script_id is None:
            path = "/api/v1/scripts/dry-run"
        else:
            encoded = urllib.parse.quote(str(script_id), safe="")
            path = f"/api/v1/scripts/{encoded}/dry-run"
        _, data = await self._request("POST", path, payload=body)
        return data

    async def get_script_logs(self, script_id: str, *, limit: int = 200) -> dict[str, Any]:
        """Retrieve recent logs and tracebacks for a hosted script (`GET /api/v1/scripts/{id}/logs`)."""
        encoded = urllib.parse.quote(str(script_id), safe="")
        _, data = await self._request(
            "GET",
            f"/api/v1/scripts/{encoded}/logs",
            query={"limit": int(limit)},
        )
        return data

    async def worker_status(self) -> dict[str, Any]:
        """Return managed Python sidecar worker status (`GET /api/v1/scripts/worker/status`)."""
        _, data = await self._request("GET", "/api/v1/scripts/worker/status")
        return data

    async def restart_worker(self) -> dict[str, Any]:
        """Restart the managed Python sidecar worker (`POST /api/v1/scripts/worker/restart`)."""
        _, data = await self._request("POST", "/api/v1/scripts/worker/restart")
        return data

    # ------------------------------------------------------------------
    # Binary Delta WebSocket Stream (`8B "SA" + 23B/Δ`)
    # ------------------------------------------------------------------

    async def stream_deltas(
        self,
        paths: Sequence[str] | None = None,
        *,
        subscribe_all: bool = False,
        last_seq: int | None = None,
    ) -> AsyncIterator[list[DecodedTagDelta]]:
        """Subscribe to ``paths`` (or all tags when ``subscribe_all=True``) over ``/ws/v1/tags``."""
        async with AsyncWsClient(
            self._ws_url(),
            extra_headers=self._auth_headers(),
            connect_timeout=self.timeout,
        ) as ws:
            if subscribe_all or paths is None:
                cmd: dict[str, Any] = {"op": "subscribe_all"}
            else:
                cmd = {"op": "subscribe", "paths": list(paths)}
            if last_seq is not None:
                cmd["last_seq"] = int(last_seq)
            await ws.send_json(cmd)

            while True:
                msg = await ws.recv()
                if msg is None:
                    break
                opcode, payload = msg
                if opcode == OPCODE_BINARY:
                    deltas = decode_delta_frame(payload)
                    if deltas:
                        yield deltas
                elif opcode == OPCODE_TEXT:
                    # Control ack frames such as {"op":"subscribed","tag_ids":[...]}
                    continue
