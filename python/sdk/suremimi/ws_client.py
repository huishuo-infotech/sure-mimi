"""Pure-stdlib ``asyncio`` RFC 6455 WebSocket client (zero external dependencies).

Supports:
- ``ws://`` and ``wss://`` endpoints with custom HTTP headers
- RFC 6455 HTTP/1.1 Upgrade handshake with ``Sec-WebSocket-Accept`` verification
- Masked client Text, Binary, Ping, Pong, and Close frames (7-bit, 16-bit, 64-bit lengths)
- Unmasked (and defensively masked) server frames with 7-bit, 16-bit, and 64-bit payload lengths
- Fragmented multi-frame messages and automatic Pong reply to server Ping frames
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import socket
import ssl
import struct
from typing import Any
from urllib.parse import urlsplit

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OPCODE_CONTINUATION = 0x0
OPCODE_TEXT = 0x1
OPCODE_BINARY = 0x2
OPCODE_CLOSE = 0x8
OPCODE_PING = 0x9
OPCODE_PONG = 0xA


class WebSocketError(RuntimeError):
    """Raised on RFC 6455 handshake or framing errors."""


def _apply_mask(data: bytes | bytearray, mask: bytes) -> bytes:
    out = bytearray(len(data))
    m0, m1, m2, m3 = mask[0], mask[1], mask[2], mask[3]
    for i, b in enumerate(data):
        rem = i & 3
        if rem == 0:
            out[i] = b ^ m0
        elif rem == 1:
            out[i] = b ^ m1
        elif rem == 2:
            out[i] = b ^ m2
        else:
            out[i] = b ^ m3
    return bytes(out)


def _compute_accept_key(sec_ws_key: str) -> str:
    digest = hashlib.sha1((sec_ws_key + WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def _encode_client_frame(opcode: int, payload: bytes) -> bytes:
    """Build a single FIN masked RFC 6455 client frame."""
    header = bytearray()
    header.append(0x80 | (opcode & 0x0F))
    length = len(payload)
    if length < 126:
        header.append(0x80 | length)
    elif length < 65536:
        header.append(0x80 | 126)
        header.extend(struct.pack(">H", length))
    else:
        header.append(0x80 | 127)
        header.extend(struct.pack(">Q", length))

    mask = os.urandom(4)
    header.extend(mask)
    if payload:
        header.extend(_apply_mask(payload, mask))
    return bytes(header)


class AsyncWsClient:
    """Minimal, RFC 6455-compliant ``asyncio`` WebSocket client using only Python stdlib."""

    def __init__(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        extra_headers: dict[str, str] | None = None,
        ssl_context: ssl.SSLContext | None = None,
        connect_timeout: float = 10.0,
    ) -> None:
        self.url = url
        merged_headers = dict(headers or {})
        if extra_headers:
            merged_headers.update(extra_headers)
        self.headers = merged_headers
        self.ssl_context = ssl_context
        self.connect_timeout = connect_timeout
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._send_lock = asyncio.Lock()
        self._closed = False

    @property
    def is_connected(self) -> bool:
        return self._writer is not None and not self._closed

    async def __aenter__(self) -> "AsyncWsClient":
        await self.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def connect(self) -> None:
        parsed = urlsplit(self.url)
        scheme = parsed.scheme.lower()
        if scheme not in ("ws", "wss"):
            raise WebSocketError(f"unsupported WebSocket scheme: {scheme!r}")

        host = parsed.hostname
        if not host:
            raise WebSocketError(f"missing host in WebSocket URL: {self.url!r}")
        port = parsed.port or (443 if scheme == "wss" else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        ssl_arg: ssl.SSLContext | None = None
        if scheme == "wss":
            ssl_arg = self.ssl_context or ssl.create_default_context()

        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host=host, port=port, ssl=ssl_arg),
            timeout=self.connect_timeout,
        )
        sock = writer.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
        self._reader = reader
        self._writer = writer
        self._closed = False

        sec_key = base64.b64encode(os.urandom(16)).decode("ascii")
        host_header = f"{host}:{port}" if parsed.port else host
        req_lines = [
            f"GET {path} HTTP/1.1",
            f"Host: {host_header}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {sec_key}",
            "Sec-WebSocket-Version: 13",
        ]
        for k, v in self.headers.items():
            req_lines.append(f"{k}: {v}")
        req_lines.append("")
        req_lines.append("")

        writer.write("\r\n".join(req_lines).encode("utf-8"))
        await writer.drain()

        raw_headers = await asyncio.wait_for(
            reader.readuntil(b"\r\n\r\n"),
            timeout=self.connect_timeout,
        )
        header_text = raw_headers.decode("iso-8859-1")
        lines = header_text.split("\r\n")
        status_line = lines[0] if lines else ""
        if not status_line.startswith("HTTP/1.1 101"):
            await self._abort_transport()
            raise WebSocketError(f"WebSocket handshake failed: {status_line!r}")

        resp_headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                resp_headers[k.strip().lower()] = v.strip()

        expected_accept = _compute_accept_key(sec_key)
        actual_accept = resp_headers.get("sec-websocket-accept", "")
        if actual_accept != expected_accept:
            await self._abort_transport()
            raise WebSocketError(
                f"invalid Sec-WebSocket-Accept header: expected {expected_accept!r}, got {actual_accept!r}"
            )

    async def _abort_transport(self) -> None:
        self._closed = True
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                pass
            self._writer = None
            self._reader = None

    async def send_frame(self, opcode: int, payload: bytes) -> None:
        async with self._send_lock:
            if self._writer is None or self._closed:
                raise WebSocketError("WebSocket is not connected")
            frame = _encode_client_frame(opcode, payload)
            self._writer.write(frame)
            await self._writer.drain()

    async def send_text(self, text: str) -> None:
        await self.send_frame(OPCODE_TEXT, text.encode("utf-8"))

    async def send_json(self, obj: Any) -> None:
        await self.send_text(json.dumps(obj, separators=(",", ":")))

    async def send_binary(self, data: bytes) -> None:
        await self.send_frame(OPCODE_BINARY, data)

    async def send_ping(self, payload: bytes = b"") -> None:
        await self.send_frame(OPCODE_PING, payload)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        if self._closed:
            return
        if self._writer is not None:
            payload = struct.pack(">H", code) + reason.encode("utf-8")
            try:
                await self.send_frame(OPCODE_CLOSE, payload)
            except Exception:
                pass
        await self._abort_transport()

    async def _read_single_frame(self) -> tuple[bool, int, bytes] | None:
        if self._reader is None or self._closed:
            return None
        try:
            head = await self._reader.readexactly(2)
        except (asyncio.IncompleteReadError, ConnectionError):
            self._closed = True
            return None

        b0, b1 = head[0], head[1]
        fin = (b0 & 0x80) != 0
        opcode = b0 & 0x0F
        masked = (b1 & 0x80) != 0
        length = b1 & 0x7F

        if length == 126:
            ext = await self._reader.readexactly(2)
            length = struct.unpack(">H", ext)[0]
        elif length == 127:
            ext = await self._reader.readexactly(8)
            length = struct.unpack(">Q", ext)[0]

        mask_key = await self._reader.readexactly(4) if masked else None
        payload = await self._reader.readexactly(length) if length > 0 else b""
        if mask_key is not None and payload:
            payload = _apply_mask(payload, mask_key)
        return fin, opcode, payload

    async def recv(self) -> tuple[int, bytes] | None:
        """Receive the next complete data message ``(opcode, payload)``.

        Returns ``None`` when the remote peer closes the connection cleanly.
        Control frames (Ping/Pong/Close) are handled transparently.
        """
        frag_opcode: int | None = None
        frag_chunks: list[bytes] = []

        while True:
            frame = await self._read_single_frame()
            if frame is None:
                return None
            fin, opcode, payload = frame

            if opcode == OPCODE_PING:
                if not self._closed:
                    await self.send_frame(OPCODE_PONG, payload)
                continue
            if opcode == OPCODE_PONG:
                continue
            if opcode == OPCODE_CLOSE:
                if not self._closed and self._writer is not None:
                    try:
                        await self.send_frame(OPCODE_CLOSE, payload[:2])
                    except Exception:
                        pass
                await self._abort_transport()
                return None

            if opcode in (OPCODE_TEXT, OPCODE_BINARY):
                if fin and frag_opcode is None:
                    return opcode, payload
                frag_opcode = opcode
                frag_chunks = [payload]
            elif opcode == OPCODE_CONTINUATION:
                if frag_opcode is None:
                    raise WebSocketError("unexpected continuation frame without initial data frame")
                frag_chunks.append(payload)
                if fin:
                    full_opcode = frag_opcode
                    full_payload = b"".join(frag_chunks)
                    frag_opcode = None
                    frag_chunks = []
                    return full_opcode, full_payload
            else:
                raise WebSocketError(f"unsupported WebSocket opcode: {opcode:#x}")
