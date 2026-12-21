"""Zero-Dependency YAML-Driven Industrial TCP Framing, Telegram Parsing & Server/Client Engine.

Designed for lightweight SureMimi edge takeover & protocol bridging without requiring an
external database or third-party pip packages (Python 3.11+ stdlib only; uses PyYAML if
installed and falls back seamlessly to a built-in YAML subset parser).

Supported TCP transport roles:
- ``server``: Listen for inbound PLC / scanner / device TCP connections (e.g. Siemens LinkSynk)
- ``client``: Dial remote device with exponential-backoff auto-reconnect, optional connect
  handshake payload, and optional periodic heartbeat

Supported wire framing modes:
- ``fixed_length``: Exact N-byte frames (e.g. LinkSynk 62B header + fixed body)
- ``delimiter``: Split by delimiter bytes (``\\r\\n``, ``\\n``, ``\\0``, hex), optional start marker
- ``stx_etx``: Start/End byte framing with optional trailing checksum bytes
- ``length_prefixed``: Binary or ASCII-decimal length header (big/little endian, optional prefix/trailer)
- ``header_body``: Fixed header containing a dynamic body-length field
- ``raw_chunk``: Deliver raw socket read chunks directly

Supported declarative telegram parsers & symmetric reply builders:
- ``fixed_fields``: Fixed-width text & binary struct fields, nested groups, and ``dispatch_field`` variants
- ``delimited_fields``: Separator-split columns or ``key=value`` pairs
- ``regex``: Named regex capture groups with type conversion
- ``json``: UTF-8 JSON object payloads
- ``raw``: Pass-through raw bytes / text
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import socket
import struct
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping, Sequence

_LOGGER = logging.getLogger("suremimi.tcp")

# ---------------------------------------------------------------------------
# Environment Interpolation & Zero-Dependency YAML Loader
# ---------------------------------------------------------------------------

_ENV_EXPR_RE = re.compile(r"\$\$(?=\{)|\$\{([^}]+)\}")


def interpolate_env_vars(text: str, env: Mapping[str, str] | None = None) -> str:
    """Expand ``${VAR}``, ``${VAR:-default}``, ``${VAR:?err}``, and ``$$`` outside comments."""
    lookup = os.environ if env is None else env
    out_lines: list[str] = []

    for line in text.splitlines(keepends=True):
        # Split trailing comment outside quotes so commented docs never trigger missing-env errors
        in_single = False
        in_double = False
        comment_idx: int | None = None
        i = 0
        while i < len(line):
            ch = line[i]
            if ch == "\\" and in_double and i + 1 < len(line):
                i += 2
                continue
            if ch == "'" and not in_double:
                in_single = not in_single
            elif ch == '"' and not in_single:
                in_double = not in_double
            elif ch == "#" and not in_single and not in_double:
                if i == 0 or line[i - 1].isspace():
                    comment_idx = i
                    break
            i += 1

        code_part = line if comment_idx is None else line[:comment_idx]
        comment_part = "" if comment_idx is None else line[comment_idx:]

        def _replace(match: re.Match[str]) -> str:
            if match.group(0) == "$$":
                return "$"
            expr = match.group(1)
            if ":-" in expr:
                var, default = expr.split(":-", 1)
                val = lookup.get(var.strip())
                return val if val else default
            if ":?" in expr:
                var, err_msg = expr.split(":?", 1)
                val = lookup.get(var.strip())
                if not val:
                    raise ValueError(
                        f"missing required environment variable `{var.strip()}`: "
                        f"{err_msg.strip() or 'required'}"
                    )
                return val
            return lookup.get(expr.strip(), "")

        out_lines.append(_ENV_EXPR_RE.sub(_replace, code_part) + comment_part)

    return "".join(out_lines)


def _strip_yaml_comment(line: str) -> str:
    in_single = False
    in_double = False
    i = 0
    while i < len(line):
        ch = line[i]
        if ch == "\\" and in_double and i + 1 < len(line):
            i += 2
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if i == 0 or line[i - 1].isspace():
                return line[:i].rstrip()
        i += 1
    return line.rstrip()


def _split_top_level(text: str, sep: str = ",") -> list[str]:
    parts: list[str] = []
    cur: list[str] = []
    depth = 0
    in_single = False
    in_double = False
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "\\" and in_double and i + 1 < len(text):
            cur.append(ch)
            cur.append(text[i + 1])
            i += 2
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
            cur.append(ch)
        elif ch == '"' and not in_single:
            in_double = not in_double
            cur.append(ch)
        elif not in_single and not in_double:
            if ch in "[{":
                depth += 1
                cur.append(ch)
            elif ch in "]}":
                depth = max(0, depth - 1)
                cur.append(ch)
            elif ch == sep and depth == 0:
                parts.append("".join(cur).strip())
                cur = []
            else:
                cur.append(ch)
        else:
            cur.append(ch)
        i += 1
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


def _find_key_colon(text: str) -> int:
    in_single = False
    in_double = False
    depth = 0
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "\\" and in_double and i + 1 < len(text):
            i += 2
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif not in_single and not in_double:
            if ch in "[{":
                depth += 1
            elif ch in "]}":
                depth = max(0, depth - 1)
            elif ch == ":" and depth == 0:
                if i + 1 == len(text) or text[i + 1].isspace():
                    return i
        i += 1
    return -1


def _parse_yaml_scalar(raw: str) -> Any:
    s = raw.strip()
    if not s or s in ("null", "Null", "NULL", "~"):
        return None
    if s in ("true", "True", "TRUE"):
        return True
    if s in ("false", "False", "FALSE"):
        return False
    if len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        # Decode standard JSON/YAML double-quoted escape sequences (\r, \n, \0, \xNN, \uNNNN)
        inner = s[1:-1]
        out: list[str] = []
        i = 0
        while i < len(inner):
            ch = inner[i]
            if ch == "\\" and i + 1 < len(inner):
                nxt = inner[i + 1]
                if nxt == "n":
                    out.append("\n")
                    i += 2
                elif nxt == "r":
                    out.append("\r")
                    i += 2
                elif nxt == "t":
                    out.append("\t")
                    i += 2
                elif nxt == "0":
                    out.append("\x00")
                    i += 2
                elif nxt in ('"', "\\", "/"):
                    out.append(nxt)
                    i += 2
                elif nxt == "x" and i + 3 < len(inner):
                    out.append(chr(int(inner[i + 2 : i + 4], 16)))
                    i += 4
                elif nxt == "u" and i + 5 < len(inner):
                    out.append(chr(int(inner[i + 2 : i + 6], 16)))
                    i += 6
                else:
                    out.append(nxt)
                    i += 2
            else:
                out.append(ch)
                i += 1
        return "".join(out)
    if len(s) >= 2 and s[0] == "'" and s[-1] == "'":
        return s[1:-1].replace("''", "'")
    if s.startswith("[") and s.endswith("]"):
        inner = s[1:-1].strip()
        if not inner:
            return []
        return [_parse_yaml_scalar(p) for p in _split_top_level(inner, ",")]
    if s.startswith("{") and s.endswith("}"):
        inner = s[1:-1].strip()
        if not inner:
            return {}
        obj: dict[str, Any] = {}
        for item in _split_top_level(inner, ","):
            colon = _find_key_colon(item)
            if colon < 0:
                raise ValueError(f"invalid inline YAML mapping item: {item!r}")
            k = str(_parse_yaml_scalar(item[:colon]))
            v = _parse_yaml_scalar(item[colon + 1 :])
            obj[k] = v
        return obj
    if re.fullmatch(r"[-+]?0x[0-9a-fA-F]+", s):
        return int(s, 16)
    if re.fullmatch(r"[-+]?\d+", s):
        return int(s)
    if re.fullmatch(r"[-+]?(?:\d+\.\d*|\.\d+)(?:[eE][-+]?\d+)?", s):
        return float(s)
    return s


def parse_yaml_stdlib(text: str) -> Any:
    """Pure Python stdlib YAML subset parser (mappings, sequences, inline collections, scalars)."""
    lines: list[tuple[int, str]] = []
    for raw_line in text.splitlines():
        cleaned = _strip_yaml_comment(raw_line)
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        content = cleaned[indent:]
        if content in ("---", "..."):
            continue
        lines.append((indent, content))

    if not lines:
        return {}

    def _parse_block(idx: int, min_indent: int) -> tuple[Any, int]:
        indent, content = lines[idx]
        if content.startswith("- ") or content == "-":
            return _parse_seq(idx, indent)
        return _parse_map(idx, indent)

    def _parse_seq(idx: int, seq_indent: int) -> tuple[list[Any], int]:
        items: list[Any] = []
        n = len(lines)
        while idx < n:
            indent, content = lines[idx]
            if indent < seq_indent:
                break
            if indent > seq_indent or not (content.startswith("- ") or content == "-"):
                break
            rest = content[2:].strip() if content.startswith("- ") else ""
            item_indent = indent + 2
            idx += 1
            if not rest:
                if idx < n and lines[idx][0] > indent:
                    val, idx = _parse_block(idx, lines[idx][0])
                else:
                    val = None
                items.append(val)
                continue

            colon = _find_key_colon(rest)
            if colon >= 0 and not rest.startswith(("{", "[", '"', "'")):
                entry: dict[str, Any] = {}
                key = str(_parse_yaml_scalar(rest[:colon]))
                val_part = rest[colon + 1 :].strip()
                if val_part:
                    entry[key] = _parse_yaml_scalar(val_part)
                elif idx < n and lines[idx][0] > item_indent:
                    entry[key], idx = _parse_block(idx, lines[idx][0])
                else:
                    entry[key] = None
                if idx < n and lines[idx][0] >= item_indent:
                    sub_map, idx = _parse_map(idx, lines[idx][0])
                    entry.update(sub_map)
                items.append(entry)
            else:
                items.append(_parse_yaml_scalar(rest))
        return items, idx

    def _parse_map(idx: int, map_indent: int) -> tuple[dict[str, Any], int]:
        mapping: dict[str, Any] = {}
        n = len(lines)
        while idx < n:
            indent, content = lines[idx]
            if indent < map_indent:
                break
            if indent > map_indent:
                break
            if content.startswith("- ") or content == "-":
                break
            colon = _find_key_colon(content)
            if colon < 0:
                raise ValueError(f"invalid YAML mapping line: {content!r}")
            key = str(_parse_yaml_scalar(content[:colon]))
            val_part = content[colon + 1 :].strip()
            idx += 1
            if val_part:
                mapping[key] = _parse_yaml_scalar(val_part)
            elif idx < n and lines[idx][0] > map_indent:
                val, idx = _parse_block(idx, lines[idx][0])
                mapping[key] = val
            elif idx < n and lines[idx][0] == map_indent and (
                lines[idx][1].startswith("- ") or lines[idx][1] == "-"
            ):
                val, idx = _parse_seq(idx, map_indent)
                mapping[key] = val
            else:
                mapping[key] = None
        return mapping, idx

    result, _ = _parse_block(0, lines[0][0])
    return result


def parse_yaml_text(text: str, *, env: Mapping[str, str] | None = None) -> Any:
    """Parse YAML text with ``${ENV:-default}`` expansion (uses PyYAML if available, else stdlib)."""
    expanded = interpolate_env_vars(text, env=env)
    try:
        import yaml  # type: ignore[import-untyped]

        loaded = yaml.safe_load(expanded)
        return {} if loaded is None else loaded
    except ImportError:
        return parse_yaml_stdlib(expanded)


def load_yaml_file(path: str | Path, *, env: Mapping[str, str] | None = None) -> Any:
    """Read and parse a YAML file from disk."""
    p = Path(path)
    return parse_yaml_text(p.read_text(encoding="utf-8"), env=env)


# ---------------------------------------------------------------------------
# Byte Helpers & Binary Struct Type Registry
# ---------------------------------------------------------------------------

_BINARY_TYPES: dict[str, tuple[str, int]] = {
    "u8": (">B", 1),
    "i8": (">b", 1),
    "u16be": (">H", 2),
    "u16le": ("<H", 2),
    "i16be": (">h", 2),
    "i16le": ("<h", 2),
    "u32be": (">I", 4),
    "u32le": ("<I", 4),
    "i32be": (">i", 4),
    "i32le": ("<i", 4),
    "u64be": (">Q", 8),
    "u64le": ("<Q", 8),
    "i64be": (">q", 8),
    "i64le": ("<q", 8),
    "f32be": (">f", 4),
    "f32le": ("<f", 4),
    "f64be": (">d", 8),
    "f64le": ("<d", 8),
}


def decode_bytes_spec(
    raw: bytes | str | None,
    *,
    hex_str: str | None = None,
    encoding: str = "utf-8",
) -> bytes:
    if hex_str:
        cleaned = re.sub(r"[\s:_-]+", "", str(hex_str))
        return bytes.fromhex(cleaned)
    if raw is None:
        return b""
    if isinstance(raw, bytes):
        return raw
    s = str(raw)
    # Support literal escape sequences like "\\r\\n" or "\\0" when passed from YAML/single quotes
    if "\\" in s:
        s = (
            s.replace("\\r", "\r")
            .replace("\\n", "\n")
            .replace("\\t", "\t")
            .replace("\\0", "\x00")
        )
        s = re.sub(r"\\x([0-9a-fA-F]{2})", lambda m: chr(int(m.group(1), 16)), s)
    return s.encode(encoding, errors="latin-1")


def _set_nested(target: dict[str, Any], path: str, value: Any) -> None:
    if "." not in path:
        target[path] = value
        return
    parts = [p for p in path.split(".") if p]
    cur = target
    for p in parts[:-1]:
        nxt = cur.get(p)
        if not isinstance(nxt, dict):
            nxt = {}
            cur[p] = nxt
        cur = nxt
    cur[parts[-1]] = value


def _get_nested(source: Mapping[str, Any], path: str, default: Any = None) -> Any:
    if path in source:
        return source[path]
    if "." not in path:
        return default
    cur: Any = source
    for part in path.split("."):
        if isinstance(cur, Mapping) and part in cur:
            cur = cur[part]
        else:
            return default
    return cur


def _coerce_text_value(
    text: str,
    field_type: str,
    *,
    scale: float | None = None,
    default: Any = None,
) -> Any:
    ft = field_type.lower()
    if ft in ("str", "string", "text"):
        return text
    if ft in ("int", "integer", "i32", "i64"):
        s = text.strip()
        if not s:
            return 0 if default is None else default
        val = int(s, 0) if s.lower().startswith("0x") else int(s)
        return val * scale if scale is not None else val
    if ft in ("float", "double", "f32", "f64", "number"):
        s = text.strip()
        if not s:
            return 0.0 if default is None else default
        val = float(s)
        if scale is not None:
            val = round(val * scale, 10)
        return val
    if ft in ("bool", "boolean"):
        s = text.strip().lower()
        if not s:
            return False if default is None else bool(default)
        return s in ("1", "true", "yes", "y", "on", "ok", "t")
    return text


# ---------------------------------------------------------------------------
# Framing Specification & Async Stream Reader / Wire Encoder
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class FramingConfig:
    """Wire-level TCP stream framing rules loaded from YAML."""

    mode: str = "delimiter"
    # fixed_length
    length: int = 0
    # delimiter / stx_etx
    delimiter: bytes = b"\r\n"
    start_delimiter: bytes = b""
    strip_delimiter: bool = True
    checksum_bytes: int = 0
    # length_prefixed / header_body
    header_length: int = 0
    length_offset: int = 0
    length_size: int = 4
    length_format: str = "binary"  # "binary" | "ascii_decimal"
    byte_order: str = "big"  # "big" | "little"
    length_includes_header: bool = False
    length_adjustment: int = 0
    trailer_bytes: int = 0
    # common guard
    max_frame_bytes: int = 65_536

    @classmethod
    def from_dict(cls, data: Mapping[str, Any] | str | None, *, encoding: str = "utf-8") -> "FramingConfig":
        if data is None:
            return cls()
        if isinstance(data, str):
            return cls(mode=data.strip().lower())
        mode = str(data.get("mode", data.get("type", "delimiter"))).strip().lower()
        if mode == "stx_etx":
            start = decode_bytes_spec(
                data.get("start_delimiter", data.get("start")),
                hex_str=data.get("start_hex", "02"),
                encoding=encoding,
            )
            end = decode_bytes_spec(
                data.get("delimiter", data.get("end_delimiter", data.get("end"))),
                hex_str=data.get("end_hex", data.get("delimiter_hex", "03")),
                encoding=encoding,
            )
            return cls(
                mode="stx_etx",
                start_delimiter=start,
                delimiter=end,
                strip_delimiter=bool(data.get("strip_delimiter", True)),
                checksum_bytes=int(data.get("checksum_bytes", 0)),
                max_frame_bytes=int(data.get("max_frame_bytes", 65_536)),
            )

        delim = decode_bytes_spec(
            data.get("delimiter", "\r\n" if mode == "delimiter" else ""),
            hex_str=data.get("delimiter_hex"),
            encoding=encoding,
        )
        start = decode_bytes_spec(
            data.get("start_delimiter", data.get("start")),
            hex_str=data.get("start_hex"),
            encoding=encoding,
        )
        return cls(
            mode=mode,
            length=int(data.get("length", data.get("frame_len", 0))),
            delimiter=delim,
            start_delimiter=start,
            strip_delimiter=bool(data.get("strip_delimiter", True)),
            checksum_bytes=int(data.get("checksum_bytes", 0)),
            header_length=int(data.get("header_length", 0)),
            length_offset=int(data.get("length_offset", 0)),
            length_size=int(data.get("length_size", data.get("header_bytes", 4))),
            length_format=str(data.get("length_format", "binary")).strip().lower(),
            byte_order=str(data.get("byte_order", "big")).strip().lower(),
            length_includes_header=bool(data.get("length_includes_header", False)),
            length_adjustment=int(data.get("length_adjustment", 0)),
            trailer_bytes=int(data.get("trailer_bytes", 0)),
            max_frame_bytes=int(data.get("max_frame_bytes", 65_536)),
        )

    def validate(self) -> None:
        valid = {
            "fixed_length",
            "delimiter",
            "stx_etx",
            "length_prefixed",
            "header_body",
            "raw_chunk",
        }
        if self.mode not in valid:
            raise ValueError(f"unsupported TCP framing mode `{self.mode}` (expected {sorted(valid)})")
        if self.mode == "fixed_length" and self.length <= 0:
            raise ValueError("fixed_length framing requires `length > 0`")
        if self.mode in ("delimiter", "stx_etx") and not self.delimiter:
            raise ValueError(f"{self.mode} framing requires a non-empty `delimiter`")
        if self.mode == "length_prefixed":
            if self.length_format == "binary" and self.length_size not in (1, 2, 4):
                raise ValueError("binary length_prefixed framing requires `length_size` in {1, 2, 4}")
            if self.length_format == "ascii_decimal" and self.length_size <= 0:
                raise ValueError("ascii_decimal length_prefixed framing requires `length_size > 0`")
        if self.mode == "header_body":
            if self.header_length <= 0:
                raise ValueError("header_body framing requires `header_length > 0`")
            if self.length_offset + self.length_size > self.header_length:
                raise ValueError("header_body `length_offset + length_size` exceeds `header_length`")
        if self.max_frame_bytes <= 0:
            raise ValueError("`max_frame_bytes` must be > 0")

    def decode_length_field(self, raw_len: bytes) -> int:
        if self.length_format == "ascii_decimal":
            text = raw_len.decode("ascii", errors="strict").strip()
            return int(text)
        if self.byte_order == "little":
            return int.from_bytes(raw_len, "little", signed=False)
        return int.from_bytes(raw_len, "big", signed=False)

    def encode_length_field(self, length_value: int) -> bytes:
        if self.length_format == "ascii_decimal":
            return f"{length_value:0{self.length_size}d}".encode("ascii")
        if self.byte_order == "little":
            return int(length_value).to_bytes(self.length_size, "little", signed=False)
        return int(length_value).to_bytes(self.length_size, "big", signed=False)

    def wrap_outbound(self, payload: bytes, *, pad_byte: bytes = b"-") -> bytes:
        """Apply wire framing to an outbound response/request payload."""
        if self.mode == "fixed_length":
            if len(payload) > self.length:
                return payload[: self.length]
            if len(payload) < self.length:
                pad = (pad_byte or b"\x00")[:1]
                return payload + pad * (self.length - len(payload))
            return payload
        if self.mode in ("delimiter", "stx_etx"):
            out = payload
            if self.start_delimiter and not out.startswith(self.start_delimiter):
                out = self.start_delimiter + out
            if self.delimiter and not out.endswith(self.delimiter):
                out = out + self.delimiter
            return out
        if self.mode == "length_prefixed":
            hdr_total = self.length_offset + self.length_size
            len_val = len(payload) + (hdr_total if self.length_includes_header else 0) - self.length_adjustment
            prefix = b"\x00" * self.length_offset
            trailer = b"\x00" * self.trailer_bytes
            return prefix + self.encode_length_field(max(0, len_val)) + payload + trailer
        return payload


class TcpFrameReader:
    """Stateful async TCP frame extractor handling partial reads & sticky coalesced packets."""

    def __init__(self, reader: asyncio.StreamReader, framing: FramingConfig) -> None:
        self._reader = reader
        self._framing = framing
        self._buf = bytearray()

    async def read_frame(self) -> bytes | None:
        """Read one complete frame according to ``FramingConfig``. Returns ``None`` on clean EOF."""
        f = self._framing
        mode = f.mode

        if mode == "raw_chunk":
            chunk = await self._reader.read(f.max_frame_bytes)
            return chunk if chunk else None

        if mode == "fixed_length":
            return await self._read_exact_or_eof(f.length)

        if mode in ("delimiter", "stx_etx"):
            return await self._read_delimited()

        if mode == "length_prefixed":
            hdr_size = f.length_offset + f.length_size
            hdr = await self._read_exact_or_eof(hdr_size)
            if hdr is None:
                return None
            declared = f.decode_length_field(hdr[f.length_offset : hdr_size])
            body_len = (
                declared - hdr_size + f.length_adjustment
                if f.length_includes_header
                else declared + f.length_adjustment
            )
            if body_len < 0 or body_len + f.trailer_bytes > f.max_frame_bytes:
                raise ValueError(
                    f"length_prefixed frame size out of bounds: declared={declared}, body_len={body_len}"
                )
            body = await self._read_exact_or_eof(body_len) if body_len > 0 else b""
            if body is None:
                raise EOFError("unexpected EOF reading length_prefixed body")
            if f.trailer_bytes > 0:
                tr = await self._read_exact_or_eof(f.trailer_bytes)
                if tr is None:
                    raise EOFError("unexpected EOF reading length_prefixed trailer")
            return body

        if mode == "header_body":
            hdr = await self._read_exact_or_eof(f.header_length)
            if hdr is None:
                return None
            declared = f.decode_length_field(
                hdr[f.length_offset : f.length_offset + f.length_size]
            )
            body_len = declared + f.length_adjustment
            if body_len < 0 or f.header_length + body_len > f.max_frame_bytes:
                raise ValueError(
                    f"header_body frame size out of bounds: declared={declared}, body_len={body_len}"
                )
            body = await self._read_exact_or_eof(body_len) if body_len > 0 else b""
            if body is None:
                raise EOFError("unexpected EOF reading header_body payload")
            return hdr + body

        raise ValueError(f"unsupported framing mode `{mode}`")

    async def _fill(self) -> bool:
        chunk = await self._reader.read(min(8192, self._framing.max_frame_bytes))
        if not chunk:
            return False
        self._buf.extend(chunk)
        return True

    async def _read_exact_or_eof(self, n: int) -> bytes | None:
        while len(self._buf) < n:
            if not await self._fill():
                if not self._buf:
                    return None
                raise EOFError(f"incomplete TCP frame: expected {n} bytes, got {len(self._buf)}")
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    async def _read_delimited(self) -> bytes | None:
        f = self._framing
        start = f.start_delimiter
        delim = f.delimiter
        csum = f.checksum_bytes

        while True:
            if start:
                s_idx = self._buf.find(start)
                if s_idx > 0:
                    del self._buf[:s_idx]
                elif s_idx < 0:
                    # Keep only potential partial start marker suffix
                    keep = max(0, len(start) - 1)
                    if keep < len(self._buf):
                        del self._buf[: len(self._buf) - keep]
                    if not await self._fill():
                        return None
                    continue
                search_from = len(start)
            else:
                search_from = 0

            d_idx = self._buf.find(delim, search_from)
            if d_idx >= 0:
                frame_end = d_idx + len(delim) + csum
                while len(self._buf) < frame_end:
                    if not await self._fill():
                        raise EOFError("unexpected EOF waiting for delimiter checksum bytes")
                raw_frame = bytes(self._buf[:frame_end])
                del self._buf[:frame_end]
                if f.strip_delimiter:
                    s_off = len(start) if start else 0
                    return raw_frame[s_off:d_idx]
                return raw_frame

            if len(self._buf) > f.max_frame_bytes:
                raise ValueError(
                    f"TCP delimiter frame exceeded max_frame_bytes ({f.max_frame_bytes})"
                )
            if not await self._fill():
                if not self._buf:
                    return None
                # Deliver trailing unterminated bytes if no start delimiter was required
                if not start:
                    rem = bytes(self._buf)
                    self._buf.clear()
                    return rem
                return None


# ---------------------------------------------------------------------------
# Declarative Telegram Field Schema, Parser & Symmetric Reply Encoder
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class FieldSpec:
    name: str
    field_type: str = "str"
    offset: int | None = None
    length: int = 0
    index: int | None = None
    trim_right: str | None = None
    trim_left: str | None = None
    trim: bool = False
    pad_char: str = " "
    pad_align: str = "left"  # "left" (value on left, pad right) | "right" (pad left, value on right)
    scale: float | None = None
    default: Any = None
    const: Any = None
    copy_from: str | None = None
    fmt: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any], *, group_prefix: str = "") -> "FieldSpec":
        raw_name = str(data["name"]).strip()
        full_name = f"{group_prefix}.{raw_name}" if group_prefix else raw_name
        ftype = str(data.get("type", "str")).strip().lower()
        length = int(data.get("length", data.get("len", 0)))
        if length == 0 and ftype in _BINARY_TYPES:
            length = _BINARY_TYPES[ftype][1]
        offset = int(data["offset"]) if data.get("offset") is not None else None
        index = int(data["index"]) if data.get("index") is not None else None
        scale = float(data["scale"]) if data.get("scale") is not None else None
        return cls(
            name=full_name,
            field_type=ftype,
            offset=offset,
            length=length,
            index=index,
            trim_right=data.get("trim_right"),
            trim_left=data.get("trim_left"),
            trim=bool(data.get("trim", False)),
            pad_char=str(data.get("pad_char", " ")),
            pad_align=str(data.get("pad_align", "left")).strip().lower(),
            scale=scale,
            default=data.get("default"),
            const=data.get("const"),
            copy_from=data.get("copy_from"),
            fmt=data.get("format"),
        )


def _flatten_field_specs(
    raw_fields: Sequence[Mapping[str, Any]] | None,
    *,
    group_prefix: str = "",
) -> list[FieldSpec]:
    specs: list[FieldSpec] = []
    if not raw_fields:
        return specs
    for item in raw_fields:
        if "group" in item and isinstance(item.get("fields"), list):
            grp = str(item["group"]).strip()
            next_prefix = f"{group_prefix}.{grp}" if group_prefix else grp
            specs.extend(_flatten_field_specs(item["fields"], group_prefix=next_prefix))
        else:
            specs.append(FieldSpec.from_dict(item, group_prefix=group_prefix))
    return specs


@dataclass(slots=True)
class ResponseTemplate:
    mode: str = "fixed_fields"  # fixed_fields | delimited_fields | json | text | raw
    fields: list[FieldSpec] = field(default_factory=list)
    separator: str = ","
    pad_char: str = "-"
    total_length: int = 0
    framing: FramingConfig | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any] | None, *, encoding: str = "utf-8") -> "ResponseTemplate":
        if not data:
            return cls(mode="raw")
        mode = str(data.get("mode", data.get("type", "fixed_fields"))).strip().lower()
        framing = (
            FramingConfig.from_dict(data["framing"], encoding=encoding)
            if isinstance(data.get("framing"), (Mapping, str))
            else None
        )
        return cls(
            mode=mode,
            fields=_flatten_field_specs(data.get("fields")),
            separator=str(data.get("separator", ",")),
            pad_char=str(data.get("pad_char", "-")),
            total_length=int(data.get("total_length", data.get("length", 0))),
            framing=framing,
        )


@dataclass(slots=True)
class TelegramSchema:
    """Declarative telegram structure parser & symmetric reply encoder."""

    mode: str = "raw"  # fixed_fields | delimited_fields | regex | json | raw
    encoding: str = "utf-8"
    # fixed_fields
    header: list[FieldSpec] = field(default_factory=list)
    fields: list[FieldSpec] = field(default_factory=list)
    dispatch_field: str | None = None
    variants: dict[str, list[FieldSpec]] = field(default_factory=dict)
    default_trim_right: str | None = None
    # delimited_fields
    separator: str = ","
    key_value_sep: str | None = None
    # regex
    pattern: str | None = None
    types: dict[str, str] = field(default_factory=dict)
    # reply templates
    response: ResponseTemplate | None = None
    templates: dict[str, ResponseTemplate] = field(default_factory=dict)
    _compiled_regex: re.Pattern[str] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        if self.pattern:
            self._compiled_regex = re.compile(self.pattern)

    @classmethod
    def from_dict(
        cls,
        parser_cfg: Mapping[str, Any] | None,
        response_cfg: Mapping[str, Any] | None = None,
        *,
        encoding: str = "utf-8",
    ) -> "TelegramSchema":
        pc = parser_cfg or {}
        mode = str(pc.get("mode", pc.get("type", "raw"))).strip().lower()
        variants_raw = pc.get("variants") or {}
        variants: dict[str, list[FieldSpec]] = {}
        if isinstance(variants_raw, Mapping):
            for vname, vfields in variants_raw.items():
                if isinstance(vfields, Mapping) and isinstance(vfields.get("fields"), list):
                    variants[str(vname)] = _flatten_field_specs(vfields["fields"])
                elif isinstance(vfields, list):
                    variants[str(vname)] = _flatten_field_specs(vfields)

        response: ResponseTemplate | None = None
        templates: dict[str, ResponseTemplate] = {}
        if isinstance(response_cfg, Mapping):
            if "templates" in response_cfg and isinstance(response_cfg["templates"], Mapping):
                for tname, tcfg in response_cfg["templates"].items():
                    if isinstance(tcfg, Mapping):
                        templates[str(tname)] = ResponseTemplate.from_dict(tcfg, encoding=encoding)
            if "fields" in response_cfg or "mode" in response_cfg or "type" in response_cfg:
                response = ResponseTemplate.from_dict(response_cfg, encoding=encoding)

        raw_types = pc.get("types") or {}
        types_map = {str(k): str(v) for k, v in raw_types.items()} if isinstance(raw_types, Mapping) else {}

        return cls(
            mode=mode,
            encoding=encoding,
            header=_flatten_field_specs(pc.get("header")),
            fields=_flatten_field_specs(pc.get("fields")),
            dispatch_field=str(pc["dispatch_field"]) if pc.get("dispatch_field") else None,
            variants=variants,
            default_trim_right=pc.get("trim_right"),
            separator=str(pc.get("separator", ",")),
            key_value_sep=str(pc["key_value_sep"]) if pc.get("key_value_sep") else None,
            pattern=str(pc["pattern"]) if pc.get("pattern") else None,
            types=types_map,
            response=response,
            templates=templates,
        )

    def parse(self, raw: bytes) -> tuple[dict[str, Any], str | None, str]:
        """Parse raw frame bytes into ``(fields_dict, matched_variant, decoded_text)``."""
        text = raw.decode(self.encoding, errors="replace")

        if self.mode == "raw":
            return {}, None, text

        if self.mode == "json":
            parsed = json.loads(text)
            if not isinstance(parsed, dict):
                parsed = {"value": parsed}
            variant = (
                str(_get_nested(parsed, self.dispatch_field))
                if self.dispatch_field and _get_nested(parsed, self.dispatch_field) is not None
                else None
            )
            return parsed, variant, text

        if self.mode == "regex":
            if self._compiled_regex is None:
                raise ValueError("regex parser requires `pattern`")
            m = self._compiled_regex.search(text)
            if not m:
                raise ValueError(f"telegram did not match regex pattern: {text!r}")
            fields: dict[str, Any] = {}
            for k, v in m.groupdict().items():
                if v is None:
                    _set_nested(fields, k, None)
                else:
                    ft = self.types.get(k, "str")
                    _set_nested(fields, k, _coerce_text_value(v, ft))
            variant = (
                str(_get_nested(fields, self.dispatch_field))
                if self.dispatch_field and _get_nested(fields, self.dispatch_field) is not None
                else None
            )
            return fields, variant, text

        if self.mode == "delimited_fields":
            fields = {}
            tokens = text.split(self.separator)
            if self.key_value_sep:
                kv_map: dict[str, str] = {}
                for tok in tokens:
                    if self.key_value_sep in tok:
                        k, v = tok.split(self.key_value_sep, 1)
                        kv_map[k.strip()] = v.strip()
                if self.fields:
                    for spec in self.fields:
                        raw_v = kv_map.get(spec.name)
                        if raw_v is None:
                            _set_nested(fields, spec.name, spec.default)
                        else:
                            _set_nested(
                                fields,
                                spec.name,
                                _coerce_text_value(
                                    raw_v, spec.field_type, scale=spec.scale, default=spec.default
                                ),
                            )
                else:
                    for k, v in kv_map.items():
                        ft = self.types.get(k, "str")
                        _set_nested(fields, k, _coerce_text_value(v, ft))
            else:
                for pos, spec in enumerate(self.fields):
                    idx = spec.index if spec.index is not None else pos
                    if idx < len(tokens):
                        val_s = tokens[idx]
                        if spec.trim_right is not None:
                            val_s = val_s.rstrip(spec.trim_right)
                        if spec.trim_left is not None:
                            val_s = val_s.lstrip(spec.trim_left)
                        if spec.trim:
                            val_s = val_s.strip()
                        val = _coerce_text_value(
                            val_s, spec.field_type, scale=spec.scale, default=spec.default
                        )
                    else:
                        val = spec.default
                    _set_nested(fields, spec.name, val)

            variant = (
                str(_get_nested(fields, self.dispatch_field))
                if self.dispatch_field and _get_nested(fields, self.dispatch_field) is not None
                else None
            )
            return fields, variant, text

        if self.mode == "fixed_fields":
            fields = {}
            cursor = self._parse_fixed_list(raw, self.header, fields, start_cursor=0)
            variant: str | None = None
            body_specs = self.fields
            if self.dispatch_field:
                raw_dispatch = _get_nested(fields, self.dispatch_field)
                if raw_dispatch is not None:
                    variant = str(raw_dispatch)
                    if variant in self.variants:
                        body_specs = self.variants[variant]
                    elif "*" in self.variants:
                        body_specs = self.variants["*"]
            self._parse_fixed_list(raw, body_specs, fields, start_cursor=cursor)
            return fields, variant, text

        raise ValueError(f"unsupported telegram parser mode `{self.mode}`")

    def _parse_fixed_list(
        self,
        raw: bytes,
        specs: Sequence[FieldSpec],
        out: dict[str, Any],
        *,
        start_cursor: int,
    ) -> int:
        cursor = start_cursor
        for spec in specs:
            off = spec.offset if spec.offset is not None else cursor
            length = spec.length
            if length <= 0:
                chunk = raw[off:]
                cursor = len(raw)
            else:
                chunk = raw[off : off + length]
                cursor = off + length

            ft = spec.field_type
            if ft in _BINARY_TYPES:
                fmt, expected_len = _BINARY_TYPES[ft]
                if len(chunk) < expected_len:
                    val: Any = spec.default
                else:
                    raw_num = struct.unpack(fmt, chunk[:expected_len])[0]
                    val = round(raw_num * spec.scale, 10) if spec.scale is not None else raw_num
            elif ft == "bytes":
                val = chunk
            elif ft == "hex":
                val = chunk.hex()
            else:
                s = chunk.decode(self.encoding, errors="replace")
                trim_r = spec.trim_right if spec.trim_right is not None else self.default_trim_right
                if trim_r is not None:
                    s = s.rstrip(trim_r)
                if spec.trim_left is not None:
                    s = s.lstrip(spec.trim_left)
                if spec.trim:
                    s = s.strip()
                val = _coerce_text_value(s, ft, scale=spec.scale, default=spec.default)
            _set_nested(out, spec.name, val)
        return cursor

    def encode_reply(
        self,
        values: Mapping[str, Any],
        *,
        request_fields: Mapping[str, Any] | None = None,
        template: str | None = None,
        default_framing: FramingConfig | None = None,
    ) -> bytes:
        """Encode a structured reply dict into exact wire bytes using the YAML response schema."""
        tpl: ResponseTemplate | None = None
        if template is not None:
            tpl = self.templates.get(template)
            if tpl is None:
                raise KeyError(f"unknown response template `{template}`")
        elif self.response is not None:
            tpl = self.response
        elif "default" in self.templates:
            tpl = self.templates["default"]

        if tpl is None:
            payload = json.dumps(dict(values), ensure_ascii=False).encode(self.encoding)
            return default_framing.wrap_outbound(payload) if default_framing else payload

        framing = tpl.framing or default_framing
        req_map = request_fields or {}

        if tpl.mode == "json":
            payload = json.dumps(dict(values), ensure_ascii=False).encode(self.encoding)
            return framing.wrap_outbound(payload) if framing else payload

        if tpl.mode == "delimited_fields":
            parts: list[str] = []
            for spec in tpl.fields:
                v = self._resolve_reply_field(spec, values, req_map)
                parts.append(self._format_text_field(spec, v, apply_padding=False))
            payload = tpl.separator.join(parts).encode(self.encoding)
            return framing.wrap_outbound(payload) if framing else payload

        if tpl.mode == "fixed_fields":
            buf = bytearray()
            cursor = 0
            pad_b = (tpl.pad_char or "-").encode(self.encoding, errors="latin-1")[:1]
            for spec in tpl.fields:
                off = spec.offset if spec.offset is not None else cursor
                if off > len(buf):
                    buf.extend(pad_b * (off - len(buf)))
                v = self._resolve_reply_field(spec, values, req_map)
                encoded = self._encode_fixed_field(spec, v, fallback_pad=tpl.pad_char)
                end_pos = off + len(encoded)
                if end_pos > len(buf):
                    buf.extend(pad_b * (end_pos - len(buf)))
                buf[off:end_pos] = encoded
                cursor = end_pos

            if tpl.total_length > 0:
                if len(buf) < tpl.total_length:
                    buf.extend(pad_b * (tpl.total_length - len(buf)))
                elif len(buf) > tpl.total_length:
                    del buf[tpl.total_length :]

            payload = bytes(buf)
            return framing.wrap_outbound(payload, pad_byte=pad_b) if framing else payload

        raw_val = values.get("raw", values.get("payload", ""))
        payload = raw_val if isinstance(raw_val, bytes) else str(raw_val).encode(self.encoding)
        return framing.wrap_outbound(payload) if framing else payload

    def _resolve_reply_field(
        self,
        spec: FieldSpec,
        values: Mapping[str, Any],
        req_map: Mapping[str, Any],
    ) -> Any:
        val = _get_nested(values, spec.name)
        if val is not None:
            return val
        if spec.const is not None:
            return spec.const
        if spec.copy_from is not None:
            copied = _get_nested(req_map, spec.copy_from)
            if copied is not None:
                return copied
        return spec.default

    def _format_text_field(self, spec: FieldSpec, value: Any, *, apply_padding: bool) -> str:
        if value is None:
            text = ""
        elif spec.fmt:
            text = spec.fmt.format(value)
        elif spec.field_type == "bool":
            text = "1" if value else "0"
        elif spec.scale is not None and isinstance(value, (int, float)):
            scaled = round(float(value) / spec.scale)
            text = str(scaled)
        else:
            text = str(value)

        if apply_padding and spec.length > 0:
            pad = (spec.pad_char or " ")[0]
            if len(text) > spec.length:
                text = text[: spec.length]
            elif len(text) < spec.length:
                if spec.pad_align == "right":
                    text = text.rjust(spec.length, pad)
                else:
                    text = text.ljust(spec.length, pad)
        return text

    def _encode_fixed_field(self, spec: FieldSpec, value: Any, *, fallback_pad: str) -> bytes:
        ft = spec.field_type
        if ft in _BINARY_TYPES:
            fmt, _ = _BINARY_TYPES[ft]
            num = 0 if value is None else value
            if spec.scale is not None and isinstance(num, (int, float)):
                num = float(num) / spec.scale
            if fmt[-1] in ("B", "b", "H", "h", "I", "i", "Q", "q"):
                num = int(round(float(num)))
            else:
                num = float(num)
            return struct.pack(fmt, num)
        if ft == "bytes":
            raw = value if isinstance(value, bytes) else b""
            if spec.length > 0:
                if len(raw) > spec.length:
                    return raw[: spec.length]
                return raw + b"\x00" * (spec.length - len(raw))
            return raw
        if ft == "hex":
            raw = bytes.fromhex(str(value or ""))
            if spec.length > 0:
                if len(raw) > spec.length:
                    return raw[: spec.length]
                return raw + b"\x00" * (spec.length - len(raw))
            return raw

        pad_ch = spec.pad_char if spec.pad_char != " " or fallback_pad == " " else fallback_pad
        if spec.pad_char != " ":
            pad_ch = spec.pad_char
        else:
            pad_ch = fallback_pad
        eff = FieldSpec(
            name=spec.name,
            field_type=spec.field_type,
            offset=spec.offset,
            length=spec.length,
            pad_char=pad_ch,
            pad_align=spec.pad_align,
            scale=spec.scale,
            fmt=spec.fmt,
        )
        encoded = self._format_text_field(eff, value, apply_padding=True).encode(
            self.encoding, errors="replace"
        )
        if spec.length > 0:
            pb = (pad_ch or "-").encode(self.encoding, errors="latin-1")[:1]
            if len(encoded) > spec.length:
                return encoded[: spec.length]
            if len(encoded) < spec.length:
                if spec.pad_align == "right":
                    return pb * (spec.length - len(encoded)) + encoded
                return encoded + pb * (spec.length - len(encoded))
        return encoded


# ---------------------------------------------------------------------------
# Channel Config & Parsed Telegram Message Object
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class TcpChannelConfig:
    """Complete declarative YAML configuration for one TCP channel (server or client)."""

    name: str
    role: str = "server"  # "server" | "client"
    host: str = "0.0.0.0"
    port: int = 9000
    encoding: str = "utf-8"
    framing: FramingConfig = field(default_factory=FramingConfig)
    schema: TelegramSchema = field(default_factory=TelegramSchema)
    keepalive: bool = True
    idle_timeout_s: float = 0.0
    reconnect_min_s: float = 1.0
    reconnect_max_s: float = 15.0
    connect_payload: bytes = b""
    heartbeat_interval_s: float = 0.0
    heartbeat_payload: bytes = b""
    status_tag: str | None = None

    def validate(self) -> None:
        if self.role not in ("server", "client"):
            raise ValueError(f"TCP channel `{self.name}` role must be `server` or `client`, got `{self.role}`")
        if not (0 <= self.port <= 65535):
            raise ValueError(f"TCP channel `{self.name}` invalid port {self.port}")
        self.framing.validate()

    @classmethod
    def from_dict(cls, name: str, data: Mapping[str, Any]) -> "TcpChannelConfig":
        encoding = str(data.get("encoding", "utf-8")).strip() or "utf-8"
        framing = FramingConfig.from_dict(data.get("framing"), encoding=encoding)
        schema = TelegramSchema.from_dict(
            data.get("parser"),
            data.get("response"),
            encoding=encoding,
        )
        connect_payload = decode_bytes_spec(
            data.get("connect_payload"),
            hex_str=data.get("connect_payload_hex"),
            encoding=encoding,
        )
        hb_payload = decode_bytes_spec(
            data.get("heartbeat_payload"),
            hex_str=data.get("heartbeat_payload_hex"),
            encoding=encoding,
        )
        cfg = cls(
            name=name,
            role=str(data.get("role", "server")).strip().lower(),
            host=str(data.get("host", "0.0.0.0" if str(data.get("role", "server")).lower() == "server" else "127.0.0.1")),
            port=int(data.get("port", 9000)),
            encoding=encoding,
            framing=framing,
            schema=schema,
            keepalive=bool(data.get("keepalive", True)),
            idle_timeout_s=float(data.get("idle_timeout_s", 0.0)),
            reconnect_min_s=max(0.1, float(data.get("reconnect_min_s", 1.0))),
            reconnect_max_s=max(0.5, float(data.get("reconnect_max_s", 15.0))),
            connect_payload=connect_payload,
            heartbeat_interval_s=float(data.get("heartbeat_interval_s", 0.0)),
            heartbeat_payload=hb_payload,
            status_tag=str(data["status_tag"]) if data.get("status_tag") else None,
        )
        cfg.validate()
        return cfg


def load_tcp_channels(
    source: str | Path | Mapping[str, Any],
    *,
    env: Mapping[str, str] | None = None,
) -> dict[str, TcpChannelConfig]:
    """Load one or more ``TcpChannelConfig`` definitions from a YAML file path, YAML text, or dict."""
    if isinstance(source, Mapping):
        doc: Any = source
    elif isinstance(source, Path):
        doc = load_yaml_file(source, env=env)
    else:
        s = str(source)
        # Treat as YAML text if multi-line or contains mapping syntax; otherwise as file path
        if "\n" in s or not Path(s).exists():
            if "\n" in s or ":" in s and not Path(s).exists():
                doc = parse_yaml_text(s, env=env)
            else:
                doc = load_yaml_file(s, env=env)
        else:
            doc = load_yaml_file(s, env=env)

    if not isinstance(doc, Mapping):
        raise ValueError("TCP protocol YAML root must be a mapping")

    channels_raw = doc.get("channels") if "channels" in doc else doc
    if not isinstance(channels_raw, Mapping):
        raise ValueError("TCP protocol YAML `channels` must be a mapping of channel_name -> config")

    out: dict[str, TcpChannelConfig] = {}
    for ch_name, ch_cfg in channels_raw.items():
        if not isinstance(ch_cfg, Mapping):
            continue
        out[str(ch_name)] = TcpChannelConfig.from_dict(str(ch_name), ch_cfg)
    return out


def resolve_tcp_channel_config(
    *,
    config: str | Path | Mapping[str, Any] | TcpChannelConfig | None = None,
    channel: str | None = None,
    inline_kwargs: Mapping[str, Any] | None = None,
    base_dir: Path | None = None,
) -> TcpChannelConfig:
    """Resolve a single ``TcpChannelConfig`` from YAML path, inline YAML/dict, or direct kwargs."""
    if isinstance(config, TcpChannelConfig):
        return config

    if config is not None:
        resolved_source: str | Path | Mapping[str, Any] = config
        if isinstance(config, (str, Path)) and "\n" not in str(config):
            p = Path(config)
            if not p.is_absolute() and base_dir is not None and not p.exists():
                candidate = base_dir / p
                if candidate.exists():
                    resolved_source = candidate
        channels = load_tcp_channels(resolved_source)
        if not channels:
            raise ValueError(f"no TCP channels found in config `{config}`")
        if channel:
            if channel not in channels:
                raise KeyError(
                    f"TCP channel `{channel}` not found (available: {', '.join(sorted(channels))})"
                )
            return channels[channel]
        if len(channels) == 1:
            return next(iter(channels.values()))
        raise ValueError(
            f"multiple TCP channels defined ({', '.join(sorted(channels))}); specify `channel=...`"
        )

    raw = dict(inline_kwargs or {})
    name = channel or str(raw.pop("name", "tcp_default"))
    return TcpChannelConfig.from_dict(name, raw)


@dataclass(slots=True)
class TelegramMessage:
    """Structured telegram object handed to ``@on_tcp_frame`` script handlers."""

    channel: str
    peer: str
    received_at_ms: int
    raw: bytes
    text: str
    fields: dict[str, Any]
    variant: str | None = None
    _schema: TelegramSchema | None = field(default=None, repr=False)
    _framing: FramingConfig | None = field(default=None, repr=False)

    def get(self, key: str, default: Any = None) -> Any:
        """Fetch a top-level or dot-nested parsed field (e.g. ``msg.get('body.vin')``)."""
        return _get_nested(self.fields, key, default)

    def __getitem__(self, key: str) -> Any:
        sentinel = object()
        val = _get_nested(self.fields, key, sentinel)
        if val is sentinel:
            raise KeyError(key)
        return val

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "peer": self.peer,
            "received_at_ms": self.received_at_ms,
            "variant": self.variant,
            "fields": self.fields,
            "raw_hex": self.raw.hex(),
            "text": self.text,
        }

    def build_reply(
        self,
        values: Mapping[str, Any],
        *,
        template: str | None = None,
    ) -> bytes:
        """Encode ``values`` into exact wire reply bytes using this channel's YAML response schema."""
        if self._schema is None:
            payload = json.dumps(dict(values), ensure_ascii=False).encode("utf-8")
            return self._framing.wrap_outbound(payload) if self._framing else payload
        return self._schema.encode_reply(
            values,
            request_fields=self.fields,
            template=template,
            default_framing=self._framing,
        )


def parse_telegram_frame(
    cfg: TcpChannelConfig,
    raw: bytes,
    *,
    peer: str = "dry-run",
) -> TelegramMessage:
    """Parse raw bytes into a ``TelegramMessage`` using ``cfg.schema`` (great for dry-runs & tests)."""
    fields, variant, text = cfg.schema.parse(raw)
    return TelegramMessage(
        channel=cfg.name,
        peer=peer,
        received_at_ms=int(time.time() * 1000),
        raw=raw,
        text=text,
        fields=fields,
        variant=variant,
        _schema=cfg.schema,
        _framing=cfg.framing,
    )


def encode_handler_reply(
    cfg: TcpChannelConfig,
    msg: TelegramMessage,
    reply: Any,
) -> bytes | None:
    """Normalize a handler return value (``bytes``, ``str``, ``Mapping``, or ``None``) to wire bytes."""
    if reply is None:
        return None
    if isinstance(reply, (bytes, bytearray)):
        return bytes(reply)
    if isinstance(reply, Mapping):
        return msg.build_reply(reply)
    if isinstance(reply, str):
        raw = reply.encode(cfg.encoding, errors="replace")
        return cfg.framing.wrap_outbound(raw)
    raise TypeError(
        f"TCP handler reply must be bytes, str, Mapping, or None; got {type(reply).__name__}"
    )


# ---------------------------------------------------------------------------
# Async Managed TCP Channel Runner (Server & Client Roles)
# ---------------------------------------------------------------------------

TcpFrameCallback = Callable[[TelegramMessage], Awaitable[bytes | None]]
TcpStatusCallback = Callable[[bool, str], Awaitable[None]]


def _enable_keepalive(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    if sock is not None:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass


class TcpChannelRunner:
    """Managed async TCP Server / Client runtime executing a single ``TcpChannelConfig``."""

    def __init__(
        self,
        cfg: TcpChannelConfig,
        on_frame: TcpFrameCallback,
        *,
        on_status: TcpStatusCallback | None = None,
        on_error: Callable[[str], None] | None = None,
    ) -> None:
        self.cfg = cfg
        self._on_frame = on_frame
        self._on_status = on_status
        self._on_error = on_error
        self._stopped = False
        self._server: asyncio.AbstractServer | None = None
        self._bound_port: int = cfg.port
        self._client_task: asyncio.Task[Any] | None = None
        self._peer_tasks: set[asyncio.Task[Any]] = set()
        self._writers: dict[str, asyncio.StreamWriter] = {}
        self._write_locks: dict[str, asyncio.Lock] = {}

    @property
    def bound_port(self) -> int:
        return self._bound_port

    @property
    def connected_peers(self) -> list[str]:
        return list(self._writers.keys())

    async def start(self) -> None:
        self._stopped = False
        if self.cfg.role == "server":
            self._server = await asyncio.start_server(
                self._handle_inbound_peer,
                host=self.cfg.host,
                port=self.cfg.port,
                reuse_address=True,
            )
            sockets = self._server.sockets or []
            if sockets:
                self._bound_port = int(sockets[0].getsockname()[1])
            _LOGGER.info(
                "TCP channel `%s` listening on %s:%d (framing=%s, parser=%s)",
                self.cfg.name,
                self.cfg.host,
                self._bound_port,
                self.cfg.framing.mode,
                self.cfg.schema.mode,
            )
        else:
            self._client_task = asyncio.create_task(self._run_client_loop())

    async def stop(self) -> None:
        self._stopped = True
        if self._client_task is not None and not self._client_task.done():
            self._client_task.cancel()
            try:
                await self._client_task
            except asyncio.CancelledError:
                pass
            self._client_task = None

        if self._server is not None:
            self._server.close()

        for writer in list(self._writers.values()):
            try:
                writer.close()
            except Exception:
                pass

        for task in list(self._peer_tasks):
            if not task.done():
                task.cancel()
        if self._peer_tasks:
            await asyncio.gather(*self._peer_tasks, return_exceptions=True)
        self._peer_tasks.clear()
        self._writers.clear()
        self._write_locks.clear()

        if self._server is not None:
            try:
                await asyncio.wait_for(self._server.wait_closed(), timeout=1.5)
            except Exception:
                pass
            self._server = None

    async def send(
        self,
        payload: bytes | str | Mapping[str, Any],
        *,
        peer: str | None = None,
        template: str | None = None,
    ) -> int:
        """Actively push an outbound frame to one specific peer or all active peers."""
        if isinstance(payload, Mapping):
            wire = self.cfg.schema.encode_reply(
                payload, template=template, default_framing=self.cfg.framing
            )
        elif isinstance(payload, str):
            wire = self.cfg.framing.wrap_outbound(payload.encode(self.cfg.encoding, errors="replace"))
        else:
            wire = bytes(payload)

        targets = [peer] if peer is not None else list(self._writers.keys())
        sent = 0
        for p in targets:
            writer = self._writers.get(p)
            lock = self._write_locks.get(p)
            if writer is None or lock is None or writer.is_closing():
                continue
            async with lock:
                writer.write(wire)
                await writer.drain()
                sent += 1
        return sent

    async def _notify_status(self, online: bool, detail: str) -> None:
        if self._on_status is not None:
            try:
                await self._on_status(online, detail)
            except Exception:
                pass

    def _emit_err(self, message: str) -> None:
        if self._on_error is not None:
            self._on_error(message)
        else:
            _LOGGER.warning("TCP channel `%s`: %s", self.cfg.name, message)

    async def _handle_inbound_peer(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._peer_tasks.add(task)
        peer_info = writer.get_extra_info("peername")
        peer = f"{peer_info[0]}:{peer_info[1]}" if isinstance(peer_info, tuple) and len(peer_info) >= 2 else str(peer_info)
        try:
            await self._drive_connection(peer, reader, writer)
        finally:
            if task is not None:
                self._peer_tasks.discard(task)

    async def _run_client_loop(self) -> None:
        backoff = self.cfg.reconnect_min_s
        peer = f"{self.cfg.host}:{self.cfg.port}"

        while not self._stopped:
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(self.cfg.host, self.cfg.port),
                    timeout=10.0,
                )
                backoff = self.cfg.reconnect_min_s
                if self.cfg.connect_payload:
                    writer.write(self.cfg.connect_payload)
                    await writer.drain()
                await self._drive_connection(peer, reader, writer)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                self._emit_err(f"client connect/session error ({peer}): {exc}")
                await self._notify_status(False, f"disconnected: {exc}")

            if self._stopped:
                return
            try:
                await asyncio.sleep(backoff)
            except asyncio.CancelledError:
                return
            backoff = min(self.cfg.reconnect_max_s, backoff * 2.0)

    async def _drive_connection(
        self,
        peer: str,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        if self.cfg.keepalive:
            _enable_keepalive(writer)
        lock = asyncio.Lock()
        self._writers[peer] = writer
        self._write_locks[peer] = lock
        await self._notify_status(True, f"connected:{peer}")

        hb_task: asyncio.Task[Any] | None = None
        if self.cfg.heartbeat_interval_s > 0 and self.cfg.heartbeat_payload:
            hb_task = asyncio.create_task(self._heartbeat_loop(peer, writer, lock))

        frame_reader = TcpFrameReader(reader, self.cfg.framing)
        try:
            while not self._stopped:
                try:
                    if self.cfg.idle_timeout_s > 0:
                        raw = await asyncio.wait_for(
                            frame_reader.read_frame(),
                            timeout=self.cfg.idle_timeout_s,
                        )
                    else:
                        raw = await frame_reader.read_frame()
                except asyncio.TimeoutError:
                    self._emit_err(f"peer {peer} idle timeout ({self.cfg.idle_timeout_s}s)")
                    break
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._emit_err(f"frame read error from {peer}: {exc}")
                    break

                if raw is None:
                    break

                try:
                    msg = parse_telegram_frame(self.cfg, raw, peer=peer)
                except Exception as exc:
                    self._emit_err(f"telegram parse error from {peer}: {exc}")
                    continue

                reply_bytes = await self._on_frame(msg)
                if reply_bytes:
                    async with lock:
                        writer.write(reply_bytes)
                        await writer.drain()
        finally:
            if hb_task is not None and not hb_task.done():
                hb_task.cancel()
                try:
                    await hb_task
                except asyncio.CancelledError:
                    pass
            self._writers.pop(peer, None)
            self._write_locks.pop(peer, None)
            try:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), timeout=0.5)
            except Exception:
                pass
            await self._notify_status(bool(self._writers), f"closed:{peer}")

    async def _heartbeat_loop(
        self,
        peer: str,
        writer: asyncio.StreamWriter,
        lock: asyncio.Lock,
    ) -> None:
        while not self._stopped and not writer.is_closing():
            try:
                await asyncio.sleep(self.cfg.heartbeat_interval_s)
            except asyncio.CancelledError:
                return
            try:
                async with lock:
                    writer.write(self.cfg.heartbeat_payload)
                    await writer.drain()
            except Exception as exc:
                self._emit_err(f"heartbeat write failed ({peer}): {exc}")
                return
