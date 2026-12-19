"""Zero-dependency Binary WebSocket Delta Frame encoder & decoder.

Matches ``crates/collector-server/src/binary_proto.rs`` (and SureAugen's gateway wire format)
byte-for-byte:

Wire format (Big-Endian):
- Header (8 bytes):
  - ``[0..2]``: Magic bytes ``b"SA"`` (``0x53, 0x41``)
  - ``[2]``:    Protocol version (``1``)
  - ``[3]``:    Frame type (``1 = TagDeltaBatch``, ``2 = TagStringDeltaBatch``)
  - ``[4..8]``: Entry count (``u32`` BE)
- FrameType 1 Entry (23 bytes fixed per scalar COV event):
  - ``[0..4]``:   ``tag_id: u32`` (BE)
  - ``[4]``:      ``data_type: u8``
  - ``[5..13]``:  ``value_bits: u64`` (BE)
  - ``[13..15]``: ``quality: u16`` (BE)
  - ``[15..23]``: ``timestamp_ns: i64`` (BE)
- FrameType 2 Entry (``18 + str_len`` bytes variable per string COV event):
  - ``[0..4]``:           ``tag_id: u32`` (BE)
  - ``[4..6]``:           ``quality: u16`` (BE)
  - ``[6..14]``:          ``timestamp_ns: i64`` (BE)
  - ``[14..18]``:         ``str_len: u32`` (BE, ``<= 16 MiB``)
  - ``[18..18+str_len]``: UTF-8 string bytes
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Sequence

MAGIC: bytes = b"SA"
PROTOCOL_VERSION: int = 1
FRAME_TYPE_TAG_DELTA_BATCH: int = 1
FRAME_TYPE_TAG_STRING_DELTA_BATCH: int = 2
HEADER_STRUCT = struct.Struct(">2sBBI")
ENTRY_STRUCT = struct.Struct(">IBQHq")
STRING_ENTRY_HEADER_STRUCT = struct.Struct(">IHqI")
HEADER_LEN: int = HEADER_STRUCT.size  # 8 bytes
ENTRY_LEN: int = ENTRY_STRUCT.size  # 23 bytes
STRING_ENTRY_HEADER_LEN: int = STRING_ENTRY_HEADER_STRUCT.size  # 18 bytes
MAX_STRING_VALUE_LEN: int = 16 * 1024 * 1024  # 16 MiB per entry guard

# Quality major-status bitmask (OPC UA / classic SCADA semantics)
QUALITY_GOOD_MASK: int = 0xC000
QUALITY_UNCERTAIN_MASK: int = 0x4000
QUALITY_BAD_MASK: int = 0x0000


class DataType(IntEnum):
    """Tag primitive data type matching ``suremimi_core_types::DataType``."""

    NULL = 0
    BOOL = 1
    I32 = 2
    I64 = 3
    F32 = 4
    F64 = 5
    STR = 6

    @classmethod
    def from_u8(cls, raw: int) -> "DataType":
        try:
            return cls(raw)
        except ValueError:
            return cls.NULL


class BinaryProtoError(ValueError):
    """Raised when a binary delta frame fails validation or decoding."""


@dataclass(slots=True, frozen=True)
class DecodedTagDelta:
    """One decoded Change-of-Value entry from a binary WebSocket delta frame."""

    tag_id: int
    data_type: DataType
    value: Any
    value_bits: int
    quality: int
    timestamp_ns: int

    @property
    def is_good(self) -> bool:
        return (self.quality & 0xC000) == QUALITY_GOOD_MASK

    @property
    def is_uncertain(self) -> bool:
        return (self.quality & 0xC000) == QUALITY_UNCERTAIN_MASK

    @property
    def is_bad(self) -> bool:
        return (self.quality & 0xC000) == QUALITY_BAD_MASK


def decode_scalar_bits(data_type: DataType | int, value_bits: int) -> Any:
    """Decode raw 64-bit scalar storage bits into a native Python value."""
    dt = DataType.from_u8(int(data_type))
    if dt is DataType.NULL or dt is DataType.STR:
        return None
    if dt is DataType.BOOL:
        return value_bits != 0
    if dt is DataType.I32:
        return struct.unpack(">i", struct.pack(">I", value_bits & 0xFFFFFFFF))[0]
    if dt is DataType.I64:
        return struct.unpack(">q", struct.pack(">Q", value_bits & 0xFFFFFFFFFFFFFFFF))[0]
    if dt is DataType.F32:
        return struct.unpack(">f", struct.pack(">I", value_bits & 0xFFFFFFFF))[0]
    if dt is DataType.F64:
        return struct.unpack(">d", struct.pack(">Q", value_bits & 0xFFFFFFFFFFFFFFFF))[0]
    return None


def encode_scalar_bits(data_type: DataType | int, value: Any) -> int:
    """Encode a native Python value into raw 64-bit scalar storage bits."""
    dt = DataType.from_u8(int(data_type))
    if dt is DataType.NULL or dt is DataType.STR or value is None:
        return 0
    if dt is DataType.BOOL:
        return 1 if bool(value) else 0
    if dt is DataType.I32:
        return struct.unpack(">I", struct.pack(">i", int(value)))[0]
    if dt is DataType.I64:
        return struct.unpack(">Q", struct.pack(">q", int(value)))[0]
    if dt is DataType.F32:
        return struct.unpack(">I", struct.pack(">f", float(value)))[0]
    if dt is DataType.F64:
        return struct.unpack(">Q", struct.pack(">d", float(value)))[0]
    return 0


def make_delta(
    tag_id: int,
    data_type: DataType | int,
    value: Any,
    *,
    quality: int = 0xC000,
    timestamp_ns: int = 0,
) -> DecodedTagDelta:
    """Construct a ``DecodedTagDelta`` computing canonical ``value_bits`` from ``value``."""
    dt = DataType.from_u8(int(data_type))
    if dt is DataType.STR:
        bits = 0
        decoded_val: Any = "" if value is None else str(value)
    else:
        bits = encode_scalar_bits(dt, value)
        decoded_val = decode_scalar_bits(dt, bits)
    return DecodedTagDelta(
        tag_id=int(tag_id),
        data_type=dt,
        value=decoded_val,
        value_bits=bits,
        quality=int(quality) & 0xFFFF,
        timestamp_ns=int(timestamp_ns),
    )


def decode_string_delta_frame(data: bytes | bytearray | memoryview) -> list[DecodedTagDelta]:
    """Decode a variable-length ``FrameType = 2`` (``TagStringDeltaBatch``) binary frame."""
    mv = memoryview(data)
    actual_len = len(mv)
    if actual_len < HEADER_LEN:
        raise BinaryProtoError(
            f"frame too short: expected at least {HEADER_LEN} bytes, got {actual_len}"
        )

    magic, version, frame_type, count = HEADER_STRUCT.unpack_from(mv, 0)
    if magic != MAGIC:
        raise BinaryProtoError(
            f"invalid magic bytes: expected {MAGIC!r}, got {magic!r}"
        )
    if version != PROTOCOL_VERSION:
        raise BinaryProtoError(f"unsupported protocol version: {version}")
    if frame_type != FRAME_TYPE_TAG_STRING_DELTA_BATCH:
        raise BinaryProtoError(f"unsupported frame type: {frame_type}")

    out: list[DecodedTagDelta] = []
    offset = HEADER_LEN
    for idx in range(count):
        remaining = actual_len - offset
        if remaining < STRING_ENTRY_HEADER_LEN:
            raise BinaryProtoError(
                f"truncated string entry #{idx}: needed {STRING_ENTRY_HEADER_LEN} bytes, got {remaining}"
            )
        tag_id, quality, timestamp_ns, str_len = STRING_ENTRY_HEADER_STRUCT.unpack_from(mv, offset)
        offset += STRING_ENTRY_HEADER_LEN
        if str_len > MAX_STRING_VALUE_LEN:
            raise BinaryProtoError(
                f"string entry #{idx} exceeds max length ({str_len} > {MAX_STRING_VALUE_LEN})"
            )
        remaining_str = actual_len - offset
        if remaining_str < str_len:
            raise BinaryProtoError(
                f"truncated string entry #{idx}: needed {str_len} bytes, got {remaining_str}"
            )
        try:
            text = bytes(mv[offset : offset + str_len]).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise BinaryProtoError(f"string entry #{idx} contains invalid UTF-8: {exc}") from exc
        offset += str_len
        out.append(
            DecodedTagDelta(
                tag_id=tag_id,
                data_type=DataType.STR,
                value=text,
                value_bits=0,
                quality=quality,
                timestamp_ns=timestamp_ns,
            )
        )

    if offset != actual_len:
        raise BinaryProtoError(
            f"frame length mismatch: expected {offset} bytes for {count} entries, got {actual_len}"
        )
    return out


def encode_string_delta_frame(deltas: Sequence[DecodedTagDelta]) -> bytes:
    """Encode a sequence of string ``DecodedTagDelta`` records into a ``FrameType = 2`` binary frame."""
    count = len(deltas)
    buf = bytearray()
    buf.extend(
        HEADER_STRUCT.pack(
            MAGIC,
            PROTOCOL_VERSION,
            FRAME_TYPE_TAG_STRING_DELTA_BATCH,
            count,
        )
    )
    for idx, d in enumerate(deltas):
        raw_text = "" if d.value is None else str(d.value)
        utf8 = raw_text.encode("utf-8")
        if len(utf8) > MAX_STRING_VALUE_LEN:
            raise BinaryProtoError(
                f"string entry #{idx} exceeds max length ({len(utf8)} > {MAX_STRING_VALUE_LEN})"
            )
        buf.extend(
            STRING_ENTRY_HEADER_STRUCT.pack(
                int(d.tag_id) & 0xFFFFFFFF,
                int(d.quality) & 0xFFFF,
                int(d.timestamp_ns),
                len(utf8),
            )
        )
        buf.extend(utf8)
    return bytes(buf)


def decode_delta_frame(data: bytes | bytearray | memoryview) -> list[DecodedTagDelta]:
    """Decode a compact binary WebSocket delta frame (``FrameType = 1`` scalar or ``FrameType = 2`` string)."""
    mv = memoryview(data)
    actual_len = len(mv)
    if actual_len < HEADER_LEN:
        raise BinaryProtoError(
            f"frame too short: expected at least {HEADER_LEN} bytes, got {actual_len}"
        )

    magic, version, frame_type, count = HEADER_STRUCT.unpack_from(mv, 0)
    if magic != MAGIC:
        raise BinaryProtoError(
            f"invalid magic bytes: expected {MAGIC!r}, got {magic!r}"
        )
    if version != PROTOCOL_VERSION:
        raise BinaryProtoError(f"unsupported protocol version: {version}")
    if frame_type == FRAME_TYPE_TAG_STRING_DELTA_BATCH:
        return decode_string_delta_frame(mv)
    if frame_type != FRAME_TYPE_TAG_DELTA_BATCH:
        raise BinaryProtoError(f"unsupported frame type: {frame_type}")

    expected_len = HEADER_LEN + count * ENTRY_LEN
    if actual_len != expected_len:
        raise BinaryProtoError(
            f"frame length mismatch: expected {expected_len} bytes for {count} entries, got {actual_len}"
        )

    out: list[DecodedTagDelta] = []
    offset = HEADER_LEN
    for _ in range(count):
        tag_id, raw_dt, value_bits, quality, timestamp_ns = ENTRY_STRUCT.unpack_from(mv, offset)
        offset += ENTRY_LEN
        dt = DataType.from_u8(raw_dt)
        out.append(
            DecodedTagDelta(
                tag_id=tag_id,
                data_type=dt,
                value=decode_scalar_bits(dt, value_bits),
                value_bits=value_bits,
                quality=quality,
                timestamp_ns=timestamp_ns,
            )
        )
    return out


def encode_delta_frame(deltas: Sequence[DecodedTagDelta]) -> bytes:
    """Encode a sequence of ``DecodedTagDelta`` records into a binary delta frame."""
    count = len(deltas)
    buf = bytearray(HEADER_LEN + count * ENTRY_LEN)
    HEADER_STRUCT.pack_into(
        buf,
        0,
        MAGIC,
        PROTOCOL_VERSION,
        FRAME_TYPE_TAG_DELTA_BATCH,
        count,
    )
    offset = HEADER_LEN
    for d in deltas:
        ENTRY_STRUCT.pack_into(
            buf,
            offset,
            int(d.tag_id) & 0xFFFFFFFF,
            int(d.data_type) & 0xFF,
            int(d.value_bits) & 0xFFFFFFFFFFFFFFFF,
            int(d.quality) & 0xFFFF,
            int(d.timestamp_ns),
        )
        offset += ENTRY_LEN
    return bytes(buf)
