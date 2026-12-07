"""纯 Python 的 MessagePack 编解码实现。

MaiBot 的 Host <-> Runner 协议用 MsgPack 编码（`src/plugin_runtime/protocol/codec.py`），
但 AstrBot 的 venv 里没有 msgpack，且硬约束要求不往 AstrBot venv 装依赖，
所以这里实现协议实际用到的那部分格式子集：

- nil / bool / int（全部宽度）/ float64 / str / bin / array / map / ext
- ext 42(datetime) 与 ext 43(date)：与 MaiBot 的 MsgPackCodec 保持一致

编码规则与官方 msgpack 的 `packb(obj, use_bin_type=True)` 逐字节对齐，
`tests/test_msgpack_lite.py` 用 MaiBot venv 里真实的 msgpack 做对照。
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any


DATETIME_EXT_CODE = 42
DATE_EXT_CODE = 43


@dataclass(frozen=True)
class ExtType:
    """MsgPack ext 类型（对应 msgpack.ExtType）。"""

    code: int
    data: bytes


class MsgPackError(ValueError):
    """解码失败。"""


# ---------------------------------------------------------------- 编码


def packb(obj: Any) -> bytes:
    """把 Python 对象编码成 MsgPack 字节。"""
    buf = bytearray()
    _pack(obj, buf)
    return bytes(buf)


def _pack_int(value: int, buf: bytearray) -> None:
    if 0 <= value <= 0x7F:
        buf.append(value)
    elif -32 <= value < 0:
        buf.append(value & 0xFF)
    elif value > 0:
        if value <= 0xFF:
            buf += b"\xcc" + struct.pack(">B", value)
        elif value <= 0xFFFF:
            buf += b"\xcd" + struct.pack(">H", value)
        elif value <= 0xFFFFFFFF:
            buf += b"\xce" + struct.pack(">I", value)
        elif value <= 0xFFFFFFFFFFFFFFFF:
            buf += b"\xcf" + struct.pack(">Q", value)
        else:
            raise MsgPackError(f"整数超出 MsgPack 上限: {value}")
    else:
        if value >= -0x80:
            buf += b"\xd0" + struct.pack(">b", value)
        elif value >= -0x8000:
            buf += b"\xd1" + struct.pack(">h", value)
        elif value >= -0x80000000:
            buf += b"\xd2" + struct.pack(">i", value)
        elif value >= -0x8000000000000000:
            buf += b"\xd3" + struct.pack(">q", value)
        else:
            raise MsgPackError(f"整数超出 MsgPack 下限: {value}")


def _pack_bytes_head(buf: bytearray, length: int, *, is_str: bool) -> None:
    if is_str:
        if length < 32:
            buf.append(0xA0 | length)
        elif length < 0x100:
            buf += b"\xd9" + struct.pack(">B", length)
        elif length < 0x10000:
            buf += b"\xda" + struct.pack(">H", length)
        else:
            buf += b"\xdb" + struct.pack(">I", length)
    else:
        if length < 0x100:
            buf += b"\xc4" + struct.pack(">B", length)
        elif length < 0x10000:
            buf += b"\xc5" + struct.pack(">H", length)
        else:
            buf += b"\xc6" + struct.pack(">I", length)


def _pack_array_head(buf: bytearray, length: int) -> None:
    if length < 16:
        buf.append(0x90 | length)
    elif length < 0x10000:
        buf += b"\xdc" + struct.pack(">H", length)
    else:
        buf += b"\xdd" + struct.pack(">I", length)


def _pack_map_head(buf: bytearray, length: int) -> None:
    if length < 16:
        buf.append(0x80 | length)
    elif length < 0x10000:
        buf += b"\xde" + struct.pack(">H", length)
    else:
        buf += b"\xdf" + struct.pack(">I", length)


def _pack_ext(ext: ExtType, buf: bytearray) -> None:
    length = len(ext.data)
    if length == 1:
        buf += b"\xd4"
    elif length == 2:
        buf += b"\xd5"
    elif length == 4:
        buf += b"\xd6"
    elif length == 8:
        buf += b"\xd7"
    elif length == 16:
        buf += b"\xd8"
    elif length < 0x100:
        buf += b"\xc7" + struct.pack(">B", length)
    elif length < 0x10000:
        buf += b"\xc8" + struct.pack(">H", length)
    else:
        buf += b"\xc9" + struct.pack(">I", length)
    buf += struct.pack(">b", ext.code)
    buf += ext.data


def _pack(obj: Any, buf: bytearray) -> None:
    if obj is None:
        buf.append(0xC0)
    elif obj is True:
        buf.append(0xC3)
    elif obj is False:
        buf.append(0xC2)
    elif isinstance(obj, int) and not isinstance(obj, bool):
        _pack_int(obj, buf)
    elif isinstance(obj, float):
        buf += b"\xcb" + struct.pack(">d", obj)
    elif isinstance(obj, str):
        encoded = obj.encode("utf-8")
        _pack_bytes_head(buf, len(encoded), is_str=True)
        buf += encoded
    elif isinstance(obj, (bytes, bytearray, memoryview)):
        raw = bytes(obj)
        _pack_bytes_head(buf, len(raw), is_str=False)
        buf += raw
    elif isinstance(obj, datetime):
        _pack_ext(ExtType(DATETIME_EXT_CODE, obj.isoformat().encode("utf-8")), buf)
    elif isinstance(obj, date):
        _pack_ext(ExtType(DATE_EXT_CODE, obj.isoformat().encode("utf-8")), buf)
    elif isinstance(obj, ExtType):
        _pack_ext(obj, buf)
    elif isinstance(obj, (list, tuple)):
        _pack_array_head(buf, len(obj))
        for item in obj:
            _pack(item, buf)
    elif isinstance(obj, dict):
        _pack_map_head(buf, len(obj))
        for key, value in obj.items():
            _pack(key, buf)
            _pack(value, buf)
    else:
        raise MsgPackError(f"不支持的类型: {type(obj).__name__}")


# ---------------------------------------------------------------- 解码


def unpackb(data: bytes) -> Any:
    """把 MsgPack 字节解码成 Python 对象。"""
    value, offset = _unpack(data, 0)
    if offset != len(data):
        raise MsgPackError(f"解码后仍有 {len(data) - offset} 字节残留")
    return value


def _need(data: bytes, offset: int, size: int) -> None:
    if offset + size > len(data):
        raise MsgPackError("数据长度不足")


def _read_uint(data: bytes, offset: int, fmt: str) -> tuple[int, int]:
    size = struct.calcsize(fmt)
    _need(data, offset, size)
    return int(struct.unpack_from(fmt, data, offset)[0]), offset + size


def _unpack_ext(code: int, raw: bytes) -> Any:
    if code == DATETIME_EXT_CODE:
        return datetime.fromisoformat(raw.decode("utf-8"))
    if code == DATE_EXT_CODE:
        return date.fromisoformat(raw.decode("utf-8"))
    return ExtType(code, raw)


def _unpack_str(data: bytes, offset: int, length: int) -> tuple[str, int]:
    _need(data, offset, length)
    return data[offset : offset + length].decode("utf-8"), offset + length


def _unpack_bin(data: bytes, offset: int, length: int) -> tuple[bytes, int]:
    _need(data, offset, length)
    return data[offset : offset + length], offset + length


def _unpack_array(data: bytes, offset: int, length: int) -> tuple[list[Any], int]:
    items: list[Any] = []
    for _ in range(length):
        item, offset = _unpack(data, offset)
        items.append(item)
    return items, offset


def _unpack_map(data: bytes, offset: int, length: int) -> tuple[dict[Any, Any], int]:
    result: dict[Any, Any] = {}
    for _ in range(length):
        key, offset = _unpack(data, offset)
        value, offset = _unpack(data, offset)
        result[key] = value
    return result, offset


def _unpack(data: bytes, offset: int) -> tuple[Any, int]:
    _need(data, offset, 1)
    marker = data[offset]
    offset += 1

    if marker <= 0x7F:
        return marker, offset
    if marker >= 0xE0:
        return marker - 0x100, offset
    if 0x80 <= marker <= 0x8F:
        return _unpack_map(data, offset, marker & 0x0F)
    if 0x90 <= marker <= 0x9F:
        return _unpack_array(data, offset, marker & 0x0F)
    if 0xA0 <= marker <= 0xBF:
        return _unpack_str(data, offset, marker & 0x1F)

    if marker == 0xC0:
        return None, offset
    if marker == 0xC1:
        raise MsgPackError("遇到保留标记 0xc1")
    if marker == 0xC2:
        return False, offset
    if marker == 0xC3:
        return True, offset
    if marker == 0xC4:
        length, offset = _read_uint(data, offset, ">B")
        return _unpack_bin(data, offset, length)
    if marker == 0xC5:
        length, offset = _read_uint(data, offset, ">H")
        return _unpack_bin(data, offset, length)
    if marker == 0xC6:
        length, offset = _read_uint(data, offset, ">I")
        return _unpack_bin(data, offset, length)
    if marker == 0xC7:
        length, offset = _read_uint(data, offset, ">B")
        return _unpack_ext_with(data, offset, length)
    if marker == 0xC8:
        length, offset = _read_uint(data, offset, ">H")
        return _unpack_ext_with(data, offset, length)
    if marker == 0xC9:
        length, offset = _read_uint(data, offset, ">I")
        return _unpack_ext_with(data, offset, length)
    if marker == 0xCA:
        _need(data, offset, 4)
        return struct.unpack_from(">f", data, offset)[0], offset + 4
    if marker == 0xCB:
        _need(data, offset, 8)
        return struct.unpack_from(">d", data, offset)[0], offset + 8
    if marker == 0xCC:
        return _read_uint(data, offset, ">B")
    if marker == 0xCD:
        return _read_uint(data, offset, ">H")
    if marker == 0xCE:
        return _read_uint(data, offset, ">I")
    if marker == 0xCF:
        return _read_uint(data, offset, ">Q")
    if marker == 0xD0:
        return _read_int(data, offset, ">b")
    if marker == 0xD1:
        return _read_int(data, offset, ">h")
    if marker == 0xD2:
        return _read_int(data, offset, ">i")
    if marker == 0xD3:
        return _read_int(data, offset, ">q")
    if marker in (0xD4, 0xD5, 0xD6, 0xD7, 0xD8):
        length = {0xD4: 1, 0xD5: 2, 0xD6: 4, 0xD7: 8, 0xD8: 16}[marker]
        return _unpack_ext_with(data, offset, length)
    if marker == 0xD9:
        length, offset = _read_uint(data, offset, ">B")
        return _unpack_str(data, offset, length)
    if marker == 0xDA:
        length, offset = _read_uint(data, offset, ">H")
        return _unpack_str(data, offset, length)
    if marker == 0xDB:
        length, offset = _read_uint(data, offset, ">I")
        return _unpack_str(data, offset, length)
    if marker == 0xDC:
        length, offset = _read_uint(data, offset, ">H")
        return _unpack_array(data, offset, length)
    if marker == 0xDD:
        length, offset = _read_uint(data, offset, ">I")
        return _unpack_array(data, offset, length)
    if marker == 0xDE:
        length, offset = _read_uint(data, offset, ">H")
        return _unpack_map(data, offset, length)
    if marker == 0xDF:
        length, offset = _read_uint(data, offset, ">I")
        return _unpack_map(data, offset, length)

    raise MsgPackError(f"未知标记: 0x{marker:02x}")


def _read_int(data: bytes, offset: int, fmt: str) -> tuple[int, int]:
    size = struct.calcsize(fmt)
    _need(data, offset, size)
    return int(struct.unpack_from(fmt, data, offset)[0]), offset + size


def _unpack_ext_with(data: bytes, offset: int, length: int) -> tuple[Any, int]:
    _need(data, offset, length + 1)
    code = struct.unpack_from(">b", data, offset)[0]
    offset += 1
    raw = data[offset : offset + length]
    return _unpack_ext(code, raw), offset + length
