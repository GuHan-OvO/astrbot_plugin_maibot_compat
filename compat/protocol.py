"""MaiBot 插件运行协议：信封、编解码与分帧传输。

对应 MaiBot 源码：
- `src/plugin_runtime/protocol/envelope.py`（Envelope / MessageType）
- `src/plugin_runtime/protocol/codec.py`（MsgPackCodec）
- `src/plugin_runtime/transport/base.py`（4 字节大端长度前缀 + payload）

这里不从 MaiBot 导入任何东西，只用纯 Python 重写 Host 侧需要的那部分。
信封在内存里就是 dict（与 `Envelope.model_dump()` 的结构一致），
避免在 AstrBot venv 里依赖 pydantic 的版本。
"""

from __future__ import annotations

import asyncio
import contextlib
import struct
from typing import Any, Awaitable, Callable

from . import msgpack_lite

# ---------------------------------------------------------------- 常量

PROTOCOL_VERSION = "1.0.0"
# 握手时 Runner 会带上自己的 SDK 版本；Host 侧只做记录，不据此拒绝连接。
MIN_SDK_VERSION = "1.0.0"
MAX_SDK_VERSION = "2.99.99"

REQUEST = "request"
RESPONSE = "response"
BROADCAST = "broadcast"
_MESSAGE_TYPES = frozenset({REQUEST, RESPONSE, BROADCAST})

FRAME_HEADER_SIZE = 4
# 与 MaiBot 的 MAX_FRAME_SIZE 一致
MAX_FRAME_SIZE = 32 * 1024 * 1024


class ProtocolError(RuntimeError):
    """收到的信封不合法。"""


# ---------------------------------------------------------------- 信封


class RequestIdGenerator:
    """单调递增请求 ID 生成器（Host 与 Runner 各自独立计数）。"""

    def __init__(self, start: int = 1) -> None:
        self._counter = start

    def next(self) -> int:
        current = self._counter
        self._counter += 1
        return current


def build_envelope(
    *,
    request_id: int,
    message_type: str,
    method: str = "",
    plugin_id: str = "",
    payload: dict[str, Any] | None = None,
    timeout_ms: int = 30000,
) -> dict[str, Any]:
    """构造一个信封 dict（与 MaiBot 的 Envelope 字段一一对应）。"""

    return {
        "protocol_version": PROTOCOL_VERSION,
        "request_id": request_id,
        "message_type": message_type,
        "method": method,
        "plugin_id": plugin_id,
        "timestamp_ms": _now_ms(),
        "timeout_ms": timeout_ms,
        "payload": payload or {},
        "error": None,
    }


def build_response(request: dict[str, Any], payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """基于请求信封构造成功响应。"""

    return {
        "protocol_version": request.get("protocol_version", PROTOCOL_VERSION),
        "request_id": request["request_id"],
        "message_type": RESPONSE,
        "method": request.get("method", ""),
        "plugin_id": request.get("plugin_id", ""),
        "timestamp_ms": _now_ms(),
        "timeout_ms": 30000,
        "payload": payload or {},
        "error": None,
    }


def build_error_response(
    request: dict[str, Any],
    code: str,
    message: str = "",
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """基于请求信封构造错误响应。"""

    response = build_response(request, payload={})
    response["error"] = {"code": code, "message": message, "details": details or {}}
    return response


def encode_envelope(envelope: dict[str, Any]) -> bytes:
    """信封 -> MsgPack 字节。"""

    return msgpack_lite.packb(envelope)


def decode_envelope(data: bytes) -> dict[str, Any]:
    """MsgPack 字节 -> 信封 dict，并校验必要字段。"""

    raw = msgpack_lite.unpackb(data)
    if not isinstance(raw, dict):
        raise ProtocolError(f"信封必须是 map，实际为 {type(raw).__name__}")
    missing = {"request_id", "message_type"} - raw.keys()
    if missing:
        raise ProtocolError(f"信封缺少字段: {sorted(missing)}")
    if raw["message_type"] not in _MESSAGE_TYPES:
        raise ProtocolError(f"未知的消息类型: {raw['message_type']!r}")
    if not isinstance(raw.get("payload"), dict):
        raw["payload"] = {}
    return raw


def _now_ms() -> int:
    import time

    return int(time.time() * 1000)


# ---------------------------------------------------------------- 分帧连接


class ConnectionClosed(RuntimeError):
    """连接已关闭。"""


class Connection:
    """单条连接的读写封装：4 字节大端长度前缀 + payload。"""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._closed = False
        self._write_lock = asyncio.Lock()

    async def send_frame(self, data: bytes) -> None:
        """发送一帧。"""

        if self._closed:
            raise ConnectionClosed("连接已关闭")
        if len(data) > MAX_FRAME_SIZE:
            raise ValueError(f"帧大小 {len(data)} 超过上限 {MAX_FRAME_SIZE}")
        header = struct.pack(">I", len(data))
        async with self._write_lock:
            self._writer.write(header + data)
            await self._writer.drain()

    async def recv_frame(self) -> bytes:
        """接收一帧。"""

        if self._closed:
            raise ConnectionClosed("连接已关闭")
        header = await self._reader.readexactly(FRAME_HEADER_SIZE)
        (length,) = struct.unpack(">I", header)
        if length > MAX_FRAME_SIZE:
            raise ValueError(f"帧大小 {length} 超过上限 {MAX_FRAME_SIZE}")
        return await self._reader.readexactly(length)

    async def close(self) -> None:
        """关闭连接。"""

        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(Exception):
            self._writer.close()
            await self._writer.wait_closed()

    @property
    def is_closed(self) -> bool:
        return self._closed


# 连接回调：收到新连接时调用
ConnectionHandler = Callable[[Connection], Awaitable[None]]


async def start_server(handler: ConnectionHandler, host: str = "127.0.0.1") -> tuple[asyncio.AbstractServer, str]:
    """启动 TCP 传输服务端，返回 (server, "host:port")。

    选 TCP 而不是 Windows 命名管道：MaiBot 的 `create_transport_client`
    对 `host:port` 形式的地址已经走 TCP 分支，跨平台改动面最小。
    """

    async def _on_connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        conn = Connection(reader, writer)
        try:
            await handler(conn)
        finally:
            await conn.close()

    server = await asyncio.start_server(_on_connect, host, 0)
    sock = server.sockets[0]
    port = sock.getsockname()[1]
    return server, f"{host}:{port}"
