"""Runner 侧 RPC 客户端（自带 Runner 用）。

与宿主侧 `compat/rpc.py` 对称：
- 连接宿主 → 发 `runner.hello` 握手
- 收请求（宿主 → 插件调用）分发给处理器
- 收响应，唤醒等待中的 `send_request`
- 单向广播（`runner.log_batch` / `runner.ready` / `runner.startup_progress`）
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any, Awaitable, Callable

from .. import protocol
from ..protocol import Connection

logger = logging.getLogger("maibot_compat.runner.client")

MethodHandler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class RunnerRpcError(RuntimeError):
    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None) -> None:
        self.code = code
        self.message = message or code
        self.details = details or {}
        super().__init__(f"[{code}] {self.message}")


class RunnerRpcClient:
    """与宿主对话的最小 RPC 客户端。"""

    def __init__(self, host_address: str, session_token: str, *, sdk_version: str = "") -> None:
        self._host_address = host_address
        self._session_token = session_token
        self._sdk_version = sdk_version
        self._id_gen = protocol.RequestIdGenerator()
        self._connection: Connection | None = None
        self._handlers: dict[str, MethodHandler] = {}
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._recv_task: asyncio.Task[None] | None = None
        self._running = False

    @property
    def is_connected(self) -> bool:
        conn = self._connection
        return conn is not None and not conn.is_closed

    def register_method(self, method: str, handler: MethodHandler) -> None:
        self._handlers[method] = handler

    # ------------------------------------------------------------ 握手

    async def connect_and_handshake(self, *, runner_id: str, timeout: float = 30.0) -> bool:
        host, _, port = self._host_address.rpartition(":")
        if not host or not port.isdigit():
            raise ValueError(f"非法 IPC 地址: {self._host_address!r}")
        reader, writer = await asyncio.open_connection(host, int(port))
        self._connection = Connection(reader, writer)

        hello = protocol.build_envelope(
            request_id=self._id_gen.next(),
            message_type=protocol.REQUEST,
            method="runner.hello",
            payload={
                "runner_id": runner_id,
                "sdk_version": self._sdk_version,
                "session_token": self._session_token,
            },
            timeout_ms=30000,
        )
        await self._connection.send_frame(protocol.encode_envelope(hello))
        response = protocol.decode_envelope(
            await asyncio.wait_for(self._connection.recv_frame(), timeout=timeout)
        )
        if response.get("error"):
            logger.error("握手被拒绝: %s", response["error"].get("message"))
            return False
        accepted = bool((response.get("payload") or {}).get("accepted"))
        if not accepted:
            logger.error("握手被拒绝: %s", (response.get("payload") or {}).get("reason"))
            return False

        self._running = True
        self._recv_task = asyncio.create_task(self._recv_loop(), name="runner.recv")
        return True

    # ------------------------------------------------------------ 收发

    async def send_request(
        self,
        method: str,
        plugin_id: str = "",
        payload: dict[str, Any] | None = None,
        timeout_ms: int = 30000,
    ) -> dict[str, Any]:
        conn = self._require_connection()
        request_id = self._id_gen.next()
        envelope = protocol.build_envelope(
            request_id=request_id,
            message_type=protocol.REQUEST,
            method=method,
            plugin_id=plugin_id,
            payload=payload,
            timeout_ms=timeout_ms,
        )
        future: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        try:
            await conn.send_frame(protocol.encode_envelope(envelope))
            return await asyncio.wait_for(future, timeout=timeout_ms / 1000.0)
        except asyncio.TimeoutError:
            raise RunnerRpcError("E_TIMEOUT", f"请求 {method} 超时 ({timeout_ms}ms)") from None
        finally:
            self._pending.pop(request_id, None)

    async def send_event(
        self,
        method: str,
        plugin_id: str = "",
        payload: dict[str, Any] | None = None,
    ) -> None:
        conn = self._connection
        if conn is None or conn.is_closed:
            return
        envelope = protocol.build_envelope(
            request_id=self._id_gen.next(),
            message_type=protocol.BROADCAST,
            method=method,
            plugin_id=plugin_id,
            payload=payload,
        )
        await conn.send_frame(protocol.encode_envelope(envelope))

    def _require_connection(self) -> Connection:
        conn = self._connection
        if conn is None or conn.is_closed:
            raise RunnerRpcError("E_UNKNOWN", "未连接到宿主")
        return conn

    # ------------------------------------------------------------ 接收

    async def _recv_loop(self) -> None:
        while self._running:
            conn = self._connection
            if conn is None or conn.is_closed:
                return
            try:
                data = await conn.recv_frame()
            except (asyncio.IncompleteReadError, ConnectionError, protocol.ConnectionClosed):
                logger.info("宿主连接已断开")
                return
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.error("接收帧失败: %s", exc)
                return

            try:
                envelope = protocol.decode_envelope(data)
            except Exception as exc:
                logger.error("解码消息失败: %s", exc)
                continue

            if envelope["message_type"] == protocol.RESPONSE:
                self._handle_response(envelope)
            elif envelope["message_type"] == protocol.REQUEST:
                asyncio.create_task(self._handle_request(envelope))
            # 宿主一般只发请求/响应，广播忽略

    def _handle_response(self, envelope: dict[str, Any]) -> None:
        future = self._pending.pop(envelope["request_id"], None)
        if future is not None and not future.done():
            future.set_result(envelope)

    async def _handle_request(self, envelope: dict[str, Any]) -> None:
        method = str(envelope.get("method") or "")
        handler = self._handlers.get(method)
        if handler is None:
            response = protocol.build_error_response(
                envelope, "E_METHOD_NOT_ALLOWED", f"未注册的方法: {method}"
            )
        else:
            try:
                response = await handler(envelope)
            except RunnerRpcError as exc:
                response = protocol.build_error_response(envelope, exc.code, exc.message, exc.details)
            except Exception as exc:
                logger.exception("处理宿主请求 %s 失败", method)
                response = protocol.build_error_response(
                    envelope, "E_UNKNOWN", f"{type(exc).__name__}: {exc}"
                )
        conn = self._connection
        if conn is None or conn.is_closed:
            return
        with contextlib.suppress(Exception):
            await conn.send_frame(protocol.encode_envelope(response))

    # ------------------------------------------------------------ 关停

    async def close(self) -> None:
        self._running = False
        if self._recv_task is not None:
            self._recv_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._recv_task
            self._recv_task = None
        for future in self._pending.values():
            if not future.done():
                future.set_exception(RunnerRpcError("E_SHUTTING_DOWN", "连接已关闭"))
        self._pending.clear()
        if self._connection is not None:
            await self._connection.close()
            self._connection = None
