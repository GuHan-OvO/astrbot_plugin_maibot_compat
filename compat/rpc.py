"""Host 侧 RPC 服务端（对应 MaiBot 的 `host/rpc_server.py`）。

职责：
1. 监听 TCP，接受 Runner 子进程连接
2. 处理 `runner.hello` 握手（校验一次性会话令牌）
3. 把 Runner 发来的请求分发给已注册的方法处理器
4. 提供 `send_request`：Host -> Runner 的请求/响应关联与超时
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import secrets
from typing import Any, Awaitable, Callable

from . import protocol
from .protocol import Connection

logger = logging.getLogger("astrbot_plugin_maibot_compat.rpc")

MethodHandler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class RpcError(RuntimeError):
    """Runner 返回了错误响应，或调用本身失败。"""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None) -> None:
        self.code = code
        self.message = message or code
        self.details = details or {}
        super().__init__(f"[{code}] {self.message}")


class HostRpcServer:
    """单个 Runner 连接的 Host 侧 RPC 服务端。"""

    def __init__(
        self,
        *,
        host_version: str = "",
        on_connection_lost: Callable[[], None] | None = None,
        on_broadcast: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self._host_version = host_version
        self._on_connection_lost = on_connection_lost
        self._on_broadcast = on_broadcast

        self._session_token = secrets.token_hex(32)
        self._id_gen = protocol.RequestIdGenerator()
        self._method_handlers: dict[str, MethodHandler] = {}
        self._pending: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()

        self._server: asyncio.AbstractServer | None = None
        self._connection: Connection | None = None
        self._address: str = ""
        self._running = False
        self._last_handshake_rejection: str = ""

    # ------------------------------------------------------------ 属性

    @property
    def session_token(self) -> str:
        return self._session_token

    @property
    def address(self) -> str:
        return self._address

    @property
    def is_connected(self) -> bool:
        conn = self._connection
        return conn is not None and not conn.is_closed

    @property
    def last_handshake_rejection(self) -> str:
        return self._last_handshake_rejection

    # ------------------------------------------------------------ 生命周期

    async def start(self) -> str:
        """启动监听，返回 `host:port` 形式的地址。"""

        self._running = True
        self._server, self._address = await protocol.start_server(self._handle_connection)
        return self._address

    async def stop(self) -> None:
        """停止监听并关闭连接。"""

        self._running = False
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            with contextlib.suppress(Exception):
                await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

        self._fail_pending("E_SHUTTING_DOWN", "RPC 服务端正在关闭")

        if self._connection is not None:
            await self._connection.close()
            self._connection = None

        if self._server is not None:
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
            self._server = None

    # ------------------------------------------------------------ 方法注册与调用

    def register_method(self, method: str, handler: MethodHandler) -> None:
        """注册 Runner -> Host 的请求处理器。"""

        self._method_handlers[method] = handler

    async def send_request(
        self,
        method: str,
        plugin_id: str = "",
        payload: dict[str, Any] | None = None,
        timeout_ms: int = 30000,
    ) -> dict[str, Any]:
        """向 Runner 发送请求并等待响应信封。"""

        conn = self._connection
        if conn is None or conn.is_closed:
            raise RpcError("E_PLUGIN_CRASHED", "Runner 未连接")

        request_id = self._id_gen.next()
        envelope = protocol.build_envelope(
            request_id=request_id,
            message_type=protocol.REQUEST,
            method=method,
            plugin_id=plugin_id,
            payload=payload,
            timeout_ms=timeout_ms,
        )
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending[request_id] = future
        try:
            await conn.send_frame(protocol.encode_envelope(envelope))
            return await asyncio.wait_for(future, timeout=timeout_ms / 1000.0)
        except asyncio.TimeoutError:
            raise RpcError("E_TIMEOUT", f"请求 {method} 超时 ({timeout_ms}ms)") from None
        finally:
            self._pending.pop(request_id, None)
            if not future.done():
                future.cancel()

    async def send_notification(
        self,
        method: str,
        plugin_id: str = "",
        payload: dict[str, Any] | None = None,
    ) -> None:
        """向 Runner 发送单向广播（不等响应）。"""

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

    # ------------------------------------------------------------ 连接处理

    async def _handle_connection(self, conn: Connection) -> None:
        self._last_handshake_rejection = ""
        try:
            accepted = await self._handshake(conn)
        except Exception as exc:  # 握手阶段的任何异常都只关连接，不影响宿主
            logger.warning("Runner 握手异常: %s: %s", type(exc).__name__, exc)
            return
        if not accepted:
            return

        self._connection = conn
        logger.info("Runner 已连接: %s", self._address)
        try:
            await self._recv_loop(conn)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Runner 连接异常断开: %s: %s", type(exc).__name__, exc)
        finally:
            if self._connection is conn:
                self._connection = None
            self._fail_pending("E_PLUGIN_CRASHED", "Runner 连接已断开")
            if self._on_connection_lost is not None:
                with contextlib.suppress(Exception):
                    self._on_connection_lost()

    async def _handshake(self, conn: Connection) -> bool:
        """处理 `runner.hello`。"""

        data = await asyncio.wait_for(conn.recv_frame(), timeout=30.0)
        envelope = protocol.decode_envelope(data)
        if envelope.get("method") != "runner.hello":
            self._last_handshake_rejection = f"首条消息必须为 runner.hello，收到 {envelope.get('method')!r}"
            logger.error(self._last_handshake_rejection)
            await conn.send_frame(
                protocol.encode_envelope(
                    protocol.build_error_response(envelope, "E_PROTOCOL_MISMATCH", self._last_handshake_rejection)
                )
            )
            return False

        hello = envelope.get("payload") or {}
        if hello.get("session_token") != self._session_token:
            self._last_handshake_rejection = "会话令牌无效"
            logger.error(self._last_handshake_rejection)
            await conn.send_frame(
                protocol.encode_envelope(
                    protocol.build_response(
                        envelope,
                        {"accepted": False, "host_version": self._host_version, "reason": self._last_handshake_rejection},
                    )
                )
            )
            return False

        if self.is_connected:
            self._last_handshake_rejection = "已有活跃 Runner 连接，拒绝新的握手"
            logger.warning(self._last_handshake_rejection)
            await conn.send_frame(
                protocol.encode_envelope(
                    protocol.build_response(
                        envelope,
                        {"accepted": False, "host_version": self._host_version, "reason": self._last_handshake_rejection},
                    )
                )
            )
            return False

        logger.info(
            "Runner 握手: runner_id=%s sdk_version=%s",
            hello.get("runner_id", ""),
            hello.get("sdk_version", ""),
        )
        await conn.send_frame(
            protocol.encode_envelope(
                protocol.build_response(envelope, {"accepted": True, "host_version": self._host_version, "reason": ""})
            )
        )
        return True

    async def _recv_loop(self, conn: Connection) -> None:
        while self._running and not conn.is_closed:
            try:
                data = await conn.recv_frame()
            except (asyncio.IncompleteReadError, ConnectionError, protocol.ConnectionClosed):
                logger.info("Runner 连接已断开（EOF）")
                return

            try:
                envelope = protocol.decode_envelope(data)
            except Exception as exc:
                logger.error("解码 Runner 消息失败: %s", exc)
                continue

            if envelope["message_type"] == protocol.RESPONSE:
                self._handle_response(envelope)
            elif envelope["message_type"] == protocol.REQUEST:
                self._spawn(self._handle_request(envelope, conn))
            else:
                if self._on_broadcast is not None:
                    with contextlib.suppress(Exception):
                        self._on_broadcast(envelope)

    def _spawn(self, coro: Awaitable[None]) -> None:
        task = asyncio.create_task(coro)  # type: ignore[arg-type]
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _handle_response(self, envelope: dict[str, Any]) -> None:
        future = self._pending.pop(envelope["request_id"], None)
        if future is None or future.done():
            return
        future.set_result(envelope)

    async def _handle_request(self, envelope: dict[str, Any], conn: Connection) -> None:
        method = str(envelope.get("method") or "")
        handler = self._method_handlers.get(method)
        if handler is None:
            response = protocol.build_error_response(
                envelope, "E_METHOD_NOT_ALLOWED", f"未注册的方法: {method or '<empty>'}"
            )
        else:
            try:
                response = await handler(envelope)
            except RpcError as exc:
                response = protocol.build_error_response(envelope, exc.code, exc.message, exc.details)
            except Exception as exc:
                logger.exception("处理 Runner 请求 %s 失败", method)
                response = protocol.build_error_response(
                    envelope, "E_UNKNOWN", f"{type(exc).__name__}: {exc}"
                )
        if conn.is_closed:
            return
        try:
            await conn.send_frame(protocol.encode_envelope(response))
        except Exception as exc:
            logger.warning("回写 Runner 响应失败: %s", exc)

    def _fail_pending(self, code: str, message: str) -> None:
        pending = list(self._pending.values())
        self._pending.clear()
        for future in pending:
            if not future.done():
                future.set_exception(RpcError(code, message))
