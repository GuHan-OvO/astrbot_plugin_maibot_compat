"""兼容层运行时：把协议、能力、子进程托管粘在一起。

对外只暴露 `MaiBotCompatRuntime`：
- `start()` / `stop()`
- `invoke_component(method, plugin_id, component_name, args)` -> InvokeResult payload
- `commands` / `match_command`：把 AstrBot 的一条消息匹配到 MaiBot 插件的命令组件
- `status()`：给日志和自检用

不依赖 AstrBot：宿主能力通过 `CapabilityHost` 协议注入，
这样同一份代码既能跑在 AstrBot 里，也能在无 AstrBot 的测试桩里跑（见 tests/）。
"""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass, field
from typing import Any

from . import protocol
from .capabilities import SUPPORTED_CAPABILITIES, CapabilityHost, CapabilityRouter
from .rpc import HostRpcServer, RpcError
from .supervisor import RunnerSettings, RunnerSupervisor

logger = logging.getLogger("astrbot_plugin_maibot_compat.runtime")

COMMAND_COMPONENT_TYPES = {"COMMAND"}


@dataclass
class Component:
    """Runner 上报的一个组件声明。"""

    name: str
    component_type: str
    plugin_id: str
    metadata: dict[str, Any] = field(default_factory=dict)
    chat_scope: str = "all"

    @property
    def pattern(self) -> str:
        return str(self.metadata.get("command_pattern") or "")

    @property
    def aliases(self) -> list[str]:
        raw = self.metadata.get("aliases") or []
        return [str(item) for item in raw] if isinstance(raw, list) else []

    @property
    def description(self) -> str:
        return str(self.metadata.get("description") or "")


@dataclass
class PluginRegistration:
    """一个插件的注册信息。"""

    plugin_id: str
    display_name: str = ""
    version: str = ""
    plugin_type: str = "extension"
    capabilities: list[str] = field(default_factory=list)
    components: list[Component] = field(default_factory=list)
    default_config: dict[str, Any] = field(default_factory=dict)
    config_error: str = ""


@dataclass
class CommandMatch:
    """一条消息命中的命令组件。"""

    plugin_id: str
    component: Component
    matched_groups: dict[str, str]

    @property
    def key(self) -> str:
        return f"{self.plugin_id}:{self.component.name}"


class MaiBotCompatRuntime:
    """MaiBot 插件运行时（宿主侧）。"""

    def __init__(
        self,
        settings: RunnerSettings,
        host: CapabilityHost,
        *,
        stop_timeout: float = 10.0,
    ) -> None:
        self._settings = settings
        self._host = host
        self._stop_timeout = stop_timeout

        self._rpc = HostRpcServer(
            host_version=settings.host_version,
            on_broadcast=self._handle_broadcast,
        )
        self._capabilities = CapabilityRouter(host)
        self._registrations: dict[str, PluginRegistration] = {}
        self._ready_event = asyncio.Event()
        self._supervisor = RunnerSupervisor(settings, self._rpc, self._ready_event, self.status)

        self._load_result: dict[str, Any] = {}
        self._startup_progress: dict[str, Any] = {}
        self._started = False
        self._command_pattern_cache: dict[tuple[str, str], re.Pattern[str]] = {}

    # ------------------------------------------------------------ 生命周期

    async def start(self) -> None:
        """启动 RPC 服务端并拉起 Runner，等到 `runner.ready`。"""

        if self._started:
            return
        self._register_methods()
        address = await self._rpc.start()
        logger.info("兼容层 RPC 服务端已启动: %s", address)
        try:
            await self._supervisor.start()
        except Exception:
            await self._rpc.stop()
            raise
        self._started = True
        logger.info("兼容层运行时已就绪: %s", self.format_status_line())

    async def stop(self) -> None:
        """停掉 Runner 与 RPC 服务端。可重复调用（AstrBot 重载会触发）。"""

        if not self._started:
            return
        self._started = False
        try:
            await self._supervisor.shutdown(reason="host_stop")
        finally:
            await self._rpc.stop()
            self._registrations.clear()
            self._ready_event.clear()

    @property
    def is_ready(self) -> bool:
        return self._started and self._ready_event.is_set()

    # ------------------------------------------------------------ 查询

    @property
    def registrations(self) -> dict[str, PluginRegistration]:
        return dict(self._registrations)

    def status(self) -> dict[str, Any]:
        """当前状态快照（不含大对象，可直接进日志）。"""

        return {
            "ready": self._ready_event.is_set(),
            "runner_pid": self._supervisor.pid,
            "loaded": list(self._load_result.get("loaded_plugins") or []),
            "failed": list(self._load_result.get("failed_plugins") or []),
            "inactive": list(self._load_result.get("inactive_plugins") or []),
            "failed_reasons": dict(self._load_result.get("failed_plugin_reasons") or {}),
            "registered": sorted(self._registrations.keys()),
            "supported_capabilities": list(SUPPORTED_CAPABILITIES),
        }

    def format_status_line(self) -> str:
        state = self.status()
        return (
            f"pid={state['runner_pid']} loaded={state['loaded']} "
            f"failed={state['failed']} inactive={state['inactive']}"
        )

    @property
    def commands(self) -> list[CommandMatch]:
        """所有已注册的命令组件，按 `metadata.priority` 降序（同优先级按插件 ID）。"""

        matches: list[CommandMatch] = []
        for plugin_id in sorted(self._registrations):
            registration = self._registrations[plugin_id]
            for component in registration.components:
                if component.component_type.upper() in COMMAND_COMPONENT_TYPES:
                    matches.append(CommandMatch(plugin_id=plugin_id, component=component, matched_groups={}))
        matches.sort(key=lambda item: (-_component_priority(item.component), item.plugin_id, item.component.name))
        return matches

    def match_command(self, text: str, *, is_group: bool, platform: str = "") -> CommandMatch | None:
        """把一条消息文本匹配到命令组件；匹配不到返回 None。

        MaiBot 的完整匹配在聊天核心（Planner/CommandManager）里，这里按可观测的声明信息复刻：
        1. `chat_scope`（all/group/private）过滤
        2. `platforms` 过滤（把 AstrBot 的平台名映射到 MaiBot 常见平台名）
        3. 按 `metadata.priority` 降序，先试 `command_pattern` 正则，再按 `name`/`aliases` 前缀匹配
        """

        stripped = text.strip()
        if not stripped:
            return None

        for candidate in self.commands:
            component = candidate.component
            scope = component.chat_scope
            if scope in ("", "all"):
                scope = str(component.metadata.get("chat_scope") or "all")
            if not _chat_scope_allows(scope, is_group):
                continue
            if not _platform_allows(component, platform):
                continue
            if pattern := component.pattern:
                compiled = self._compiled_pattern(component)
                if compiled is not None:
                    found = compiled.search(stripped)
                    if found:
                        return CommandMatch(
                            plugin_id=candidate.plugin_id,
                            component=component,
                            matched_groups={
                                key: value for key, value in found.groupdict().items() if value is not None
                            },
                        )
                continue
            if _matches_name(stripped, component.name) or any(
                _matches_name(stripped, alias) for alias in component.aliases
            ):
                return CommandMatch(plugin_id=candidate.plugin_id, component=component, matched_groups={})
        return None

    def _compiled_pattern(self, component: Component) -> re.Pattern[str] | None:
        key = (component.plugin_id, component.name)
        if key in self._command_pattern_cache:
            return self._command_pattern_cache[key]
        try:
            compiled = re.compile(component.pattern)
        except re.error as exc:
            logger.warning(
                "插件 %s 的命令 %s 的正则无效，已跳过: %s", component.plugin_id, component.name, exc
            )
            compiled = None  # type: ignore[assignment]
        self._command_pattern_cache[key] = compiled  # type: ignore[assignment]
        return compiled

    # ------------------------------------------------------------ 调用

    async def invoke_command(
        self,
        plugin_id: str,
        component_name: str,
        args: dict[str, Any],
        *,
        timeout_ms: int = 30000,
    ) -> dict[str, Any]:
        """调用插件的命令组件，返回 InvokeResult payload（`{"success","result"}`）。"""

        return await self.invoke_component("plugin.invoke_command", plugin_id, component_name, args, timeout_ms)

    async def invoke_component(
        self,
        method: str,
        plugin_id: str,
        component_name: str,
        args: dict[str, Any] | None = None,
        timeout_ms: int = 30000,
    ) -> dict[str, Any]:
        """调用任意组件方法。"""

        if not self.is_ready:
            raise RpcError("E_SHUTTING_DOWN", "兼容层运行时未就绪")
        response = await self._rpc.send_request(
            method,
            plugin_id=plugin_id,
            payload={"component_name": component_name, "args": args or {}},
            timeout_ms=timeout_ms,
        )
        if response.get("error"):
            error = response["error"]
            raise RpcError(
                str(error.get("code") or "E_UNKNOWN"),
                str(error.get("message") or ""),
                error.get("details"),
            )
        payload = response.get("payload") or {}
        return payload if isinstance(payload, dict) else {"success": False, "result": payload}

    # ------------------------------------------------------------ RPC 方法

    def _register_methods(self) -> None:
        self._rpc.register_method("cap.call", self._capabilities.handle_request)
        self._rpc.register_method("plugin.bootstrap", self._handle_bootstrap)
        self._rpc.register_method("plugin.register_components", self._handle_register_plugin)
        self._rpc.register_method("plugin.register_plugin", self._handle_register_plugin)
        self._rpc.register_method("plugin.unregister", self._handle_unregister_plugin)
        self._rpc.register_method("runner.ready", self._handle_runner_ready)
        self._rpc.register_method("runner.startup_progress", self._handle_startup_progress)
        self._rpc.register_method("host.route_message", self._unsupported_gateway)
        self._rpc.register_method("host.update_message_gateway_state", self._unsupported_gateway)

    async def _handle_bootstrap(self, envelope: dict[str, Any]) -> dict[str, Any]:
        payload = envelope.get("payload") or {}
        plugin_id = str(payload.get("plugin_id") or envelope.get("plugin_id") or "")
        capabilities = [str(item) for item in payload.get("capabilities_required") or []]
        self._capabilities.declare_plugin(plugin_id, capabilities)
        missing = self._capabilities.missing_capabilities(plugin_id)
        if missing:
            logger.warning("插件 %s 声明了 P0 未实现的能力: %s", plugin_id, ", ".join(missing))
        return protocol.build_response(envelope, {"accepted": True, "plugin_id": plugin_id})

    async def _handle_register_plugin(self, envelope: dict[str, Any]) -> dict[str, Any]:
        payload = envelope.get("payload") or {}
        plugin_id = str(payload.get("plugin_id") or "")
        if not plugin_id:
            return protocol.build_error_response(envelope, "E_BAD_PAYLOAD", "注册请求缺少 plugin_id")

        components = [
            Component(
                name=str(item.get("name") or ""),
                component_type=str(item.get("component_type") or ""),
                plugin_id=str(item.get("plugin_id") or plugin_id),
                metadata=dict(item.get("metadata") or {}),
                chat_scope=str(item.get("chat_scope") or "all"),
            )
            for item in payload.get("components") or []
            if isinstance(item, dict)
        ]
        capabilities = [str(item) for item in payload.get("capabilities_required") or []]
        self._capabilities.declare_plugin(plugin_id, capabilities)
        registration = PluginRegistration(
            plugin_id=plugin_id,
            display_name=str(payload.get("display_name") or ""),
            version=str(payload.get("plugin_version") or ""),
            plugin_type=str(payload.get("plugin_type") or "extension"),
            capabilities=capabilities,
            components=components,
            default_config=dict(payload.get("default_config") or {}),
            config_error=str(payload.get("config_error") or ""),
        )
        self._registrations[plugin_id] = registration
        self._command_pattern_cache = {
            key: value for key, value in self._command_pattern_cache.items() if key[0] != plugin_id
        }
        logger.info(
            "插件已注册: %s v%s type=%s 组件=%s 能力=%s%s",
            plugin_id or "<unknown>",
            registration.version or "?",
            registration.plugin_type,
            [component.name for component in components],
            capabilities,
            f"（配置错误: {registration.config_error}）" if registration.config_error else "",
        )
        return protocol.build_response(
            envelope,
            {
                "accepted": True,
                "plugin_id": plugin_id,
                "registered_components": len(components),
            },
        )

    async def _handle_unregister_plugin(self, envelope: dict[str, Any]) -> dict[str, Any]:
        payload = envelope.get("payload") or {}
        plugin_id = str(payload.get("plugin_id") or envelope.get("plugin_id") or "")
        self._registrations.pop(plugin_id, None)
        self._capabilities.forget_plugin(plugin_id)
        logger.info("插件已注销: %s", plugin_id)
        return protocol.build_response(envelope, {"accepted": True, "plugin_id": plugin_id})

    async def _handle_runner_ready(self, envelope: dict[str, Any]) -> dict[str, Any]:
        payload = envelope.get("payload") or {}
        self._load_result = dict(payload)
        self._ready_event.set()
        failed = payload.get("failed_plugins") or []
        if failed:
            reasons = payload.get("failed_plugin_reasons") or {}
            for plugin_id in failed:
                logger.error("插件加载失败: %s -> %s", plugin_id, reasons.get(plugin_id, "未知原因"))
        logger.info(
            "Runner 就绪: loaded=%s failed=%s inactive=%s",
            payload.get("loaded_plugins") or [],
            failed,
            payload.get("inactive_plugins") or [],
        )
        return protocol.build_response(envelope, {"accepted": True})

    async def _handle_startup_progress(self, envelope: dict[str, Any]) -> dict[str, Any]:
        payload = envelope.get("payload") or {}
        self._startup_progress = dict(payload)
        logger.debug(
            "Runner 启动进度: 已完成=%s 仍在加载=%s",
            payload.get("loaded_plugins") or [],
            payload.get("loading_plugins") or [],
        )
        return protocol.build_response(envelope, {"accepted": True})

    async def _unsupported_gateway(self, envelope: dict[str, Any]) -> dict[str, Any]:
        """消息网关（适配器类插件）属于 D 档，P0 明确不支持。"""

        return protocol.build_error_response(
            envelope,
            "E_METHOD_NOT_ALLOWED",
            "P0 不支持消息网关/适配器类插件（D 档），请勿启用声明 gateway.* 的插件",
        )

    # ------------------------------------------------------------ 广播

    def _handle_broadcast(self, envelope: dict[str, Any]) -> None:
        method = str(envelope.get("method") or "")
        if method != "runner.log_batch":
            logger.debug("收到未处理的广播: %s", method)
            return
        entries = (envelope.get("payload") or {}).get("entries") or []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            level = int(entry.get("level") or 20)
            name = str(entry.get("logger_name") or "plugin")
            message = str(entry.get("message") or "")
            logger.log(_map_level(level), "[runner:%s] %s", name, message)


def _map_level(level: int) -> int:
    """stdlib 级别直接透传，但把 TRACE 之类压到 DEBUG。"""

    if level < logging.DEBUG:
        return logging.DEBUG
    return level


# AstrBot 平台名 -> MaiBot 侧常见平台名（用于组件 `platforms` 过滤）
_PLATFORM_ALIASES: dict[str, set[str]] = {
    "aiocqhttp": {"napcat", "qq", "onebot", "onebot_v11", "onebotv11"},
    "qq_official": {"qq", "qq_official", "qqofficial"},
    "qqofficial": {"qq", "qq_official", "qqofficial"},
    "telegram": {"telegram", "tg"},
    "discord": {"discord"},
    "webchat": {"webchat", "web", "dashboard"},
    "lark": {"lark", "feishu"},
    "dingtalk": {"dingtalk"},
    "slack": {"slack"},
    "satori": {"satori"},
    "wecom": {"wecom", "wework"},
}


def _component_priority(component: Component) -> int:
    """组件声明的优先级（MaiBot 里数值大的先匹配）。"""

    try:
        return int(component.metadata.get("priority") or 0)
    except (TypeError, ValueError):
        return 0


def _platform_allows(component: Component, platform: str) -> bool:
    """组件的 `platforms` 声明过滤；调用方平台未知时不拦（避免误杀）。"""

    declared = [str(item).strip().lower() for item in component.metadata.get("platforms") or [] if str(item).strip()]
    if not declared:
        return True
    current = (platform or "").strip().lower()
    if not current:
        return True
    accepted = _PLATFORM_ALIASES.get(current, {current})
    return bool(set(declared) & (accepted | {current}))


def _chat_scope_allows(scope: str, is_group: bool) -> bool:
    normalized = (scope or "all").strip().lower()
    if normalized == "all":
        return True
    if normalized == "group":
        return is_group
    if normalized == "private":
        return not is_group
    return True


def _matches_name(text: str, name: str) -> bool:
    """按命令名/别名做前缀匹配，允许前导 `/`。"""

    candidate = name.strip()
    if not candidate:
        return False
    if text == candidate or text.startswith(candidate + " "):
        return True
    if candidate.startswith("/"):
        return text == candidate or text.startswith(candidate + " ")
    return text == f"/{candidate}" or text.startswith(f"/{candidate} ")
