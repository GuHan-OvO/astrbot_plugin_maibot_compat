"""自带 Runner 进程入口（替代 MaiBot 的 `runner_main.py`）。

流程：
1. 从环境变量读 IPC 地址 / 会话令牌 / 插件目录 / 实例目录
2. 连接宿主并握手
3. 装上日志桥（把插件日志转成 `runner.log_batch` 广播）
4. 扫描并按依赖顺序激活插件：manifest 校验 → 导入 → 注入 `PluginContext`
   → 归一化配置 → `on_load` → 上报组件
5. 发 `runner.ready`
6. 收宿主的 `plugin.invoke_*` / `plugin.health` / `plugin.config_updated` / `plugin.shutdown`

依赖只有标准库 + `maibot_sdk`（PyPI 的 `maibot-plugin-sdk`），不 import MaiBot 任何模块。
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import os
import signal
import sys
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .. import protocol
from . import config_store
from . import manifest as manifest_module
from .client import RunnerRpcClient, RunnerRpcError
from .loader import LoadedPlugin, PluginCandidate, PluginLoader

logger = logging.getLogger("maibot_compat.runner.entry")

ENV_IPC_ADDRESS = "MAIBOT_IPC_ADDRESS"
ENV_SESSION_TOKEN = "MAIBOT_SESSION_TOKEN"
ENV_PLUGIN_DIRS = "MAIBOT_PLUGIN_DIRS"
ENV_PLUGIN_TYPE_FILTER = "MAIBOT_PLUGIN_TYPE_FILTER"
ENV_HOST_VERSION = "MAIBOT_HOST_VERSION"
ENV_FORCE_PLUGIN_COMPATIBILITY = "MAIBOT_FORCE_PLUGIN_COMPATIBILITY"
ENV_INSTANCE_DIR = "MAIBOT_INSTANCE_DIR"
ENV_RUNNER_GROUP = "MAIBOT_RUNNER_GROUP"

INVOKE_METHODS = (
    "plugin.invoke_command",
    "plugin.invoke_action",
    "plugin.invoke_api",
    "plugin.invoke_tool",
    "plugin.invoke_reply_extension",
    "plugin.invoke_message_gateway",
)
ALLOWED_RAW_HOST_METHODS = frozenset({"cap.call", "host.route_message", "host.update_message_gateway_state"})
LOG_FLUSH_INTERVAL = 0.5
LOG_BATCH_LIMIT = 64


# ---------------------------------------------------------------- 配置


@dataclass
class RunnerConfig:
    """Runner 进程的启动参数。"""

    ipc_address: str
    session_token: str
    plugin_dirs: list[Path]
    instance_dir: Path
    host_version: str = ""
    force_compatibility: bool = False
    plugin_type_filter: str = ""
    runner_group: str = "embedded"

    @classmethod
    def from_env(cls) -> "RunnerConfig":
        ipc_address = os.environ.pop(ENV_IPC_ADDRESS, "")
        session_token = os.environ.pop(ENV_SESSION_TOKEN, "")
        if not ipc_address or not session_token:
            raise SystemExit(f"缺少必要环境变量: {ENV_IPC_ADDRESS} / {ENV_SESSION_TOKEN}")
        plugin_dirs = [Path(item) for item in os.environ.get(ENV_PLUGIN_DIRS, "").split(os.pathsep) if item]
        instance_dir = os.environ.get(ENV_INSTANCE_DIR) or os.getcwd()
        return cls(
            ipc_address=ipc_address,
            session_token=session_token,
            plugin_dirs=plugin_dirs,
            instance_dir=Path(instance_dir),
            host_version=os.environ.get(ENV_HOST_VERSION, ""),
            force_compatibility=os.environ.get(ENV_FORCE_PLUGIN_COMPATIBILITY, "").strip() in {"1", "true", "yes"},
            plugin_type_filter=os.environ.get(ENV_PLUGIN_TYPE_FILTER, ""),
            runner_group=os.environ.get(ENV_RUNNER_GROUP, "embedded"),
        )


# ---------------------------------------------------------------- 日志桥


class LogBridge(logging.Handler):
    """把 Runner 进程内的日志批量转发给宿主。"""

    def __init__(self, client: RunnerRpcClient, *, max_buffered: int = 2000) -> None:
        super().__init__(level=logging.DEBUG)
        self._client = client
        self._buffer: deque[dict[str, Any]] = deque(maxlen=max_buffered)
        self._task: asyncio.Task[None] | None = None
        self._stopping = False
        self.setFormatter(logging.Formatter("%(message)s"))

    def emit(self, record: logging.LogRecord) -> None:
        try:
            message = self.format(record)
            if record.exc_info:
                message = f"{message}\n{self._format_exception(record)}"
            self._buffer.append(
                {
                    "timestamp_ms": int(record.created * 1000),
                    "level": int(record.levelno),
                    "logger_name": record.name,
                    "message": message,
                    "exception_text": record.exc_text or "",
                    "log_color_in_hex": None,
                }
            )
        except Exception:
            self.handleError(record)

    @staticmethod
    def _format_exception(record: logging.LogRecord) -> str:
        import traceback

        return "".join(traceback.format_exception(*record.exc_info)) if record.exc_info else ""

    def start(self) -> None:
        root = logging.getLogger()
        root.addHandler(self)
        self._task = asyncio.create_task(self._flush_loop(), name="runner.log_bridge")

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task
            self._task = None
        logging.getLogger().removeHandler(self)
        await self._flush()

    async def _flush_loop(self) -> None:
        while not self._stopping:
            await asyncio.sleep(LOG_FLUSH_INTERVAL)
            await self._flush()

    async def _flush(self) -> None:
        while self._buffer:
            batch = [self._buffer.popleft() for _ in range(min(len(self._buffer), LOG_BATCH_LIMIT))]
            try:
                await self._client.send_event("runner.log_batch", payload={"entries": batch})
            except Exception:
                return


# ---------------------------------------------------------------- 插件管理


@dataclass
class PluginState:
    """一个插件在 Runner 内的完整状态。"""

    plugin_id: str
    plugin_dir: Path
    manifest: manifest_module.Manifest
    instance: Any = None
    module_name: str = ""
    component_handlers: dict[str, str] = field(default_factory=dict)
    llm_provider_handlers: dict[str, str] = field(default_factory=dict)
    config: dict[str, Any] = field(default_factory=dict)
    config_error: str = ""
    load_error: str = ""
    inactive: bool = False
    loaded: bool = False


class PluginManager:
    """负责插件激活、注册、调用与卸载。"""

    def __init__(self, config: RunnerConfig, client: RunnerRpcClient) -> None:
        self._config = config
        self._client = client
        self._loader = PluginLoader(plugin_type_filter=config.plugin_type_filter)
        self._plugins: dict[str, PluginState] = {}
        self._failed: dict[str, str] = {}
        self._inactive: set[str] = set()
        self._explicitly_disabled: set[str] = set()
        self._started_at = time.monotonic()
        self._shutting_down = False
        self._sdk_version = _sdk_version()
        self._auto_install_deps = os.environ.get("MAIBOT_AUTO_INSTALL_DEPS", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }

    # ------------------------------------------------------------ 属性

    @property
    def loaded_plugin_ids(self) -> list[str]:
        return sorted(plugin_id for plugin_id, state in self._plugins.items() if state.loaded)

    @property
    def failed_plugins(self) -> dict[str, str]:
        return dict(self._failed)

    @property
    def inactive_plugin_ids(self) -> list[str]:
        return sorted(self._inactive)

    @property
    def explicitly_disabled_plugin_ids(self) -> list[str]:
        return sorted(self._explicitly_disabled)

    def get(self, plugin_id: str) -> PluginState | None:
        return self._plugins.get(plugin_id)

    # ------------------------------------------------------------ 加载

    async def load_all(self) -> None:
        candidates, failures = self._loader.discover(self._config.plugin_dirs)
        self._failed.update(failures)

        ordered, order_errors = self._order_by_dependencies(candidates)
        self._failed.update(order_errors)

        for candidate in ordered:
            try:
                await self._activate(candidate)
            except Exception as exc:
                self._failed[candidate.plugin_id] = f"{type(exc).__name__}: {exc}"
                logger.exception("插件 %s 激活失败", candidate.plugin_id)

        logger.info(
            "插件加载完成: loaded=%s failed=%s inactive=%s",
            self.loaded_plugin_ids,
            sorted(self._failed),
            sorted(self._inactive),
        )

    def _order_by_dependencies(
        self, candidates: dict[str, PluginCandidate]
    ) -> tuple[list[PluginCandidate], dict[str, str]]:
        """按插件级依赖做拓扑排序；缺失依赖/环报失败。"""

        failures: dict[str, str] = {}
        indegree: dict[str, int] = {plugin_id: 0 for plugin_id in candidates}
        dependents: dict[str, list[str]] = {plugin_id: [] for plugin_id in candidates}

        for plugin_id, candidate in candidates.items():
            for dependency in candidate.manifest.dependencies:
                if dependency.plugin_id not in candidates:
                    failures[plugin_id] = f"依赖未满足: {dependency.plugin_id}"
                    continue
                if not manifest_module.version_matches_specifier(
                    candidates[dependency.plugin_id].manifest.version, dependency.version_spec
                ):
                    failures[plugin_id] = (
                        f"依赖版本不满足: {dependency.plugin_id} 需要 {dependency.version_spec}"
                    )
                    continue
                indegree[plugin_id] += 1
                dependents[dependency.plugin_id].append(plugin_id)

        queue = deque(sorted(plugin_id for plugin_id, degree in indegree.items() if degree == 0))
        ordered_ids: list[str] = []
        while queue:
            current = queue.popleft()
            ordered_ids.append(current)
            for dependent in sorted(dependents.get(current, [])):
                indegree[dependent] -= 1
                if indegree[dependent] == 0:
                    queue.append(dependent)

        cycle_ids = [plugin_id for plugin_id, degree in indegree.items() if degree > 0]
        for plugin_id in cycle_ids:
            if plugin_id not in failures:
                failures[plugin_id] = "检测到循环依赖"

        return [candidates[plugin_id] for plugin_id in ordered_ids], failures

    async def _activate(self, candidate: PluginCandidate) -> None:
        plugin_id = candidate.plugin_id
        state = PluginState(
            plugin_id=plugin_id, plugin_dir=candidate.plugin_dir, manifest=candidate.manifest
        )

        raw_config, config_error = self._read_plugin_config(candidate.plugin_dir)
        if config_store.is_disabled(raw_config):
            state.inactive = True
            self._inactive.add(plugin_id)
            self._explicitly_disabled.add(plugin_id)
            self._plugins[plugin_id] = state
            logger.info("插件 %s 已在配置里禁用，跳过加载", plugin_id)
            return

        if not await self._sync_capabilities(candidate, state):
            return

        try:
            self._ensure_plugin_deps(candidate)
            loaded = self._loader.import_plugin(candidate)
        except Exception as exc:
            self._failed[plugin_id] = f"插件导入失败: {type(exc).__name__}: {exc}"
            logger.exception("插件 %s 导入失败", plugin_id)
            return

        state.instance = loaded.instance
        state.module_name = loaded.module_name
        state.component_handlers = loaded.component_handlers
        self._inject_context(state)
        self._apply_config(state, raw_config, config_error)

        if not await self._call_on_load(state):
            return

        await self._register_components(state, loaded)
        state.loaded = True
        self._plugins[plugin_id] = state
        logger.info(
            "插件 %s v%s 已加载（组件: %s）",
            plugin_id,
            candidate.manifest.version,
            list(state.component_handlers) or "无",
        )

    def _ensure_plugin_deps(self, candidate: PluginCandidate) -> None:
        """P2：插件私有依赖目录（`.deps`）存在就挂进 sys.path；缺依赖时按开关自动装。"""

        from . import deps as deps_module

        activated = deps_module.activate_deps(candidate.plugin_dir)
        if activated is not None:
            logger.debug("插件 %s 使用私有依赖目录 %s", candidate.plugin_id, activated)
        dependencies = candidate.manifest.python_dependencies
        if not dependencies:
            return
        missing = deps_module.missing_packages(dependencies)
        if not missing:
            return
        if not self._auto_install_deps:
            logger.warning(
                "插件 %s 缺少 Python 依赖 %s（开启 runner_auto_install_plugin_deps 可自动装到 .deps）",
                candidate.plugin_id,
                missing,
            )
            return
        ok, detail = deps_module.install_dependencies(candidate.plugin_dir, dependencies)
        if ok:
            logger.info("插件 %s 依赖安装完成: %s", candidate.plugin_id, detail)
            deps_module.activate_deps(candidate.plugin_dir)
        else:
            logger.error("插件 %s 依赖安装失败: %s", candidate.plugin_id, detail)

    def _read_plugin_config(self, plugin_dir: Path) -> tuple[dict[str, Any], str]:
        try:
            return config_store.load_config(plugin_dir), ""
        except ValueError as exc:
            logger.warning("读取插件配置失败，按空配置继续: %s", exc)
            return {}, str(exc)

    async def _sync_capabilities(self, candidate: PluginCandidate, state: PluginState) -> bool:
        """握手阶段把 manifest 声明的能力登记给宿主。"""

        payload = {
            "plugin_id": candidate.plugin_id,
            "plugin_version": candidate.manifest.version,
            "plugin_type": candidate.manifest.plugin_type,
            "capabilities_required": candidate.manifest.capabilities,
        }
        try:
            response = await self._client.send_request(
                "plugin.bootstrap", plugin_id=candidate.plugin_id, payload=payload, timeout_ms=30000
            )
        except RunnerRpcError as exc:
            self._failed[candidate.plugin_id] = f"bootstrap 失败: {exc.message}"
            return False
        if response.get("error"):
            self._failed[candidate.plugin_id] = (
                f"bootstrap 失败: {response['error'].get('message')}"
            )
            return False
        return True

    # ------------------------------------------------------------ 上下文与配置

    def _inject_context(self, state: PluginState) -> None:
        """构造 SDK 的 `PluginContext` 并注入插件。"""

        instance = state.instance
        if not hasattr(instance, "_set_context"):
            return
        try:
            from maibot_sdk import PluginContext, PluginPaths
        except ImportError as exc:  # pragma: no cover - SDK 缺失时无法继续
            raise RuntimeError(f"maibot_sdk 不可用: {exc}") from exc

        plugin_id = state.plugin_id
        bound_id = plugin_id

        async def _rpc_call(
            method: str,
            plugin_id: str = "",
            payload: dict[str, Any] | None = None,
            timeout_ms: int | None = None,
        ) -> Any:
            normalized_method = str(method or "").strip()
            if normalized_method not in ALLOWED_RAW_HOST_METHODS:
                raise PermissionError(
                    f"插件 {bound_id} 不允许直接调用 Host 原始 RPC 方法: {normalized_method or '<empty>'}"
                )
            if plugin_id and plugin_id != bound_id:
                logger.warning("插件 %s 尝试以 %s 身份调用，已强制绑定回自身", bound_id, plugin_id)
            response = await self._client.send_request(
                normalized_method,
                plugin_id=bound_id,
                payload=dict(payload or {}),
                timeout_ms=int(timeout_ms or 30000),
            )
            if response.get("error"):
                error = response["error"]
                raise RuntimeError(error.get("message") or "能力调用失败")
            body = response.get("payload") or {}
            if normalized_method == "cap.call" and isinstance(body, dict) and "result" in body:
                return body.get("result")
            return body

        data_dir, runtime_dir = self._plugin_paths(plugin_id)
        context = PluginContext(
            plugin_id=plugin_id,
            rpc_call=_rpc_call,
            paths=PluginPaths(data_dir=data_dir, runtime_dir=runtime_dir),
        )
        instance._set_context(context)

    def _plugin_paths(self, plugin_id: str) -> tuple[Path, Path]:
        safe_id = _safe_plugin_dir_name(plugin_id)
        data_dir = self._config.instance_dir / "data" / "plugins" / safe_id
        runtime_dir = self._config.instance_dir / "temp" / "plugins" / safe_id
        data_dir.mkdir(parents=True, exist_ok=True)
        runtime_dir.mkdir(parents=True, exist_ok=True)
        return data_dir, runtime_dir

    def _apply_config(self, state: PluginState, raw_config: dict[str, Any], config_error: str) -> None:
        """归一化配置并注入插件；配置错误记录下来但不阻断注册。"""

        instance = state.instance
        if config_error:
            state.config_error = config_error
            return

        normalized = raw_config
        changed = False
        if hasattr(instance, "normalize_plugin_config"):
            try:
                normalized, changed = instance.normalize_plugin_config(raw_config)
            except Exception as exc:
                state.config_error = f"配置校验失败: {type(exc).__name__}: {exc}"
                logger.warning("插件 %s 配置校验失败: %s", state.plugin_id, exc)
                normalized = raw_config
        state.config = normalized if isinstance(normalized, dict) else raw_config

        if hasattr(instance, "set_plugin_config"):
            with contextlib.suppress(Exception):
                instance.set_plugin_config(state.config)

        needs_write = changed or not config_store.config_path(state.plugin_dir).is_file()
        if needs_write and state.config:
            try:
                config_store.write_config(state.plugin_dir, state.config)
                logger.debug("插件 %s 配置已写回", state.plugin_id)
            except Exception as exc:
                logger.warning("插件 %s 配置写回失败: %s", state.plugin_id, exc)

    async def _call_on_load(self, state: PluginState) -> bool:
        instance = state.instance
        if not hasattr(instance, "on_load"):
            return True
        try:
            await _maybe_await(instance.on_load())
            return True
        except Exception as exc:
            self._failed[state.plugin_id] = f"on_load 失败: {type(exc).__name__}: {exc}"
            logger.exception("插件 %s on_load 失败", state.plugin_id)
            return False

    # ------------------------------------------------------------ 组件注册

    async def _register_components(self, state: PluginState, loaded: LoadedPlugin) -> None:
        instance = state.instance
        components: list[dict[str, Any]] = []
        providers: list[dict[str, Any]] = []

        if not state.config_error and hasattr(instance, "get_components"):
            state.component_handlers.clear()
            for raw in instance.get_components() or []:
                if not isinstance(raw, dict):
                    continue
                component_name = str(raw.get("name") or "").strip()
                metadata = dict(raw.get("metadata") or {})
                if component_name:
                    handler_name = str(metadata.get("handler_name") or component_name).strip()
                    state.component_handlers[component_name] = handler_name or component_name
                scope_fields: dict[str, Any] = {}
                for key in ("platforms", "chat_scope", "allowed_session"):
                    if key in raw:
                        scope_fields[key] = raw[key]
                components.append(
                    {
                        "name": component_name,
                        "component_type": str(raw.get("type") or ""),
                        "plugin_id": state.plugin_id,
                        "metadata": metadata,
                        **scope_fields,
                    }
                )

        if not state.config_error and hasattr(instance, "get_llm_providers"):
            state.llm_provider_handlers.clear()
            for raw in instance.get_llm_providers() or []:
                if not isinstance(raw, dict):
                    continue
                client_type = str(raw.get("client_type") or "").strip()
                metadata = dict(raw.get("metadata") or {})
                if client_type:
                    state.llm_provider_handlers[client_type] = str(
                        metadata.get("handler_name") or client_type
                    ).strip()
                providers.append(
                    {
                        "client_type": client_type,
                        "name": str(raw.get("name") or "").strip(),
                        "description": str(raw.get("description") or "").strip(),
                        "version": str(raw.get("version") or "1.0.0").strip() or "1.0.0",
                        "metadata": metadata,
                        "formats": metadata.get("formats") or {},
                    }
                )

        declared_types = sorted(state.manifest.llm_provider_client_types)
        registered_types = sorted(item["client_type"] for item in providers)
        if not state.config_error and declared_types != registered_types:
            state.config_error = f"LLM Provider 声明不一致: manifest={declared_types}, code={registered_types}"
            state.component_handlers.clear()
            components = []

        default_config = _call_or_default(instance, "get_default_config", {})
        config_schema = _config_schema(instance, state)
        subscriptions = _call_or_default(instance, "get_config_reload_subscriptions", [])

        payload = {
            "plugin_id": state.plugin_id,
            "display_name": state.manifest.name,
            "plugin_version": state.manifest.version,
            "plugin_type": state.manifest.plugin_type,
            "components": components,
            "llm_providers": providers,
            "capabilities_required": [] if state.config_error else state.manifest.capabilities,
            "dependencies": state.manifest.plugin_dependency_ids,
            "config_reload_subscriptions": subscriptions if isinstance(subscriptions, list) else [],
            "default_config": default_config if isinstance(default_config, dict) else {},
            "config_schema": config_schema if isinstance(config_schema, dict) else {},
            "config_error": state.config_error,
        }
        response = await self._client.send_request(
            "plugin.register_components", plugin_id=state.plugin_id, payload=payload, timeout_ms=10000
        )
        if response.get("error"):
            raise RunnerRpcError(
                str(response["error"].get("code") or "E_UNKNOWN"),
                str(response["error"].get("message") or "组件注册失败"),
            )
        accepted = bool((response.get("payload") or {}).get("accepted"))
        if not accepted:
            reason = (response.get("payload") or {}).get("reason") or "宿主拒绝注册"
            raise RunnerRpcError("E_BAD_PAYLOAD", str(reason))

    # ------------------------------------------------------------ 调用

    async def handle_invoke(self, envelope: dict[str, Any]) -> dict[str, Any]:
        payload = envelope.get("payload") or {}
        plugin_id = str(envelope.get("plugin_id") or "")
        component_name = str(payload.get("component_name") or "")
        args = payload.get("args") if isinstance(payload.get("args"), dict) else {}

        state = self._plugins.get(plugin_id)
        if state is None:
            return protocol.build_error_response(
                envelope, "E_PLUGIN_NOT_FOUND", f"插件 {plugin_id} 未加载"
            )
        if state.config_error:
            return protocol.build_error_response(
                envelope, "E_BAD_PAYLOAD", f"插件配置错误，业务暂停: {state.config_error}"
            )

        handler_name = state.component_handlers.get(component_name, component_name)
        handler = getattr(state.instance, handler_name, None)
        if handler is None:
            handler = getattr(state.instance, f"handle_{component_name}", None)
        if handler is None:
            handler = getattr(state.instance, component_name, None)
        if handler is None:
            invoke_component = getattr(state.instance, "invoke_component", None)
            if invoke_component is None:
                return protocol.build_error_response(
                    envelope, "E_METHOD_NOT_ALLOWED", f"插件 {plugin_id} 无组件: {component_name}"
                )
            try:
                result = await _maybe_await(invoke_component(component_name, **args))
                return protocol.build_response(envelope, {"success": True, "result": result})
            except Exception as exc:
                logger.exception("插件 %s 组件 %s 执行异常", plugin_id, component_name)
                return protocol.build_response(envelope, {"success": False, "result": str(exc)})

        call_args = dict(args)
        call_args.pop("_file_scope", None)
        try:
            result = await _maybe_await(_call_handler(handler, call_args))
        except Exception as exc:
            logger.exception("插件 %s 组件 %s 执行异常", plugin_id, component_name)
            return protocol.build_response(envelope, {"success": False, "result": str(exc)})
        return protocol.build_response(envelope, {"success": True, "result": result})

    # ------------------------------------------------------------ 其它宿主请求

    async def handle_health(self, envelope: dict[str, Any]) -> dict[str, Any]:
        return protocol.build_response(
            envelope,
            {
                "healthy": not self._shutting_down,
                "loaded_plugins": self.loaded_plugin_ids,
                "uptime_ms": int((time.monotonic() - self._started_at) * 1000),
            },
        )

    async def handle_prepare_shutdown(self, envelope: dict[str, Any]) -> dict[str, Any]:
        self._shutting_down = True
        return protocol.build_response(envelope, {"acknowledged": True})

    async def handle_shutdown(self, envelope: dict[str, Any]) -> dict[str, Any]:
        await self.unload_all(reason="runner_shutdown")
        self._shutting_down = True
        return protocol.build_response(envelope, {"acknowledged": True})

    async def handle_config_updated(self, envelope: dict[str, Any]) -> dict[str, Any]:
        payload = envelope.get("payload") or {}
        plugin_id = str(payload.get("plugin_id") or envelope.get("plugin_id") or "")
        state = self._plugins.get(plugin_id)
        if state is None:
            return protocol.build_error_response(
                envelope, "E_PLUGIN_NOT_FOUND", f"插件 {plugin_id} 未加载"
            )
        config_data = payload.get("config_data") or {}
        if isinstance(config_data, dict) and config_data:
            self._apply_config(state, config_data, "")
        scope = str(payload.get("config_scope") or "self")
        version = str(payload.get("config_version") or "")
        instance = state.instance
        if hasattr(instance, "on_config_update"):
            try:
                await _maybe_await(instance.on_config_update(scope, config_data, version))
            except Exception as exc:
                logger.exception("插件 %s on_config_update 失败", plugin_id)
                return protocol.build_error_response(envelope, "E_UNKNOWN", str(exc))
        return protocol.build_response(envelope, {"acknowledged": True})

    # ------------------------------------------------------------ 卸载

    async def unload_all(self, *, reason: str) -> None:
        for plugin_id in list(self._plugins):
            state = self._plugins.pop(plugin_id)
            if not state.loaded or state.instance is None:
                continue
            instance = state.instance
            if hasattr(instance, "on_unload"):
                try:
                    await _maybe_await(instance.on_unload())
                except Exception as exc:
                    logger.exception("插件 %s on_unload 失败(%s)", plugin_id, reason)
            try:
                await self._client.send_request(
                    "plugin.unregister",
                    plugin_id=plugin_id,
                    payload={"plugin_id": plugin_id, "reason": reason},
                    timeout_ms=10000,
                )
            except Exception as exc:
                logger.warning("插件 %s 注销通知失败: %s", plugin_id, exc)


# ---------------------------------------------------------------- 工具


def _sdk_version() -> str:
    try:
        import maibot_sdk

        return str(getattr(maibot_sdk, "__version__", "") or "")
    except Exception:
        return ""


def _safe_plugin_dir_name(plugin_id: str) -> str:
    if not manifest_module.PLUGIN_ID_PATTERN.fullmatch(plugin_id):
        raise ValueError(f"非法插件 ID，无法作为目录名: {plugin_id}")
    return plugin_id


def _call_or_default(instance: Any, method_name: str, default: Any) -> Any:
    method = getattr(instance, method_name, None)
    if not callable(method):
        return default
    try:
        return method()
    except Exception as exc:
        logger.warning("调用 %s 失败: %s", method_name, exc)
        return default


def _config_schema(instance: Any, state: PluginState) -> dict[str, Any]:
    method = getattr(instance, "get_webui_config_schema", None)
    if not callable(method):
        return {}
    try:
        return method(
            plugin_id=state.plugin_id,
            plugin_name=state.manifest.name,
            plugin_version=state.manifest.version,
            plugin_description=state.manifest.description,
            plugin_author=state.manifest.author_name,
        )
    except Exception as exc:
        logger.warning("构造插件 %s 配置 schema 失败: %s", state.plugin_id, exc)
        return {}


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _call_handler(handler: Callable[..., Any], args: dict[str, Any]) -> Any:
    """按处理器签名裁剪参数：声明了 **kwargs 就全给，否则只传它接受的键。"""

    try:
        signature = inspect.signature(handler)
    except (TypeError, ValueError):
        return handler(**args)
    parameters = signature.parameters
    if any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()):
        return handler(**args)
    accepted = {
        name: value
        for name, value in args.items()
        if name in parameters
        and parameters[name].kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    return handler(**accepted)


# ---------------------------------------------------------------- 进程入口


async def _run() -> None:
    config = RunnerConfig.from_env()
    runner_id = str(uuid.uuid4())
    client = RunnerRpcClient(config.ipc_address, config.session_token, sdk_version=_sdk_version())

    logger.info(
        "自带 Runner 启动: runner_id=%s pid=%s group=%s sdk=%s",
        runner_id,
        os.getpid(),
        config.runner_group,
        _sdk_version(),
    )
    if not await client.connect_and_handshake(runner_id=runner_id):
        raise SystemExit("握手失败")

    log_bridge = LogBridge(client)
    log_bridge.start()
    manager = PluginManager(config, client)

    client.register_method("plugin.health", manager.handle_health)
    client.register_method("plugin.prepare_shutdown", manager.handle_prepare_shutdown)
    client.register_method("plugin.shutdown", manager.handle_shutdown)
    client.register_method("plugin.config_updated", manager.handle_config_updated)
    for method in INVOKE_METHODS:
        client.register_method(method, manager.handle_invoke)

    try:
        await manager.load_all()
        # runner.ready 是「请求」而 not 广播：宿主用响应确认它已记录本轮加载结果
        ready_response = await client.send_request(
            "runner.ready",
            payload={
                "loaded_plugins": manager.loaded_plugin_ids,
                "failed_plugins": sorted(manager.failed_plugins),
                "failed_plugin_reasons": manager.failed_plugins,
                "inactive_plugins": sorted(manager.inactive_plugin_ids),
                "explicitly_disabled_plugins": sorted(manager.explicitly_disabled_plugin_ids),
            },
            timeout_ms=30000,
        )
        if ready_response.get("error"):
            logger.error("上报就绪失败: %s", ready_response["error"].get("message"))
        while not manager._shutting_down:
            await asyncio.sleep(0.5)
    finally:
        with contextlib.suppress(Exception):
            await log_bridge.stop()
        with contextlib.suppress(Exception):
            await client.close()
        logger.info("自带 Runner 已退出")


def _install_signal_handlers(loop: asyncio.AbstractEventLoop) -> None:
    if sys.platform == "win32":
        return
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, lambda: None)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        _install_signal_handlers(loop)
        loop.run_until_complete(_run())
    except SystemExit:
        raise
    except Exception:
        logger.exception("自带 Runner 异常退出")
        raise
    finally:
        with contextlib.suppress(Exception):
            loop.run_until_complete(loop.shutdown_asyncgens())
        with contextlib.suppress(Exception):
            loop.close()


if __name__ == "__main__":
    main()
