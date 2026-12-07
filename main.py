"""MaiBot 插件兼容层 —— AstrBot 宿主插件。

作用：在 AstrBot 里直接加载并运行 MaiBot 插件（市场 480 个）。
MaiBot 插件跑在 MaiBot 自己的 venv 子进程里（`src/plugin_runtime/runner/runner_main.py`），
宿主能力（send.text / config.get / llm.generate）由 AstrBot 提供。

硬约束：
- 不把 MaiBot 核心 import 进 AstrBot 进程
- 不把 MaiBot 的依赖装进 AstrBot venv（协议用 `compat/msgpack_lite.py` 纯 Python 实现）
- 子进程托管自己兜底（AstrBot 的 `terminate()` 不保证被调用）
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import astrbot.api.message_components as Comp
from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.star import Context, Star
from astrbot.core.utils.astrbot_path import get_astrbot_plugin_data_path

from .compat.extra_capabilities import ExtraCapabilityMixin, write_base64_temp
from .compat.rpc import RpcError
from .compat.runtime import MaiBotCompatRuntime
from .compat.streams import StreamRegistry, entry_from_umo
from .compat.supervisor import RunnerSettings

PLUGIN_NAME = "astrbot_plugin_maibot_compat"
MAX_CACHED_EVENTS = 128

# MaiBot 配置键 → AstrBot 侧的动态来源（P3 映射表）
_MAIBOT_CONFIG_ALIASES: dict[str, str] = {
    "bot.nickname": "self_name",
    "bot.qq_account": "self_id",
    "bot.self_id": "self_id",
    "bot.account": "self_id",
    "model.model_name": "provider_id",
    "model.name": "provider_id",
}


class MaibotCompatPlugin(ExtraCapabilityMixin, Star):
    """宿主插件本体：生命周期 + 消息入口 + 宿主能力实现。"""

    def __init__(self, context: Context, config: dict | None = None) -> None:
        super().__init__(context)
        self.config: dict = config or {}
        self._runtime: MaiBotCompatRuntime | None = None
        self._runtime_lock = asyncio.Lock()
        self._events: dict[str, AstrMessageEvent] = {}
        self._sent_streams: set[str] = set()
        self._startup_error = ""
        self._remember_astrbot_root()
        self._unmapped_config_keys: set[str] = set()
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._delayed_tasks: dict[asyncio.Task[Any], dict[str, Any]] = {}
        self._instance_dir: Path | None = None
        self._registered_tools: dict[str, set[str]] = {}
        self._streams = StreamRegistry()
        self._open_session_last = 0.0
        self._astrbot_root: Path | None = None
        self._send_hooks: dict[str, set[str]] = {}
        self._active_plugin_id = ""
        self._injection_stamp: dict[str, float] = {}
        self._image_cache: dict[str, str] = {}
        self._data_dir = Path(get_astrbot_plugin_data_path()) / PLUGIN_NAME

    # ------------------------------------------------------------ 生命周期

    async def initialize(self) -> None:
        """AstrBot 加载/重载插件时调用；必须幂等。"""

        async with self._runtime_lock:
            if self._runtime is not None:
                await self._stop_runtime()
            self._startup_error = ""
            runtime = self._build_runtime()
            try:
                await runtime.start()
            except Exception as exc:
                self._startup_error = f"{type(exc).__name__}: {exc}"
                logger.error("MaiBot 兼容层启动失败: %s", self._startup_error, exc_info=True)
                await runtime.stop()
                raise
            self._runtime = runtime
            logger.info("MaiBot 兼容层已加载: %s", runtime.format_status_line())

    async def terminate(self) -> None:
        """AstrBot 卸载/重载插件时调用（不保证一定被调用）。"""

        async with self._runtime_lock:
            await self._stop_runtime()
            logger.info("MaiBot 兼容层已停止")

    async def _stop_runtime(self) -> None:
        self.unregister_tools()
        pending = list(getattr(self, "_delayed_tasks", {}))
        if pending:
            dropped = [self._delayed_tasks.get(task, {}).get("stream_id", "?") for task in pending]
            logger.warning(
                "兼容层停止：丢弃 %s 个未执行的延迟主动消息任务（不持久化，重启即丢）: %s",
                len(pending),
                dropped,
            )
            self._write_delay_log(
                {"event": "dropped_on_stop", "count": len(pending), "stream_ids": dropped}
            )
        for task in pending:
            task.cancel()
        self._delayed_tasks.clear()
        for task in list(self._background_tasks):
            task.cancel()
        self._background_tasks.clear()
        runtime = self._runtime
        self._runtime = None
        if runtime is None:
            return
        try:
            await asyncio.wait_for(runtime.stop(), timeout=60)
        except asyncio.TimeoutError:
            logger.error("停止 MaiBot 兼容层超时，子进程可能残留")
        except Exception as exc:
            logger.error("停止 MaiBot 兼容层失败: %s", exc, exc_info=True)

    def _build_runtime(self) -> MaiBotCompatRuntime:
        data_dir = self._data_dir
        runner_mode = str(self.config.get("runner_mode") or "embedded").strip().lower()
        source_dir = Path(str(self.config.get("maibot_source_dir") or "")).expanduser()
        venv_python = Path(str(self.config.get("maibot_venv_python") or "")).expanduser()
        if runner_mode == "maibot":
            source_dir = source_dir.resolve()
            venv_python = venv_python.resolve()
        else:
            # 自带 Runner 不需要 MaiBot 源码；这两项只在 maibot 对照模式下有意义
            source_dir = source_dir.resolve() if str(source_dir) not in ("", ".") else data_dir
            venv_python = venv_python.resolve() if str(venv_python) not in ("", ".") else data_dir

        plugins_dir = (
            Path(str(self.config.get("maibot_plugins_dir") or data_dir / "maibot_plugins")).expanduser().resolve()
        )
        instance_dir = (
            Path(str(self.config.get("maibot_instance_dir") or data_dir / "maibot_instance")).expanduser().resolve()
        )
        plugins_dir.mkdir(parents=True, exist_ok=True)
        instance_dir.mkdir(parents=True, exist_ok=True)
        self._instance_dir = instance_dir

        settings = RunnerSettings(
            source_dir=source_dir,
            python_executable=venv_python,
            plugin_dirs=[plugins_dir],
            instance_dir=instance_dir,
            host_version=str(self.config.get("host_version") or "1.4.9"),
            force_compatibility=bool(self.config.get("force_plugin_compatibility", True)),
            plugin_type_filter=str(self.config.get("plugin_type_filter") or "not_adapter"),
            runner_mode=runner_mode,
            runner_env_mode=str(self.config.get("runner_env_mode") or "vendored"),
            runner_env_dir=Path(str(self.config.get("runner_env_dir") or data_dir / "runner_env")).expanduser().resolve(),
            runner_python=(
                Path(str(self.config.get("runner_python"))).expanduser().resolve()
                if str(self.config.get("runner_python") or "").strip()
                else None
            ),
            runner_env_auto_install=bool(self.config.get("runner_env_auto_install", True)),
            auto_install_plugin_deps=bool(self.config.get("runner_auto_install_plugin_deps", False)),
            startup_timeout=float(self.config.get("startup_timeout", 60)),
            health_interval=float(self.config.get("health_interval", 30)),
            max_restart_attempts=int(self.config.get("max_restart_attempts", 3)),
        )
        logger.info(
            "兼容层参数: runner=%s env=%s source=%s venv=%s plugins=%s instance=%s host_version=%s force_compat=%s",
            settings.runner_mode,
            settings.runner_env_mode,
            source_dir,
            venv_python,
            plugins_dir,
            instance_dir,
            settings.host_version,
            settings.force_compatibility,
        )
        return MaiBotCompatRuntime(settings, _AstrBotCapabilityHost(self))

    # ------------------------------------------------------------ 消息入口

    @filter.event_message_type(filter.EventMessageType.ALL)
    async def on_mai_plugin_message(self, event: AstrMessageEvent):
        """把每条消息交给 MaiBot 插件里声明的命令组件。"""

        runtime = self._runtime
        # 诊断：确认事件是否到达本插件；带标记的注入消息在此拦截（防环 guard #1），
        # 必须放在 `_match_any` 之前——注入内容通常不是命令，否则会在匹配阶段提前 return。
        raw_message = getattr(getattr(event, "message_obj", None), "raw_message", None)
        is_injected = isinstance(raw_message, dict) and bool(raw_message.get("compat_injected"))
        self._write_compat_event(
            {
                "event": "plugin_seen_event",
                "stream_id": event.unified_msg_origin,
                "event_type": type(event).__name__,
                "marker": is_injected,
            }
        )
        if is_injected:
            self._write_compat_event({"event": "injected_seen", "stream_id": event.unified_msg_origin})
            self._remember_event(event.unified_msg_origin, event)
            return
        if runtime is None or not runtime.is_ready:
            return

        is_group = not event.is_private_chat()
        # AstrBot 的 waking_check 会把 wake_prefix（默认 "/"）从 event.message_str 里剥掉，
        # 而 MaiBot 插件的命令正则往往写的是 "^/hyw$"，所以两种文本都要试。
        # 原始文本在 message_obj.message_str 上没有被改写。
        matched = self._match_any(runtime, event, is_group)
        if matched is None:
            return
        text, match = matched

        stream_id = event.unified_msg_origin
        self._remember_event(stream_id, event)
        self._index_stream_event(event, stream_id)
        self._sent_streams.clear()

        args = self._build_invoke_args(event, text, match)
        started = time.monotonic()
        try:
            payload = await runtime.invoke_command(match.plugin_id, match.component.name, args)
        except RpcError as exc:
            logger.error("调用 MaiBot 插件命令 %s 失败: %s", match.key, exc.message)
            return
        finally:
            duration_ms = int((time.monotonic() - started) * 1000)
            logger.debug("MaiBot 插件命令 %s 执行完毕: %sms", match.key, duration_ms)

        if not payload.get("success"):
            logger.warning("MaiBot 插件命令 %s 返回失败: %s", match.key, payload.get("result"))
            return

        # 插件自己调过 send.text 就不再重复把返回值发一遍
        reply_text = _extract_reply_text(payload.get("result"))
        intercept = _extract_intercept(payload.get("result"))
        if stream_id in self._sent_streams:
            reply_text = "" if intercept else reply_text
        if intercept:
            # MaiBot 的 intercept_message_level 语义：命令认领了这条消息，后续不再进对话
            event.stop_event()
        if reply_text:
            yield event.plain_result(reply_text)

    def _match_any(self, runtime: MaiBotCompatRuntime, event: AstrMessageEvent, is_group: bool):
        """按「剥掉前缀的文本」和「原始文本」依次匹配命令。"""

        text = (event.message_str or "").strip()
        raw_message = getattr(event, "message_obj", None)
        raw_text = str(getattr(raw_message, "message_str", "") or "").strip()

        candidates = [text]
        if raw_text and raw_text != text:
            candidates.append(raw_text)

        for candidate in candidates:
            if not candidate:
                continue
            match = runtime.match_command(
                candidate, is_group=is_group, platform=event.get_platform_name() or ""
            )
            if match is not None:
                return candidate, match
        return None

    def _remember_event(self, stream_id: str, event: AstrMessageEvent) -> None:
        if len(self._events) >= MAX_CACHED_EVENTS:
            oldest = next(iter(self._events))
            self._events.pop(oldest, None)
        self._events[stream_id] = event

    def _build_invoke_args(
        self,
        event: AstrMessageEvent,
        text: str,
        match: Any,
    ) -> dict[str, Any]:
        """按 MaiBot `component_query._build_command_executor` 的字段构造参数。"""

        group_id = event.get_group_id() or ""
        user_id = event.get_sender_id() or ""
        user_name = event.get_sender_name() or ""
        platform = event.get_platform_name() or ""
        registration = self._runtime.registrations.get(match.plugin_id) if self._runtime else None

        message_info: dict[str, Any] = {
            "user_info": {"user_id": user_id, "user_nickname": user_name},
        }
        if group_id:
            message_info["group_info"] = {"group_id": group_id, "group_name": ""}

        return {
            "text": text,
            "stream_id": event.unified_msg_origin,
            "group_id": group_id,
            "platform": platform,
            "user_id": user_id,
            "is_local_operator": False,
            "matched_groups": dict(match.matched_groups or {}),
            "plugin_config": dict(registration.default_config) if registration else {},
            "message": {
                "message_id": "",
                "platform": platform,
                "session_id": event.unified_msg_origin,
                "user_id": user_id,
                "group_id": group_id or None,
                "timestamp": time.time(),
                "processed_plain_text": text,
                "message_info": message_info,
            },
        }

    # ------------------------------------------------------------ 自检命令

    @filter.command("maicompat")
    async def mai_compat_status(self, event: AstrMessageEvent):
        """查看 MaiBot 兼容层状态：/maicompat [status|plugins]"""

        runtime = self._runtime
        if runtime is None:
            reason = self._startup_error or "运行时未启动"
            yield event.plain_result(f"MaiBot 兼容层未运行：{reason}")
            return

        state = runtime.status()
        lines = [
            f"就绪: {state['ready']}  子进程 pid: {state['runner_pid']}",
            f"已加载插件: {state['loaded'] or '无'}",
            f"加载失败: {state['failed'] or '无'}",
            f"未激活: {state['inactive'] or '无'}",
            f"支持的能力: {', '.join(state['supported_capabilities'])}",
        ]
        if state["failed_reasons"]:
            reasons = "; ".join(f"{key}: {value}" for key, value in state["failed_reasons"].items())
            lines.append(f"失败原因: {reasons}")
        for plugin_id, registration in sorted(runtime.registrations.items()):
            command_names = [
                component.name
                for component in registration.components
                if component.component_type.upper() == "COMMAND"
            ]
            lines.append(
                f"- {plugin_id} v{registration.version or '?'} 命令={command_names or '无'} 能力={registration.capabilities}"
            )
        yield event.plain_result("\n".join(lines))

    def _index_stream_event(self, event: Any, stream_id: str) -> None:
        """把收到消息的会话喂进 StreamRegistry（`chat.*` 反查 umo 的唯一来源之一）。"""

        try:
            entry = entry_from_umo(
                stream_id,
                source="event",
                user_nickname=str(event.get_sender_name() or ""),
            )
        except Exception as exc:
            logger.warning("登记会话失败(%s): %s", stream_id, exc)
            return
        registry = getattr(self, "_streams", None)
        if entry is not None and registry is not None:
            registry.add(entry)

    def _remember_astrbot_root(self) -> None:
        """记下 AstrBot 根目录（`chat.get_all_streams` 用它只读扫历史库）。"""

        if getattr(self, "_astrbot_root", None) is not None:
            return
        try:
            from astrbot.core.utils.astrbot_path import get_astrbot_root

            self._astrbot_root = Path(get_astrbot_root())
        except Exception as exc:
            logger.warning("拿不到 AstrBot 根目录，chat.* 将只能看到运行期会话: %s", exc)

    # ------------------------------------------------------------ 宿主能力（供 CapabilityRouter 调用）

    async def host_send_text(self, stream_id: str, text: str) -> dict[str, Any]:
        """`send.text` 的 AstrBot 实现：统一走 `_send_chain`（不再有「event 快路径」）。

        旧实现的 `event.send()` 失败不抛异常 → 会返回 sent=True 但消息没发出（T15/T17 的同一类缺陷）。
        """

        sent, error = await self._send_chain(
            stream_id, MessageChain([Comp.Plain(text=text)]), purpose="send.text"
        )
        return {"sent": sent, "success": sent, "message_id": None, "error": error}

    def host_get_config_value(self, key: str, default: Any = None) -> Any:
        """config.get 的 AstrBot 实现：点分键查 AstrBot 全局配置。

        找不到时记一条一次性 warning——MaiBot 的 `bot.*` / `model.*` 键在 AstrBot 没有对应物，
        静默返回 default 会让插件以为配置读到了。
        """

        node: Any
        parts = [part for part in str(key).split(".") if part]
        if not parts:
            return default
        alias = _MAIBOT_CONFIG_ALIASES.get(".".join(parts))
        if alias is not None:
            mapped = self._resolve_mapped_config(alias)
            if mapped is not _MISSING:
                return mapped
        if parts[0] == "plugin":
            node = self.config
            parts = parts[1:]
        else:
            node = self.context.get_config()
        for part in parts:
            if isinstance(node, dict) and part in node:
                node = node[part]
            else:
                getter = getattr(node, "get", None)
                if callable(getter):
                    value = getter(part, _MISSING)
                    if value is not _MISSING:
                        node = value
                        continue
                if key not in self._unmapped_config_keys:
                    self._unmapped_config_keys.add(key)
                    logger.warning(
                        "MaiBot 插件读取了 AstrBot 没有的配置键 %r，已返回调用方默认值（同类键只提示一次）", key
                    )
                return default
        return node

    # ------------------------------------------------------------ P1 能力

    async def host_call_extra(self, capability: str, args: dict[str, Any]) -> dict[str, Any]:
        """P1 能力统一入口：返回形状与 MaiBot 的 `capabilities/core.py` 对齐。"""

        self._active_plugin_id = str((args or {}).get("_maibot_plugin_id") or "")
        stream_id = str(args.get("stream_id") or "")
        if capability in {"send.image", "send.emoji"}:
            key = "image_base64" if capability == "send.image" else "emoji_base64"
            return await self._host_send_media(capability, stream_id, str(args.get(key) or ""), args)
        if capability == "send.hybrid":
            return await self._host_send_hybrid(stream_id, args)
        if capability == "send.custom":
            return await self._host_send_custom(stream_id, args)
        if capability == "send.forward":
            return await self._host_send_forward(stream_id, args)

        if capability == "llm.get_available_models":
            return {"success": True, "models": [provider.meta().id for provider in self.context.get_all_providers()]}

        if capability == "llm.embed":
            return await self._host_embed(args)

        if capability == "llm.transcribe_audio":
            return {"success": False, "error": "AstrBot 侧暂未开放语音转写调用"}

        if capability == "person.get_id":
            event = self._events.get(stream_id)
            person_id = str(event.get_sender_id() or "") if event is not None else ""
            return {"success": bool(person_id), "person_id": person_id}

        if capability == "person.get_value":
            return {"success": False, "value": None, "error": "AstrBot 无可对应的用户资料字段"}

        if capability.startswith("logger."):
            level = capability.split(".", 1)[1]
            message = str(args.get("message") or args.get("msg") or "")
            log_method = getattr(logger, level, None)
            (log_method if callable(log_method) else logger.info)("[maibot-plugin] %s", message)
            return {"success": True}

        if capability == "paths.data_dir":
            plugin_id = str(args.get("plugin_id") or "")
            target = (self._data_dir / "plugin_data" / plugin_id) if plugin_id else (self._data_dir / "plugin_data")
            target.mkdir(parents=True, exist_ok=True)
            return {"success": True, "path": str(target)}

        if capability.startswith("component."):
            plugins = [
                {
                    "id": metadata.name,
                    "name": metadata.display_name or metadata.name,
                    "version": metadata.version or "",
                    "author": metadata.author or "",
                    "activated": True,
                }
                for metadata in self.context.get_all_stars()
            ]
            return {"success": True, "plugins": plugins}

        if capability.startswith("message."):
            if capability == "message.get_by_id":
                return await self._host_message_by_id(args)
            if capability in {"message.get_by_time", "message.get_by_time_in_chat"}:
                return await self._host_message_by_time(args)
            return await self._host_message(capability, args)

        if capability == "api.call":
            return await self._host_api_call(args)
        if capability == "maisaka.proactive.trigger":
            return await self._host_proactive_trigger(args)
        if capability == "render.html2png":
            return await self._host_render_html2png(args)
        if capability == "tool.get_definitions":
            return await self._host_tool_definitions(args)
        if capability == "tool.register":
            return await self._host_tool_register(args)
        if capability == "component.enable":
            return await self._host_component_enable(args)
        if capability == "component.get_plugin_info":
            return await self._host_component_get_plugin_info(args)
        if capability == "component.get_status":
            return await self._host_component_get_status(args)
        if capability == "config.get_plugin":
            return await self._host_config_get_plugin(args)
        if capability == "config.get_all":
            return await self._host_config_get_all(args)
        if capability == "api.list":
            return await self._host_api_list(args)
        if capability == "api.get":
            return await self._host_api_get(args)
        if capability == "llm.generate_with_tools":
            return await self._host_llm_generate_with_tools(args)
        if capability == "chat.get_all_streams":
            return await self._host_chat_get_all_streams(args)
        if capability == "chat.get_group_streams":
            return await self._host_chat_get_group_streams(args)
        if capability == "chat.get_private_streams":
            return await self._host_chat_get_private_streams(args)
        if capability == "chat.get_stream_by_group_id":
            return await self._host_chat_get_stream_by_group_id(args)
        if capability == "chat.get_stream_by_user_id":
            return await self._host_chat_get_stream_by_user_id(args)
        if capability == "chat.open_session":
            return await self._host_chat_open_session(args)
        if capability == "chat.get_avatar":
            return await self._host_chat_get_avatar(args)
        if capability == "chat":
            return await self._host_chat(args)
        if capability == "send_message":
            return await self._host_send_message(args)
        if capability == "send.command":
            return await self._host_send_command(args)
        if capability == "hook.send_service.before_send":
            return await self._host_hook_before_send(args)
        if capability == "personality.get_current":
            return await self._host_personality_get_current(args)
        if capability == "person.get_id_by_name":
            return await self._host_person_get_id_by_name(args)
        if capability == "knowledge.search":
            return await self._host_knowledge_search(args)
        if capability == "web.search":
            return await self._host_web_search(args)
        if capability == "web.fetch":
            return await self._host_web_fetch(args)
        if capability == "emoji.get_all":
            return await self._host_emoji_get_all(args)
        if capability == "emoji.get_count":
            return await self._host_emoji_get_count(args)
        if capability == "emoji.get_random":
            return await self._host_emoji_get_random(args)
        if capability == "emoji.get_by_description":
            return await self._host_emoji_get_by_description(args)
        if capability == "emoji.get_emotions":
            return await self._host_emoji_get_emotions(args)
        if capability == "emoji.get_info":
            return await self._host_emoji_get_info(args)
        if capability == "database.get":
            return await self._host_database_get(args)
        if capability == "database.query":
            return await self._host_database_query(args)
        if capability == "database.save":
            return await self._host_database_save(args)
        if capability == "database.delete":
            return await self._host_database_delete(args)
        if capability == "database.count":
            return await self._host_database_count(args)
        if capability == "statistics.local.models":
            return await self._host_statistics_local_models(args)
        if capability == "statistics.local.model_trend":
            return await self._host_statistics_local_model_trend(args)
        if capability == "statistics.local.token_trend":
            return await self._host_statistics_local_token_trend(args)
        if capability == "statistics.local.token_distribution":
            return await self._host_statistics_local_token_distribution(args)
        if capability == "statistics.local.message_trend":
            return await self._host_statistics_local_message_trend(args)
        if capability == "statistics.local.tool_trend":
            return await self._host_statistics_local_tool_trend(args)
        if capability == "statistics.local.online_time_trend":
            return await self._host_statistics_local_online_time_trend(args)
        if capability == "frequency.set_adjust":
            return await self._host_frequency_set_adjust(args)
        if capability == "frequency.get_adjust":
            return await self._host_frequency_get_adjust(args)
        if capability == "frequency.get_current_talk_value":
            return await self._host_frequency_get_current_talk_value(args)
        if capability in {"component.disable", "component.reload_plugin"}:
            return await self._host_component_unsupported(args, capability)
        if capability == "webui.claim_upload":
            return await self._host_webui_claim_upload(args)
        if capability == "custom_pages":
            return await self._host_custom_pages(args)
        if capability == "declarative_basic":
            return await self._host_declarative_basic(args)
        if capability == "structured_arguments":
            return await self._host_structured_arguments(args)
        if capability == "files.upload":
            return await self._host_files_upload(args)
        if capability == "files.send":
            return await self._host_files_send(args)
        if capability in {"command.match", "command"}:
            return await self._host_command_match(args)
        if capability == "tool":
            return await self._host_tool_alias(args)
        if capability == "paths":
            return await self._host_paths_alias(args)
        if capability == "logger":
            return await self._host_logger_alias(args)
        if capability == "maisaka.context.append":
            return await self._host_maisaka_context_append(args)
        if capability == "maisaka.reply.generate":
            return await self._host_maisaka_reply_generate(args)
        if capability == "maisaka.context.resolve_image":
            return await self._host_maisaka_context_resolve_image(args)
        if capability == "desktop_pet.play_event":
            return await self._host_desktop_pet_play_event(args)
        if capability == "desktop_pet.list_animations":
            return await self._host_desktop_pet_list_animations(args)
        if capability == "desktop_pet.status":
            return await self._host_desktop_pet_status(args)
        if capability == "desktop_pet.say":
            return await self._host_desktop_pet_say(args)
        if capability == "desktop_pet.refresh_buttons":
            return await self._host_desktop_pet_refresh_buttons(args)
        if capability == "llm.tool":
            return await self._host_llm_tool(args)
        if capability == "api.replace_dynamic":
            return await self._host_api_replace_dynamic(args)

        return {"success": False, "error": f"未实现的能力: {capability}"}

    def _resolve_mapped_config(self, kind: str) -> Any:
        """把 MaiBot 的 `bot.*` / `model.*` 键映射到 AstrBot 的运行时事实。"""

        if kind == "self_id":
            for instance in getattr(self.context.platform_manager, "platform_insts", []):
                self_id = str(getattr(instance, "self_id", "") or "")
                if self_id:
                    return self_id
                meta = instance.meta() if hasattr(instance, "meta") else None
                if meta is not None and str(getattr(meta, "id", "") or "").strip():
                    return str(meta.id)
            return _MISSING
        if kind == "self_name":
            for instance in getattr(self.context.platform_manager, "platform_insts", []):
                meta = instance.meta() if hasattr(instance, "meta") else None
                name = str(getattr(meta, "name", "") or "") if meta is not None else ""
                if name:
                    return name
            return _MISSING
        if kind == "provider_id":
            providers = self.context.get_all_providers()
            if not providers:
                return _MISSING
            try:
                using = self.context.get_using_provider()
                if using is not None:
                    return using.meta().id
            except Exception:
                pass
            return providers[0].meta().id
        return _MISSING

    async def _host_message(self, capability: str, args: dict[str, Any]) -> dict[str, Any]:
        """`message.get_recent` / `count_new` / `build_readable`：查 AstrBot 的平台消息历史。

        数据源是 AstrBot 的 `platform_message_history_manager`；只做「按会话取最近 N 条」
        这一种查询，其余 message.* 明确不支持（见 capabilities 里的提示）。
        """

        stream_id = str(args.get("stream_id") or args.get("session_id") or "")
        limit = int(args.get("limit") or args.get("count") or 20)
        manager = getattr(self.context, "message_history_manager", None)
        if not stream_id:
            return {"success": False, "error": "缺少 stream_id"}
        if manager is None or not hasattr(manager, "get"):
            return {"success": False, "error": "AstrBot 未提供消息历史管理器"}

        try:
            records = await asyncio.to_thread(
                manager.get, platform_id="webchat", user_id=stream_id
            )
        except TypeError:
            try:
                records = await asyncio.to_thread(manager.get, user_id=stream_id)
            except Exception as exc:
                return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}

        messages: list[dict[str, Any]] = []
        for record in list(records or [])[-max(limit, 1) :]:
            messages.append(
                {
                    "message_id": str(getattr(record, "id", "") or ""),
                    "timestamp": float(getattr(record, "created_at", 0) or 0),
                    "sender_id": str(getattr(record, "sender_id", "") or ""),
                    "sender_name": str(getattr(record, "sender_name", "") or ""),
                    "text": _history_text(record),
                }
            )

        if capability == "message.count_new":
            return {"success": True, "count": len(messages)}
        if capability == "message.build_readable":
            text = "\n".join(f"{item['sender_name'] or item['sender_id']}: {item['text']}" for item in messages)
            return {"success": True, "text": text}
        return {"success": True, "messages": messages}

    async def _host_send_media(
        self, capability: str, stream_id: str, payload: str, args: dict[str, Any]
    ) -> dict[str, Any]:
        return_details = bool(args.get("return_details", False))
        if not payload or not stream_id:
            return self._media_result(return_details, error="缺少 base64 内容或 stream_id")
        try:
            path = await asyncio.to_thread(_write_base64_temp, payload, capability)
        except Exception as exc:
            return self._media_result(return_details, error=f"{type(exc).__name__}: {exc}")
        sent, error = await self._send_chain(stream_id, MessageChain([Comp.Image.fromFileSystem(str(path))]))
        return self._media_result(return_details, sent=sent, error=error)

    async def _host_send_forward(self, stream_id: str, args: dict[str, Any]) -> dict[str, Any]:
        messages = args.get("messages") or []
        nodes: list[Any] = []
        for index, item in enumerate(messages if isinstance(messages, list) else []):
            if isinstance(item, dict):
                text = str(item.get("content") or item.get("text") or "")
                name = str(item.get("nickname") or item.get("sender_name") or f"用户{index + 1}")
                user_id = str(item.get("user_id") or item.get("sender_id") or "0")
            else:
                text, name, user_id = str(item), f"用户{index + 1}", "0"
            if text:
                nodes.append(Comp.Node(content=[Comp.Plain(text=text)], name=name, uin=user_id))
        if not nodes:
            return {"success": False, "error": "send.forward 没有可用节点"}
        sent, error = await self._send_chain(stream_id, MessageChain([Comp.Nodes(nodes=nodes)]))
        return {"success": sent, "error": error}

    async def _host_embed(self, args: dict[str, Any]) -> dict[str, Any]:
        texts = args.get("texts")
        if not isinstance(texts, list):
            single = args.get("text")
            texts = [str(single)] if single else []
        if not texts:
            return {"success": False, "error": "缺少 text 或 texts"}
        providers = self.context.get_all_embedding_providers()
        if not providers:
            return {"success": False, "error": "AstrBot 没有启用 embedding provider"}
        provider = providers[0]
        getter = getattr(provider, "get_embedding", None) or getattr(provider, "get_embeddings", None)
        if not callable(getter):
            return {"success": False, "error": f"provider {provider.meta().id} 不支持 embedding 调用"}
        try:
            vectors = await (getter(texts[0]) if len(texts) == 1 else getter(texts))
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        if isinstance(vectors, dict):
            vectors = vectors.get("data") or vectors.get("embeddings") or vectors
        return {"success": True, "embeddings": vectors}

    @staticmethod
    def _media_result(return_details: bool, *, sent: bool = False, error: str = "") -> dict[str, Any]:
        result: dict[str, Any] = {"success": sent}
        if return_details:
            result.update({"sent": sent, "message_id": None})
        if error:
            result["error"] = error
        return result

    async def host_llm_generate(
        self,
        *,
        prompt: Any,
        model_name: str,
        temperature: Any,
        max_tokens: Any,
    ) -> dict[str, Any]:
        """llm.generate 的 AstrBot 实现：映射到 Context.llm_generate。"""

        provider_id = await self._resolve_provider_id(model_name)
        if not provider_id:
            return {"success": False, "error": "AstrBot 里没有可用的对话模型 Provider"}

        kwargs: dict[str, Any] = {}
        if temperature is not None:
            kwargs["temperature"] = temperature
        if max_tokens is not None:
            kwargs["max_tokens"] = max_tokens

        try:
            if isinstance(prompt, list):
                response = await self.context.llm_generate(
                    chat_provider_id=provider_id, contexts=prompt, **kwargs
                )
            else:
                response = await self.context.llm_generate(
                    chat_provider_id=provider_id, prompt=str(prompt), **kwargs
                )
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}

        return {
            "success": True,
            "response": getattr(response, "completion_text", "") or "",
            "reasoning": getattr(response, "reasoning_content", "") or "",
            "model_name": provider_id,
        }

    async def _resolve_provider_id(self, model_name: str) -> str:
        providers = self.context.get_all_providers()
        if model_name:
            for provider in providers:
                meta = provider.meta()
                if meta.id == model_name or getattr(meta, "model", "") == model_name:
                    return meta.id
        try:
            return await self.context.get_current_chat_provider_id("")
        except Exception:
            pass
        if providers:
            return providers[0].meta().id
        return ""


class _AstrBotCapabilityHost:
    """把 `CapabilityHost` 协议转发到插件实例上的实现方法。"""

    def __init__(self, plugin: MaibotCompatPlugin) -> None:
        self._plugin = plugin

    async def send_text(self, stream_id: str, text: str) -> dict[str, Any]:
        return await self._plugin.host_send_text(stream_id, text)

    def get_config_value(self, key: str, default: Any = None) -> Any:
        return self._plugin.host_get_config_value(key, default)

    async def llm_generate(
        self,
        *,
        prompt: Any,
        model_name: str,
        temperature: Any,
        max_tokens: Any,
    ) -> dict[str, Any]:
        return await self._plugin.host_llm_generate(
            prompt=prompt,
            model_name=model_name,
            temperature=temperature,
            max_tokens=max_tokens,
        )

    async def call_extra(self, capability: str, args: dict[str, Any]) -> dict[str, Any]:
        return await self._plugin.host_call_extra(capability, args)


_MISSING = object()


def _write_base64_temp(payload: str, capability: str) -> Path:
    """兼容旧调用点：委托给 `compat.extra_capabilities.write_base64_temp`。"""

    return write_base64_temp(payload, capability)


def _history_text(record: Any) -> str:
    """从 AstrBot 的历史记录里抽出纯文本。"""

    content = getattr(record, "content", None)
    if isinstance(content, dict):
        parts = content.get("message") or content.get("parts") or []
        texts = []
        for part in parts if isinstance(parts, list) else []:
            if isinstance(part, dict) and str(part.get("type") or "") in {"plain", "text"}:
                texts.append(str(part.get("text") or ""))
        if texts:
            return "".join(texts)
    return str(getattr(record, "text", "") or "")


def _extract_intercept(result: Any) -> bool:
    """命令返回 `(success, text, intercept)` 时取第三个元素。"""

    if isinstance(result, (list, tuple)) and len(result) >= 3:
        return bool(result[2])
    return False


def _extract_reply_text(result: Any) -> str:
    """从命令返回值里取要回复的文本。

    MaiBot 命令约定返回 `(success, text, intercept)`，也允许直接返回字符串。
    """

    if isinstance(result, str):
        return result
    if isinstance(result, (list, tuple)) and len(result) >= 2:
        text = result[1]
        return "" if text is None else str(text)
    return ""
