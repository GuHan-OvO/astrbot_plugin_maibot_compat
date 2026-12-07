"""能力路由：Host 侧实现 MaiBot 插件声明的能力（P0 只做 3 个）。

对应 MaiBot 的 `host/capability_service.py` + `capabilities/core.py` 中的
`_cap_send_text` / `_cap_config_get` / `_cap_llm_generate`。

返回值形状必须与 MaiBot 一致，否则插件侧的 SDK 会读不到字段：
- `send.text`     -> {"success": bool}（`return_details=True` 时另带 sent/message_id）
- `config.get`    -> {"success": bool, "value": Any}
- `llm.generate`  -> {"success": bool, "response": str, "reasoning": str, "model_name": str, ...}

RPC 层还会把这里的返回值再包一层 `{"success": True, "result": <这里>}`，
Runner 的 `_rpc_call` 会把 `result` 取出来交给插件，与 MaiBot 完全一致。
"""

from __future__ import annotations

import logging
from typing import Any, Awaitable, Callable, Protocol

from . import protocol

logger = logging.getLogger("astrbot_plugin_maibot_compat.capabilities")

# 本阶段实现的能力；其余能力报明确错误而不是静默失败
SUPPORTED_CAPABILITIES = (
    "send.text",
    "send.image",
    "send.emoji",
    "send.forward",
    "send.hybrid",
    "send.custom",
    "config.get",
    "llm.generate",
    "llm.get_available_models",
    "llm.embed",
    "llm.transcribe_audio",
    "person.get_id",
    "person.get_value",
    "logger.info",
    "logger.warning",
    "logger.error",
    "logger.debug",
    "paths.data_dir",
    "component.list_loaded_plugins",
    "component.list_registered_plugins",
    "component.get_all_plugins",
    "message.get_recent",
    "message.build_readable",
    "message.count_new",
    "message.get_by_id",
    "message.get_by_time",
    "message.get_by_time_in_chat",
    "api.call",
    "maisaka.proactive.trigger",
    "render.html2png",
    "tool.register",
    "tool.get_definitions",
    "component.enable",
    "component.get_plugin_info",
    "component.get_status",
    "config.get_plugin",
    "config.get_all",
    "api.list",
    "api.get",
    "llm.generate_with_tools",
    "chat.get_all_streams",
    "chat.get_group_streams",
    "chat.get_private_streams",
    "chat.get_stream_by_group_id",
    "chat.get_stream_by_user_id",
    "chat.open_session",
    "chat.get_avatar",
    "chat",
    "send_message",
    "send.command",
    "hook.send_service.before_send",
    "personality.get_current",
    "person.get_id_by_name",
    "knowledge.search",
    "web.search",
    "web.fetch",
    "emoji.get_all",
    "emoji.get_count",
    "emoji.get_random",
    "emoji.get_by_description",
    "emoji.get_emotions",
    "emoji.get_info",
    "database.get",
    "database.query",
    "database.save",
    "database.delete",
    "database.count",
    "statistics.local.models",
    "statistics.local.model_trend",
    "statistics.local.token_trend",
    "statistics.local.token_distribution",
    "statistics.local.message_trend",
    "statistics.local.tool_trend",
    "statistics.local.online_time_trend",
    "frequency.set_adjust",
    "frequency.get_adjust",
    "frequency.get_current_talk_value",
    "component.disable",
    "component.reload_plugin",
    "webui.claim_upload",
    "custom_pages",
    "declarative_basic",
    "structured_arguments",
    "files.upload",
    "files.send",
    "command.match",
    "command",
    "tool",
    "paths",
    "logger",
    "maisaka.context.append",
    "maisaka.reply.generate",
    "maisaka.context.resolve_image",
    "desktop_pet.play_event",
    "desktop_pet.list_animations",
    "desktop_pet.status",
    "desktop_pet.say",
    "desktop_pet.refresh_buttons",
    "llm.tool",
    "api.replace_dynamic",
)

# 明确不支持的 B 档能力：给一句能指导用户的话，而不是干巴巴的「方法不存在」
_KNOWN_UNSUPPORTED_HINTS = {
    "database.": "插件级数据库（database.*）尚未实现",
    "maisaka.": "Maisaka 其余能力（context.* / reply.generate）尚未实现",
}

# 走宿主 `call_extra` 统一分发的 P1 能力
EXTRA_CAPABILITIES = tuple(name for name in SUPPORTED_CAPABILITIES if name not in {"send.text", "config.get", "llm.generate"})

CapabilityImpl = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]


class CapabilityHost(Protocol):
    """宿主能力面：由 AstrBot 侧实现（或测试里的桩）。

    基础三项用专用方法；P1 补齐的能力统一走 `call_extra`，
    它返回的 dict 形状已经与 MaiBot 对齐（send.* 带 success，其余按各自语义）。
    """

    async def send_text(self, stream_id: str, text: str) -> dict[str, Any]:
        """向 stream_id 对应的会话发一条文本。返回 {"sent","message_id","error"}。"""

    def get_config_value(self, key: str, default: Any = None) -> Any:
        """按点分键读取宿主配置值。"""

    async def llm_generate(
        self,
        *,
        prompt: Any,
        model_name: str,
        temperature: Any,
        max_tokens: Any,
    ) -> dict[str, Any]:
        """调用宿主 LLM，返回与 MaiBot 对齐的结果 dict。"""

    async def call_extra(self, capability: str, args: dict[str, Any]) -> dict[str, Any]:
        """P1 能力：send.image/emoji/forward/hybrid、llm.* 、person.*、logger.*、paths.data_dir、component.*。"""


class CapabilityRouter:
    """把 `cap.call` 请求路由到具体能力实现。"""

    def __init__(self, host: CapabilityHost) -> None:
        self._host = host
        self._declared: dict[str, set[str]] = {}
        self._impls: dict[str, CapabilityImpl] = {
            "send.text": self._send_text,
            "config.get": self._config_get,
            "llm.generate": self._llm_generate,
        }
        for capability in EXTRA_CAPABILITIES:
            self._impls[capability] = self._make_extra(capability)

    def _make_extra(self, capability: str) -> CapabilityImpl:
        async def _impl(plugin_id: str, args: dict[str, Any]) -> dict[str, Any]:
            # 宿主侧需要知道调用方身份（tool.register 要按插件登记/注销），与 MaiBot 的
            # `_file_scope` 一样以内部键透传，不污染插件可见的语义
            merged = dict(args)
            merged.setdefault("_plugin_id", plugin_id)
            merged.setdefault("_maibot_plugin_id", plugin_id)
            result = await self._host.call_extra(capability, merged)
            if isinstance(result, dict):
                return result
            return {"success": True, "result": result}

        _impl.__name__ = f"extra_{capability.replace('.', '_')}"
        return _impl

    # ------------------------------------------------------------ 注册

    def declare_plugin(self, plugin_id: str, capabilities: list[str]) -> None:
        """记录插件声明过的能力（MaiBot 用它做授权校验）。"""

        self._declared[plugin_id] = {
            str(capability or "").strip() for capability in capabilities if str(capability or "").strip()
        }

    def forget_plugin(self, plugin_id: str) -> None:
        self._declared.pop(plugin_id, None)

    def missing_capabilities(self, plugin_id: str) -> list[str]:
        """返回该插件声明了、但本阶段没实现的能力。"""

        declared = self._declared.get(plugin_id, set())
        return sorted(name for name in declared if name not in self._impls)

    # ------------------------------------------------------------ RPC 入口

    async def handle_request(self, envelope: dict[str, Any]) -> dict[str, Any]:
        """处理 `cap.call` 请求信封，返回响应信封。"""

        plugin_id = str(envelope.get("plugin_id") or "")
        payload = envelope.get("payload") or {}
        capability = str(payload.get("capability") or "").strip()
        args = payload.get("args")
        if not capability or not isinstance(args, dict):
            return protocol.build_error_response(
                envelope, "E_BAD_PAYLOAD", "能力调用 payload 非法：需要 capability 与 args"
            )

        declared = self._declared.get(plugin_id)
        if declared is not None and capability not in declared:
            return protocol.build_error_response(
                envelope,
                "E_CAPABILITY_DENIED",
                f"插件 {plugin_id} 未声明能力 {capability}",
            )

        impl = self._impls.get(capability)
        if impl is None:
            return protocol.build_error_response(
                envelope,
                "E_METHOD_NOT_ALLOWED",
                f"未实现能力: {capability}"
                + (
                    f"（{next((text for prefix, text in _KNOWN_UNSUPPORTED_HINTS.items() if capability.startswith(prefix)), '')}）"
                    if any(capability.startswith(prefix) for prefix in _KNOWN_UNSUPPORTED_HINTS)
                    else f"（当前支持: {', '.join(SUPPORTED_CAPABILITIES)}）"
                ),
            )

        try:
            # 宿主用它做「按插件维度」的事（frequency 节流、database 寻址、tool 登记）
            try:
                setattr(self._host, "_active_plugin_id", plugin_id)
            except Exception:
                pass
            result = await impl(plugin_id, args)
        except CapabilityError as exc:
            return protocol.build_error_response(envelope, exc.code, exc.message)
        except Exception as exc:
            logger.exception("能力 %s 执行失败", capability)
            return protocol.build_error_response(envelope, "E_CAPABILITY_FAILED", f"{type(exc).__name__}: {exc}")

        return protocol.build_response(envelope, {"success": True, "result": result})

    # ------------------------------------------------------------ 具体能力

    async def _send_text(self, plugin_id: str, args: dict[str, Any]) -> dict[str, Any]:
        text = str(args.get("text") or "")
        stream_id = str(args.get("stream_id") or "")
        return_details = bool(args.get("return_details", False))
        if not text or not stream_id:
            return self._build_send_result(return_details, error="缺少必要参数 text 或 stream_id")

        try:
            outcome = await self._host.send_text(stream_id, text)
        except Exception as exc:
            logger.exception("插件 %s 的 send.text 发送失败", plugin_id)
            return self._build_send_result(return_details, error=f"{type(exc).__name__}: {exc}")

        sent = bool(outcome.get("sent"))
        if not sent:
            return self._build_send_result(return_details, error=str(outcome.get("error") or "发送未成功"))
        logger.info("[mai-compat] %s -> %s: %s", plugin_id, stream_id, _preview(text))
        return self._build_send_result(
            return_details,
            sent=True,
            message_id=str(outcome.get("message_id") or "") or None,
        )

    async def _config_get(self, plugin_id: str, args: dict[str, Any]) -> dict[str, Any]:
        key = str(args.get("key") or "").strip()
        default = args.get("default")
        if not key:
            return {"success": False, "value": None, "error": "缺少必要参数 key"}
        try:
            value = self._host.get_config_value(key, default)
        except Exception as exc:
            logger.exception("插件 %s 读取配置 %s 失败", plugin_id, key)
            return {"success": False, "value": None, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": True, "value": value}

    async def _llm_generate(self, plugin_id: str, args: dict[str, Any]) -> dict[str, Any]:
        prompt = args.get("prompt")
        if isinstance(prompt, str):
            if not prompt.strip():
                return {"success": False, "error": "缺少必要参数 prompt"}
        elif isinstance(prompt, list) and prompt:
            if not all(isinstance(item, dict) for item in prompt):
                return {"success": False, "error": "prompt 列表中每一项都必须为字典"}
        else:
            return {"success": False, "error": "缺少必要参数 prompt"}

        model_name = str(args.get("model_name") or args.get("model") or "").strip()
        try:
            payload = await self._host.llm_generate(
                prompt=prompt,
                model_name=model_name,
                temperature=args.get("temperature"),
                max_tokens=args.get("max_tokens"),
            )
        except Exception as exc:
            logger.exception("插件 %s 的 llm.generate 失败", plugin_id)
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return payload

    # ------------------------------------------------------------ 工具

    @staticmethod
    def _build_send_result(
        return_details: bool,
        *,
        sent: bool = False,
        message_id: str | None = None,
        error: str = "",
    ) -> dict[str, Any]:
        result: dict[str, Any] = {"success": sent}
        if return_details:
            result.update({"sent": sent, "message_id": message_id})
        if error:
            result["error"] = error
        return result


class CapabilityError(RuntimeError):
    """能力实现主动报错（带 MaiBot 的错误码）。"""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"[{code}] {message}")


def _preview(text: str, limit: int = 120) -> str:
    flat = text.replace("\n", " ")
    return flat if len(flat) <= limit else flat[:limit] + "…"
