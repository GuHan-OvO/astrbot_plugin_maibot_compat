"""B/C 批（T29/T30）分支测试：maisaka.* 注入与降级、desktop_pet.* 占位。"""

from __future__ import annotations

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for entry in (str(PROJECT_ROOT.parent), str(PROJECT_ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from compat.extra_capabilities import ExtraCapabilityMixin  # noqa: E402


class _Config:
    def __init__(self, data: dict) -> None:
        self._data = data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)


class History:
    def __init__(self) -> None:
        self.rows: list[dict] = []

    async def insert(self, **kwargs):
        self.rows.append(kwargs)

    def get(self, **kwargs):
        return []


class Host(ExtraCapabilityMixin):
    def __init__(self, config: dict | None = None) -> None:
        self.config = _Config(config or {})
        self._instance_dir = Path(tempfile.mkdtemp(prefix="mai-bc-")) / "maibot_instance"
        self._instance_dir.mkdir(parents=True, exist_ok=True)
        self._sent_streams: set[str] = set()
        self._send_hooks: dict[str, set[str]] = {}
        self._delayed_tasks: dict = {}
        self._injection_stamp: dict[str, float] = {}
        self._image_cache: dict[str, str] = {}
        self._active_plugin_id = "demo.plugin"
        self.history = History()
        self.context = SimpleNamespace(message_history_manager=self.history)


class MaisakaAppendTest(unittest.TestCase):
    def test_requires_stream_id(self) -> None:
        result = asyncio.run(Host()._host_maisaka_context_append({"segments": [{"type": "text", "text": "x"}]}))
        self.assertFalse(result["success"])

    def test_requires_segments_or_text(self) -> None:
        result = asyncio.run(Host()._host_maisaka_context_append({"stream_id": "umo:x"}))
        self.assertFalse(result["success"])

    def test_not_replyable_only_writes_history(self) -> None:
        h = Host()
        result = asyncio.run(
            h._host_maisaka_context_append(
                {"stream_id": "webchat:FriendMessage:webchat!b!u", "segments": [{"type": "text", "text": "你好"}]}
            )
        )
        self.assertTrue(result["success"])
        self.assertFalse(result["injected"])
        self.assertTrue(result["history_written"])
        self.assertEqual(h.history.rows[0]["sender_name"], "插件上下文")

    def test_visible_text_falls_back_to_placeholder(self) -> None:
        h = Host()
        result = asyncio.run(
            h._host_maisaka_context_append({"stream_id": "umo:x", "segments": [{"type": "image", "data": "x"}]})
        )
        self.assertEqual(result["visible_text"], "[插件上下文消息]")

    def test_replyable_blocked_when_switch_off(self) -> None:
        h = Host()
        result = asyncio.run(
            h._host_maisaka_context_append(
                {"stream_id": "umo:x", "replyable": True, "segments": [{"type": "text", "text": "hi"}]}
            )
        )
        self.assertTrue(result["success"])
        self.assertFalse(result["injected"])
        self.assertIn("append_via_event", result["note"])
        log = h._compat_log_path().read_text(encoding="utf-8")
        self.assertIn('"event": "inject_blocked"', log)

    def test_replyable_injects_through_platform(self) -> None:
        committed: list[Any] = []

        class Platform:
            def meta(self):
                return SimpleNamespace(id="webchat")

            def create_event(self, message):
                return SimpleNamespace(unified_msg_origin="", message=message)

            def commit_event(self, event):
                committed.append(event)

        h = Host(config={"maisaka_append_via_event": True})
        h.context.platform_manager = SimpleNamespace(platform_insts=[Platform()])
        result = asyncio.run(
            h._host_maisaka_context_append(
                {"stream_id": "webchat:FriendMessage:webchat!b!u", "replyable": True,
                 "segments": [{"type": "text", "text": "hi"}]}
            )
        )
        self.assertTrue(result["injected"])
        self.assertEqual(len(committed), 1)
        self.assertTrue(committed[0].message.raw_message["compat_injected"])
        log = h._compat_log_path().read_text(encoding="utf-8")
        self.assertIn('"event": "inject_ok"', log)

    def test_same_stream_rate_limited(self) -> None:
        class Platform:
            def meta(self):
                return SimpleNamespace(id="webchat")

            def create_event(self, message):
                return SimpleNamespace(unified_msg_origin="")

            def commit_event(self, event):
                pass

        h = Host(config={"maisaka_append_via_event": True, "maisaka_append_min_interval": 60})
        h.context.platform_manager = SimpleNamespace(platform_insts=[Platform()])
        args = {"stream_id": "webchat:FriendMessage:webchat!b!u", "replyable": True,
                "segments": [{"type": "text", "text": "hi"}]}
        first = asyncio.run(h._host_maisaka_context_append(args))
        second = asyncio.run(h._host_maisaka_context_append(args))
        self.assertTrue(first["injected"])
        self.assertFalse(second["injected"])
        self.assertIn("只允许注入 1 次", second["note"])

    def test_no_platform_degrades(self) -> None:
        h = Host(config={"maisaka_append_via_event": True})
        result = asyncio.run(
            h._host_maisaka_context_append(
                {"stream_id": "umo:x", "replyable": True, "segments": [{"type": "text", "text": "hi"}]}
            )
        )
        self.assertTrue(result["success"])
        self.assertFalse(result["injected"])
        self.assertIn("未注入", result["note"])


class MaisakaReplyTest(unittest.TestCase):
    def test_requires_reference(self) -> None:
        result = asyncio.run(Host()._host_maisaka_reply_generate({"stream_id": "umo:x"}))
        self.assertFalse(result["success"])

    def test_reference_too_long(self) -> None:
        result = asyncio.run(Host()._host_maisaka_reply_generate({"reference": "x" * 500001}))
        self.assertFalse(result["success"])
        self.assertIn("500000", result["error"])

    def test_uses_host_llm_and_splits(self) -> None:
        async def llm_generate(**kwargs):
            return SimpleNamespace(completion_text="第一句。第二句！")

        async def host_llm_generate(**kwargs):
            return {"success": True, "response": "第一句。第二句！"}

        h = Host()
        h.context.llm_generate = llm_generate
        h.host_llm_generate = host_llm_generate  # type: ignore[assignment]
        result = asyncio.run(h._host_maisaka_reply_generate({"reference": "写点什么"}))
        self.assertTrue(result["success"])
        self.assertEqual([seg["text"] for seg in result["segments"]], ["第一句。", "第二句！"])
        self.assertIn("表达学习", result["note"])


class MaisakaImageTest(unittest.TestCase):
    def test_requires_args(self) -> None:
        h = Host()
        self.assertFalse(asyncio.run(h._host_maisaka_context_resolve_image({}))["success"])
        self.assertFalse(
            asyncio.run(h._host_maisaka_context_resolve_image({"stream_id": "umo:x"}))["success"]
        )

    def test_index_must_be_int(self) -> None:
        result = asyncio.run(
            Host()._host_maisaka_context_resolve_image(
                {"stream_id": "umo:x", "source_id": "s", "index": "1"}
            )
        )
        self.assertFalse(result["success"])
        self.assertIn("非负整数", result["error"])

    def test_no_images_in_history(self) -> None:
        result = asyncio.run(
            Host()._host_maisaka_context_resolve_image({"stream_id": "umo:x", "source_id": "s"})
        )
        self.assertFalse(result["success"])
        self.assertIn("没有可用图片", result["error"])

    def test_resolves_image_from_history_path(self) -> None:
        with tempfile.TemporaryDirectory(prefix="mai-img-") as tmp:
            path = Path(tmp) / "a.png"
            path.write_bytes(b"png-bytes")

            class Hist:
                def get(self, **kwargs):
                    return [SimpleNamespace(content={"message": [{"type": "image", "path": str(path)}]})]

            h = Host()
            h.context.message_history_manager = Hist()
            result = asyncio.run(
                h._host_maisaka_context_resolve_image({"stream_id": "umo:x", "source_id": "s"})
            )
            self.assertTrue(result["success"])
            self.assertTrue(result["image"]["binary_data_base64"])
            self.assertEqual(len(result["image"]["binary_hash"]), 64)
            # 第二次命中缓存
            again = asyncio.run(
                h._host_maisaka_context_resolve_image({"stream_id": "umo:x", "source_id": "s"})
            )
            self.assertEqual(again["image"]["binary_hash"], result["image"]["binary_hash"])


class DesktopPetTest(unittest.TestCase):
    def test_placeholders(self) -> None:
        h = Host()
        self.assertTrue(asyncio.run(h._host_desktop_pet_play_event({}))["success"])
        self.assertEqual(asyncio.run(h._host_desktop_pet_list_animations({}))["animations"], [])
        self.assertFalse(asyncio.run(h._host_desktop_pet_status({}))["running"])
        self.assertTrue(asyncio.run(h._host_desktop_pet_say({}))["success"])
        self.assertTrue(asyncio.run(h._host_desktop_pet_refresh_buttons({}))["success"])


class TailCapabilitiesTest(unittest.TestCase):
    """收尾两项：llm.tool / api.replace_dynamic。"""

    def test_llm_tool_lists_and_calls(self) -> None:
        class Tool:
            name = "echo"
            description = "d"

            async def handler(self, **kwargs):
                return f"ok:{kwargs.get('text')}"

        h = Host()
        h.context.get_llm_tool_manager = lambda: SimpleNamespace(func_list=[Tool()])
        listed = asyncio.run(h._host_llm_tool({}))
        self.assertEqual(listed["tools"][0]["name"], "echo")
        called = asyncio.run(h._host_llm_tool({"name": "echo", "args": {"text": "hi"}}))
        self.assertTrue(called["success"])
        self.assertEqual(called["result"], "ok:hi")
        missing = asyncio.run(h._host_llm_tool({"name": "nope"}))
        self.assertFalse(missing["success"])

    def test_api_replace_dynamic_registers_components(self) -> None:
        from compat.runtime import Component, PluginRegistration

        registration = PluginRegistration(plugin_id="demo.plugin", version="1", capabilities=[])
        registration.components = [Component(plugin_id="demo.plugin", component_type="COMMAND", name="c")]
        h = Host()
        h._runtime = SimpleNamespace(registrations={"demo.plugin": registration})
        result = asyncio.run(
            h._host_api_replace_dynamic(
                {"_maibot_plugin_id": "demo.plugin", "apis": [{"name": "a1", "version": "1"}]}
            )
        )
        self.assertTrue(result["success"])
        self.assertEqual(result["count"], 1)
        api_components = [c for c in registration.components if c.component_type == "api"]
        self.assertEqual(api_components[0].metadata["handler_name"], "a1")

    def test_api_replace_dynamic_requires_list(self) -> None:
        h = Host()
        h._runtime = SimpleNamespace(registrations={})
        result = asyncio.run(h._host_api_replace_dynamic({"_maibot_plugin_id": "p", "apis": "x"}))
        self.assertFalse(result["success"])


if __name__ == "__main__":
    unittest.main()
