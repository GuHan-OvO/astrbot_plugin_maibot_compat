"""新增 5 项能力的纯函数级测试（不启动 AstrBot、不启动 Runner）。

覆盖点：拿不到宿主对象/参数缺失时的错误分支必须返回结构化 dict，而不是抛异常。
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for entry in (str(PROJECT_ROOT.parent), str(PROJECT_ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from compat.extra_capabilities import ExtraCapabilityMixin, _serialize_history  # noqa: E402


class FakeHost(ExtraCapabilityMixin):
    """只提供 mixin 需要的属性，模拟「AstrBot 侧什么都没注入」的退化环境。"""

    def __init__(self, context: Any = None, runtime: Any = None) -> None:
        import tempfile

        self.context = context or SimpleNamespace()
        self._runtime = runtime
        self._background_tasks: set = set()
        self._registered_tools: dict[str, set] = {}
        self._delayed_tasks: dict = {}
        self._sent_streams: set[str] = set()
        self._instance_dir = tempfile.mkdtemp(prefix="mai-compat-events-")
        self.sent_chains: list[Any] = []
        if getattr(self.context, "send_message", None) is None:
            self.context.send_message = self._default_send

    async def _default_send(self, session: str, chain: Any) -> bool:
        self.sent_chains.append((session, chain))
        return True


class ExtrasTest(unittest.TestCase):
    def test_api_call_without_action(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_api_call({}))
        self.assertFalse(result["success"])
        self.assertIn("action", result["error"])

    def test_api_call_missing_platform(self) -> None:
        host = FakeHost(context=SimpleNamespace(platform_manager=SimpleNamespace(platform_insts=[])))
        result = asyncio.run(host._host_api_call({"action": "send_msg", "platform_id": "nope"}))
        self.assertFalse(result["success"])
        self.assertIn("找不到平台实例", result["error"])

    def test_api_call_platform_action(self) -> None:
        class Instance:
            def meta(self):
                return SimpleNamespace(id="webchat")

            async def call_action(self, action: str, **params: Any):
                return {"action": action, "params": params}

        context = SimpleNamespace(platform_manager=SimpleNamespace(platform_insts=[Instance()]))
        host = FakeHost(context=context)
        result = asyncio.run(host._host_api_call({"action": "send_msg", "params": {"a": 1}}))
        self.assertTrue(result["success"])
        self.assertEqual(result["result"], {"action": "send_msg", "params": {"a": 1}})

    def test_render_without_html_renderer(self) -> None:
        host = FakeHost(context=SimpleNamespace(html_renderer=None))
        result = asyncio.run(host._host_render_html2png({"html": "<p>x</p>"}))
        self.assertFalse(result["success"])
        self.assertIn("html_renderer", result["error"])

    def test_render_without_text(self) -> None:
        host = FakeHost(context=SimpleNamespace(html_renderer=object()))
        result = asyncio.run(host._host_render_html2png({}))
        self.assertFalse(result["success"])
        self.assertIn("html", result["error"])

    def test_message_by_id_requires_int(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_message_by_id({"message_id": "abc"}))
        self.assertFalse(result["success"])
        self.assertIn("整数", result["error"])

    def test_message_by_id_without_db(self) -> None:
        host = FakeHost(context=SimpleNamespace(get_db=lambda: None))
        result = asyncio.run(host._host_message_by_id({"message_id": "1"}))
        self.assertFalse(result["success"])
        self.assertIn("按 ID", result["error"])

    def test_message_by_id_not_found(self) -> None:
        class Db:
            async def get_platform_message_history_by_id(self, message_id: int):
                return None

        host = FakeHost(context=SimpleNamespace(get_db=lambda: Db()))
        result = asyncio.run(host._host_message_by_id({"message_id": "999"}))
        self.assertFalse(result["success"])
        self.assertIn("message not found: 999", result["error"])

    def test_message_by_time_without_manager(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_message_by_time({"stream_id": "s"}))
        self.assertFalse(result["success"])
        self.assertIn("消息历史", result["error"])

    def test_proactive_requires_args(self) -> None:
        host = FakeHost()
        self.assertFalse(asyncio.run(host._host_proactive_trigger({}))["success"])
        self.assertFalse(asyncio.run(host._host_proactive_trigger({"stream_id": "s"}))["success"])

    def test_proactive_immediate_send(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_proactive_trigger({"stream_id": "s", "text": "hi"}))
        self.assertTrue(result["success"])

    def test_tool_register_without_context_api(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_tool_register({"name": "t"}))
        self.assertFalse(result["success"])
        self.assertIn("register_llm_tool", result["error"])

    def test_tool_definitions_empty(self) -> None:
        host = FakeHost(context=SimpleNamespace(get_llm_tool_manager=lambda: SimpleNamespace(func_list=[])))
        result = asyncio.run(host._host_tool_definitions({}))
        self.assertTrue(result["success"])
        self.assertEqual(result["tools"], [])

    def test_serialize_history(self) -> None:
        record = SimpleNamespace(
            id=7,
            created_at=1.5,
            sender_id="u1",
            sender_name="小明",
            content={"message": [{"type": "plain", "text": "你好"}]},
        )
        serialized = _serialize_history(record)
        self.assertEqual(serialized["message_id"], "7")
        self.assertEqual(serialized["text"], "你好")
        self.assertEqual(serialized["sender_name"], "小明")


class SendChainTest(unittest.TestCase):
    """`_send_chain`：只在确认真实排入发送链路时返回 True；平台不支持时明确拒绝。"""

    class Ctx:
        def __init__(self, ok: bool = True, raise_exc: bool = False) -> None:
            self.ok = ok
            self.raise_exc = raise_exc
            self.calls: list[tuple[str, Any]] = []

        async def send_message(self, session: str, chain):
            self.calls.append((session, chain))
            if self.raise_exc:
                raise RuntimeError("platform down")
            return self.ok

    def _host(self, ctx: "SendChainTest.Ctx"):
        import astrbot.api.message_components as Comp
        from astrbot.api.event import MessageChain

        host = FakeHost(context=ctx)
        # 关键：塞一个「发送必炸」的 event，证明新实现根本不依赖它
        class DeadEvent:
            async def send(self, chain):
                raise AssertionError("event.send 不应当被调用")

        host._events = {"webchat:FriendMessage:webchat!u!1": DeadEvent()}
        chain = MessageChain([Comp.Plain(text="hi")])
        return host, chain

    def test_uses_session_not_event(self) -> None:
        ctx = self.Ctx(ok=True)
        host, chain = self._host(ctx)
        ok, reason = asyncio.run(host._send_chain("webchat:FriendMessage:webchat!u!1", chain))
        self.assertTrue(ok)
        self.assertEqual(reason, "")
        self.assertEqual(len(ctx.calls), 1)
        self.assertIn("webchat:FriendMessage:webchat!u!1", host._sent_streams)

    def test_send_message_false_returns_failure(self) -> None:
        ctx = self.Ctx(ok=False)
        host, chain = self._host(ctx)
        ok, reason = asyncio.run(host._send_chain("webchat:FriendMessage:webchat!u!1", chain))
        self.assertFalse(ok)
        self.assertIn("send_message 返回 False", reason)
        self.assertEqual(host._sent_streams, set())

    def test_send_message_raises_returns_failure(self) -> None:
        ctx = self.Ctx(raise_exc=True)
        host, chain = self._host(ctx)
        ok, reason = asyncio.run(host._send_chain("webchat:FriendMessage:webchat!u!1", chain))
        self.assertFalse(ok)
        self.assertIn("platform down", reason)

    def test_webchat_unsupported_component_rejected_without_sending(self) -> None:
        import astrbot.api.message_components as Comp
        from astrbot.api.event import MessageChain

        ctx = self.Ctx(ok=True)
        host = FakeHost(context=ctx)
        nodes = Comp.Nodes(nodes=[Comp.Node(content=[Comp.Plain(text="a")], name="n", uin="1")])
        ok, reason = asyncio.run(host._send_chain("webchat:FriendMessage:webchat!u!1", MessageChain([nodes])))
        self.assertFalse(ok)
        self.assertIn("不支持 Nodes", reason)
        self.assertEqual(ctx.calls, [], "平台不支持时必须直接拒绝，不要假装发送")

    def test_event_log_records_attempt_and_result(self) -> None:
        ctx = self.Ctx(ok=True)
        host, chain = self._host(ctx)
        asyncio.run(host._send_chain("webchat:FriendMessage:webchat!u!1", chain, purpose="unit"))
        content = host._compat_log_path().read_text(encoding="utf-8")
        self.assertIn('"event": "send_attempt"', content)
        self.assertIn('"event": "send_ok"', content)
        self.assertIn('"purpose": "unit"', content)


class DelayedSendTest(unittest.TestCase):
    """proactive 延迟分支：走 context.send_message（不碰 event 缓存）、有强引用、有 JSONL 证据。"""

    def _host(self, tmpdir: str, *, fail: bool = False):
        class Ctx:
            def __init__(self) -> None:
                self.calls: list[str] = []

            async def send_message(self, session: str, chain) -> bool:
                self.calls.append(session)
                if fail:
                    raise RuntimeError("boom")
                return True

        host = FakeHost(context=None)
        host.context = Ctx()
        host._instance_dir = tmpdir
        host._delayed_tasks = {}
        return host

    def test_delayed_send_writes_log_and_uses_context(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory(prefix="mai-delay-") as tmp:
            host = self._host(tmp)
            asyncio.run(host._delayed_send("umo:1", "hi", 0.01))
            self.assertEqual(host.context.calls, ["umo:1"])
            log_path = host._compat_log_path()
            self.assertTrue(log_path.is_file())
            content = log_path.read_text(encoding="utf-8")
            self.assertIn('"event": "sent"', content)

    def test_delayed_send_error_is_recorded_not_raised(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory(prefix="mai-delay-") as tmp:
            host = self._host(tmp, fail=True)
            asyncio.run(host._delayed_send("umo:1", "hi", 0.01))
            content = host._compat_log_path().read_text(encoding="utf-8")
            self.assertIn('"event": "send_error"', content)
            self.assertIn("boom", content)

    def test_cancelled_delay_logs_and_cleans_up(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory(prefix="mai-delay-") as tmp:
            host = self._host(tmp)

            async def scenario() -> None:
                task = asyncio.create_task(host._delayed_send("umo:1", "hi", 30))
                host._delayed_tasks[task] = {"stream_id": "umo:1"}
                task.add_done_callback(host._on_delayed_done)
                await asyncio.sleep(0.05)
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                self.assertEqual(host._delayed_tasks, {})

            asyncio.run(scenario())
            content = host._compat_log_path().read_text(encoding="utf-8")
            self.assertIn('"event": "cancelled"', content)


class SendCustomTest(unittest.TestCase):
    """send.custom：未知类型整条失败、空列表失败、混合段走 _send_chain。"""

    PNG_B64 = (
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
    )

    def test_unknown_segment_type_fails_whole_message(self) -> None:
        host = FakeHost()
        result = asyncio.run(
            host._host_send_custom(
                "s1",
                {"content": [{"type": "text", "data": "hi"}, {"type": "video", "data": "x"}]},
            )
        )
        self.assertFalse(result["success"])
        self.assertIn("send.custom 不支持的消息段类型: video", result["error"])
        self.assertEqual(host.sent_chains, [])

    def test_empty_segments_fail(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_send_custom("s1", {"content": []}))
        self.assertFalse(result["success"])
        self.assertEqual(host.sent_chains, [])

    def test_mixed_text_and_image_sends_once(self) -> None:
        host = FakeHost()
        result = asyncio.run(
            host._host_send_custom(
                "s1",
                {
                    "content": [
                        {"type": "text", "data": "看这张"},
                        {"type": "image", "data": self.PNG_B64},
                    ]
                },
            )
        )
        self.assertTrue(result["success"])
        self.assertEqual(len(host.sent_chains), 1)

    def test_message_type_semantics(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_send_custom("s1", {"message_type": "at", "content": "12345"}))
        self.assertTrue(result["success"])
        result = asyncio.run(host._host_send_custom("s1", {"message_type": "reply", "content": "1"}))
        self.assertFalse(result["success"])
        self.assertIn("reply", result["error"])

    def test_missing_stream_id(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_send_custom("", {"content": [{"type": "text", "data": "x"}]}))
        self.assertFalse(result["success"])
        self.assertIn("stream_id", result["error"])


class ATierTest(unittest.TestCase):
    """A 档补齐（T20）：config.* / api.list|get / component.* / llm.generate_with_tools。"""

    def _host_with_plugins(self):
        import tempfile
        from pathlib import Path

        tmp = Path(tempfile.mkdtemp(prefix="mai-atier-"))
        instance_dir = tmp / "maibot_instance"
        plugins = tmp / "maibot_plugins" / "demo.plugin"
        plugins.mkdir(parents=True)
        (plugins / "config.toml").write_text(
            '[plugin]\nenabled = true\n\n[style]\ndetail = "简明"\n', encoding="utf-8"
        )
        host = FakeHost()
        host._instance_dir = instance_dir
        return host

    def test_config_get_plugin_nested_key(self) -> None:
        host = self._host_with_plugins()
        result = asyncio.run(host._host_config_get_plugin({"plugin_name": "demo.plugin", "key": "style.detail"}))
        self.assertTrue(result["success"])
        self.assertEqual(result["value"], "简明")

    def test_config_get_plugin_missing_key_returns_default(self) -> None:
        host = self._host_with_plugins()
        result = asyncio.run(
            host._host_config_get_plugin({"plugin_name": "demo.plugin", "key": "nope.x", "default": 7})
        )
        self.assertTrue(result["success"])
        self.assertEqual(result["value"], 7)

    def test_config_get_all_unknown_plugin_fails(self) -> None:
        host = self._host_with_plugins()
        result = asyncio.run(host._host_config_get_all({"plugin_name": "no.such"}))
        self.assertFalse(result["success"])
        self.assertIn("未找到插件", result["error"])

    def test_api_list_webchat_has_no_actions(self) -> None:
        host = FakeHost(
            context=SimpleNamespace(platform_manager=SimpleNamespace(platform_insts=[SimpleNamespace(meta=lambda: SimpleNamespace(id="webchat"))]))
        )
        result = asyncio.run(host._host_api_list({}))
        self.assertTrue(result["success"])
        self.assertEqual(result["apis"], [])

    def test_api_get_missing_name(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_api_get({}))
        self.assertFalse(result["success"])
        self.assertIn("api_name", result["error"])

    def test_component_enable_unknown_component(self) -> None:
        host = FakeHost(runtime=SimpleNamespace(registrations={}))
        result = asyncio.run(host._host_component_enable({"name": "x", "component_type": "command"}))
        self.assertFalse(result["success"])
        self.assertIn("未找到组件", result["error"])

    def test_component_enable_local_scope_rejected(self) -> None:
        host = FakeHost(runtime=SimpleNamespace(registrations={}))
        result = asyncio.run(
            host._host_component_enable({"name": "x", "component_type": "command", "scope": "local"})
        )
        self.assertFalse(result["success"])
        self.assertIn("仅支持全局", result["error"])

    def test_llm_tools_without_agent(self) -> None:
        host = FakeHost()
        result = asyncio.run(host._host_llm_generate_with_tools({"prompt": "hi"}))
        self.assertFalse(result["success"])
        self.assertIn("tool_loop_agent", result["error"])

    def test_llm_tools_uses_signature(self) -> None:
        async def tool_loop_agent(chat_provider_id, prompt, tools=None):
            return SimpleNamespace(completion_text=f"ok:{prompt}:{len(tools or [])}")

        host = FakeHost(context=SimpleNamespace(tool_loop_agent=tool_loop_agent))
        result = asyncio.run(
            host._host_llm_generate_with_tools(
                {"prompt": "hi", "tools": [{"name": "t"}], "model_name": "p1", "unknown_kw": 1}
            )
        )
        self.assertTrue(result["success"])
        self.assertEqual(result["response"], "ok:hi:1")


if __name__ == "__main__":
    unittest.main()
