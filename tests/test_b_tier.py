"""B 档（B2 chat.* / B3 便宜项 / B4 知识+web / B5 emoji）分支测试。

不启动 AstrBot 实例：用轻量宿主对象 + 桩 context。
"""

from __future__ import annotations

import asyncio
import base64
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
from compat.streams import StreamEntry, StreamRegistry  # noqa: E402


class Host(ExtraCapabilityMixin):
    def __init__(self, context: Any = None, *, config: dict | None = None, runtime: Any = None) -> None:
        self.context = context or SimpleNamespace()
        self.config = _Config(config or {})
        self._runtime = runtime
        self._background_tasks: set = set()
        self._registered_tools: dict[str, set] = {}
        self._delayed_tasks: dict = {}
        self._sent_streams: set[str] = set()
        self._instance_dir = tempfile.mkdtemp(prefix="mai-btier-")
        self._streams = StreamRegistry()
        self._send_hooks: dict[str, set[str]] = {}
        self.sent: list[Any] = []


class _Config:
    def __init__(self, data: dict) -> None:
        self._data = data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)


def add_umo(host: Host, umo: str, **kwargs) -> StreamEntry:
    from compat.streams import entry_from_umo

    entry = entry_from_umo(umo, **kwargs)
    host._streams.add(entry)
    return entry


class ChatStreamsTest(unittest.TestCase):
    def test_all_streams_empty_has_note(self) -> None:
        result = asyncio.run(Host()._host_chat_get_all_streams({}))
        self.assertTrue(result["success"])
        self.assertEqual(result["streams"], [])
        self.assertIn("note", result)

    def test_all_streams_payload_has_twelve_fields(self) -> None:
        host = Host()
        add_umo(host, "aiocqhttp:GroupMessage:123456", group_name="测试群")
        result = asyncio.run(host._host_chat_get_all_streams({}))
        self.assertEqual(len(result["streams"]), 1)
        payload = result["streams"][0]
        self.assertEqual(
            set(payload),
            {
                "session_id", "stream_id", "platform", "user_id", "user_nickname", "user_cardname",
                "group_id", "group_name", "account_id", "scope", "is_group_session", "chat_type",
            },
        )
        self.assertEqual(payload["platform"], "qq")
        self.assertEqual(payload["group_id"], "123456")
        self.assertEqual(payload["chat_type"], "group")
        self.assertIsNone(payload["user_cardname"])
        self.assertIsNone(payload["account_id"])
        self.assertIsNone(payload["scope"])

    def test_group_and_private_filters(self) -> None:
        host = Host()
        add_umo(host, "aiocqhttp:GroupMessage:1")
        add_umo(host, "aiocqhttp:FriendMessage:2")
        groups = asyncio.run(host._host_chat_get_group_streams({}))
        privates = asyncio.run(host._host_chat_get_private_streams({}))
        self.assertEqual([s["group_id"] for s in groups["streams"]], ["1"])
        self.assertEqual([s["user_id"] for s in privates["streams"]], ["2"])

    def test_platform_filter(self) -> None:
        host = Host()
        add_umo(host, "aiocqhttp:GroupMessage:1")
        add_umo(host, "webchat:FriendMessage:webchat!bot!u")
        only_qq = asyncio.run(host._host_chat_get_group_streams({"platform": "qq"}))
        self.assertEqual(len(only_qq["streams"]), 1)
        only_webchat = asyncio.run(host._host_chat_get_private_streams({"platform": "webchat"}))
        self.assertEqual(len(only_webchat["streams"]), 1)

    def test_by_group_id_found(self) -> None:
        host = Host()
        add_umo(host, "aiocqhttp:GroupMessage:42")
        result = asyncio.run(host._host_chat_get_stream_by_group_id({"group_id": "42"}))
        self.assertTrue(result["success"])
        self.assertEqual(result["stream"]["group_id"], "42")

    def test_by_group_id_missing_arg(self) -> None:
        result = asyncio.run(Host()._host_chat_get_stream_by_group_id({}))
        self.assertFalse(result["success"])
        self.assertIn("group_id", result["error"])

    def test_by_group_id_not_found(self) -> None:
        result = asyncio.run(Host()._host_chat_get_stream_by_group_id({"group_id": "999"}))
        self.assertFalse(result["success"])
        self.assertIn("未找到群", result["error"])

    def test_by_user_id_found(self) -> None:
        host = Host()
        add_umo(host, "aiocqhttp:FriendMessage:7")
        result = asyncio.run(host._host_chat_get_stream_by_user_id({"user_id": "7"}))
        self.assertTrue(result["success"])
        self.assertEqual(result["stream"]["user_id"], "7")

    def test_by_user_id_ambiguous_lists_candidates(self) -> None:
        host = Host()
        add_umo(host, "aiocqhttp:FriendMessage:7")
        host._streams.add(
            StreamEntry(
                umo="telegram:FriendMessage:7",
                platform="telegram",
                is_group=False,
                peer_id="7",
                user_id="7",
            )
        )
        result = asyncio.run(host._host_chat_get_stream_by_user_id({"user_id": "7"}))
        self.assertFalse(result["success"])
        self.assertTrue(result["ambiguous"])
        self.assertEqual(len(result["candidates"]), 2)

    def test_by_user_id_not_found(self) -> None:
        result = asyncio.run(Host()._host_chat_get_stream_by_user_id({"user_id": "404"}))
        self.assertFalse(result["success"])

    def test_by_user_id_missing_arg(self) -> None:
        result = asyncio.run(Host()._host_chat_get_stream_by_user_id({}))
        self.assertFalse(result["success"])
        self.assertIn("user_id", result["error"])

    def test_open_session_existing_returns_created_false(self) -> None:
        host = Host()
        add_umo(host, "aiocqhttp:GroupMessage:5")
        result = asyncio.run(host._host_chat_open_session({"platform": "aiocqhttp", "group_id": "5"}))
        self.assertTrue(result["success"])
        self.assertFalse(result["created"])

    def test_open_session_creates_logical_stream(self) -> None:
        host = Host()
        result = asyncio.run(
            host._host_chat_open_session({"platform": "aiocqhttp", "user_id": "31", "chat_type": "private"})
        )
        self.assertTrue(result["success"])
        self.assertTrue(result["created"])
        stream_id = result["stream"]["stream_id"]
        self.assertEqual(host._streams.resolve(stream_id), "aiocqhttp:FriendMessage:31")

    def test_open_session_rate_limited(self) -> None:
        host = Host()
        asyncio.run(host._host_chat_open_session({"platform": "aiocqhttp", "user_id": "1"}))
        second = asyncio.run(host._host_chat_open_session({"platform": "aiocqhttp", "user_id": "2"}))
        self.assertFalse(second["success"])
        self.assertIn("频繁", second["error"])

    def test_open_session_missing_platform(self) -> None:
        result = asyncio.run(Host()._host_chat_open_session({"user_id": "1"}))
        self.assertFalse(result["success"])
        self.assertIn("platform", result["error"])

    def test_open_session_group_needs_group_id(self) -> None:
        result = asyncio.run(
            Host()._host_chat_open_session({"platform": "aiocqhttp", "chat_type": "group", "user_id": "1"})
        )
        self.assertFalse(result["success"])
        self.assertIn("group_id", result["error"])

    def test_avatar_without_bot_says_unsupported(self) -> None:
        result = asyncio.run(Host()._host_chat_get_avatar({"platform": "webchat", "target_id": "u1"}))
        self.assertTrue(result["success"])
        self.assertEqual(result["avatar"], "")
        self.assertIn("不支持", result["note"])

    def test_avatar_bot_error(self) -> None:
        class Bot:
            async def call_action(self, action, **kwargs):
                raise RuntimeError("boom")

        instance = SimpleNamespace(bot=Bot())
        context = SimpleNamespace(get_platform_inst=lambda pid: instance)
        result = asyncio.run(
            Host(context=context)._host_chat_get_avatar(
                {"platform": "aiocqhttp", "platform_id": "aiocqhttp", "target_id": "1"}
            )
        )
        self.assertFalse(result["success"])
        self.assertIn("boom", result["error"])

    def test_avatar_success(self) -> None:
        class Bot:
            async def call_action(self, action, **kwargs):
                self.action = action
                return {"avatar": "https://q1.qlogo.cn/x"}

        instance = SimpleNamespace(bot=Bot())
        context = SimpleNamespace(get_platform_inst=lambda pid: instance)
        result = asyncio.run(
            Host(context=context)._host_chat_get_avatar(
                {"platform": "aiocqhttp", "platform_id": "aiocqhttp", "target_id": "1"}
            )
        )
        self.assertTrue(result["success"])
        self.assertEqual(result["avatar"], "https://q1.qlogo.cn/x")

    def test_chat_itself_unsupported(self) -> None:
        result = asyncio.run(Host()._host_chat({}))
        self.assertFalse(result["success"])
        self.assertIn("chat.get_", result["error"])

    def test_send_to_unknown_stream_id_fails_explicitly(self) -> None:
        from astrbot.api.event import MessageChain
        import astrbot.api.message_components as Comp

        host = Host()
        ok, reason = asyncio.run(
            host._send_chain("0" * 32, MessageChain([Comp.Plain(text="x")]))
        )
        self.assertFalse(ok)
        self.assertIn("md5 不可反解", reason)

    def test_send_to_registered_stream_id_resolves_umo(self) -> None:
        from astrbot.api.event import MessageChain
        import astrbot.api.message_components as Comp

        calls: list[str] = []

        class Ctx:
            async def send_message(self, umo, chain):
                calls.append(umo)
                return True

        host = Host()
        host.context = Ctx()
        entry = add_umo(host, "aiocqhttp:FriendMessage:9")
        ok, _ = asyncio.run(host._send_chain(entry.stream_id, MessageChain([Comp.Plain(text="x")])))
        self.assertTrue(ok)
        self.assertEqual(calls, ["aiocqhttp:FriendMessage:9"])


class CheapItemsTest(unittest.TestCase):
    def test_send_message_requires_stream(self) -> None:
        result = asyncio.run(Host()._host_send_message({}))
        self.assertFalse(result["success"])

    def test_send_message_delegates_to_hybrid(self) -> None:
        result = asyncio.run(
            Host()._host_send_message({"stream_id": "aiocqhttp:FriendMessage:1", "segments": [{"type": "text", "text": "hi"}]})
        )
        # 桩 context 没有 send_message → hybrid 走 _send_chain 必然失败，但字段形状要对
        self.assertIn("success", result)

    def test_send_command_prepends_prefix(self) -> None:
        sent: list[str] = []

        class Ctx:
            async def send_message(self, umo, chain):
                sent.append(chain.chain[0].text)
                return True

        host = Host()
        host.context = Ctx()
        result = asyncio.run(host._host_send_command({"stream_id": "aiocqhttp:FriendMessage:1", "text": "hyw"}))
        self.assertTrue(result["success"])
        self.assertEqual(sent, ["/hyw"])

    def test_send_command_keeps_existing_prefix(self) -> None:
        sent: list[str] = []

        class Ctx:
            async def send_message(self, umo, chain):
                sent.append(chain.chain[0].text)
                return True

        host = Host()
        host.context = Ctx()
        asyncio.run(host._host_send_command({"stream_id": "aiocqhttp:FriendMessage:1", "text": "/hyw"}))
        self.assertEqual(sent, ["/hyw"])

    def test_send_command_missing_text(self) -> None:
        result = asyncio.run(Host()._host_send_command({"stream_id": "aiocqhttp:FriendMessage:1"}))
        self.assertFalse(result["success"])
        self.assertIn("text", result["error"])

    def test_hook_requires_handler_name(self) -> None:
        result = asyncio.run(Host()._host_hook_before_send({}))
        self.assertFalse(result["success"])

    def test_hook_registers(self) -> None:
        host = Host()
        result = asyncio.run(host._host_hook_before_send({"_maibot_plugin_id": "p", "handler_name": "h"}))
        self.assertTrue(result["success"])
        self.assertIn("h", host._send_hooks["p"])

    def test_personality_without_manager(self) -> None:
        result = asyncio.run(Host()._host_personality_get_current({}))
        self.assertTrue(result["success"])
        self.assertIsNone(result["personality"])

    def test_personality_from_dict(self) -> None:
        context = SimpleNamespace(persona_mgr=SimpleNamespace(get_default_persona_v3=lambda: {"name": "小星", "prompt": "p"}))
        result = asyncio.run(Host(context=context)._host_personality_get_current({}))
        self.assertEqual(result["personality"]["name"], "小星")
        self.assertEqual(result["personality"]["prompt"], "p")

    def test_get_id_by_name_without_platform(self) -> None:
        result = asyncio.run(Host()._host_person_get_id_by_name({"name": "小明"}))
        self.assertFalse(result["success"])
        self.assertIn("成员表", result["error"])

    def test_get_id_by_name_match_and_ambiguous(self) -> None:
        class Bot:
            async def call_action(self, action, **kwargs):
                return [{"user_id": "1", "nickname": "小明"}, {"user_id": "2", "card": "小明"}]

        context = SimpleNamespace(get_platform_inst=lambda pid: SimpleNamespace(bot=Bot()))
        result = asyncio.run(
            Host(context=context)._host_person_get_id_by_name(
                {"name": "小明", "platform_id": "aiocqhttp", "group_id": "9"}
            )
        )
        self.assertTrue(result["success"])
        self.assertEqual(result["user_id"], "1")
        self.assertTrue(result["ambiguous"])

    def test_get_id_by_name_no_match(self) -> None:
        class Bot:
            async def call_action(self, action, **kwargs):
                return [{"user_id": "1", "nickname": "别人"}]

        context = SimpleNamespace(get_platform_inst=lambda pid: SimpleNamespace(bot=Bot()))
        result = asyncio.run(
            Host(context=context)._host_person_get_id_by_name({"name": "小明", "platform_id": "aiocqhttp"})
        )
        self.assertFalse(result["success"])


class KnowledgeAndWebTest(unittest.TestCase):
    def test_knowledge_without_manager(self) -> None:
        result = asyncio.run(Host()._host_knowledge_search({"query": "x"}))
        self.assertFalse(result["success"])
        self.assertIn("kb_manager", result["error"])

    def test_knowledge_results_and_ignored_params(self) -> None:
        class Kb:
            async def search(self, query, top_k=5):
                return [{"content": "命中", "score": 0.9, "source": "doc1"}]

        result = asyncio.run(
            Host(context=SimpleNamespace(kb_manager=Kb()))._host_knowledge_search(
                {"query": "x", "memory_types": ["episodic"], "time_range": "7d"}
            )
        )
        self.assertTrue(result["success"])
        self.assertEqual(result["results"][0]["content"], "命中")
        self.assertEqual(result["ignored_params"], ["memory_types", "time_range"])

    def test_knowledge_missing_query(self) -> None:
        result = asyncio.run(Host()._host_knowledge_search({}))
        self.assertFalse(result["success"])

    def test_ssrf_rejects_four_dangerous_targets(self) -> None:
        cases = [
            "http://127.0.0.1/admin",
            "http://10.0.0.1/x",
            "file:///etc/passwd",
            "ftp://example.com/a",
        ]
        host = Host()
        for url in cases:
            with self.subTest(url=url):
                result = asyncio.run(host._host_web_fetch({"url": url}))
                self.assertFalse(result["success"], f"{url} 不应被放行")
                self.assertIn("SSRF 防护拒绝", result["error"])

    def test_ssrf_rejects_localhost_and_link_local(self) -> None:
        host = Host()
        for url in ("http://localhost:8080/x", "http://[::1]/x", "http://169.254.169.254/meta"):
            with self.subTest(url=url):
                result = asyncio.run(host._host_web_fetch({"url": url}))
                self.assertFalse(result["success"])

    def test_web_fetch_requires_url(self) -> None:
        result = asyncio.run(Host()._host_web_fetch({}))
        self.assertFalse(result["success"])

    def test_web_search_without_backend(self) -> None:
        result = asyncio.run(Host()._host_web_search({"query": "x"}))
        self.assertFalse(result["success"])
        self.assertIn("没有可用的搜索后端", result["error"])

    def test_web_search_uses_plugin(self) -> None:
        class SearchPlugin:
            async def web_search(self, query):
                return [{"title": query, "url": "https://e.com", "snippet": "s"}]

        context = SimpleNamespace(get_all_stars=lambda: [SearchPlugin()])
        result = asyncio.run(Host(context=context)._host_web_search({"query": "天气"}))
        self.assertTrue(result["success"])
        self.assertEqual(result["results"][0]["title"], "天气")


class EmojiDegradeTest(unittest.TestCase):
    def test_get_all_is_empty(self) -> None:
        result = asyncio.run(Host()._host_emoji_get_all({}))
        self.assertEqual(result["emojis"], [])
        self.assertIn("降级", result["note"])

    def test_get_count_zero(self) -> None:
        self.assertEqual(asyncio.run(Host()._host_emoji_get_count({}))["count"], 0)

    def test_get_random_without_dir(self) -> None:
        result = asyncio.run(Host()._host_emoji_get_random({"count": 2}))
        self.assertEqual(result["emojis"], [])
        self.assertIn("emoji_dir", result["note"])

    def test_get_random_from_dir(self) -> None:
        with tempfile.TemporaryDirectory(prefix="mai-emoji-") as tmp:
            (Path(tmp) / "开心.png").write_bytes(b"png-bytes")
            host = Host(config={"emoji_dir": tmp})
            result = asyncio.run(host._host_emoji_get_random({"count": 1}))
            self.assertEqual(len(result["emojis"]), 1)
            self.assertEqual(base64.b64decode(result["emojis"][0]["data"]), b"png-bytes")

    def test_get_by_description_matches_filename(self) -> None:
        with tempfile.TemporaryDirectory(prefix="mai-emoji-") as tmp:
            (Path(tmp) / "开心_大笑.png").write_bytes(b"x")
            (Path(tmp) / "难过.png").write_bytes(b"y")
            host = Host(config={"emoji_dir": tmp})
            result = asyncio.run(host._host_emoji_get_by_description({"description": "开心"}))
            self.assertEqual(len(result["emojis"]), 1)
            self.assertEqual(result["emojis"][0]["description"], "开心_大笑")

    def test_get_by_description_requires_keyword(self) -> None:
        result = asyncio.run(Host()._host_emoji_get_by_description({}))
        self.assertFalse(result["success"])

    def test_emotions_and_info_are_empty(self) -> None:
        self.assertEqual(asyncio.run(Host()._host_emoji_get_emotions({}))["emotions"], [])
        self.assertIsNone(asyncio.run(Host()._host_emoji_get_info({}))["emoji"])


if __name__ == "__main__":
    unittest.main()
