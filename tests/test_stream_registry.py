"""`compat/streams.py` 的单测：md5 规则、umo 解析、双向索引。

断言里的期望值用 `hashlib` 独立算出来（照 MaiBot 的公式），不是调用被测函数自证。
"""

from __future__ import annotations

import hashlib
import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for entry in (str(PROJECT_ROOT.parent), str(PROJECT_ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from compat.streams import (  # noqa: E402
    StreamEntry,
    StreamRegistry,
    calculate_stream_id,
    entry_from_umo,
    looks_like_stream_id,
    maibot_platform,
    parse_umo,
    stream_id_for_umo,
)


def md5(text: str) -> str:
    return hashlib.md5(text.encode()).hexdigest()


class ParseUmoTest(unittest.TestCase):
    def test_group(self) -> None:
        parsed = parse_umo("aiocqhttp:GroupMessage:123456")
        self.assertIsNotNone(parsed)
        self.assertTrue(parsed.is_group)
        self.assertEqual(parsed.group_id, "123456")
        self.assertEqual(parsed.chat_type, "group")
        self.assertEqual(parsed.peer_id, "123456")

    def test_private(self) -> None:
        parsed = parse_umo("aiocqhttp:FriendMessage:1000000000")
        self.assertFalse(parsed.is_group)
        self.assertEqual(parsed.user_id, "1000000000")
        self.assertEqual(parsed.chat_type, "private")

    def test_webchat_session_with_separators(self) -> None:
        parsed = parse_umo("webchat:FriendMessage:webchat!astrbot!c8b935ea-98a4-4267-9cfd-272c6c57edd0")
        self.assertEqual(parsed.platform, "webchat")
        self.assertEqual(parsed.user_id, "c8b935ea-98a4-4267-9cfd-272c6c57edd0")
        self.assertFalse(parsed.is_group)

    def test_extra_colons_kept(self) -> None:
        parsed = parse_umo("aiocqhttp:GroupMessage:a:b:c")
        self.assertEqual(parsed.session_id, "a:b:c")

    def test_invalid_inputs(self) -> None:
        for bad in ("", "   ", "onlyone", "platform:type", ":type:session", "platform::session"):
            with self.subTest(bad=bad):
                self.assertIsNone(parse_umo(bad))


class CalculateStreamIdTest(unittest.TestCase):
    def test_group_matches_maibot_formula(self) -> None:
        self.assertEqual(calculate_stream_id("qq", group_id="123456"), md5("qq_123456"))

    def test_private_matches_maibot_formula(self) -> None:
        self.assertEqual(
            calculate_stream_id("qq", user_id="1000000000"), md5("qq_1000000000_private")
        )

    def test_account_and_scope_order(self) -> None:
        self.assertEqual(
            calculate_stream_id("qq", group_id="9", account_id="bot1", scope="guild"),
            md5("qq_account:bot1_scope:guild_9"),
        )

    def test_platform_aliases_map_to_qq(self) -> None:
        expected = md5("qq_123456")
        for platform in ("aiocqhttp", "napcat", "onebot", "onebot_v11", "qq", "AIOCQHTTP"):
            with self.subTest(platform=platform):
                self.assertEqual(calculate_stream_id(platform, group_id="123456"), expected)

    def test_webchat_keeps_own_name(self) -> None:
        self.assertEqual(
            calculate_stream_id("webchat", user_id="uuid-1"), md5("webchat_uuid-1_private")
        )

    def test_requires_some_id(self) -> None:
        with self.assertRaises(ValueError):
            calculate_stream_id("qq")

    def test_maibot_platform_helper(self) -> None:
        self.assertEqual(maibot_platform("aiocqhttp"), "qq")
        self.assertEqual(maibot_platform("unknown_platform"), "unknown_platform")


class StreamIdForUmoTest(unittest.TestCase):
    def test_group(self) -> None:
        self.assertEqual(
            stream_id_for_umo("aiocqhttp:GroupMessage:123456"), md5("qq_123456")
        )

    def test_private(self) -> None:
        self.assertEqual(
            stream_id_for_umo("aiocqhttp:FriendMessage:8888"), md5("qq_8888_private")
        )

    def test_webchat(self) -> None:
        self.assertEqual(
            stream_id_for_umo("webchat:FriendMessage:webchat!bot!uuid"),
            md5("webchat_uuid_private"),
        )

    def test_invalid_umo_raises(self) -> None:
        with self.assertRaises(ValueError):
            stream_id_for_umo("broken")


class LooksLikeStreamIdTest(unittest.TestCase):
    def test_hex_32(self) -> None:
        self.assertTrue(looks_like_stream_id(md5("x")))
        self.assertTrue(looks_like_stream_id("0123456789abcdef0123456789abcdef"))

    def test_not_hex(self) -> None:
        for value in ("", "abc", "aiocqhttp:FriendMessage:1", "Z" * 32, "0" * 31):
            with self.subTest(value=value):
                self.assertFalse(looks_like_stream_id(value))


class StreamRegistryTest(unittest.TestCase):
    def _entry(self, umo: str, **kwargs) -> StreamEntry:
        return entry_from_umo(umo, **kwargs)

    def test_add_and_resolve_both_directions(self) -> None:
        registry = StreamRegistry()
        entry = registry.add(self._entry("aiocqhttp:GroupMessage:123456"))
        self.assertEqual(registry.resolve(entry.stream_id), entry.umo)
        self.assertIs(registry.entry_by_umo(entry.umo), entry)
        self.assertIs(registry.entry(entry.stream_id), entry)

    def test_unknown_stream_id_returns_none(self) -> None:
        registry = StreamRegistry()
        self.assertIsNone(registry.resolve(md5("nope")))
        self.assertIsNone(registry.resolve(""))
        self.assertIsNone(registry.entry_by_umo(""))

    def test_filter_group_and_private(self) -> None:
        registry = StreamRegistry()
        registry.add(self._entry("aiocqhttp:GroupMessage:1"))
        registry.add(self._entry("aiocqhttp:GroupMessage:2"))
        registry.add(self._entry("aiocqhttp:FriendMessage:3"))
        self.assertEqual(len(registry.list_entries(is_group=True)), 2)
        self.assertEqual(len(registry.list_entries(is_group=False)), 1)

    def test_platform_filter_accepts_maibot_name(self) -> None:
        registry = StreamRegistry()
        registry.add(self._entry("aiocqhttp:GroupMessage:1"))
        registry.add(self._entry("webchat:FriendMessage:webchat!b!u"))
        self.assertEqual(len(registry.list_entries(platform="qq")), 1)
        self.assertEqual(len(registry.list_entries(platform="webchat")), 1)
        self.assertEqual(len(registry.list_entries(platform="all_platforms")), 2)
        self.assertEqual(len(registry.list_entries()), 2)

    def test_find_group(self) -> None:
        registry = StreamRegistry()
        registry.add(self._entry("aiocqhttp:GroupMessage:42"))
        self.assertIsNotNone(registry.find_group("42"))
        self.assertIsNotNone(registry.find_group("42", platform="qq"))
        self.assertIsNone(registry.find_group("43"))
        self.assertIsNone(registry.find_group("42", platform="webchat"))

    def test_find_user_multi_is_explicit(self) -> None:
        registry = StreamRegistry()
        registry.add(self._entry("aiocqhttp:FriendMessage:777", source="history"))
        registry.add(
            StreamEntry(
                umo="telegram:FriendMessage:777",
                platform="telegram",
                is_group=False,
                peer_id="777",
                user_id="777",
                source="history",
            )
        )
        self.assertEqual(len(registry.find_user("777")), 2)
        self.assertEqual(len(registry.find_user("777", platform="qq")), 1)
        self.assertEqual(registry.find_user("778"), [])

    def test_event_source_wins_over_history(self) -> None:
        registry = StreamRegistry()
        self._entry("aiocqhttp:GroupMessage:5", source="history")
        history = entry_from_umo("aiocqhttp:GroupMessage:5", source="history", group_name="历史群")
        registry.add(history)
        live = entry_from_umo("aiocqhttp:GroupMessage:5", source="event", group_name="在线群")
        kept = registry.add(live)
        self.assertEqual(kept.group_name, "在线群")
        self.assertEqual(registry.entry(kept.stream_id).group_name, "在线群")

    def test_history_does_not_override_live(self) -> None:
        registry = StreamRegistry()
        live = entry_from_umo("aiocqhttp:GroupMessage:5", source="event", group_name="在线群")
        registry.add(live)
        history = entry_from_umo("aiocqhttp:GroupMessage:5", source="history", group_name="旧名")
        registry.add(history)
        self.assertEqual(registry.entry(live.stream_id).group_name, "在线群")

    def test_invalidate_and_stale(self) -> None:
        registry = StreamRegistry(ttl_seconds=60)
        registry.add(self._entry("aiocqhttp:GroupMessage:1"))
        registry.mark_built()
        self.assertFalse(registry.stale)
        registry.invalidate()
        self.assertTrue(registry.stale)

    def test_zero_ttl_is_always_stale(self) -> None:
        registry = StreamRegistry(ttl_seconds=0)
        registry.add(self._entry("aiocqhttp:GroupMessage:1"))
        registry.mark_built()
        self.assertTrue(registry.stale)

    def test_clear(self) -> None:
        registry = StreamRegistry()
        entry = registry.add(self._entry("aiocqhttp:GroupMessage:1"))
        registry.clear()
        self.assertIsNone(registry.resolve(entry.stream_id))
        self.assertEqual(registry.list_entries(), [])

    def test_add_many_counts(self) -> None:
        registry = StreamRegistry()
        count = registry.add_many(
            [
                self._entry("aiocqhttp:GroupMessage:1"),
                self._entry("aiocqhttp:FriendMessage:2"),
            ]
        )
        self.assertEqual(count, 2)
        self.assertEqual(len(registry.list_entries()), 2)

    def test_entry_from_invalid_umo(self) -> None:
        self.assertIsNone(entry_from_umo("nope"))

    def test_sorted_output_is_stable(self) -> None:
        registry = StreamRegistry()
        registry.add(self._entry("webchat:FriendMessage:webchat!b!z"))
        registry.add(self._entry("aiocqhttp:GroupMessage:2"))
        registry.add(self._entry("aiocqhttp:GroupMessage:1"))
        peers = [entry.peer_id for entry in registry.list_entries()]
        self.assertEqual(peers, ["1", "2", "z"])


if __name__ == "__main__":
    unittest.main()
