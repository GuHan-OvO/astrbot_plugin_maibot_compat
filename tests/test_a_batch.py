"""A 批（T28）分支测试：database / statistics / frequency / component / webui / 占位项。"""

from __future__ import annotations

import asyncio
import json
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
from compat.plugin_db import DatabaseAccessError, PluginDatabase, sanitize_id  # noqa: E402


class Host(ExtraCapabilityMixin):
    def __init__(self, config: dict | None = None) -> None:
        self.context = SimpleNamespace()
        self.config = _Config(config or {})
        self._runtime = None
        self._background_tasks: set = set()
        self._registered_tools: dict[str, set] = {}
        self._delayed_tasks: dict = {}
        self._sent_streams: set[str] = set()
        self._send_hooks: dict[str, set[str]] = {}
        self._active_plugin_id = "demo.plugin"
        self._instance_dir = Path(tempfile.mkdtemp(prefix="mai-a-")) / "maibot_instance"
        self._instance_dir.mkdir(parents=True, exist_ok=True)


class _Config:
    def __init__(self, data: dict) -> None:
        self._data = data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)


def host() -> Host:
    return Host()


class SanitizeTest(unittest.TestCase):
    def test_accepts_plain_ids(self) -> None:
        for value in ("demo", "demo.plugin", "ChatStream_v2", "a-b"):
            self.assertEqual(sanitize_id(value), value)

    def test_rejects_absolute_and_traversal(self) -> None:
        for value in ("/etc/passwd", "C:\\\\Windows\\\\x", "../x", "a/../b", "..", "."):
            with self.subTest(value=value), self.assertRaises(DatabaseAccessError):
                sanitize_id(value)

    def test_rejects_other_characters(self) -> None:
        for value in ("a b", "a;b", "a%2e", "x" * 100):
            with self.subTest(value=value), self.assertRaises(DatabaseAccessError):
                sanitize_id(value)

    def test_plugins_are_isolated(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="mai-db-"))
        first = PluginDatabase(root, "plugin.a")
        second = PluginDatabase(root, "plugin.b")
        first.save("kv", {"k": 1})
        self.assertEqual(len(first.get("kv")), 1)
        self.assertEqual(second.get("kv"), [])


class DatabaseTest(unittest.TestCase):
    def test_save_get_count_delete_roundtrip(self) -> None:
        h = host()
        saved = asyncio.run(h._host_database_save({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "data": {"name": "a", "value": 1}}))
        self.assertTrue(saved["success"])
        record = saved["result"]
        self.assertEqual(record["name"], "a")

        got = asyncio.run(h._host_database_get({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "filters": {"name": "a"}}))
        self.assertTrue(got["success"])
        self.assertEqual(len(got["result"]), 1)

        single = asyncio.run(h._host_database_get({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "single_result": True}))
        self.assertEqual(single["result"]["name"], "a")

        empty = asyncio.run(h._host_database_get({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "single_result": True, "filters": {"name": "zzz"}}))
        self.assertIsNone(empty["result"])

        count = asyncio.run(h._host_database_count({"_maibot_plugin_id": "demo.plugin", "db_id": "kv"}))
        self.assertEqual(count["count"], 1)

        deleted = asyncio.run(h._host_database_delete({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "filters": {"name": "a"}}))
        self.assertEqual(deleted["result"], 1)
        self.assertEqual(asyncio.run(h._host_database_count({"_maibot_plugin_id": "demo.plugin", "db_id": "kv"}))["count"], 0)

    def test_save_updates_when_key_matches(self) -> None:
        h = host()
        asyncio.run(h._host_database_save({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "data": {"k": "x", "v": 1}}))
        asyncio.run(
            h._host_database_save({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "data": {"v": 2}, "key_field": "k", "key_value": "x"})
        )
        rows = asyncio.run(h._host_database_get({"_maibot_plugin_id": "demo.plugin", "db_id": "kv"}))["result"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["v"], 2)

    def test_query_dispatch(self) -> None:
        h = host()
        created = asyncio.run(
            h._host_database_query({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "query_type": "create", "data": {"n": 1}})
        )
        self.assertTrue(created["success"])
        self.assertEqual(
            asyncio.run(h._host_database_query({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "query_type": "count"}))["count"], 1
        )
        self.assertFalse(
            asyncio.run(h._host_database_query({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "query_type": "boom"}))["success"]
        )

    def test_reject_absolute_db_id(self) -> None:
        result = asyncio.run(host()._host_database_get({"_maibot_plugin_id": "demo.plugin", "db_id": "/etc/passwd"}))
        self.assertFalse(result["success"])
        self.assertIn("绝对路径", result["error"])

    def test_reject_traversal_db_id(self) -> None:
        result = asyncio.run(host()._host_database_get({"_maibot_plugin_id": "demo.plugin", "db_id": "../other/secret"}))
        self.assertFalse(result["success"])

    def test_delete_requires_filters(self) -> None:
        result = asyncio.run(host()._host_database_delete({"_maibot_plugin_id": "demo.plugin", "db_id": "kv", "filters": {}}))
        self.assertFalse(result["success"])
        self.assertIn("filters", result["error"])


class StatisticsTest(unittest.TestCase):
    def test_records_and_reads(self) -> None:
        h = host()
        h._record_stat("demo.plugin", "llm_call", {"model": "m1", "tokens": 10})
        h._record_stat("demo.plugin", "llm_call", {"model": "m1", "tokens": 5})
        h._record_stat("demo.plugin", "message", {"purpose": "send.text"})

        models = asyncio.run(h._host_statistics_local_models({"_maibot_plugin_id": "demo.plugin"}))
        self.assertEqual(models["models"][0]["model"], "m1")
        self.assertEqual(models["models"][0]["count"], 2)
        self.assertIn("非全量统计", models["note"])

        dist = asyncio.run(h._host_statistics_local_token_distribution({"_maibot_plugin_id": "demo.plugin"}))
        self.assertEqual(dist["distribution"]["m1"], 15)

        trend = asyncio.run(h._host_statistics_local_message_trend({"_maibot_plugin_id": "demo.plugin"}))
        self.assertEqual(len(trend["series"]), 1)
        self.assertEqual(trend["series"][0]["count"], 1)

    def test_empty_stats(self) -> None:
        h = host()
        self.assertEqual(asyncio.run(h._host_statistics_local_models({"_maibot_plugin_id": "demo.plugin"}))["models"], [])
        self.assertEqual(asyncio.run(h._host_statistics_local_tool_trend({"_maibot_plugin_id": "demo.plugin"}))["series"], [])


class FrequencyTest(unittest.TestCase):
    def test_set_and_get_adjust(self) -> None:
        h = host()
        self.assertTrue(asyncio.run(h._host_frequency_set_adjust({"_maibot_plugin_id": "demo.plugin", "value": 0.3}))["success"])
        self.assertEqual(asyncio.run(h._host_frequency_get_adjust({"_maibot_plugin_id": "demo.plugin"}))["value"], 0.3)

    def test_set_adjust_rejects_non_number(self) -> None:
        result = asyncio.run(host()._host_frequency_set_adjust({"_maibot_plugin_id": "demo.plugin", "value": "abc"}))
        self.assertFalse(result["success"])

    def test_talk_value_without_limit(self) -> None:
        result = asyncio.run(host()._host_frequency_get_current_talk_value({"_maibot_plugin_id": "demo.plugin", "stream_id": "s1"}))
        self.assertEqual(result["value"], 1.0)
        self.assertEqual(result["window_used"], 0)

    def test_throttle_blocks_and_logs(self) -> None:
        h = host()
        path = h._frequency_path("demo.plugin")
        path.write_text(json.dumps({"max_per_window": 1, "window_seconds": 60, "history": {}}), encoding="utf-8")
        allowed, _ = h._frequency_allows("demo.plugin", "s1")
        self.assertTrue(allowed)
        allowed, reason = h._frequency_allows("demo.plugin", "s1")
        self.assertFalse(allowed)
        self.assertIn("节流", reason)

    def test_send_chain_writes_throttled_event(self) -> None:
        from astrbot.api.event import MessageChain
        import astrbot.api.message_components as Comp

        h = host()
        h._frequency_path("demo.plugin").write_text(
            json.dumps({"max_per_window": 0, "window_seconds": 60, "history": {}}), encoding="utf-8"
        )
        h._frequency_path("demo.plugin").write_text(
            json.dumps({"max_per_window": 1, "window_seconds": 60, "history": {"umo:x": []}}), encoding="utf-8"
        )
        h._frequency_allows("demo.plugin", "umo:x")
        ok, reason = asyncio.run(h._send_chain("umo:x", MessageChain([Comp.Plain(text="hi")])))
        self.assertFalse(ok)
        self.assertIn("节流", reason)
        log = h._compat_log_path().read_text(encoding="utf-8")
        self.assertIn('"event": "throttled"', log)


class UnsupportedAndPlaceholdersTest(unittest.TestCase):
    def test_component_disable_is_unsupported(self) -> None:
        result = asyncio.run(host()._host_component_unsupported({}, "component.disable"))
        self.assertFalse(result["success"])
        self.assertIn("未向插件暴露启停 API", result["error"])

    def test_claim_upload_ok(self) -> None:
        result = asyncio.run(host()._host_webui_claim_upload({"_maibot_plugin_id": "demo.plugin", "filename": "a.png", "size": 10}))
        self.assertTrue(result["success"])
        self.assertTrue(result["token"])

    def test_claim_upload_rejects_executable(self) -> None:
        result = asyncio.run(host()._host_webui_claim_upload({"_maibot_plugin_id": "demo.plugin", "filename": "evil.exe"}))
        self.assertFalse(result["success"])
        self.assertIn("可执行", result["error"])

    def test_claim_upload_rejects_traversal(self) -> None:
        result = asyncio.run(host()._host_webui_claim_upload({"_maibot_plugin_id": "demo.plugin", "filename": "../x.png"}))
        self.assertFalse(result["success"])

    def test_claim_upload_rejects_oversize(self) -> None:
        result = asyncio.run(host()._host_webui_claim_upload({"_maibot_plugin_id": "demo.plugin", "filename": "a.png", "size": 10**9}))
        self.assertFalse(result["success"])

    def test_placeholder_schemas(self) -> None:
        h = host()
        self.assertEqual(asyncio.run(h._host_custom_pages({}))["pages"], [])
        self.assertEqual(asyncio.run(h._host_declarative_basic({}))["fields"], [])
        self.assertEqual(asyncio.run(h._host_structured_arguments({}))["arguments"], [])

    def test_files_send_missing_file(self) -> None:
        result = asyncio.run(host()._host_files_send({"stream_id": "umo:x", "path": "Z:/nope.bin"}))
        self.assertFalse(result["success"])
        self.assertIn("文件不存在", result["error"])

    def test_command_match_returns_empty(self) -> None:
        result = asyncio.run(host()._host_command_match({}))
        self.assertTrue(result["success"])
        self.assertFalse(result["matched"])

    def test_alias_handlers(self) -> None:
        h = host()
        paths = asyncio.run(h._host_paths_alias({"_maibot_plugin_id": "demo.plugin"}))
        self.assertTrue(paths["data_dir"].endswith("demo.plugin"))
        self.assertTrue(asyncio.run(h._host_logger_alias({"_maibot_plugin_id": "demo.plugin", "level": "warning", "message": "x"}))["success"])
        self.assertTrue(asyncio.run(h._host_tool_alias({"_maibot_plugin_id": "demo.plugin"}))["success"])


if __name__ == "__main__":
    unittest.main()
