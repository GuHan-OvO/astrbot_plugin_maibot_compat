"""注入回复桥接的纯函数测试。"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for entry in (str(PROJECT_ROOT.parent), str(PROJECT_ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from compat.extra_capabilities import strip_stats_prefix  # noqa: E402


class StripStatsPrefixTest(unittest.TestCase):
    def test_strips_token_usage_prefix(self) -> None:
        raw = '{"token_usage": {"input_other": 10, "output": 2}, "current_context_tokens": 10}现在是 16:53。'
        self.assertEqual(strip_stats_prefix(raw), "现在是 16:53。")

    def test_keeps_normal_text(self) -> None:
        self.assertEqual(strip_stats_prefix("现在是 16:53。"), "现在是 16:53。")

    def test_keeps_json_without_stats(self) -> None:
        raw = '{"answer": 1}其余'
        self.assertEqual(strip_stats_prefix(raw), raw)

    def test_handles_braces_inside_strings(self) -> None:
        raw = '{"note": "a } b", "token_usage": {}}结尾'
        self.assertEqual(strip_stats_prefix(raw), "结尾")

    def test_unbalanced_json_returns_original(self) -> None:
        raw = '{"token_usage": {"a": 1}'
        self.assertEqual(strip_stats_prefix(raw), raw)


if __name__ == "__main__":
    unittest.main()
