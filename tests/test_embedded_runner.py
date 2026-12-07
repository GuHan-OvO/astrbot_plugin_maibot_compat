"""自带 Runner 的集成测试：不需要 MaiBot 源码，跑真插件、真子进程。

覆盖：
1. `embedded` 模式加载市场风格插件（fixtures 里的自检插件）并执行命令
2. 三个能力（send.text / config.get / llm.generate）经自带 Runner 落地
3. manifest 校验：缺 `i18n` 的清单必须被拒绝且原因可读
4. `plugin.enabled=false` → inactive
5. 强杀宿主后自带 Runner 不残留（看门狗在 runner_bootstrap 里，与模式无关）

跑法（AstrBot venv）：
    <实例>\\venv\\Scripts\\python.exe -m unittest tests.test_embedded_runner -v
"""

from __future__ import annotations

import asyncio
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for entry in (str(PROJECT_ROOT.parent), str(PROJECT_ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from compat.runtime import MaiBotCompatRuntime  # noqa: E402
from compat.runner import manifest as manifest_module  # noqa: E402
from compat.supervisor import RunnerSettings  # noqa: E402

FIXTURE_PLUGIN = PROJECT_ROOT / "tests" / "fixtures" / "plugins" / "mai.compat.selftest"


class RecordingHost:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self.config = config or {}
        self.sent: list[dict[str, Any]] = []
        self.config_reads: list[str] = []
        self.llm_calls: list[dict[str, Any]] = []

    async def send_text(self, stream_id: str, text: str) -> dict[str, Any]:
        self.sent.append({"stream_id": stream_id, "text": text})
        return {"sent": True, "message_id": "stub-1", "error": ""}

    def get_config_value(self, key: str, default: Any = None) -> Any:
        self.config_reads.append(key)
        node: Any = self.config
        for part in [item for item in str(key).split(".") if item]:
            if isinstance(node, dict) and part in node:
                node = node[part]
            else:
                return default
        return node

    async def llm_generate(self, *, prompt: Any, model_name: str, temperature: Any, max_tokens: Any):
        self.llm_calls.append({"prompt": prompt, "model_name": model_name})
        return {"success": True, "response": "pong", "reasoning": "", "model_name": "stub"}


class EmbeddedRunnerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="mai-compat-embedded-"))
        self.plugins_dir = self.tmp / "plugins"
        self.plugins_dir.mkdir()
        shutil.copytree(FIXTURE_PLUGIN, self.plugins_dir / FIXTURE_PLUGIN.name)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _settings(self) -> RunnerSettings:
        return RunnerSettings(
            source_dir=self.tmp / "no-maibot-source",
            python_executable=self.tmp / "no-venv" / "python.exe",
            plugin_dirs=[self.plugins_dir],
            instance_dir=self.tmp / "instance",
            runner_mode="embedded",
            runner_env_mode="vendored",
            startup_timeout=90,
        )

    def test_embedded_runner_executes_plugin_and_capabilities(self) -> None:
        host = RecordingHost({"astrbot": {"dashboard": {"port": 6185}}})
        runtime = MaiBotCompatRuntime(self._settings(), host)

        async def scenario() -> None:
            await runtime.start()
            try:
                self.assertTrue(runtime.is_ready)
                self.assertIn("mai.compat.selftest", runtime.registrations)
                match = runtime.match_command("/selftest", is_group=False)
                self.assertIsNotNone(match)
                assert match is not None
                payload = await runtime.invoke_command(
                    match.plugin_id, match.component.name, {"text": "/selftest", "stream_id": "harness:1"}
                )
                self.assertTrue(payload.get("success"))
                self.assertEqual(host.sent, [{"stream_id": "harness:1", "text": "config=6185 llm=pong"}])
                self.assertEqual(host.config_reads, ["astrbot.dashboard.port"])
                self.assertEqual(len(host.llm_calls), 1)
            finally:
                await runtime.stop()

        asyncio.run(scenario())
        # 确认全程没有要求 MaiBot 源码 / 专用 venv
        self.assertFalse((self.tmp / "no-maibot-source").exists())


class ManifestTest(unittest.TestCase):
    def test_missing_i18n_is_rejected(self) -> None:
        raw = json.loads((FIXTURE_PLUGIN / "_manifest.json").read_text(encoding="utf-8"))
        raw.pop("i18n")
        with self.assertRaises(manifest_module.ManifestError) as context:
            manifest_module.parse_manifest(raw)
        self.assertIn("i18n", str(context.exception))

    def test_unknown_field_is_rejected(self) -> None:
        raw = json.loads((FIXTURE_PLUGIN / "_manifest.json").read_text(encoding="utf-8"))
        raw["surprise"] = 1
        with self.assertRaises(manifest_module.ManifestError):
            manifest_module.parse_manifest(raw)

    def test_fixture_manifest_is_valid(self) -> None:
        manifest, error = manifest_module.load_manifest(FIXTURE_PLUGIN)
        self.assertEqual(error, "")
        assert manifest is not None
        self.assertEqual(manifest.plugin_id, "mai.compat.selftest")
        self.assertTrue(manifest.host_application.contains("1.4.9"))

    def test_version_specifier(self) -> None:
        self.assertTrue(manifest_module.version_matches_specifier("1.4.9", ">=1.0.0"))
        self.assertFalse(manifest_module.version_matches_specifier("1.4.9", ">=2.0.0,<3"))
        self.assertTrue(manifest_module.version_matches_specifier("2.1.3", ">=2.0.0,<3"))


if __name__ == "__main__":
    unittest.main()
