"""P3 语义对齐 + P2 依赖目录的单元测试（不启动子进程）。

覆盖：
1. 命令匹配：priority 降序、platforms 过滤、chat_scope、name/aliases 前缀
2. 插件私有依赖目录（`.deps`）的挂载与缺失检测
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for entry in (str(PROJECT_ROOT.parent), str(PROJECT_ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from compat.runtime import Component, MaiBotCompatRuntime, PluginRegistration  # noqa: E402
from compat.runner import deps as deps_module  # noqa: E402
from compat.runner.manifest import PythonDependency  # noqa: E402
from compat.supervisor import RunnerSettings  # noqa: E402


class StubHost:
    async def send_text(self, stream_id: str, text: str):
        return {"sent": True, "message_id": "m", "error": ""}

    def get_config_value(self, key: str, default=None):
        return default

    async def llm_generate(self, **kwargs):
        return {"success": True, "response": ""}

    async def call_extra(self, capability: str, args: dict):
        return {"success": True}


def _runtime(components: list[Component], plugin_id: str = "test.plugin") -> MaiBotCompatRuntime:
    settings = RunnerSettings(
        source_dir=PROJECT_ROOT,
        python_executable=Path(sys.executable),
        plugin_dirs=[PROJECT_ROOT],
        instance_dir=PROJECT_ROOT,
        runner_mode="embedded",
    )
    runtime = MaiBotCompatRuntime(settings, StubHost())
    runtime._registrations[plugin_id] = PluginRegistration(
        plugin_id=plugin_id, version="1.0.0", components=components
    )
    return runtime


def _command(name: str, **metadata) -> Component:
    return Component(name=name, component_type="COMMAND", plugin_id="test.plugin", metadata=metadata)


class MatchingTest(unittest.TestCase):
    def test_priority_wins(self) -> None:
        low = _command("ping", command_pattern=r"^/ping", priority=1)
        high = _command("ping2", command_pattern=r"^/ping", priority=10)
        runtime = _runtime([low, high])
        match = runtime.match_command("/ping", is_group=False)
        self.assertIsNotNone(match)
        assert match is not None
        self.assertEqual(match.component.name, "ping2")

    def test_platforms_filter(self) -> None:
        component = _command("tg", command_pattern=r"^/tg", platforms=["telegram"])
        runtime = _runtime([component])
        self.assertIsNone(runtime.match_command("/tg", is_group=False, platform="aiocqhttp"))
        self.assertIsNotNone(runtime.match_command("/tg", is_group=False, platform="telegram"))
        # 平台未知时不误杀
        self.assertIsNotNone(runtime.match_command("/tg", is_group=False, platform=""))

    def test_platform_alias(self) -> None:
        component = _command("qq", command_pattern=r"^/qq", platforms=["napcat"])
        runtime = _runtime([component])
        self.assertIsNotNone(runtime.match_command("/qq", is_group=False, platform="aiocqhttp"))

    def test_chat_scope(self) -> None:
        component = _command("grp", command_pattern=r"^/grp", chat_scope="group")
        runtime = _runtime([component])
        self.assertIsNone(runtime.match_command("/grp", is_group=False))
        self.assertIsNotNone(runtime.match_command("/grp", is_group=True))

    def test_name_and_alias_prefix(self) -> None:
        component = _command("hello", aliases=["hi"])
        runtime = _runtime([component])
        for text in ("hello", "/hello", "hello world", "hi", "/hi"):
            self.assertIsNotNone(runtime.match_command(text, is_group=False), text)
        self.assertIsNone(runtime.match_command("helloo", is_group=False))


class DepsTest(unittest.TestCase):
    def test_activate_and_missing(self) -> None:
        import tempfile

        with tempfile.TemporaryDirectory(prefix="mai-deps-") as tmp:
            plugin_dir = Path(tmp)
            target = deps_module.deps_dir(plugin_dir)
            target.mkdir()
            activated = deps_module.activate_deps(plugin_dir)
            self.assertEqual(activated, target)
            self.assertIn(str(target), sys.path)
            sys.path.remove(str(target))
            self.assertIsNone(deps_module.activate_deps(Path(tmp) / "missing"))

    def test_missing_packages_detects_absent(self) -> None:
        missing = deps_module.missing_packages(
            [PythonDependency(name="definitely-not-installed-xyz", version_spec="")]
        )
        self.assertEqual(missing, ["definitely-not-installed-xyz"])

    def test_requirement_format(self) -> None:
        self.assertEqual(
            deps_module._requirement(PythonDependency(name="requests", version_spec=">=2.0")), "requests>=2.0"
        )
        self.assertEqual(deps_module._requirement(PythonDependency(name="requests", version_spec="")), "requests")


if __name__ == "__main__":
    unittest.main()
