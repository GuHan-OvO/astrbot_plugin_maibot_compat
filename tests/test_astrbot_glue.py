"""胶水层测试：用 AstrBot 的真实类 + 真 MaiBot Runner，验证 main.py 的全链路。

不启动整个 AstrBot 实例，但用的是 `astrbot.core` 里真实的 `Star` / `MessageEventResult`，
宿主的 Context 用桩对象（只实现本插件真正调用的那几个方法）。

覆盖：
1. `initialize()` 拉起 Runner 并注册插件
2. 消息 -> 命令匹配 -> `plugin.invoke_command`
3. 三个能力经 `main.py` 的宿主实现落地：config.get / llm.generate / send.text
4. `/maicompat` 自检命令
5. `terminate()` 回收子进程

跑法（必须是 AstrBot 的 venv，因为要 import astrbot）：

    <实例>\\venv\\Scripts\\python.exe -m unittest tests.test_astrbot_glue -v
"""

from __future__ import annotations

import asyncio
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Awaitable, Callable

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GITHUB_ROOT = PROJECT_ROOT.parent
for entry in (str(GITHUB_ROOT), str(PROJECT_ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

# AstrBot 的 get_astrbot_root() 默认取 os.getcwd()，不指定就会把 data/cmd_config.json、
# data/t2i_templates 写进工程目录。测试统一指到临时目录。
os.environ.setdefault("ASTRBOT_ROOT", tempfile.mkdtemp(prefix="astrbot-root-glue-"))

import astrbot_plugin_maibot_compat.main as plugin_main  # noqa: E402

MAIBOT_SOURCE = Path(r"C:\Github\MaiBot")
FIXTURE_PLUGIN = PROJECT_ROOT / "tests" / "fixtures" / "plugins" / "mai.compat.selftest"


class FakeProviderMeta:
    id = "fake-provider"
    model = "fake-model"


class FakeProvider:
    def meta(self) -> FakeProviderMeta:
        return FakeProviderMeta()


class FakeLLMResponse:
    completion_text = "pong"
    reasoning_content = ""


class FakeContext:
    """只实现本插件用到的那部分 Context。"""

    def __init__(self) -> None:
        self.sent_by_session: list[tuple[str, str]] = []
        self.llm_calls: list[dict[str, Any]] = []
        self.config = {"astrbot": {"dashboard": {"port": 6185}}}

    def get_config(self, umo: str | None = None) -> dict[str, Any]:
        return self.config

    async def send_message(self, session: Any, message_chain: Any) -> bool:
        text = message_chain.chain[0].text if message_chain.chain else ""
        self.sent_by_session.append((str(session), text))
        return True

    def get_all_providers(self) -> list[FakeProvider]:
        return [FakeProvider()]

    async def get_current_chat_provider_id(self, umo: str) -> str:
        return "fake-provider"

    async def llm_generate(self, **kwargs: Any) -> FakeLLMResponse:
        self.llm_calls.append(kwargs)
        return FakeLLMResponse()


class FakeEvent:
    """复刻本插件读取的事件字段。

    注意 `message_str` 是 AstrBot `waking_check` **剥掉 wake_prefix 之后**的文本，
    原始文本在 `message_obj.message_str` 上——这个差异就是端到端测试抓到的真 bug，
    这里必须照实模拟，否则测试会漏掉它。
    """

    def __init__(self, text: str, umo: str = "webchat:FriendMessage:test!1", raw_text: str | None = None) -> None:
        self.message_str = text
        self.message_obj = SimpleNamespace(message_str=text if raw_text is None else raw_text)
        self.unified_msg_origin = umo
        self.sent: list[str] = []
        self.stopped = False

    def stop_event(self) -> None:
        self.stopped = True

    def is_private_chat(self) -> bool:
        return True

    def get_group_id(self) -> str:
        return ""

    def get_sender_id(self) -> str:
        return "10001"

    def get_sender_name(self) -> str:
        return "测试用户"

    def get_platform_name(self) -> str:
        return "webchat"

    async def send(self, message_chain: Any) -> None:
        self.sent.append(message_chain.chain[0].text)

    def plain_result(self, text: str) -> str:
        return f"<plain>{text}</plain>"


class GlueTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if not (MAIBOT_SOURCE / "src" / "plugin_runtime").is_dir():
            raise unittest.SkipTest(f"未找到 MaiBot 源码: {MAIBOT_SOURCE}")
        venv_python = MAIBOT_SOURCE / ".venv" / "Scripts" / "python.exe"
        if not venv_python.is_file():
            raise unittest.SkipTest(f"未找到 MaiBot venv: {venv_python}")

    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="mai-compat-glue-"))
        self.plugins_dir = self.tmp / "maibot_plugins"
        self.plugins_dir.mkdir()
        shutil.copytree(FIXTURE_PLUGIN, self.plugins_dir / FIXTURE_PLUGIN.name)
        self.context = FakeContext()
        self.plugin = plugin_main.MaibotCompatPlugin(
            self.context,
            {
                "maibot_source_dir": str(MAIBOT_SOURCE),
                "maibot_venv_python": str(MAIBOT_SOURCE / ".venv" / "Scripts" / "python.exe"),
                "maibot_plugins_dir": str(self.plugins_dir),
                "maibot_instance_dir": str(self.tmp / "maibot_instance"),
                "startup_timeout": 90,
                "health_interval": 30,
            },
        )

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _run_with_plugin(
        self, body: Callable[[], Awaitable[None]], *, use_status_command: bool = False
    ) -> None:
        """在同一个事件循环里 initialize -> body -> terminate。"""

        async def scenario() -> None:
            await self.plugin.initialize()
            try:
                runtime = self.plugin._runtime
                self.assertIsNotNone(runtime, "initialize() 后没有运行时")
                assert runtime is not None
                self.assertTrue(runtime.is_ready, "Runtime 未就绪")
                await body()
            finally:
                await self.plugin.terminate()

        asyncio.run(scenario())

    def test_message_reaches_maibot_plugin_and_back(self) -> None:
        async def body() -> None:
            runtime = self.plugin._runtime
            assert runtime is not None
            self.assertIn("mai.compat.selftest", runtime.registrations)

            # AstrBot 把 "/selftest" 剥成 "selftest" 交给处理器，原始文本在 message_obj 上
            event = FakeEvent("selftest", raw_text="/selftest")
            yielded = [item async for item in self.plugin.on_mai_plugin_message(event)]

            # 插件自己调了 send.text，所以不应再重复发一遍返回值
            self.assertEqual(yielded, [])
            # T17 起所有发送统一走 Context.send_message（不再走 event.send 的静默快路径）
            self.assertEqual([text for _session, text in self.context.sent_by_session], ["config=6185 llm=pong"])
            self.assertEqual(event.sent, [], "不应再通过 event.send 直发")
            self.assertEqual(len(self.context.llm_calls), 1)
            self.assertEqual(self.context.llm_calls[0]["chat_provider_id"], "fake-provider")
            self.assertEqual(self.context.llm_calls[0]["prompt"], "say pong")

        self._run_with_plugin(body)

    def test_unmatched_message_is_ignored(self) -> None:
        async def body() -> None:
            event = FakeEvent("随便聊两句")
            yielded = [item async for item in self.plugin.on_mai_plugin_message(event)]
            self.assertEqual(yielded, [])
            self.assertEqual(event.sent, [])

        self._run_with_plugin(body)

    def test_status_command(self) -> None:
        async def body() -> None:
            event = FakeEvent("/maicompat")
            replies = [item async for item in self.plugin.mai_compat_status(event)]
            self.assertEqual(len(replies), 1)
            text = replies[0]
            self.assertIn("就绪: True", text)
            self.assertIn("mai.compat.selftest", text)
            self.assertIn("send.text", text)

        self._run_with_plugin(body)

    def test_terminate_is_idempotent(self) -> None:
        async def body() -> None:
            await self.plugin.terminate()
            await self.plugin.terminate()
            self.assertIsNone(self.plugin._runtime)

        self._run_with_plugin(body)


if __name__ == "__main__":
    unittest.main()
