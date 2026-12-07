"""P1 能力路由的单元测试：确认新增能力都走宿主 `call_extra`，未知能力仍明确报错。

宿主侧的真实实现（AstrBot 的图片/表情/转发/嵌入）需要真实实例才能验证，
这里只锁协议契约：能力名 → 路由 → 返回值结构。
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for entry in (str(PROJECT_ROOT.parent), str(PROJECT_ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

from compat import protocol  # noqa: E402
from compat.capabilities import EXTRA_CAPABILITIES, SUPPORTED_CAPABILITIES, CapabilityRouter  # noqa: E402


class StubHost:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    async def send_text(self, stream_id: str, text: str):
        return {"sent": True, "message_id": "m", "error": ""}

    def get_config_value(self, key: str, default=None):
        return default

    async def llm_generate(self, **kwargs):
        return {"success": True, "response": "ok"}

    async def call_extra(self, capability: str, args: dict):
        self.calls.append((capability, args))
        if capability.startswith("send."):
            return {"success": True}
        return {"success": True, "capability": capability}


def _envelope(capability: str, args: dict, plugin_id: str = "p.one") -> dict:
    return protocol.build_envelope(
        request_id=1,
        message_type=protocol.REQUEST,
        method="cap.call",
        plugin_id=plugin_id,
        payload={"capability": capability, "args": args},
    )


class CapabilityRoutingTest(unittest.TestCase):
    def test_extra_capabilities_are_routed_to_host(self) -> None:
        host = StubHost()
        router = CapabilityRouter(host)

        async def scenario() -> None:
            router.declare_plugin("p.one", list(SUPPORTED_CAPABILITIES))
            for capability in EXTRA_CAPABILITIES:
                response = await router.handle_request(_envelope(capability, {"stream_id": "s"}))
                self.assertIsNone(response["error"], capability)
                self.assertTrue(response["payload"]["success"], capability)
            self.assertEqual([name for name, _ in host.calls], list(EXTRA_CAPABILITIES))

        asyncio.run(scenario())

    def test_unknown_capability_is_rejected_clearly(self) -> None:
        router = CapabilityRouter(StubHost())

        async def scenario() -> None:
            # 用一个**确实不存在**的能力名（原来的 database.query 已在 T28 实现）
            router.declare_plugin("p.one", ["totally.unknown"])
            response = await router.handle_request(_envelope("totally.unknown", {}))
            self.assertEqual(response["error"]["code"], "E_METHOD_NOT_ALLOWED")
            self.assertIn("totally.unknown", response["error"]["message"])

        asyncio.run(scenario())

    def test_undeclared_capability_is_denied(self) -> None:
        router = CapabilityRouter(StubHost())

        async def scenario() -> None:
            router.declare_plugin("p.one", ["send.text"])
            response = await router.handle_request(_envelope("send.image", {}))
            self.assertEqual(response["error"]["code"], "E_CAPABILITY_DENIED")

        asyncio.run(scenario())

    def test_supported_list_matches_impls(self) -> None:
        router = CapabilityRouter(StubHost())
        for capability in SUPPORTED_CAPABILITIES:
            self.assertIn(capability, router._impls, capability)


if __name__ == "__main__":
    unittest.main()
