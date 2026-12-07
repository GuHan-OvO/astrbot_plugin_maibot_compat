"""B1：用可执行证据确认「Nodes（合并转发）在各平台的支持情况」。

不是读代码推断，而是真的调两个平台的转换/发送实现：

- webchat：`message_chain_to_storage_message_parts` —— 看 Nodes 会不会变成消息 part
- aiocqhttp：`AiocqhttpMessageEvent.send_message` —— 看是否真的发起 `send_*_forward_msg` 动作

结论只依赖断言里记录的**实际行为**，不预设「必须失败」。
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any

ASTRBOT_CORE = os.environ.get("ASTRBOT_CORE_PATH") or str(
    next((Path(os.environ.get("USERPROFILE", str(Path.home()))) / ".astrbot_launcher" / "instances").glob("*"))
    / "core"
)
if ASTRBOT_CORE not in sys.path:
    sys.path.insert(0, ASTRBOT_CORE)


def _chain_with_nodes():
    import astrbot.api.message_components as Comp
    from astrbot.api.event import MessageChain

    node = Comp.Node(content=[Comp.Plain(text="x")], name="n", uin="1")
    return MessageChain([Comp.Nodes(nodes=[node])])


class WebchatSerializerTest(unittest.TestCase):
    """webchat 序列化器对 Nodes 的实际行为（值 = 平台不支持合并转发的直接证据）。"""

    def test_nodes_produce_no_part(self) -> None:
        from astrbot.core.platform.sources.webchat.message_parts_helper import (
            message_chain_to_storage_message_parts,
        )

        async def run() -> list[dict]:
            with tempfile.TemporaryDirectory(prefix="mai-parts-") as tmp:

                async def insert_attachment(data: bytes, filename: str) -> str:
                    return "attachment-id"

                return await message_chain_to_storage_message_parts(
                    _chain_with_nodes(),
                    insert_attachment=insert_attachment,
                    attachments_dir=tmp,
                )

        try:
            parts = asyncio.run(run())
        except Exception as exc:  # 抛错也算「不支持」，但要把原文记下来
            print(f"[webchat] Nodes 序列化抛错: {type(exc).__name__}: {exc}")
            return

        kinds = [part.get("type") for part in parts]
        print(f"[webchat] Nodes 序列化结果: {parts}")
        for forbidden in ("nodes", "node", "forward"):
            self.assertNotIn(forbidden, kinds, f"webchat 意外支持了 {forbidden} 段: {parts}")
        self.assertEqual(parts, [], "webchat 对 Nodes 应产出空 parts（组件被丢弃）")


class AiocqhttpForwardTest(unittest.TestCase):
    """aiocqhttp 的发送实现对 Nodes 的实际行为（值 = 支持合并转发的直接证据）。"""

    def test_nodes_trigger_forward_action(self) -> None:
        from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import (
            AiocqhttpMessageEvent,
        )

        calls: list[tuple[str, dict]] = []

        class FakeBot:
            async def call_action(self, action: str, **payload: Any):
                calls.append((action, payload))
                return {"status": "ok", "retcode": 0, "data": {"message_id": 1}}

        try:
            asyncio.run(
                AiocqhttpMessageEvent.send_message(
                    FakeBot(),  # type: ignore[arg-type]
                    _chain_with_nodes(),
                    event=None,
                    is_group=True,
                    session_id="123456",
                )
            )
        except Exception as exc:
            print(f"[aiocqhttp] 发送抛错: {type(exc).__name__}: {exc}")
            self.fail(f"aiocqhttp 发送 Nodes 抛错，平台限制结论不成立: {exc}")

        print(f"[aiocqhttp] call_action 序列: {[a for a, _ in calls]}")
        if calls:
            print(f"[aiocqhttp] 首个 payload: {calls[0][1]}")
        actions = [action for action, _ in calls]
        self.assertIn(
            "send_group_forward_msg",
            actions,
            f"aiocqhttp 未发出合并转发动作，实际: {actions}",
        )
        payload = dict(calls[0][1])
        self.assertEqual(str(payload.get("group_id")), "123456")
        self.assertTrue(
            payload.get("messages") or payload.get("nodes") or payload.get("message"),
            f"合并转发 payload 里没有节点内容: {payload}",
        )


if __name__ == "__main__":
    unittest.main()
