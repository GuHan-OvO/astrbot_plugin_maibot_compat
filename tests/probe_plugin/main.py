"""仅用于测试实例的探针插件：通过 webchat 平台投递一条用户消息，并把 bot 的回复抓回来。

它不是兼容层的一部分，只被 `tests/run_instance_e2e.py` 复制进**测试实例**的插件目录，
用来在没有真实聊天平台的情况下走 AstrBot 自己的入站通道：

1. 等 webchat 平台适配器注册好队列监听器（`WebChatQueueMgr.set_listener`）
2. 用一个回执队列（back queue）登记本次请求
3. 往会话队列里投递一条 `/hyw` 文本消息（格式与 dashboard 聊天完全一致）
4. 读回执队列，把 bot 的回复写到结果文件
"""

import asyncio
import json
import os
import time
from pathlib import Path

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star
from astrbot.core.platform.sources.webchat.webchat_queue_mgr import webchat_queue_mgr

CONVERSATION_ID = "probe-conv-1"
MESSAGE_ID = "probe-msg-1"
TRIGGER_TEXT = os.environ.get("MAI_E2E_TRIGGER", "/hyw")
EXPECTED_TEXT = os.environ.get("MAI_E2E_EXPECT", "何意味")


class MaiCompatProbePlugin(Star):
    def __init__(self, context: Context, config: dict | None = None) -> None:
        super().__init__(context)
        self.config = config or {}
        self.result_path = Path(os.environ.get("MAI_E2E_RESULT", "e2e-result.json"))
        self.inbound: list[str] = []

    async def initialize(self) -> None:
        # 不能在 initialize() 里等：AstrBot 是串行 await 每个插件的 initialize，
        # 而平台适配器要等整个插件加载阶段结束后才初始化。这里必须后台跑。
        asyncio.create_task(self._probe(), name="mai-compat-e2e-probe")

    async def _probe(self) -> None:
        logger.info("[probe] 开始等待 webchat 平台就绪")
        deadline = time.time() + 180
        while time.time() < deadline:
            if getattr(webchat_queue_mgr, "_listener_callback", None) is not None:
                break
            platforms = [
                getattr(inst, "meta")().id
                for inst in getattr(self.context.platform_manager, "platform_insts", [])
                if hasattr(inst, "meta")
            ]
            logger.info(
                "[probe] 等待中: listener=%s platforms=%s",
                getattr(webchat_queue_mgr, "_listener_callback", None) is not None,
                platforms,
            )
            await asyncio.sleep(5.0)
        else:
            self._write({"ok": False, "error": "webchat 平台监听器未就绪"})
            return

        logger.info("[probe] webchat 平台就绪，投递消息: %s", TRIGGER_TEXT)
        back_queue = webchat_queue_mgr.get_or_create_back_queue(MESSAGE_ID, CONVERSATION_ID)
        chat_queue = webchat_queue_mgr.get_or_create_queue(CONVERSATION_ID)
        await chat_queue.put(
            (
                "probe",
                CONVERSATION_ID,
                {"message": [{"type": "plain", "text": TRIGGER_TEXT}], "message_id": MESSAGE_ID},
            )
        )

        replies: list[str] = []
        deadline = time.time() + 40
        matched = False
        while time.time() < deadline:
            try:
                item = await asyncio.wait_for(back_queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            text = _stringify(item)
            replies.append(text)
            if EXPECTED_TEXT in text:
                matched = True
                break

        self._write(
            {
                "ok": matched,
                "expected": EXPECTED_TEXT,
                "inbound": self.inbound,
                "replies": replies,
            }
        )
        logger.info("[probe] 结果已写入 %s（matched=%s）", self.result_path, matched)

    @filter.event_message_type(filter.EventMessageType.ALL)
    async def watch(self, event: AstrMessageEvent):
        """记录所有经过管线的消息文本，用于确认消息真的进了 star 管线。"""

        text = (event.message_str or "").strip()
        if text:
            self.inbound.append(f"{event.get_platform_name()}|{event.unified_msg_origin}|{text}")
        return

    def _write(self, payload: dict) -> None:
        try:
            self.result_path.parent.mkdir(parents=True, exist_ok=True)
            self.result_path.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
        except Exception as exc:
            logger.error("[probe] 写结果失败: %s", exc)


def _stringify(item: object) -> str:
    try:
        return json.dumps(item, ensure_ascii=False, default=str)
    except Exception:
        return str(item)


def create_plugin() -> None:
    """AstrBot 不需要工厂函数，这里只是标明本文件是插件入口。"""
