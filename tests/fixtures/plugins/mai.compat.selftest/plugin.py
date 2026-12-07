"""兼容层自检插件（不是市场插件，只用于验证三个能力的链路）。

`/selftest` 会依次调用：
1. `config.get` 读宿主配置里的一个点分键
2. `llm.generate` 生成一句文本
3. `send.text` 把结果发回会话
"""

from __future__ import annotations

from typing import Any

from maibot_sdk import Command, MaiBotPlugin


class SelfTestPlugin(MaiBotPlugin):
    async def on_load(self) -> None:
        pass

    async def on_unload(self) -> None:
        pass

    async def on_config_update(self, scope: Any, config_data: Any, version: Any) -> None:
        del scope, config_data, version

    @Command("selftest", description="能力自检", pattern=r"^/selftest$")
    async def handle_selftest(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        config_value = await self.ctx.config.get("astrbot.dashboard.port", "missing")
        llm_result = await self.ctx.llm.generate(prompt="say pong")
        llm_text = ""
        if isinstance(llm_result, dict):
            llm_text = str(llm_result.get("response") or "")
        text = f"config={config_value} llm={llm_text}"
        await self.ctx.send.text(text, stream_id)
        return True, text, True

    @Command("extras", description="新增能力自检", pattern=r"^/extras$")
    async def handle_extras(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        import json

        results: dict[str, Any] = {}
        raw_streams = await self.ctx.call_capability("chat.get_all_streams", platform="all_platforms")
        stream_items = raw_streams if isinstance(raw_streams, list) else ((raw_streams or {}).get("streams") or [])
        results["streams_count"] = len(stream_items)
        results["streams_first"] = stream_items[0] if stream_items else None
        results["api_platform"] = await self.ctx.call_capability(
            "api.call", action="get_status", platform_id="__missing__"
        )
        try:
            import asyncio as _asyncio

            results["render"] = await _asyncio.wait_for(
                self.ctx.call_capability("render.html2png", html="<p>compat</p>", return_url=False),
                timeout=8,
            )
        except Exception as exc:  # T2I 端点偶发很慢，别让它拖死整条自检
            results["render"] = f"{type(exc).__name__}: {exc}"
        results["tools"] = await self.ctx.call_capability("tool.get_definitions")
        results["msg_by_id"] = await self.ctx.call_capability("message.get_by_id", message_id="abc")
        text = json.dumps(results, ensure_ascii=False)[:600]
        await self.ctx.send.text(text, stream_id)
        return True, text, True


    @Command("toolreg", description="工具注册自检", pattern=r"^/toolreg$")
    async def handle_toolreg(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        import json

        reg = await self.ctx.call_capability(
            "tool.register",
            name="compat_echo",
            description="echo back",
            parameters={"type": "object", "properties": {"text": {"type": "string"}}},
        )
        defs = await self.ctx.call_capability("tool.get_definitions")
        names = [item.get("name") for item in (defs or [])] if isinstance(defs, list) else defs
        text = json.dumps({"registered": reg, "tools": names}, ensure_ascii=False)[:400]
        await self.ctx.send.text(text, stream_id)
        return True, text, True


    @Command("custom", description="send.custom 自检", pattern=r"^/custom$")
    async def handle_custom(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        png = (
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
        )
        ok = await self.ctx.send.custom(
            "mix",
            [{"type": "text", "data": "custom-ok"}, {"type": "image", "data": png}],
            stream_id,
        )
        return True, f"custom={ok}", True


    @Command("msgbyid", description="按 ID 查一条历史", pattern=r"^/msgbyid\s+(\d+)")
    async def handle_msgbyid(self, text: str = "", stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        import json as _json
        import re

        match = re.search(r"(\d+)", text or "")
        message_id = match.group(1) if match else ""
        result = await self.ctx.call_capability("message.get_by_id", message_id=message_id)
        text_out = _json.dumps(result, ensure_ascii=False)[:500]
        await self.ctx.send.text(text_out, stream_id)
        return True, text_out, True


    @Command("delayed", description="延迟主动消息", pattern=r"^/delayed$")
    async def handle_delayed(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        result = await self.ctx.call_capability(
            "maisaka.proactive.trigger", stream_id=stream_id, text="delayed-ok", delay_seconds=5
        )
        out = f"delayed-scheduled={result}"
        await self.ctx.send.text(out, stream_id)
        return True, out, True


    @Command("streams", description="列出已知会话", pattern=r"^/streams$")
    async def handle_streams(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        data = await self.ctx.call_capability("chat.get_all_streams", platform="all_platforms")
        items = data if isinstance(data, list) else ((data or {}).get("streams") or [])
        first = items[0] if items else {}
        out = (
            f"streams={len(items)} "
            f"first={first.get('platform')}/{first.get('chat_type')}/{str(first.get('stream_id'))[:8]}"
        )
        await self.ctx.send.text(out, stream_id)
        return True, out, True

    @Command("db", description="database 读写自检", pattern=r"^/db$")
    async def handle_db_probe(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        saved = await self.ctx.call_capability("database.save", db_id="selftest", data={"k": "v1", "n": 7})
        rows = await self.ctx.call_capability("database.get", db_id="selftest", filters={"k": "v1"})
        total = await self.ctx.call_capability("database.count", db_id="selftest")
        removed = await self.ctx.call_capability("database.delete", db_id="selftest", filters={"k": "v1"})
        rows_len = len(rows) if isinstance(rows, list) else -1
        out = f"db_saved={bool(saved)} rows={rows_len} count={total} removed={removed}"
        await self.ctx.send.text(out, stream_id)
        return True, out, True

    @Command("append", description="maisaka.context.append 注入自检", pattern=r"^/append$")
    async def handle_append(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        result = await self.ctx.call_capability(
            "maisaka.context.append",
            stream_id=stream_id,
            replyable=True,
            segments=[{"type": "text", "text": "插件注入：现在几点了？"}],
            visible_text="插件注入：现在几点了？",
        )
        injected = result.get("injected") if isinstance(result, dict) else result
        out = f"append_injected={injected}"
        await self.ctx.send.text(out, stream_id)
        return True, out, True

    @Command("freq", description="frequency 节流自检", pattern=r"^/freq$")
    async def handle_freq(self, stream_id: str = "", **kwargs: Any) -> tuple:
        del kwargs
        # 注意：SDK 签名是 call_capability(capability, timeout_ms=None, **kwargs)
        first = await self.ctx.call_capability("send.text", text="freq-first", stream_id=stream_id)
        second = await self.ctx.call_capability("send.text", text="freq-second", stream_id=stream_id)
        out = f"freq first={bool(first)} second={bool(second)}"
        await self.ctx.send.text(out, stream_id)
        return True, out, True

def create_plugin() -> SelfTestPlugin:
    return SelfTestPlugin()
