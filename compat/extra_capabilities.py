"""P4 能力补充（复用 AstrBot 现成接口）：api.call / message.get_by_id / proactive / render / tool。

这些实现刻意保持「薄」：
- 不新造调度或生成逻辑，全部落到 AstrBot 已有对象上（`get_platform_inst` / `get_db` /
  `message_history_manager` / `html_renderer` / `register_llm_tool` / `cron_manager`）
- 返回结构抄 MaiBot `capabilities/*.py`，字段名错会让插件拿到 None 且不报错
- 拿不到宿主对象时返回结构化错误，不抛异常
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from typing import Any

logger = logging.getLogger("astrbot_plugin_maibot_compat.extras")

# 构建标记：写进 send_attempt 事件，用于确认实例加载的是哪一版代码
COMPAT_BUILD_STAMP = "T31+build"


class CustomSegmentError(Exception):
    """`send.custom` 遇到不支持的消息段类型。"""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        super().__init__(f"不支持的消息段类型: {kind}")


def write_base64_temp(payload: str, capability: str = "send.image") -> Any:
    """把 base64 内容写到临时文件并返回路径（图片/表情/语音共用）。"""

    import base64
    import tempfile
    import uuid
    from pathlib import Path

    raw = payload.split(",", 1)[1] if payload.startswith("data:") and "," in payload else payload
    data = base64.b64decode(raw, validate=False)
    suffix = ".png" if capability == "send.image" else ".gif"
    if capability == "send.record":
        suffix = ".wav"
    directory = Path(tempfile.gettempdir()) / "astrbot_maibot_compat"
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{uuid.uuid4().hex}{suffix}"
    path.write_bytes(data)
    return path


def _text_components_chain(components: list[Any]) -> Any:
    from astrbot.api.event import MessageChain

    return MessageChain(components)


class ExtraCapabilityMixin:
    """由 `MaibotCompatPlugin` 混入；依赖宿主插件上的 `self.context` / `self._runtime` 等属性。"""

    # ------------------------------------------------------------ stream 解析（B1）

    def _resolve_stream_target(self, stream_id: str) -> tuple[str, str]:
        """stream_id → umo。已经是 umo 就原样返回；md5 形态则查注册表，查不到**明确失败**。"""

        from .streams import looks_like_stream_id

        text = str(stream_id or "").strip()
        if not text:
            return "", "缺少必要参数 stream_id"
        if not looks_like_stream_id(text):
            return text, ""
        registry = getattr(self, "_streams", None)
        umo = registry.resolve(text) if registry is not None else None
        if umo:
            return umo, ""
        return "", f"未知 stream_id（{text[:8]}…）：注册表内无对应会话，md5 不可反解，请先列会话再发送"

    def _refresh_streams(self, *, force: bool = False) -> None:
        """把已知会话喂进注册表：历史库 distinct 会话 + 运行期见过的事件。"""

        registry = getattr(self, "_streams", None)
        if registry is None:
            return
        if not force and not registry.stale:
            return
        try:
            for entry in self._stream_entries_from_db():
                registry.add(entry)
        except Exception as exc:  # 历史库读不到不影响在线会话
            logger.warning("从历史库补充会话失败: %s", exc)
        registry.mark_built()

    def _stream_entries_from_db(self) -> list[Any]:
        """只读扫描 `platform_message_history` 的 distinct 会话（SQLite 才可用）。"""

        import sqlite3
        from pathlib import Path

        from .streams import entry_from_umo

        root = getattr(self, "_astrbot_root", None)
        if root is None:
            return []
        db_path = Path(root) / "data" / "data_v4.db"
        if not db_path.is_file():
            db_path = Path(root) / "data_v4.db"
        if not db_path.is_file():
            return []
        entries: list[Any] = []
        connection = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            cursor = connection.cursor()
            rows = cursor.execute(
                "SELECT platform_id, user_id, sender_name, MAX(created_at) AS ts "
                "FROM platform_message_history GROUP BY platform_id, user_id "
                "ORDER BY ts DESC LIMIT 200"
            ).fetchall()
        finally:
            connection.close()
        for platform_id, user_id, sender_name, _ts in rows:
            platform = str(platform_id or "").strip()
            session = str(user_id or "").strip()
            if not platform or not session:
                continue
            if platform == "webchat":
                umo = f"webchat:FriendMessage:webchat!astrbot!{session}"
                entry = entry_from_umo(umo, source="history", user_nickname=str(sender_name or ""))
            else:
                # 历史表只记录 user_id；群聊无法从这张表恢复群号，按群扫描时由事件补充
                umo = f"{platform}:FriendMessage:{session}"
                entry = entry_from_umo(umo, source="history", user_nickname=str(sender_name or ""))
            if entry is not None:
                entries.append(entry)
        return entries

    # ------------------------------------------------------------ chat.*（B2）

    @staticmethod
    def _stream_payload(entry: Any) -> dict[str, Any]:
        """按 MaiBot `_serialize_stream` 的 12 个字段输出；拿不到的字段一律 `null`。"""

        from .streams import maibot_platform

        return {
            "session_id": entry.stream_id,
            "stream_id": entry.stream_id,
            "platform": maibot_platform(entry.platform),
            "user_id": entry.user_id or None,
            "user_nickname": entry.user_nickname or None,
            "user_cardname": None,
            "group_id": entry.group_id or None,
            "group_name": entry.group_name or None,
            "account_id": entry.account_id or None,
            "scope": entry.scope or None,
            "is_group_session": bool(entry.is_group),
            "chat_type": "group" if entry.is_group else "private",
        }

    async def _host_chat_get_all_streams(self, args: dict[str, Any]) -> dict[str, Any]:
        self._refresh_streams()
        platform = str(args.get("platform") or "all_platforms")
        entries = self._streams.list_entries(platform=platform) if getattr(self, "_streams", None) else []
        payload: dict[str, Any] = {"success": True, "streams": [self._stream_payload(e) for e in entries]}
        if not entries:
            payload["note"] = "当前没有已知会话（历史库 + 运行期事件都为空）"
        return payload

    async def _host_chat_get_group_streams(self, args: dict[str, Any]) -> dict[str, Any]:
        self._refresh_streams()
        platform = str(args.get("platform") or "all_platforms")
        entries = self._streams.list_entries(platform=platform, is_group=True)
        return {"success": True, "streams": [self._stream_payload(e) for e in entries]}

    async def _host_chat_get_private_streams(self, args: dict[str, Any]) -> dict[str, Any]:
        self._refresh_streams()
        platform = str(args.get("platform") or "all_platforms")
        entries = self._streams.list_entries(platform=platform, is_group=False)
        return {"success": True, "streams": [self._stream_payload(e) for e in entries]}

    async def _host_chat_get_stream_by_group_id(self, args: dict[str, Any]) -> dict[str, Any]:
        group_id = str(args.get("group_id") or "").strip()
        if not group_id:
            return {"success": False, "error": "缺少必要参数 group_id"}
        self._refresh_streams()
        entry = self._streams.find_group(group_id, platform=str(args.get("platform") or "all_platforms"))
        if entry is None:
            return {"success": False, "error": f"未找到群 {group_id} 对应的会话（历史库里没有该群的记录）"}
        return {"success": True, "stream": self._stream_payload(entry)}

    async def _host_chat_get_stream_by_user_id(self, args: dict[str, Any]) -> dict[str, Any]:
        user_id = str(args.get("user_id") or "").strip()
        if not user_id:
            return {"success": False, "error": "缺少必要参数 user_id"}
        self._refresh_streams()
        candidates = self._streams.find_user(user_id, platform=str(args.get("platform") or "all_platforms"))
        if not candidates:
            return {"success": False, "error": f"未找到用户 {user_id} 对应的私聊会话"}
        if len(candidates) > 1:
            return {
                "success": False,
                "ambiguous": True,
                "error": f"用户 {user_id} 匹配到 {len(candidates)} 个会话，请用 platform 或 stream_id 指定",
                "candidates": [self._stream_payload(item) for item in candidates],
            }
        return {"success": True, "stream": self._stream_payload(candidates[0])}

    async def _host_chat_open_session(self, args: dict[str, Any]) -> dict[str, Any]:
        """打开/新建**逻辑会话**：不触碰真实平台，只登记索引并做 1s 限频。"""

        import time

        from .streams import StreamEntry, calculate_stream_id

        platform = str(args.get("platform") or "").strip()
        chat_type = str(args.get("chat_type") or args.get("type") or "").strip().lower()
        user_id = str(args.get("user_id") or "").strip()
        group_id = str(args.get("group_id") or "").strip()
        account_id = str(args.get("account_id") or "").strip()
        scope = str(args.get("scope") or "").strip()
        if not platform:
            return {"success": False, "error": "缺少必要参数 platform"}
        if chat_type not in {"group", "private"}:
            chat_type = "group" if group_id else "private"
        if chat_type == "group" and not group_id:
            return {"success": False, "error": "群聊会话缺少必要参数 group_id"}
        if chat_type == "private" and not user_id:
            return {"success": False, "error": "私聊会话缺少必要参数 user_id"}

        self._refresh_streams()
        existing = (
            self._streams.find_group(group_id, platform=platform)
            if chat_type == "group"
            else (self._streams.find_user(user_id, platform=platform) or [None])[0]
        )
        if existing is not None:
            return {"success": True, "created": False, "stream": self._stream_payload(existing)}

        now = time.monotonic()
        last = getattr(self, "_open_session_last", 0.0)
        if now - last < 1.0:
            return {"success": False, "error": "open_session 调用过于频繁（≥1s 间隔）"}
        self._open_session_last = now

        session_id = group_id if chat_type == "group" else user_id
        umo = f"{platform}:{'GroupMessage' if chat_type == 'group' else 'FriendMessage'}:{session_id}"
        entry = StreamEntry(
            umo=umo,
            platform=platform,
            is_group=chat_type == "group",
            peer_id=session_id,
            user_id="" if chat_type == "group" else user_id,
            group_id=group_id if chat_type == "group" else "",
            account_id=account_id,
            scope=scope,
            source="opened",
        )
        self._streams.add(entry)
        self._streams.invalidate()
        self._write_compat_event(
            {"event": "open_session", "umo": umo, "stream_id": calculate_stream_id(
                platform,
                group_id=group_id or None,
                user_id=user_id or None,
                account_id=account_id or None,
                scope=scope or None,
            )}
        )
        return {"success": True, "created": True, "stream": self._stream_payload(entry)}

    async def _host_chat_get_avatar(self, args: dict[str, Any]) -> dict[str, Any]:
        platform = str(args.get("platform") or "").strip()
        target_id = str(args.get("target_id") or args.get("user_id") or "").strip()
        if not platform or not target_id:
            return {"success": False, "error": "缺少必要参数 platform 或 target_id"}
        instance = None
        getter = getattr(self.context, "get_platform_inst", None)
        platform_id = str(args.get("platform_id") or "")
        if callable(getter) and platform_id:
            instance = getter(platform_id)
        bot = getattr(instance, "bot", None) if instance is not None else None
        call = getattr(bot, "call_action", None)
        if not callable(call):
            return {
                "success": True,
                "avatar": "",
                "note": f"平台 {platform} 不支持 get_stranger_info，头像不可得",
            }
        try:
            info = await call("get_stranger_info", user_id=target_id, no_cache=bool(args.get("force_refresh")))
        except Exception as exc:
            return {"success": False, "error": f"get_stranger_info 失败: {type(exc).__name__}: {exc}"}
        return {"success": True, "avatar": str((info or {}).get("avatar") or "")}

    async def _host_chat(self, args: dict[str, Any]) -> dict[str, Any]:
        """MaiBot 仓库里没有名为 `chat` 的 handler（只有 chat.get_*/open_session/get_avatar）。"""

        return {
            "success": False,
            "error": "兼容层不支持 chat：MaiBot 1.4.9 的 capabilities 里没有该 handler，"
            "请改用 chat.get_* / chat.open_session / chat.get_avatar",
        }

    async def _host_send_hybrid(self, stream_id: str, args: dict[str, Any]) -> dict[str, Any]:
        import astrbot.api.message_components as Comp
        from astrbot.api.event import MessageChain

        segments = args.get("segments") or args.get("message") or []
        raw_kinds = [
            str(segment.get("type") or "") for segment in segments if isinstance(segment, dict)
        ] if isinstance(segments, list) else []
        self._write_compat_event(
            {"event": "hybrid_begin", "stream_id": stream_id, "segment_kinds": raw_kinds, "count": len(raw_kinds)}
        )
        components: list[Any] = []
        for segment in segments if isinstance(segments, list) else []:
            if not isinstance(segment, dict):
                continue
            kind = str(segment.get("type") or "").lower()
            if kind == "text":
                components.append(
                    Comp.Plain(text=str(segment.get("text") or segment.get("data") or segment.get("content") or ""))
                )
            elif kind == "image":
                data = str(
                    segment.get("data") or segment.get("content") or segment.get("image_base64") or ""
                )
                if data:
                    path = await asyncio.to_thread(_write_base64_temp, data, "send.image")
                    components.append(Comp.Image.fromFileSystem(str(path)))
        if not components:
            self._write_compat_event(
                {"event": "hybrid_end", "stream_id": stream_id, "ok": False, "reason": "no_components", "segment_kinds": raw_kinds}
            )
            return {"success": False, "error": "send.hybrid 没有可用消息段"}
        sent, error = await self._send_chain(stream_id, MessageChain(components), purpose="hybrid")
        self._write_compat_event(
            {
                "event": "hybrid_end",
                "stream_id": stream_id,
                "ok": sent,
                "reason": error,
                "segment_kinds": raw_kinds,
                "component_types": [type(component).__name__ for component in components],
            }
        )
        return {"success": sent, "error": error}

    # ------------------------------------------------------------ A 批（T28）

    def _plugin_data_root(self):
        from .plugin_db import resolve_plugin_data_dir

        try:
            return resolve_plugin_data_dir(getattr(self, "_instance_dir", None), ".")
        except Exception:
            return None

    def _plugin_dir(self, plugin_id: str):
        root = self._plugin_data_root()
        if root is None or not plugin_id:
            return None
        path = root / plugin_id
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _db(self, plugin_id: str):
        from .plugin_db import DatabaseAccessError, PluginDatabase

        root = self._plugin_data_root()
        if root is None:
            return None
        try:
            return PluginDatabase(root, plugin_id)
        except DatabaseAccessError as exc:
            logger.warning("database.* 不可用: %s", exc)
            return None

    async def _host_database_get(self, args: dict[str, Any]) -> dict[str, Any]:
        from .plugin_db import DatabaseAccessError

        plugin_id = str(args.get("_maibot_plugin_id") or "")
        db_id = str(args.get("db_id") or args.get("model_name") or "")
        db = self._db(plugin_id)
        if db is None:
            return {"success": False, "error": "宿主未提供插件数据目录或插件标识，database.* 不可用"}
        try:
            data = await asyncio.to_thread(
                db.get,
                db_id,
                args.get("filters") if isinstance(args.get("filters"), dict) else None,
                args.get("limit"),
                args.get("order_by"),
                bool(args.get("single_result", False)),
            )
        except DatabaseAccessError as exc:
            return {"success": False, "error": str(exc)}
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": True, "result": data}

    async def _host_database_query(self, args: dict[str, Any]) -> dict[str, Any]:
        query_type = str(args.get("query_type") or "get").lower()
        if query_type in {"get", "select"}:
            return await self._host_database_get(args)
        if query_type == "create":
            data = args.get("data")
            if not isinstance(data, dict) or not data:
                return {"success": False, "error": "create 需要 data"}
            merged = dict(args)
            merged["data"] = data
            return await self._host_database_save(merged)
        if query_type == "delete":
            return await self._host_database_delete(args)
        if query_type == "count":
            return await self._host_database_count(args)
        return {"success": False, "error": f"不支持的 query_type: {query_type}（支持 get/create/delete/count）"}

    async def _host_database_save(self, args: dict[str, Any]) -> dict[str, Any]:
        from .plugin_db import DatabaseAccessError

        plugin_id = str(args.get("_maibot_plugin_id") or "")
        db_id = str(args.get("db_id") or args.get("model_name") or "")
        data = args.get("data")
        db = self._db(plugin_id)
        if db is None:
            return {"success": False, "error": "宿主未提供插件数据目录或插件标识，database.* 不可用"}
        try:
            record = await asyncio.to_thread(
                db.save, db_id, data, str(args.get("key_field") or ""), args.get("key_value")
            )
        except DatabaseAccessError as exc:
            return {"success": False, "error": str(exc)}
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": True, "result": record}

    async def _host_database_delete(self, args: dict[str, Any]) -> dict[str, Any]:
        from .plugin_db import DatabaseAccessError

        plugin_id = str(args.get("_maibot_plugin_id") or "")
        db_id = str(args.get("db_id") or args.get("model_name") or "")
        filters = args.get("filters")
        db = self._db(plugin_id)
        if db is None:
            return {"success": False, "error": "宿主未提供插件数据目录或插件标识，database.* 不可用"}
        try:
            removed = await asyncio.to_thread(db.delete, db_id, filters)
        except DatabaseAccessError as exc:
            return {"success": False, "error": str(exc)}
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": True, "result": removed}

    async def _host_database_count(self, args: dict[str, Any]) -> dict[str, Any]:
        from .plugin_db import DatabaseAccessError

        plugin_id = str(args.get("_maibot_plugin_id") or "")
        db_id = str(args.get("db_id") or args.get("model_name") or "")
        filters = args.get("filters") if isinstance(args.get("filters"), dict) else None
        db = self._db(plugin_id)
        if db is None:
            return {"success": False, "error": "宿主未提供插件数据目录或插件标识，database.* 不可用"}
        try:
            total = await asyncio.to_thread(db.count, db_id, filters)
        except DatabaseAccessError as exc:
            return {"success": False, "error": str(exc)}
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": True, "count": total}

    # -------------------------------------------------- statistics（自建计数）

    def _stats_path(self, plugin_id: str):
        directory = self._plugin_dir(plugin_id)
        return directory / "stats.jsonl" if directory else None

    def _record_stat(self, plugin_id: str, event: str, payload: dict[str, Any] | None = None) -> None:
        import json
        import time

        path = self._stats_path(plugin_id) if plugin_id else None
        if path is None:
            return
        record = {"ts": round(time.time(), 3), "event": event, **(payload or {})}
        try:
            with path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        except Exception as exc:
            logger.warning("写 stats.jsonl 失败: %s", exc)

    def _read_stats(self, plugin_id: str) -> list[dict[str, Any]]:
        import json

        path = self._stats_path(plugin_id)
        if path is None or not path.is_file():
            return []
        rows: list[dict[str, Any]] = []
        try:
            for line in path.read_text(encoding="utf-8-sig").splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        except Exception as exc:
            logger.warning("读 stats.jsonl 失败: %s", exc)
        return rows

    _STATS_NOTE = "非全量统计（只含经兼容层经手的数据）"

    async def _host_statistics_local_models(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        models: dict[str, int] = {}
        for row in self._read_stats(plugin_id):
            if row.get("event") == "llm_call":
                name = str(row.get("model") or "unknown")
                models[name] = models.get(name, 0) + 1
        return {
            "success": True,
            "models": [{"model": key, "count": value} for key, value in sorted(models.items())],
            "note": self._STATS_NOTE,
        }

    def _stats_series(self, plugin_id: str, event: str, bucket: str = "day") -> list[dict[str, Any]]:
        import time

        buckets: dict[str, int] = {}
        for row in self._read_stats(plugin_id):
            if row.get("event") != event:
                continue
            stamp = float(row.get("ts") or 0)
            label = time.strftime("%Y-%m-%d" if bucket != "hour" else "%Y-%m-%d %H", time.localtime(stamp))
            buckets[label] = buckets.get(label, 0) + 1
        return [{"time": key, "count": value} for key, value in sorted(buckets.items())]

    async def _host_statistics_local_message_trend(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        return {"success": True, "series": self._stats_series(plugin_id, "message", str(args.get("bucket") or "day")), "note": self._STATS_NOTE}

    async def _host_statistics_local_model_trend(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        return {"success": True, "series": self._stats_series(plugin_id, "llm_call", str(args.get("bucket") or "day")), "note": self._STATS_NOTE}

    async def _host_statistics_local_token_trend(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        return {"success": True, "series": self._stats_series(plugin_id, "llm_call", str(args.get("bucket") or "day")), "note": self._STATS_NOTE}

    async def _host_statistics_local_token_distribution(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        distribution: dict[str, int] = {}
        for row in self._read_stats(plugin_id):
            if row.get("event") == "llm_call":
                model = str(row.get("model") or "unknown")
                distribution[model] = distribution.get(model, 0) + int(row.get("tokens") or 0)
        return {"success": True, "distribution": distribution, "note": self._STATS_NOTE}

    async def _host_statistics_local_tool_trend(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        return {"success": True, "series": self._stats_series(plugin_id, "tool_call", str(args.get("bucket") or "day")), "note": self._STATS_NOTE}

    async def _host_statistics_local_online_time_trend(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        return {"success": True, "series": self._stats_series(plugin_id, "message", str(args.get("bucket") or "day")), "note": self._STATS_NOTE + "；在线时长无宿主数据，以消息时间代替"}

    # -------------------------------------------------- frequency（节流）

    def _frequency_path(self, plugin_id: str):
        directory = self._plugin_dir(plugin_id)
        return directory / "frequency.json" if directory else None

    def _read_frequency(self, plugin_id: str) -> dict[str, Any]:
        import json

        path = self._frequency_path(plugin_id)
        if path is None or not path.is_file():
            return {}
        try:
            return json.loads(path.read_text(encoding="utf-8-sig")) or {}
        except Exception:
            return {}

    def _write_frequency(self, plugin_id: str, data: dict[str, Any]) -> None:
        import json

        path = self._frequency_path(plugin_id)
        if path is None:
            return
        try:
            path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception as exc:
            logger.warning("写 frequency.json 失败: %s", exc)

    async def _host_frequency_set_adjust(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        try:
            value = float(args.get("value", args.get("adjust", 0.0)))
        except (TypeError, ValueError):
            return {"success": False, "error": "value 必须是数字"}
        state = self._read_frequency(plugin_id)
        state["adjust"] = value
        self._write_frequency(plugin_id, state)
        return {"success": True}

    async def _host_frequency_get_adjust(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        state = self._read_frequency(plugin_id)
        return {"success": True, "value": float(state.get("adjust", 0.0))}

    def _talk_value(self, plugin_id: str, stream_id: str) -> tuple[float, int]:
        """当前 talk value 与窗口内已发条数（滑动 60s 窗口）。"""

        import time

        state = self._read_frequency(plugin_id)
        window = float(state.get("window_seconds") or 60.0)
        limit = int(state.get("max_per_window") or 0)
        stamps = [
            stamp for stamp in state.get("history", {}).get(stream_id, []) if time.time() - stamp <= window
        ]
        base = 1.0 if limit <= 0 else max(0.0, 1.0 - len(stamps) / limit)
        bonus = float(state.get("adjust", 0.0))
        return round(min(1.0, max(0.0, base + bonus)), 4), len(stamps)

    async def _host_frequency_get_current_talk_value(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        stream_id = str(args.get("stream_id") or "")
        value, used = self._talk_value(plugin_id, stream_id)
        return {"success": True, "value": value, "window_used": used}

    def _frequency_allows(self, plugin_id: str, stream_id: str) -> tuple[bool, str]:
        """发送前节流判断；不允许时返回原因（调用方必须写 ``throttled`` 日志）。"""

        import time

        if not plugin_id:
            return True, ""
        state = self._read_frequency(plugin_id)
        limit = int(state.get("max_per_window") or 0)
        self._write_compat_event(
            {"event": "frequency_check", "plugin_id": plugin_id, "limit": limit,
             "path": str(self._frequency_path(plugin_id) or "")}
        )
        if limit <= 0:
            return True, ""
        window = float(state.get("window_seconds") or 60.0)
        history = state.setdefault("history", {})
        stamps = [stamp for stamp in history.get(stream_id, []) if time.time() - stamp <= window]
        if len(stamps) >= limit:
            history[stream_id] = stamps
            self._write_frequency(plugin_id, state)
            return False, f"frequency 节流：{int(window)}s 内已达 {limit} 条上限"
        stamps.append(time.time())
        history[stream_id] = stamps
        self._write_frequency(plugin_id, state)
        return True, ""

    # -------------------------------------------------- 明确不可用的宿主能力

    async def _host_component_unsupported(self, args: dict[str, Any], capability: str = "") -> dict[str, Any]:
        del args
        return {
            "success": False,
            "error": "AstrBot 未向插件暴露启停 API（component.disable / reload_plugin 无法实现），"
            "请在 WebUI 插件管理里手动操作",
            "capability": capability,
        }

    # -------------------------------------------------- webui.claim_upload

    async def _host_webui_claim_upload(self, args: dict[str, Any]) -> dict[str, Any]:
        """登记一个上传占位：只校验元数据并发句柄，不接收真实字节。"""

        import secrets

        plugin_id = str(args.get("_maibot_plugin_id") or "")
        directory = self._plugin_dir(plugin_id)
        if directory is None:
            return {"success": False, "error": "宿主未提供插件数据目录"}
        filename = str(args.get("filename") or args.get("name") or "").strip()
        if not filename:
            return {"success": False, "error": "缺少必要参数 filename"}
        from pathlib import PurePath

        suffix = PurePath(filename).suffix.lower()
        banned = {".exe", ".bat", ".cmd", ".ps1", ".sh", ".py", ".dll", ".so", ".js", ".vbs"}
        if suffix in banned:
            return {"success": False, "error": f"拒绝可执行扩展名: {suffix}"}
        if "/" in filename or "\\" in filename or ".." in filename:
            return {"success": False, "error": "filename 不允许包含路径片段"}
        size = args.get("size")
        if size is not None:
            try:
                size_value = int(size)
            except (TypeError, ValueError):
                return {"success": False, "error": "size 必须是整数"}
            if size_value > int(args.get("max_bytes") or 20 * 1024 * 1024):
                return {"success": False, "error": "文件超过大小上限"}
        staging = directory / "uploads"
        staging.mkdir(parents=True, exist_ok=True)
        token = secrets.token_hex(16)
        target = staging / f"{token}{suffix}"
        return {"success": True, "path": str(target), "token": token, "staging_dir": str(staging)}

    # -------------------------------------------------- 占位 schema

    async def _host_custom_pages(self, args: dict[str, Any]) -> dict[str, Any]:
        del args
        return {"success": True, "pages": [], "note": "WebUI 自定义页面为占位实现（不渲染）"}

    async def _host_declarative_basic(self, args: dict[str, Any]) -> dict[str, Any]:
        del args
        return {"success": True, "config": {}, "fields": [], "note": "声明式配置为占位实现"}

    async def _host_structured_arguments(self, args: dict[str, Any]) -> dict[str, Any]:
        del args
        return {"success": True, "arguments": [], "note": "结构化参数 schema 为占位实现"}

    # -------------------------------------------------- 残留小项

    async def _host_files_upload(self, args: dict[str, Any]) -> dict[str, Any]:
        """`files.upload`：登记文件，等价于 webui.claim_upload。"""

        return await self._host_webui_claim_upload(args)

    async def _host_files_send(self, args: dict[str, Any]) -> dict[str, Any]:
        """`files.send`：走现有媒体发送通道（文件按 image/file 之外的普通附件处理）。"""

        stream_id = str(args.get("stream_id") or "")
        path = str(args.get("path") or args.get("file") or "")
        if not stream_id or not path:
            return {"success": False, "error": "缺少必要参数 stream_id 或 path"}
        from pathlib import Path as _Path

        if not _Path(path).is_file():
            return {"success": False, "error": f"文件不存在: {path}"}
        try:
            import astrbot.api.message_components as Comp
            from astrbot.api.event import MessageChain

            sent, error = await self._send_chain(stream_id, MessageChain([Comp.File(file=path)]), purpose="files.send")
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": sent, "error": error}

    async def _host_command_match(self, args: dict[str, Any]) -> dict[str, Any]:
        """`command.match` / `command`：匹配由兼容层自己做，这里返回空匹配。"""

        del args
        return {"success": True, "matched": False, "command": None, "note": "匹配由兼容层命令表完成"}

    async def _host_tool_alias(self, args: dict[str, Any]) -> dict[str, Any]:
        return await self._host_tool_definitions(args)

    async def _host_paths_alias(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_id = str(args.get("_maibot_plugin_id") or "")
        directory = self._plugin_dir(plugin_id)
        data_dir = str(directory) if directory else ""
        return {"success": True, "data_dir": data_dir, "runtime_dir": data_dir}

    async def _host_logger_alias(self, args: dict[str, Any]) -> dict[str, Any]:
        import json

        level = str(args.get("level") or "info").lower()
        message = str(args.get("message") or args.get("msg") or "")
        getattr(logger, level if level in {"debug", "info", "warning", "error"} else "info")(
            "%s", message
        )
        return {"success": True, "logged": message, "meta": json.dumps({"level": level})}

    # ------------------------------------------------------------ 收尾两项（T30）

    async def _host_llm_tool(self, args: dict[str, Any]) -> dict[str, Any]:
        """llm.tool：按名字调用宿主已注册的 LLM 工具；不给名字时列可用工具。

        MaiBot 1.4.9 的 capabilities 里没有 llm.tool 这个 handler（市场插件却在声明），
        这里按「按名调用工具」的语义映射到 AstrBot 的 FunctionToolManager。
        """

        name = str(args.get("name") or args.get("tool_name") or "").strip()
        manager_getter = getattr(self.context, "get_llm_tool_manager", None)
        manager = manager_getter() if callable(manager_getter) else None
        tools = {getattr(tool, "name", ""): tool for tool in getattr(manager, "func_list", []) or []}
        if not name:
            return {"success": True, "tools": [{"name": key, "description": getattr(tool, "description", "")}
                                                 for key, tool in tools.items()]}
        tool = tools.get(name)
        if tool is None:
            return {"success": False, "error": f"未找到工具: {name}", "available": sorted(tools)}
        handler = getattr(tool, "handler", None)
        if not callable(handler):
            return {"success": False, "error": f"工具 {name} 没有可调用的 handler"}
        tool_args = args.get("args") if isinstance(args.get("args"), dict) else (
            args.get("arguments") if isinstance(args.get("arguments"), dict) else {}
        )
        try:
            result = await handler(**tool_args)
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": True, "result": str(result)}

    async def _host_api_replace_dynamic(self, args: dict[str, Any]) -> dict[str, Any]:
        """pi.replace_dynamic：用插件上报的列表替换它的动态 API 组件。"""

        plugin_id = str(args.get("_maibot_plugin_id") or "")
        raw_apis = args.get("apis", [])
        if not isinstance(raw_apis, list):
            return {"success": False, "error": "参数 apis 必须为列表"}
        runtime = getattr(self, "_runtime", None)
        registration = getattr(runtime, "registrations", {}).get(plugin_id) if runtime else None
        if registration is None:
            return {"success": False, "error": f"未找到插件: {plugin_id}"}
        from .runtime import Component

        registration.components = [
            component for component in registration.components
            if str(component.component_type).upper() != "API" or component.metadata.get("dynamic") is not True
        ]
        registered = 0
        for item in raw_apis:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            if not name:
                continue
            registration.components.append(
                Component(
                    plugin_id=plugin_id,
                    component_type="api",
                    name=name,
                    metadata={
                        "dynamic": True,
                        "handler_name": str(item.get("handler_name") or name),
                        "version": str(item.get("version") or "1"),
                        "description": str(item.get("description") or ""),
                    },
                )
            )
            registered += 1
        self._write_compat_event({"event": "api_replace_dynamic", "plugin_id": plugin_id, "count": registered})
        return {"success": True, "count": registered}

    # ------------------------------------------------------------ C 批：desktop_pet.* 占位（T30）

    async def _host_desktop_pet_play_event(self, args: dict[str, Any]) -> dict[str, Any]:
        del args
        return {"success": True, "played": True, "note": "桌宠能力为占位实现（无宠物进程）"}

    async def _host_desktop_pet_list_animations(self, args: dict[str, Any]) -> dict[str, Any]:
        del args
        return {"success": True, "animations": [], "note": "桌宠能力为占位实现"}

    async def _host_desktop_pet_status(self, args: dict[str, Any]) -> dict[str, Any]:
        del args
        return {"success": True, "running": False, "note": "桌宠能力为占位实现"}

    async def _host_desktop_pet_say(self, args: dict[str, Any]) -> dict[str, Any]:
        del args
        return {"success": True, "said": False, "note": "桌宠能力为占位实现"}

    async def _host_desktop_pet_refresh_buttons(self, args: dict[str, Any]) -> dict[str, Any]:
        del args
        return {"success": True, "note": "桌宠能力为占位实现"}

    # ------------------------------------------------------------ B 批：maisaka.*（T29）

    _MAISAKA_PLACEHOLDER = "[插件上下文消息]"

    @staticmethod
    def _visible_text_from_segments(segments: Any) -> str:
        parts: list[str] = []
        for segment in segments if isinstance(segments, list) else []:
            if not isinstance(segment, dict):
                continue
            kind = str(segment.get("type") or "").lower()
            if kind in {"text", "plain"}:
                parts.append(str(segment.get("text") or segment.get("data") or segment.get("content") or ""))
        return "".join(parts).strip()

    async def _host_maisaka_context_append(self, args: dict[str, Any]) -> dict[str, Any]:
        """把一条图文上下文插进会话。

        - `replyable=False`：只写 AstrBot 会话历史，不触发回复。
        - `replyable=True`：**优先注入合成事件**（`Platform.create_event` + `commit_event`），
          让宿主自己走「要不要回」的流程；受三重防环 guard 约束，注入不可用时退化为写历史。
        """

        stream_id = str(args.get("stream_id") or args.get("chat_id") or "").strip()
        if not stream_id:
            return {"success": False, "error": "缺少必要参数 stream_id 或 chat_id"}
        segments = args.get("segments")
        if not isinstance(segments, list) or not segments:
            return {"success": False, "error": "缺少有效的 segments"}
        visible_text = str(args.get("visible_text") or "").strip() or self._visible_text_from_segments(segments)
        if not visible_text:
            visible_text = self._MAISAKA_PLACEHOLDER
        replyable = bool(args.get("replyable", False))

        history_written = await self._append_history(stream_id, visible_text)
        result: dict[str, Any] = {
            "success": True,
            "visible_text": visible_text,
            "replyable": replyable,
            "history_written": history_written,
            "injected": False,
        }
        if not replyable:
            return result

        allowed, reason = self._injection_allowed(stream_id)
        if not allowed:
            self._write_compat_event(
                {"event": "inject_blocked", "stream_id": stream_id, "reason": reason}
            )
            result["note"] = f"未注入事件（{reason}），只写入历史；不保证被回应"
            return result

        self._write_compat_event({"event": "inject_attempt", "stream_id": stream_id})
        ok, error = await self._inject_message_event(stream_id, visible_text)
        if ok:
            self._injection_stamp[stream_id] = time.time()
            self._write_compat_event({"event": "inject_ok", "stream_id": stream_id})
            result["injected"] = True
        else:
            self._write_compat_event(
                {"event": "inject_blocked", "stream_id": stream_id, "reason": error}
            )
            result["note"] = f"未注入事件（{error}），只写入历史；不保证被回应"
            logger.warning("maisaka.context.append 注入事件失败: %s", error)
        return result

    async def _append_history(self, stream_id: str, text: str) -> bool:
        """写 AstrBot 会话历史（`replyable=False` 时的唯一动作）。"""

        manager = getattr(self.context, "message_history_manager", None)
        insert = getattr(manager, "insert", None)
        if not callable(insert):
            return False
        from .streams import parse_umo

        parsed = parse_umo(stream_id)
        platform_id = parsed.platform if parsed else "webchat"
        user_id = parsed.user_id if parsed else stream_id
        try:
            await insert(platform_id=platform_id, user_id=user_id, sender_id="compat", sender_name="插件上下文",
                         content={"type": "user", "message": [{"type": "plain", "text": text}]})
        except TypeError:
            try:
                await insert({"platform_id": platform_id, "user_id": user_id, "sender_id": "compat",
                              "sender_name": "插件上下文", "content": {"type": "user",
                                                                     "message": [{"type": "plain", "text": text}]}})
            except Exception as exc:
                logger.warning("写会话历史失败: %s", exc)
                return False
        except Exception as exc:
            logger.warning("写会话历史失败: %s", exc)
            return False
        return True

    async def _bridge_injected_reply(self, manager: Any, request_id: str, stream_id: str) -> None:
        """把注入事件的回复从 webchat 回执队列取出来，再按主动消息发送（会落库）。

        背景：`WebChatMessageEvent._send` 用 `request_id = 事件 message_id` 往 back queue 推回复；
        合成事件的 message_id 没有对应的 back queue → 回复被静默丢弃，且不会走
        `send_by_session` 的主动消息兜底。这里自己建一个 back queue 当接收端。
        """

        import asyncio as _asyncio

        texts: list[str] = []
        try:
            queue = manager.get_or_create_back_queue(request_id, None)
            deadline = 90.0
            while True:
                try:
                    item = await _asyncio.wait_for(queue.get(), timeout=deadline)
                except _asyncio.TimeoutError:
                    self._write_compat_event(
                        {"event": "injected_reply_timeout", "stream_id": stream_id, "texts": len(texts)}
                    )
                    break
                if not isinstance(item, dict):
                    continue
                kind = item.get("type")
                if kind == "plain":
                    data = strip_stats_prefix(str(item.get("data") or "").strip())
                    if data:
                        texts.append(data)
                    if not item.get("streaming"):
                        continue
                elif kind in {"end", "complete"}:
                    break
        except _asyncio.CancelledError:
            raise
        except Exception as exc:
            self._write_compat_event(
                {"event": "injected_reply_error", "stream_id": stream_id, "reason": f"{type(exc).__name__}: {exc}"}
            )
        finally:
            remove = getattr(manager, "remove_back_queue", None)
            if callable(remove):
                try:
                    remove(request_id)
                except Exception:
                    pass

        text = "".join(texts).strip()
        if not text:
            self._write_compat_event({"event": "injected_reply_empty", "stream_id": stream_id})
            return
        self._write_compat_event(
            {"event": "injected_reply_captured", "stream_id": stream_id, "chars": len(text)}
        )
        await self._send_chain(stream_id, _text_chain(text), purpose="injected_reply")

    def _injection_allowed(self, stream_id: str) -> tuple[bool, str]:
        """三重防环 guard：总开关 / 同流 10s 限频 / 注入标记。"""

        if not bool(self.config.get("maisaka_append_via_event", False)):
            return False, "append_via_event 总开关未开启（默认关闭）"
        try:
            gap = float(self.config.get("maisaka_append_min_interval", 10) or 10)
        except (TypeError, ValueError):
            gap = 10.0
        last = getattr(self, "_injection_stamp", {}).get(stream_id, 0.0)
        if time.time() - last < gap:
            return False, f"同一会话 {int(gap)}s 内只允许注入 1 次"
        return True, ""

    async def _deferred_put(self, queue: Any, event: Any, delay: float, stream_id: str) -> None:
        """延迟投递：同会话的命令事件还在执行时投递，可能被 session 串行化逻辑丢弃。"""

        try:
            await asyncio.sleep(delay)
            queue.put_nowait(event)
            self._write_compat_event(
                {"event": "inject_queued", "stream_id": stream_id, "source": "deferred", "delay": delay}
            )
            await asyncio.sleep(5)
            handlers = event.get_extra("activated_handlers") or []
            trace = getattr(event, "trace", None)
            self._write_compat_event(
                {
                    "event": "injected_aftermath",
                    "stream_id": stream_id,
                    "stopped": bool(event.is_stopped()),
                    "is_wake": bool(getattr(event, "is_wake", False)),
                    "activated_handlers": len(handlers),
                    "trace_tail": str(trace)[-400:] if trace is not None else "",
                }
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._write_compat_event(
                {"event": "inject_blocked", "stream_id": stream_id, "reason": f"{type(exc).__name__}: {exc}"}
            )

    @staticmethod
    def _prepare_injected_event(event: Any) -> None:
        """把事件置为「刚收到、已唤醒、未被停止」状态。

        克隆出来的事件会带着原事件的 `_force_stopped` / `is_wake` / 结果对象；不清掉的话
        事件一进管线就被判定为已停止，插件 handler 根本不会收到（实测 `injected_seen` 从不出现）。
        """

        try:
            event._force_stopped = False
        except Exception:
            pass
        for attribute in ("is_wake", "is_at_or_wake_command"):
            try:
                setattr(event, attribute, True)
            except Exception:
                pass
        try:
            event._extras = {}
        except Exception:
            pass
        clear = getattr(event, "clear_result", None)
        if callable(clear):
            try:
                clear()
            except Exception:
                pass

    async def _inject_message_event(self, stream_id: str, text: str) -> tuple[bool, str]:
        """构造并提交一个合成事件；失败返回原因（不抛）。"""

        # 首选：复制**这条会话最近的真实事件**（与 AstrBot 内置 star 的 `copy.copy(event)` 同一套路），
        # 事件保留了平台绑定与会话上下文；再改写消息内容。
        cached = getattr(self, "_events", {}).get(stream_id)
        if cached is not None:
            try:
                import copy as _copy

                cloned = _copy.copy(cached)
                cloned.message_str = text
                cloned.raw_message = {"compat_injected": True}
                # 必须换新 message_id：克隆事件沿用原命令的消息 id，宿主侧可能按 id 去重/判重而直接丢弃
                unique_id = f"compat-inject-{int(time.time() * 1000)}"
                message_obj = getattr(cloned, "message_obj", None)
                if message_obj is not None:
                    message_obj.message = [_text_component(text)]
                    message_obj.message_str = text
                    message_obj.raw_message = {"compat_injected": True}
                    message_obj.message_id = unique_id
                try:
                    cloned.message_id = unique_id
                except Exception:
                    pass
                queue_getter = getattr(self.context, "get_event_queue", None)
                core_queue = queue_getter() if callable(queue_getter) else None
                if core_queue is None:
                    return False, "上下文缺少 get_event_queue，无法投递到核心事件总线"
                self._prepare_injected_event(cloned)
                # webchat：给注入事件准备一个 back queue 当回复接收端（否则回复被静默丢弃）
                manager = getattr(instance, "_webchat_queue_mgr", None)
                request_id = str(getattr(message_obj, "message_id", "") or "")
                if manager is not None and request_id and hasattr(manager, "get_or_create_back_queue"):
                    bridge = asyncio.create_task(self._bridge_injected_reply(manager, request_id, stream_id))
                    self._background_tasks.add(bridge)
                    bridge.add_done_callback(self._background_tasks.discard)
                delay = float(self.config.get("maisaka_append_inject_delay", 2) or 0)
                if delay > 0:
                    task = asyncio.create_task(self._deferred_put(core_queue, cloned, delay, stream_id))
                    self._background_tasks.add(task)
                    task.add_done_callback(self._background_tasks.discard)
                else:
                    core_queue.put_nowait(cloned)
                    self._write_compat_event(
                        {"event": "inject_queued", "stream_id": stream_id,
                         "source": "cloned_event", "event_type": type(cloned).__name__}
                    )
                return True, ""
            except Exception as exc:
                logger.warning("复制真实事件注入失败，回退到合成事件: %s", exc)

        try:
            from astrbot.core.platform.astrbot_message import AstrBotMessage, MessageMember, MessageType
        except Exception as exc:  # pragma: no cover - 依赖宿主版本
            return False, f"宿主缺少 AstrBotMessage: {type(exc).__name__}"

        from .streams import parse_umo

        parsed = parse_umo(stream_id)
        instance = None
        getter = getattr(self.context, "get_platform_inst", None)
        if callable(getter) and parsed is not None:
            instance = getter(parsed.platform)
        if instance is None:
            platforms = list(getattr(getattr(self.context, "platform_manager", None), "platform_insts", []) or [])
            if parsed is not None:
                instance = next(
                    (item for item in platforms if str(getattr(item.meta(), "id", "")) == parsed.platform), None
                )
            instance = instance or (platforms[0] if platforms else None)
        if instance is None:
            return False, "没有可用的平台实例"
        create_event = getattr(instance, "create_event", None)
        commit_event = getattr(instance, "commit_event", None)
        if not callable(create_event) or not callable(commit_event):
            return False, "平台实例不支持 create_event/commit_event"

        message = AstrBotMessage()
        message.type = MessageType.GROUP_MESSAGE if (parsed and parsed.is_group) else MessageType.FRIEND_MESSAGE
        message.self_id = str(getattr(instance.meta(), "id", "") or "compat")
        message.session_id = parsed.session_id if parsed else stream_id
        message.message_id = f"compat-inject-{int(time.time() * 1000)}"
        message.sender = MessageMember(user_id="compat", nickname="插件上下文")
        message.message = [_text_component(text)]
        message.message_str = text
        message.raw_message = {"compat_injected": True}
        try:
            event = create_event(message)
        except Exception as exc:
            return False, f"create_event 失败: {type(exc).__name__}: {exc}"
        try:
            event.unified_msg_origin = stream_id
        except Exception:
            pass
        # 关键：走 **核心事件总线**（`Context.get_event_queue()`），与 dashboard 聊天入口
        # `astrbot/main.py:114` 的 `context.get_event_queue().put_nowait(new_event)` 同一条路；
        # 平台的 `commit_event` 投的是平台自己的队列，webchat 侧没有消费者（实测注入后事件不被处理）。
        queue_getter = getattr(self.context, "get_event_queue", None)
        core_queue = queue_getter() if callable(queue_getter) else None
        if core_queue is not None:
            try:
                # webchat：合成事件的回复同样按 message_id 丢进 back queue，这里也建一个接收端
                manager = getattr(instance, "_webchat_queue_mgr", None)
                request_id = str(getattr(message, "message_id", "") or "")
                if manager is not None and request_id and hasattr(manager, "get_or_create_back_queue"):
                    bridge = asyncio.create_task(self._bridge_injected_reply(manager, request_id, stream_id))
                    self._background_tasks.add(bridge)
                    bridge.add_done_callback(self._background_tasks.discard)
                self._prepare_injected_event(event)
                core_queue.put_nowait(event)
                self._write_compat_event(
                    {"event": "inject_queued", "stream_id": stream_id,
                     "source": "synthetic_event", "event_type": type(event).__name__}
                )
                return True, ""
            except Exception as exc:
                return False, f"事件总线投递失败: {type(exc).__name__}: {exc}"
        try:
            commit_event(event)
        except Exception as exc:
            return False, f"commit_event 失败: {type(exc).__name__}: {exc}"
        return True, ""

    async def _host_maisaka_reply_generate(self, args: dict[str, Any]) -> dict[str, Any]:
        """用宿主 LLM + 当前人格生成文本；**丢失表达学习**，语气不保证与原 bot 一致。"""

        reference = str(args.get("reference") or "")
        if not reference.strip():
            return {"success": False, "error": "reference 必须是 1–500000 字的非空文本"}
        if len(reference) > 500000:
            return {"success": False, "error": "reference 长度超过 500000 字"}
        persona_prompt = ""
        manager = getattr(self.context, "persona_mgr", None)
        getter = getattr(manager, "get_default_persona_v3", None) or getattr(manager, "get_default_persona", None)
        if callable(getter):
            try:
                persona = getter()
                data = persona if isinstance(persona, dict) else getattr(persona, "__dict__", {})
                persona_prompt = str(data.get("prompt") or data.get("system_prompt") or "")
            except Exception as exc:
                logger.warning("读取人格失败: %s", exc)
        instruction = str(args.get("format_instruction") or "")
        prompt = reference if not (persona_prompt or instruction) else (
            f"{persona_prompt}\n\n{reference}\n\n{instruction}".strip()
        )
        try:
            from astrbot.core.provider.entities import ProviderType

            response = await self.context.llm_generate(chat_provider_id=str(args.get("model_name") or ""),
                                                       prompt=prompt,
                                                       provider_type=getattr(ProviderType, "TEXT", None))
        except Exception as exc:
            if isinstance(exc, TypeError):
                return {"success": False, "error": "llm_generate 签名不兼容，reply.generate 不可用"}
            return await self._reply_generate_via_host_llm(prompt)
        text = getattr(response, "completion_text", None) or str(response)
        sentences = [part for part in _split_sentences(text) if part]
        return {
            "success": True,
            "content": text,
            "reply": text,
            "segments": [{"type": "text", "text": part} for part in sentences],
            "note": "丢失表达学习：语气与用词不保证与原 bot 一致",
        }

    async def _reply_generate_via_host_llm(self, prompt: str) -> dict[str, Any]:
        result = await self.host_llm_generate(prompt=prompt, model_name="", temperature=None, max_tokens=None)
        if not result.get("success"):
            return {"success": False, "error": str(result.get("error") or "llm_generate 失败")}
        text = str(result.get("response") or result.get("content") or "")
        return {
            "success": True,
            "content": text,
            "reply": text,
            "segments": [{"type": "text", "text": part} for part in _split_sentences(text) if part],
            "note": "丢失表达学习：语气与用词不保证与原 bot 一致",
        }

    async def _host_maisaka_context_resolve_image(self, args: dict[str, Any]) -> dict[str, Any]:
        """从会话历史里取出第 index 张图片，返回 base64 + hash（按 hash 缓存）。"""

        import base64
        import hashlib

        stream_id = str(args.get("stream_id") or "").strip()
        source_id = str(args.get("source_id") or "").strip()
        index = args.get("index", 0)
        if not stream_id:
            return {"success": False, "error": "缺少必要参数 stream_id"}
        if not source_id:
            return {"success": False, "error": "缺少必要参数 source_id"}
        if not isinstance(index, int) or index < 0:
            return {"success": False, "error": "index 必须是非负整数"}

        images = await self._collect_history_images(stream_id)
        if not images:
            return {"success": False, "error": "该会话历史里没有可用图片"}
        if index >= len(images):
            return {"success": False, "error": f"index 越界：历史里只有 {len(images)} 张图片"}
        path = images[index]
        try:
            raw = await asyncio.to_thread(path.read_bytes)
        except Exception as exc:
            return {"success": False, "error": f"读取图片失败: {type(exc).__name__}: {exc}"}
        digest = hashlib.sha256(raw).hexdigest()
        cache = getattr(self, "_image_cache", None)
        if cache is None:
            cache = self._image_cache = {}
        encoded = cache.get(digest) or base64.b64encode(raw).decode("ascii")
        cache[digest] = encoded
        return {"success": True, "image": {"binary_data_base64": encoded, "binary_hash": digest}}

    async def _collect_history_images(self, stream_id: str) -> list[Any]:
        """从历史记录里挑出图片附件的本地路径（按时间升序）。"""

        from pathlib import Path

        manager = getattr(self.context, "message_history_manager", None)
        get = getattr(manager, "get", None)
        if not callable(get):
            return []
        from .streams import parse_umo

        parsed = parse_umo(stream_id)
        platform_id = parsed.platform if parsed else "webchat"
        user_id = parsed.user_id if parsed else stream_id
        try:
            records = await asyncio.to_thread(get, platform_id=platform_id, user_id=user_id)
        except Exception as exc:
            logger.warning("读取历史失败: %s", exc)
            return []
        root = getattr(self, "_astrbot_root", None)
        paths: list[Any] = []
        for record in records or []:
            content = getattr(record, "content", None)
            parts = (content or {}).get("message") if isinstance(content, dict) else None
            for part in parts or []:
                if not isinstance(part, dict) or str(part.get("type")) != "image":
                    continue
                absolute = part.get("path") or part.get("file")
                if absolute and Path(str(absolute)).is_file():
                    paths.append(Path(str(absolute)))
                    continue
                filename = str(part.get("filename") or "").strip()
                if filename and root is not None:
                    candidate = Path(root) / "data" / "temp" / filename
                    if candidate.is_file():
                        paths.append(candidate)
        return paths

    # ------------------------------------------------------------ B3 便宜项

    async def _host_send_message(self, args: dict[str, Any]) -> dict[str, Any]:
        """`send_message` 等价于 `send.hybrid`（MaiBot 里它就是「发一条消息链」）。"""

        stream_id = str(args.get("stream_id") or args.get("session_id") or "").strip()
        if not stream_id:
            return {"success": False, "error": "缺少必要参数 stream_id"}
        return await self._host_send_hybrid(stream_id, args)

    async def _host_send_command(self, args: dict[str, Any]) -> dict[str, Any]:
        """`send.command`：给文本加平台 wake_prefix 后发送（默认 `/`）。"""

        stream_id = str(args.get("stream_id") or "").strip()
        text = str(args.get("text") or args.get("command") or "")
        if not stream_id:
            return {"success": False, "error": "缺少必要参数 stream_id"}
        if not text.strip():
            return {"success": False, "error": "缺少必要参数 text"}
        prefix = str(args.get("prefix") or "/")
        if not text.startswith(prefix):
            text = f"{prefix}{text}"
        sent, error = await self._send_chain(stream_id, _text_chain(text), purpose="send_command")
        return {"success": sent, "error": error}

    async def _host_hook_before_send(self, args: dict[str, Any]) -> dict[str, Any]:
        """注册 `send_service.before_send` 钩子：**在每次发送前回调插件**。

        限制（明确写出来，不假装完整）：Uhook 可以读到链预览并返回 `{"segments": [...]}` 替换，
        但不能取消发送；超时 2s，异常只记日志不阻断发送。
        """

        plugin_id = str(args.get("_maibot_plugin_id") or "")
        handler_name = str(args.get("handler_name") or args.get("name") or "")
        if not handler_name:
            return {"success": False, "error": "缺少必要参数 handler_name"}
        hooks = getattr(self, "_send_hooks", None)
        if hooks is None:
            hooks = self._send_hooks = {}
        hooks.setdefault(plugin_id, set()).add(handler_name)
        self._write_compat_event({"event": "hook_registered", "plugin_id": plugin_id, "handler": handler_name})
        return {"success": True, "hooked": True, "note": "钩子在发送前回调，只支持替换消息段，不能取消发送"}

    async def _apply_send_hooks(self, stream_id: str, chain: Any) -> Any:
        """发送前依次调用已注册钩子；出错只记日志（不阻断发送）。"""

        hooks = getattr(self, "_send_hooks", None) or {}
        runtime = getattr(self, "_runtime", None)
        if not hooks or runtime is None:
            return chain
        for plugin_id, names in list(hooks.items()):
            for handler_name in list(names):
                payload = {
                    "stream_id": stream_id,
                    "segments": _chain_preview(chain),
                }
                try:
                    result = await asyncio.wait_for(
                        runtime.invoke_component("plugin.invoke_hook", plugin_id, handler_name, payload),
                        timeout=2.0,
                    )
                except Exception as exc:
                    self._write_compat_event(
                        {"event": "hook_error", "plugin_id": plugin_id, "handler": handler_name,
                         "reason": f"{type(exc).__name__}: {exc}"}
                    )
                    continue
                if isinstance(result, dict) and isinstance(result.get("result"), dict):
                    segments = result["result"].get("segments")
                    if isinstance(segments, list) and segments:
                        chain = _chain_from_segments(segments)
                        self._write_compat_event(
                            {"event": "hook_rewrote_chain", "plugin_id": plugin_id, "count": len(segments)}
                        )
        return chain

    async def _host_personality_get_current(self, args: dict[str, Any]) -> dict[str, Any]:
        """当前人格：来自 `persona_mgr`，缺字段留空。"""

        manager = getattr(self.context, "persona_mgr", None)
        persona = None
        for attribute in ("get_default_persona_v3", "get_default_persona"):
            getter = getattr(manager, attribute, None)
            if callable(getter):
                try:
                    persona = getter() if attribute.endswith("v3") else getter(None)
                except TypeError:
                    continue
                break
        if persona is None:
            return {"success": True, "personality": None, "note": "AstrBot 未配置人格"}
        data = persona if isinstance(persona, dict) else getattr(persona, "__dict__", {})
        return {
            "success": True,
            "personality": {
                "name": str(data.get("name") or ""),
                "prompt": str(data.get("prompt") or data.get("system_prompt") or ""),
                "begin_dialogs": data.get("begin_dialogs") or [],
                "mood_imitation": data.get("mood_imitation") or "",
            },
        }

    async def _host_person_get_id_by_name(self, args: dict[str, Any]) -> dict[str, Any]:
        """按昵称找用户号：需要平台成员表，webchat 明确报错。"""

        name = str(args.get("name") or "").strip()
        if not name:
            return {"success": False, "error": "缺少必要参数 name"}
        platform_id = str(args.get("platform_id") or "")
        instance = None
        getter = getattr(self.context, "get_platform_inst", None)
        if callable(getter) and platform_id:
            instance = getter(platform_id)
        bot = getattr(instance, "bot", None) if instance is not None else None
        call = getattr(bot, "call_action", None)
        if not callable(call):
            return {
                "success": False,
                "error": f"平台 {platform_id or '(未指定)'} 没有成员表（webchat 等无 Action 的平台不支持按昵称查人）",
            }
        group_id = str(args.get("group_id") or "").strip()
        try:
            if group_id:
                members = await call("get_group_member_list", group_id=group_id)
            else:
                members = await call("get_friend_list")
        except Exception as exc:
            return {"success": False, "error": f"查询成员失败: {type(exc).__name__}: {exc}"}
        matches = [
            member
            for member in (members or [])
            if str(member.get("card") or "") == name or str(member.get("nickname") or "") == name
        ]
        if not matches:
            return {"success": False, "error": f"未找到昵称为 {name} 的成员"}
        first = matches[0]
        return {
            "success": True,
            "person_id": str(first.get("user_id") or ""),
            "user_id": str(first.get("user_id") or ""),
            "ambiguous": len(matches) > 1,
            "matches": len(matches),
        }

    # ------------------------------------------------------------ B4 知识 + web

    async def _host_knowledge_search(self, args: dict[str, Any]) -> dict[str, Any]:
        """`knowledge.search`：走 AstrBot 的知识库管理器。

        MaiBot 的「记忆类型 / 时间范围」参数在 AstrBot 没有对应概念，**忽略并 warning**。
        """

        query = str(args.get("query") or args.get("keyword") or "").strip()
        if not query:
            return {"success": False, "error": "缺少必要参数 query"}
        ignored = [key for key in ("memory_types", "time_range", "start_time", "end_time") if key in args]
        if ignored:
            logger.warning("knowledge.search 忽略 AstrBot 无对应概念的参数: %s", ", ".join(ignored))
        manager = getattr(self.context, "kb_manager", None)
        if manager is None:
            return {"success": False, "error": "AstrBot 未注入 kb_manager，知识库不可用"}
        search = getattr(manager, "search", None) or getattr(manager, "retrieve", None)
        if not callable(search):
            return {"success": False, "error": "kb_manager 没有 search/retrieve 方法"}
        top_k = int(args.get("top_k") or args.get("limit") or 5)
        try:
            raw = await search(query, top_k=top_k)
        except TypeError:
            try:
                raw = await search(query)
            except Exception as exc:
                return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        results = []
        for item in raw or []:
            data = item if isinstance(item, dict) else getattr(item, "__dict__", {})
            results.append(
                {
                    "content": str(data.get("content") or data.get("text") or ""),
                    "score": data.get("score"),
                    "source": str(data.get("source") or data.get("doc_name") or ""),
                }
            )
        return {
            "success": True,
            "content": results,
            "results": results,
            "ignored_params": ignored,
            "note": "结果由 AstrBot 知识库给出，与 MaiBot 的记忆库语义形似但不等价",
        }

    @staticmethod
    def _ssrf_reason(url: str) -> str:
        """SSRF 防护：非 http(s)、私网/环回/链路本地地址一律拒绝。"""

        import ipaddress
        import socket
        from urllib.parse import urlparse

        parsed = urlparse(str(url or "").strip())
        if parsed.scheme not in {"http", "https"}:
            return f"只支持 http(s)，拒绝 {parsed.scheme or '空'} 协议"
        host = parsed.hostname
        if not host:
            return "URL 缺少主机名"
        if host.lower() in {"localhost", "localhost.localdomain"}:
            return "拒绝访问本机（localhost）"
        try:
            infos = socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80))
        except Exception as exc:
            return f"域名解析失败: {type(exc).__name__}"
        for info in infos:
            address = info[4][0]
            try:
                ip = ipaddress.ip_address(address)
            except ValueError:
                return f"无法解析地址 {address}"
            if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast:
                return f"拒绝访问内网地址 {address}"
        return ""

    async def _host_web_fetch(self, args: dict[str, Any]) -> dict[str, Any]:
        url = str(args.get("url") or "").strip()
        if not url:
            return {"success": False, "error": "缺少必要参数 url"}
        reason = self._ssrf_reason(url)
        if reason:
            return {"success": False, "error": f"SSRF 防护拒绝: {reason}"}
        timeout = float(args.get("timeout") or 15)
        limit = int(args.get("max_bytes") or 2 * 1024 * 1024)
        try:
            import httpx
        except ModuleNotFoundError:
            httpx = None
        try:
            if httpx is not None:
                async with httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
                    response = await client.get(url)
                    body = response.content
                    status = response.status_code
                    headers = dict(response.headers)
            else:
                import aiohttp

                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout)) as session:
                    async with session.get(url) as response:
                        body = await response.content.read(limit + 1)
                        status = response.status
                        headers = dict(response.headers)
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        truncated = len(body) > limit
        if truncated:
            body = body[:limit]
        text = body.decode("utf-8", errors="replace")
        payload = {
            "url": url,
            "status": status,
            "content": text,
            "truncated": truncated,
            "content_type": headers.get("content-type", ""),
        }
        return {"success": True, "result": payload, **payload}

    async def _host_web_search(self, args: dict[str, Any]) -> dict[str, Any]:
        """`web.search` 三级回退：①已装搜索插件 ②配置端点 ③明确报错。"""

        query = str(args.get("query") or args.get("keyword") or "").strip()
        if not query:
            return {"success": False, "error": "缺少必要参数 query"}
        # ① AstrBot 插件里带 web_search/search_web 能力的
        getter = getattr(self.context, "get_all_stars", None)
        stars = getter() if callable(getter) else []
        for star in stars or []:
            for attribute in ("web_search", "search_web"):
                call = getattr(star, attribute, None)
                if not callable(call):
                    continue
                try:
                    raw = await call(query)
                except Exception as exc:
                    logger.warning("插件 %s 的 %s 失败: %s", type(star).__name__, attribute, exc)
                    continue
                results = _normalize_search_results(raw)
                return {"success": True, "result": results, "results": results, "source": type(star).__name__}

        # ② 配置端点
        endpoint = str(self.config.get("web_search_endpoint", "") or "")
        api_key = str(self.config.get("web_search_api_key", "") or "")
        if endpoint:
            try:
                import httpx

                async with httpx.AsyncClient(timeout=15) as client:
                    response = await client.post(
                        endpoint,
                        json={"query": query},
                        headers={"Authorization": f"Bearer {api_key}"} if api_key else {},
                    )
                    response.raise_for_status()
                    return {"success": True, "results": _normalize_search_results(response.json()), "source": endpoint}
            except Exception as exc:
                return {"success": False, "error": f"web_search_endpoint 调用失败: {type(exc).__name__}: {exc}"}

        return {
            "success": False,
            "error": "没有可用的搜索后端：未安装带 web_search/search_web 的插件，也未配置 web_search_endpoint",
        }

    # ------------------------------------------------------------ B5 emoji（降级实现）

    def _emoji_dir(self):
        from pathlib import Path

        raw = str(self.config.get("emoji_dir", "") or "").strip()
        if not raw:
            return None
        path = Path(raw)
        return path if path.is_dir() else None

    def _emoji_files(self) -> list[Any]:
        directory = self._emoji_dir()
        if directory is None:
            return []
        suffixes = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
        return sorted(p for p in directory.iterdir() if p.suffix.lower() in suffixes)

    async def _host_emoji_get_all(self, args: dict[str, Any]) -> dict[str, Any]:
        # 降级实现：MaiBot 的表情库是「已收录 + 情绪标签」的资产库，AstrBot 没有等价物
        return {"success": True, "emojis": [], "note": "AstrBot 无表情资产库，emoji.* 为降级实现"}

    async def _host_emoji_get_count(self, args: dict[str, Any]) -> dict[str, Any]:
        return {"success": True, "count": 0}

    async def _host_emoji_get_random(self, args: dict[str, Any]) -> dict[str, Any]:
        import base64
        import random

        files = self._emoji_files()
        if not files:
            return {"success": True, "emojis": [], "note": "未配置 emoji_dir 或无图片文件"}
        picked = random.sample(files, min(int(args.get("count") or 1), len(files)))
        payload = [
            {"description": path.stem, "data": base64.b64encode(path.read_bytes()).decode()} for path in picked
        ]
        return {"success": True, "emojis": payload}

    async def _host_emoji_get_by_description(self, args: dict[str, Any]) -> dict[str, Any]:
        import base64

        keyword = str(args.get("description") or args.get("keyword") or "").strip().lower()
        if not keyword:
            return {"success": False, "error": "缺少必要参数 description"}
        matched = [path for path in self._emoji_files() if keyword in path.stem.lower()]
        if not matched:
            return {"success": True, "emojis": [], "note": f"emoji_dir 里没有文件名含「{keyword}」的图片"}
        payload = [
            {"description": path.stem, "data": base64.b64encode(path.read_bytes()).decode()}
            for path in matched[: int(args.get("limit") or 5)]
        ]
        return {"success": True, "emoji": payload[0] if payload else None, "emojis": payload}

    async def _host_emoji_get_emotions(self, args: dict[str, Any]) -> dict[str, Any]:
        return {"success": True, "emotions": [], "note": "降级实现无情绪分类"}

    async def _host_emoji_get_info(self, args: dict[str, Any]) -> dict[str, Any]:
        return {"success": True, "info": None, "emoji": None, "note": "降级实现无表情元数据"}

    # ------------------------------------------------------------ A 档补齐（T20）

    def _plugins_dir(self):
        from pathlib import Path

        base = getattr(self, "_instance_dir", None)
        if base is None:
            return None
        # maibot_instance/ 与 maibot_plugins/ 同级
        candidate = Path(base).parent / "maibot_plugins"
        return candidate if candidate.is_dir() else None

    def _read_plugin_config(self, plugin_name: str) -> dict[str, Any] | None:
        plugins_dir = self._plugins_dir()
        if not plugins_dir or not plugin_name:
            return None
        plugin_dir = plugins_dir / plugin_name
        if not plugin_name or not plugin_dir.is_dir():
            return None
        config_path = plugin_dir / "config.toml"
        if not config_path.is_file():
            return {}
        try:
            import tomllib
        except ModuleNotFoundError:  # pragma: no cover - 3.11+ 才有
            return None
        try:
            with config_path.open("rb") as handle:
                return tomllib.load(handle)
        except Exception as exc:
            logger.warning("读取 %s 的 config.toml 失败: %s", plugin_name, exc)
            return None

    async def _host_config_get_plugin(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_name = str(args.get("plugin_name") or args.get("_maibot_plugin_id") or "")
        key = str(args.get("key") or "").strip()
        default = args.get("default")
        config = self._read_plugin_config(plugin_name)
        if config is None:
            return {"success": False, "value": default, "error": f"未找到插件 {plugin_name} 的配置"}
        if key:
            value: Any = config
            for part in key.split("."):
                if not isinstance(value, dict) or part not in value:
                    value = default
                    break
                value = value[part]
            return {"success": True, "value": value}
        return {"success": True, "value": config}

    async def _host_config_get_all(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_name = str(args.get("plugin_name") or args.get("_maibot_plugin_id") or "")
        config = self._read_plugin_config(plugin_name)
        if config is None:
            return {"success": False, "value": {}, "error": f"未找到插件 {plugin_name} 的配置"}
        return {"success": True, "value": config}

    def _platform_actions(self, platform_id: str = "") -> list[dict[str, Any]]:
        """枚举平台可调用的 Action。

        AstrBot 没有统一的 Action 注册表：aiocqhttp 适配器的 api 集合挂在 `instance.bot.api` 上，
        其它适配器（webchat 等）没有可枚举的 Action。拿不到就返回空列表，**不编造**。
        """

        instances = list(getattr(self.context.platform_manager, "platform_insts", []))
        entries: list[dict[str, Any]] = []
        for instance in instances:
            meta = instance.meta() if hasattr(instance, "meta") else None
            pid = str(getattr(meta, "id", "") or "")
            if platform_id and pid != platform_id:
                continue
            api_map = getattr(getattr(instance, "bot", None), "api", None)
            names = sorted(api_map.keys()) if hasattr(api_map, "keys") else []
            for name in names:
                entries.append({"plugin_id": pid, "name": name, "version": "", "description": ""})
        return entries

    async def _host_api_list(self, args: dict[str, Any]) -> dict[str, Any]:
        platform_id = str(args.get("plugin_id") or args.get("platform_id") or "")
        wanted = str(args.get("api_name") or args.get("name") or "")
        entries = self._platform_actions(platform_id)
        if wanted:
            entries = [entry for entry in entries if entry["name"] == wanted]
        entries.sort(key=lambda item: (item["plugin_id"], item["name"]))
        return {"success": True, "apis": entries}

    async def _host_api_get(self, args: dict[str, Any]) -> dict[str, Any]:
        api_name = str(args.get("api_name") or "").strip()
        if not api_name:
            return {"success": False, "error": "缺少必要参数 api_name"}
        platform_id = str(args.get("plugin_id") or args.get("platform_id") or "")
        entries = self._platform_actions(platform_id)
        for entry in entries:
            if entry["name"] == api_name:
                return {"success": True, "api": entry}
        return {"success": True, "api": None}

    def _registration(self, plugin_id: str):
        runtime = getattr(self, "_runtime", None)
        if runtime is None:
            return None
        return getattr(runtime, "registrations", {}).get(plugin_id)

    async def _host_component_enable(self, args: dict[str, Any]) -> dict[str, Any]:
        name = str(args.get("name") or "").strip()
        component_type = str(args.get("component_type") or "").strip()
        scope = str(args.get("scope") or "global")
        stream_id = str(args.get("stream_id") or "")
        if not name or not component_type:
            return {"success": False, "error": "缺少必要参数 name 或 component_type"}
        if scope != "global" or stream_id:
            return {"success": False, "error": "当前仅支持全局组件启用，不支持 scope/stream_id 定位"}

        runtime = getattr(self, "_runtime", None)
        for plugin_id, registration in getattr(runtime, "registrations", {}).items():
            for component in registration.components:
                if component.name != name:
                    continue
                if str(component.component_type).upper() != component_type.upper():
                    continue
                component.metadata["enabled"] = True
                self._write_compat_event(
                    {"event": "component_enabled", "plugin_id": plugin_id, "name": name, "type": component_type}
                )
                return {"success": True}
        return {"success": False, "error": f"未找到组件: {name} ({component_type})"}

    async def _host_component_get_plugin_info(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_name = str(args.get("plugin_name") or args.get("_maibot_plugin_id") or "")
        registration = self._registration(plugin_name)
        if registration is None:
            return {"success": False, "error": f"未找到插件: {plugin_name}"}
        meta = dict(getattr(registration, "metadata", {}) or {})
        return {
            "success": True,
            "plugin": {
                "name": plugin_name,
                "version": str(meta.get("version") or ""),
                "description": str(meta.get("description") or ""),
                "author": str(meta.get("author") or ""),
                "enabled": True,
                "default_config": meta.get("default_config") or {},
                "config_schema": meta.get("config_schema") or {},
            },
        }

    async def _host_component_get_status(self, args: dict[str, Any]) -> dict[str, Any]:
        plugin_name = str(args.get("plugin_name") or args.get("_maibot_plugin_id") or "")
        registration = self._registration(plugin_name)
        if registration is None:
            return {"success": False, "error": f"未找到插件: {plugin_name}"}
        components = [
            {
                "type": str(component.component_type),
                "name": component.name,
                "enabled": bool(component.metadata.get("enabled", True)),
            }
            for component in registration.components
        ]
        counts: dict[str, int] = {}
        for item in components:
            counts[item["type"]] = counts.get(item["type"], 0) + 1
        return {"success": True, "plugin_id": plugin_name, "components": components, "counts": counts}

    async def _host_llm_generate_with_tools(self, args: dict[str, Any]) -> dict[str, Any]:
        """接 `Context.tool_loop_agent`：按签名过滤 kwargs，不猜参数名。"""

        prompt = str(args.get("prompt") or "")
        tools = args.get("tools") or []
        agent = getattr(self.context, "tool_loop_agent", None)
        if not callable(agent):
            return {"success": False, "error": "AstrBot 未提供 tool_loop_agent，llm.generate_with_tools 不可用"}
        if not prompt:
            return {"success": False, "error": "缺少必要参数 prompt"}

        import inspect

        signature = inspect.signature(agent)
        candidates = {
            "chat_provider_id": args.get("model_name") or args.get("provider_id"),
            "prompt": prompt,
            "contexts": args.get("contexts"),
            "tools": tools,
            "system_prompt": args.get("system_prompt"),
        }
        kwargs = {
            key: value
            for key, value in candidates.items()
            if key in signature.parameters and value not in (None, [], "")
        }
        missing = [
            key
            for key, parameter in signature.parameters.items()
            if parameter.default is inspect.Parameter.empty
            and parameter.kind
            in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
            and key not in kwargs
        ]
        if missing:
            return {"success": False, "error": f"tool_loop_agent 缺少必填参数: {', '.join(missing)}"}
        try:
            response = await agent(**kwargs)
        except Exception as exc:
            self._write_compat_event({"event": "llm_tools_error", "error": f"{type(exc).__name__}: {exc}"})
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        text = getattr(response, "completion_text", None) or str(response)
        return {"success": True, "response": text, "content": text, "tool_calls": []}

    # ------------------------------------------------------------ send.custom

    @staticmethod
    def _media_result(return_details: bool, *, sent: bool = False, error: str = "") -> dict[str, Any]:
        result: dict[str, Any] = {"success": sent}
        if return_details:
            result.update({"sent": sent, "message_id": None})
        if error:
            result["error"] = error
        return result

    async def _host_send_custom(self, stream_id: str, args: dict[str, Any]) -> dict[str, Any]:
        """`send.custom`：把自定义消息段映射成 AstrBot 组件后**整条**发送。

        支持两种入参形态：
        - `content` 是列表：逐段映射（段内 `type` 优先，其次用顶层 `message_type`）
        - `content` 是标量/字典：按 MaiBot `_build_message_sequence_from_custom_message` 的语义，
          由 `message_type`（或 `custom_type`）决定类型

        只支持 text / image / face / at / record；**未知类型整条失败**，绝不发一半、也不降级成纯文本。
        """

        return_details = bool(args.get("return_details", False))
        if not stream_id:
            return self._media_result(return_details, error="缺少必要参数 stream_id")

        message_type = str(args.get("message_type") or args.get("custom_type") or "").strip()
        content = args.get("content")
        if content is None:
            content = args.get("data", "")
        if not message_type and not isinstance(content, (list, dict)):
            return self._media_result(return_details, error="缺少必要参数 message_type 或 stream_id")

        raw_segments = content if isinstance(content, list) else [content]
        if not raw_segments:
            return self._media_result(return_details, error="send.custom 消息段为空")
        components: list[Any] = []
        for index, segment in enumerate(raw_segments):
            kind = message_type
            value: Any = segment
            if isinstance(segment, dict):
                kind = str(segment.get("type") or segment.get("message_type") or message_type).strip()
                value = segment.get("data", segment.get("content", segment.get("text", "")))
            try:
                components.append(await self._custom_segment_to_component(str(kind or "").strip().lower(), value))
            except CustomSegmentError as exc:
                return self._media_result(return_details, error=f"send.custom 不支持的消息段类型: {exc.kind}")
            except Exception as exc:
                logger.warning("send.custom 第 %s 段转换失败: %s", index, exc)
                return self._media_result(return_details, error=f"{type(exc).__name__}: {exc}")

        sent, error = await self._send_chain(stream_id, _text_components_chain(components))
        return self._media_result(return_details, sent=sent, error=error)

    async def _custom_segment_to_component(self, kind: str, value: Any) -> Any:
        """单个自定义段 → AstrBot 组件；不支持的类型抛 `CustomSegmentError`。"""

        import astrbot.api.message_components as Comp

        if kind == "text":
            return Comp.Plain(text=str(value))
        if kind in {"image", "emoji"}:
            if not str(value or ""):
                raise CustomSegmentError(kind)
            path = await asyncio.to_thread(write_base64_temp, str(value), "send.image")
            return Comp.Image.fromFileSystem(str(path))
        if kind == "face":
            try:
                return Comp.Face(id=int(str(value).strip()))
            except (TypeError, ValueError) as exc:
                raise CustomSegmentError(kind) from exc
        if kind == "at":
            target = str(value or "").strip()
            if not target:
                raise CustomSegmentError(kind)
            return Comp.At(qq=target)
        if kind == "record":
            if not str(value or ""):
                raise CustomSegmentError(kind)
            path = await asyncio.to_thread(write_base64_temp, str(value), "send.record")
            return Comp.Record(file=str(path))
        raise CustomSegmentError(kind or "<empty>")

    # ------------------------------------------------------------ api.call

    async def _host_api_call(self, args: dict[str, Any]) -> dict[str, Any]:
        api_name = str(args.get("api_name") or "").strip()
        if api_name:
            return await self._host_call_plugin_api(api_name, args)

        action = str(args.get("action") or "").strip()
        platform_id = str(args.get("platform_id") or args.get("platform") or args.get("adapter") or "").strip()
        if not action:
            return {"success": False, "error": "缺少必要参数 action（或 api_name）"}
        platforms = list(getattr(self.context.platform_manager, "platform_insts", []))
        instance = None
        if platform_id:
            getter = getattr(self.context, "get_platform_inst", None)
            instance = getter(platform_id) if callable(getter) else None
            if instance is None:
                instance = next(
                    (item for item in platforms if str(getattr(item.meta(), "id", "")) == platform_id), None
                )
        elif platforms:
            instance = platforms[0]
        if instance is None:
            return {"success": False, "error": f"找不到平台实例 {platform_id or '<任意>'}"}

        params = args.get("params")
        params = dict(params) if isinstance(params, dict) else {}
        try:
            result = await instance.call_action(action, **params)
        except Exception as exc:
            logger.warning("api.call 平台 Action %s 失败: %s", action, exc)
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": True, "result": result}

    async def _host_call_plugin_api(self, api_name: str, args: dict[str, Any]) -> dict[str, Any]:
        """`api_name` 形态：调用另一个 MaiBot 插件注册的 API 组件（走既有 invoke_api 通道）。"""

        runtime = getattr(self, "_runtime", None)
        if runtime is None:
            return {"success": False, "error": "兼容层运行时未就绪"}
        version = str(args.get("version") or "").strip()
        api_args = args.get("args") if isinstance(args.get("args"), dict) else {}
        target = None
        for plugin_id, registration in runtime.registrations.items():
            for component in registration.components:
                if component.component_type.upper() != "API" or component.name != api_name:
                    continue
                declared_version = str(component.metadata.get("version") or "1")
                if version and declared_version != version:
                    continue
                target = (plugin_id, component)
                break
            if target is not None:
                break
        if target is None:
            return {"success": False, "error": f"未找到插件 API: {api_name}"}
        plugin_id, component = target
        handler_name = str(component.metadata.get("handler_name") or component.name)
        try:
            payload = await runtime.invoke_component(
                "plugin.invoke_api", plugin_id, handler_name, api_args
            )
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        if not payload.get("success"):
            return {"success": False, "error": str(payload.get("result"))}
        return {"success": True, "result": payload.get("result")}

    # ------------------------------------------------------------ message.*

    async def _host_message_by_id(self, args: dict[str, Any]) -> dict[str, Any]:
        raw_id = args.get("message_id") or args.get("msg_id")
        if raw_id in (None, ""):
            return {"success": False, "error": "缺少必要参数 message_id"}
        try:
            message_id = int(str(raw_id))
        except (TypeError, ValueError):
            return {"success": False, "error": f"message_id 必须是整数: {raw_id!r}"}

        db = None
        getter = getattr(self.context, "get_db", None)
        if callable(getter):
            db = getter()
        query = getattr(db, "get_platform_message_history_by_id", None)
        if not callable(query):
            return {"success": False, "error": "AstrBot 未提供按 ID 查询消息历史的接口"}
        try:
            record = await query(message_id)
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        if record is None:
            return {"success": False, "error": f"message not found: {message_id}"}
        return {"success": True, "message": _serialize_history(record)}

    async def _host_message_by_time(self, args: dict[str, Any]) -> dict[str, Any]:
        """按时间范围查：在 `message_history_manager.get` 的结果上做内存过滤。"""

        stream_id = str(args.get("chat_id") or args.get("stream_id") or args.get("session_id") or "")
        start = _as_float(args.get("start_time"), 0.0)
        end = _as_float(args.get("end_time"), time.time())
        limit = int(_as_float(args.get("limit"), 0)) or 0
        manager = getattr(self.context, "message_history_manager", None)
        if manager is None or not hasattr(manager, "get"):
            return {"success": False, "error": "AstrBot 未提供消息历史管理器"}
        try:
            if stream_id:
                records = await asyncio.to_thread(manager.get, platform_id="webchat", user_id=stream_id)
            else:
                records = await asyncio.to_thread(manager.get)
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}

        messages = [
            _serialize_history(record)
            for record in list(records or [])
            if start <= _as_float(getattr(record, "created_at", None), 0.0) <= end
        ]
        if limit > 0:
            messages = messages[-limit:]
        return {"success": True, "messages": messages}

    # ------------------------------------------------------------ maisaka.proactive.trigger

    async def _host_proactive_trigger(self, args: dict[str, Any]) -> dict[str, Any]:
        stream_id = str(args.get("stream_id") or args.get("chat_id") or args.get("session_id") or "").strip()
        text = str(args.get("text") or args.get("intent") or args.get("prompt") or "").strip()
        if not stream_id:
            return {"success": False, "error": "缺少必要参数 stream_id"}
        if not text:
            return {"success": False, "error": "缺少必要参数 intent/text"}

        delay = _as_float(args.get("delay_seconds"), 0.0)
        if delay > 0:
            try:
                task = asyncio.create_task(self._delayed_send(stream_id, text, delay))
            except Exception as exc:
                self._write_delay_log({"event": "submit_failed", "stream_id": stream_id, "error": str(exc)})
                return {"success": False, "error": f"调度失败: {type(exc).__name__}: {exc}"}
            # 强引用 + 元数据，避免任务被 GC；完成后由回调清理
            self._delayed_tasks[task] = {"stream_id": stream_id, "text": text, "delay": delay}
            task.add_done_callback(self._on_delayed_done)
            self._write_delay_log(
                {"event": "scheduled", "stream_id": stream_id, "delay_seconds": delay, "text": text[:120]}
            )
            return {"success": True, "scheduled": True, "delay_seconds": delay}

        sent, error = await self._send_chain(stream_id, _text_chain(text))
        return {"success": sent, "error": error} if not sent else {"success": True}

    def _on_delayed_done(self, task: "asyncio.Task[None]") -> None:
        """任务结束（成功/异常/取消）时清理强引用并回收异常，避免未处理 Task 警告。"""

        self._delayed_tasks.pop(task, None)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self._write_delay_log({"event": "task_exception", "error": f"{type(exc).__name__}: {exc}"})

    async def _delayed_send(self, stream_id: str, text: str, delay: float) -> None:
        """延迟发送：**不碰 event 缓存**。

        AstrBot 的 webchat 事件在请求结束后回执队列已关闭，`event.send()` 会「成功返回但消息丢失」，
        这就是 T14 里发生的假成功。主动消息必须走 `Context.send_message(umo, chain)`。
        """

        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            self._write_delay_log({"event": "cancelled", "stream_id": stream_id, "delay_seconds": delay})
            raise

        ok, reason = await self._send_chain(stream_id, _text_chain(text), purpose="delayed_proactive")
        self._write_delay_log(
            {
                "event": "sent" if ok else "send_failed",
                "stream_id": stream_id,
                "ok": ok,
                "reason": reason,
            }
        )

    # ------------------------------------------------------------ 发送与事件日志

    _WEBCHAT_COMPONENT_TYPES = {
        "Plain",
        "Image",
        "Record",
        "File",
        "Video",
        "Json",
        "ActionRow",
    }

    async def _send_chain(self, stream_id: str, chain: Any, *, purpose: str = "send") -> tuple[bool, str]:
        """发送一条消息链，**只在确认排入发送链路时**返回 True。

        为什么不再用缓存 event：`AstrMessageEvent.send()` 没有可靠返回值（webchat 上失败也不抛），
        旧实现据此判成功 → forward 之类的失败被静默吞掉（T15/T17 的同一类缺陷）。
        现在统一走 `Context.send_message(umo, chain)`，它返回 bool，可作为落地信号。
        """

        chain_types = [type(component).__name__ for component in getattr(chain, "chain", [])]
        target, resolve_error = self._resolve_stream_target(stream_id)
        self._write_compat_event(
            {
                "event": "send_attempt",
                "build": COMPAT_BUILD_STAMP,
                "purpose": purpose,
                "stream_id": stream_id,
                "resolved_umo": target,
                "chain_types": chain_types,
            }
        )
        if resolve_error:
            self._write_compat_event(
                {"event": "send_failed", "purpose": purpose, "stream_id": stream_id, "reason": resolve_error}
            )
            return False, resolve_error
        stream_id = target

        unsupported = self._unsupported_on_platform(stream_id, chain)
        if unsupported:
            self._write_compat_event(
                {
                    "event": "send_unsupported",
                    "purpose": purpose,
                    "stream_id": stream_id,
                    "chain_types": chain_types,
                    "reason": unsupported,
                }
            )
            return False, unsupported

        plugin_id = str(getattr(self, "_active_plugin_id", "") or "")
        allowed, throttle_reason = self._frequency_allows(plugin_id, stream_id)
        if not allowed:
            self._write_compat_event(
                {"event": "throttled", "purpose": purpose, "plugin_id": plugin_id,
                 "stream_id": stream_id, "reason": throttle_reason}
            )
            return False, throttle_reason
        try:
            chain = await self._apply_send_hooks(stream_id, chain)
            ok = await self.context.send_message(stream_id, chain)
        except Exception as exc:
            reason = f"{type(exc).__name__}: {exc}"
            self._write_compat_event(
                {"event": "send_error", "purpose": purpose, "stream_id": stream_id, "reason": reason}
            )
            return False, reason

        if not ok:
            reason = f"send_message 返回 False：找不到会话 {stream_id} 对应的平台"
            self._write_compat_event(
                {"event": "send_failed", "purpose": purpose, "stream_id": stream_id, "reason": reason}
            )
            return False, reason

        self._sent_streams.add(stream_id)
        self._record_stat(plugin_id, "message", {"purpose": purpose, "stream_id": stream_id})
        self._write_compat_event(
            {"event": "send_ok", "purpose": purpose, "stream_id": stream_id, "path": "session"}
        )
        return True, ""

    def _unsupported_on_platform(self, stream_id: str, chain: Any) -> str:
        """返回「该平台不支持这些组件」的说明；支持或平台未知时返回空串。

        依据：AstrBot webchat 的序列化器（`message_parts_helper.message_chain_to_storage_message_parts`）
        只处理 Plain/Json/ActionRow/File/Image/Record/Video，**没有 Nodes / Face / At 分支**，
        这类组件会被静默丢弃——所以宁可在这里明确拒绝，也不要假装发出。
        """

        platform = str(stream_id or "").split(":", 1)[0].strip().lower()
        if platform != "webchat":
            return ""
        bad = [
            type(component).__name__
            for component in getattr(chain, "chain", [])
            if type(component).__name__ not in self._WEBCHAT_COMPONENT_TYPES
        ]
        if not bad:
            return ""
        return (
            f"webchat 平台不支持 {'/'.join(bad)} 组件（AstrBot webchat 序列化器只支持 "
            "Plain/Image/Record/File/Video/Json/ActionRow），已拒绝发送以免静默丢失"
        )

    def _compat_log_path(self):
        from pathlib import Path

        base = getattr(self, "_instance_dir", None)
        if base is None:
            base = Path.home() / ".astrbot_maibot_compat"
        path = Path(base) / "logs" / "compat_events.log"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def _write_compat_event(self, payload: dict[str, Any]) -> None:
        """统一事件日志（JSONL）：发送、延迟任务、能力异常都写这里，一行一个事件。"""

        import json
        import time

        record = {"ts": time.strftime("%Y-%m-%d %H:%M:%S"), "ts_epoch": round(time.time(), 3), **payload}
        try:
            with self._compat_log_path().open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        except Exception as exc:
            logger.warning("写 compat_events.log 失败: %s", exc)
        logger.info("compat-event %s", json.dumps(record, ensure_ascii=False))

    def _delay_log_path(self):
        from pathlib import Path

        base = getattr(self, "_instance_dir", None)
        if base is None:
            base = Path.home() / ".astrbot_maibot_compat"
        path = Path(base) / "logs" / "delayed_send.log"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def _write_delay_log(self, payload: dict[str, Any]) -> None:
        """延迟任务事件：统一写 `compat_events.log`（`source=delayed`），保留旧入口名。"""

        self._write_compat_event({"source": "delayed", **payload})

    # ------------------------------------------------------------ render.html2png

    async def _host_render_html2png(self, args: dict[str, Any]) -> dict[str, Any]:
        html = str(args.get("html") or args.get("text") or "")
        if not html.strip():
            return {"success": False, "error": "缺少必要参数 html/text"}
        renderer = getattr(self.context, "html_renderer", None)
        if renderer is None or not hasattr(renderer, "render_t2i"):
            return {"success": False, "error": "AstrBot 未注入 html_renderer，暂不能渲染图片"}
        return_url = bool(args.get("return_url", False))
        try:
            result = await renderer.render_t2i(html, return_url=return_url)
        except Exception as exc:
            logger.warning("render.html2png 失败: %s", exc)
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        return {"success": True, "result": result}

    # ------------------------------------------------------------ tool.register / get_definitions

    async def _host_tool_definitions(self, args: dict[str, Any]) -> dict[str, Any]:
        manager_getter = getattr(self.context, "get_llm_tool_manager", None)
        manager = manager_getter() if callable(manager_getter) else None
        tools = []
        for tool in list(getattr(manager, "func_list", []) or []):
            tools.append(
                {
                    "name": getattr(tool, "name", ""),
                    "definition": {
                        "name": getattr(tool, "name", ""),
                        "description": getattr(tool, "description", ""),
                        "parameters": getattr(tool, "parameters", {}) or {},
                    },
                }
            )
        return {"success": True, "tools": tools}

    async def _host_tool_register(self, args: dict[str, Any]) -> dict[str, Any]:
        name = str(args.get("name") or "").strip()
        if not name:
            return {"success": False, "error": "缺少必要参数 name"}
        plugin_id = str(args.get("_plugin_id") or "")
        register = getattr(self.context, "register_llm_tool", None)
        if not callable(register):
            return {"success": False, "error": "AstrBot 未提供 register_llm_tool"}

        description = str(args.get("description") or name)
        parameters = args.get("parameters") if isinstance(args.get("parameters"), dict) else {}

        async def _handler(**kwargs: Any) -> str:
            runtime = getattr(self, "_runtime", None)
            if runtime is None:
                return "兼容层运行时未就绪"
            payload = await runtime.invoke_component("plugin.invoke_tool", plugin_id, name, kwargs)
            return str(payload.get("result") if payload.get("success") else payload.get("result") or "")

        try:
            # AstrBot 4.29 的签名是 register_llm_tool(name, func_args, desc, func_obj)，
            # func_args 是 [{type,name,description}] 列表而不是 JSON Schema
            register(name, _schema_to_func_args(parameters), description, _handler)
        except Exception as exc:
            return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
        self._registered_tools.setdefault(plugin_id, set()).add(name)
        return {"success": True}

    def unregister_tools(self) -> None:
        """卸载时注销本插件注册过的工具，避免热重载重复注册。"""

        unregister = getattr(self.context, "unregister_llm_tool", None)
        for names in list(getattr(self, "_registered_tools", {}).values()):
            for name in names:
                try:
                    if callable(unregister):
                        unregister(name)
                except Exception as exc:
                    logger.warning("注销工具 %s 失败: %s", name, exc)
        self._registered_tools.clear()


# ---------------------------------------------------------------- 工具函数


def _schema_to_func_args(parameters: dict[str, Any]) -> list[dict[str, Any]]:
    """把 JSON Schema 的 properties 转成 AstrBot 的 func_args 列表。"""

    properties = parameters.get("properties") if isinstance(parameters, dict) else None
    if not isinstance(properties, dict):
        return []
    result = []
    for arg_name, spec in properties.items():
        spec = spec if isinstance(spec, dict) else {}
        result.append(
            {
                "type": str(spec.get("type") or "string"),
                "name": str(arg_name),
                "description": str(spec.get("description") or ""),
            }
        )
    return result


def strip_stats_prefix(text: str) -> str:
    """去掉回复流里夹带的统计 JSON（形如 ``{"token_usage": {...}}`` 前缀）。

    AstrBot 的 webchat 流里会有一帧 `plain` 携带 token 统计；直接拼进回复会让插件拿到 JSON 垃圾。
    """

    value = str(text or "")
    if not value.startswith("{"):
        return value
    depth = 0
    in_string = False
    escape = False
    for index, char in enumerate(value):
        if in_string:
            if escape:
                escape = False
            elif char == "\\":
                escape = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                candidate = value[: index + 1]
                if '"token_usage"' in candidate or '"current_context_tokens"' in candidate:
                    return value[index + 1 :].lstrip()
                return value
    return value


def _text_component(text: str) -> Any:
    import astrbot.api.message_components as Comp

    return Comp.Plain(text=text)


def _split_sentences(text: str) -> list[str]:
    """按中英文句末标点切句（保留标点），与 on_decorating_result 的分段思路一致。"""

    import re

    parts = re.split(r"(?<=[。！？!?；;\n])", str(text or ""))
    return [part.strip() for part in parts if part and part.strip()]


def _chain_preview(chain: Any) -> list[dict[str, Any]]:
    """发送链预览（供 hook 读取）：只给类型与文本，不带二进制。"""

    preview: list[dict[str, Any]] = []
    for component in getattr(chain, "chain", []):
        item = {"type": type(component).__name__}
        text = getattr(component, "text", None)
        if text:
            item["text"] = str(text)
        preview.append(item)
    return preview


def _chain_from_segments(segments: list[Any]) -> Any:
    """hook 返回的 segments → MessageChain（只支持 text/image 两种，其它忽略并记日志）。"""

    import astrbot.api.message_components as Comp
    from astrbot.api.event import MessageChain

    components: list[Any] = []
    for segment in segments:
        if not isinstance(segment, dict):
            continue
        kind = str(segment.get("type") or "").lower()
        if kind == "text":
            components.append(Comp.Plain(text=str(segment.get("text") or segment.get("data") or "")))
        elif kind == "image":
            data = str(segment.get("data") or segment.get("content") or "")
            if data:
                components.append(Comp.Image.fromFileSystem(str(write_base64_temp(data, "send.image"))))
        else:
            logger.warning("hook 返回了不支持替换的段类型: %s（已忽略）", kind)
    return MessageChain(components)


def _normalize_search_results(raw: Any) -> list[dict[str, Any]]:
    """把各种搜索后端的返回归一成 [{title,url,snippet}]。"""

    items = raw
    if isinstance(raw, dict):
        items = raw.get("results") or raw.get("data") or raw.get("items") or []
    results: list[dict[str, Any]] = []
    for item in items if isinstance(items, list) else []:
        if isinstance(item, str):
            results.append({"title": item, "url": "", "snippet": ""})
            continue
        if not isinstance(item, dict):
            continue
        results.append(
            {
                "title": str(item.get("title") or item.get("name") or ""),
                "url": str(item.get("url") or item.get("link") or ""),
                "snippet": str(item.get("snippet") or item.get("description") or item.get("content") or ""),
            }
        )
    return results


def _as_float(value: Any, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _parse_timestamp(value: Any) -> float:
    """DB 里的 `created_at` 可能是字符串（`2026-12-01 11:01:55.926576`）或数字。"""

    if isinstance(value, (int, float)):
        return float(value)
    text = str(value or "").strip()
    if not text:
        return 0.0
    try:
        return float(text)
    except ValueError:
        pass
    import datetime

    try:
        return datetime.datetime.fromisoformat(text.replace(" ", "T")).timestamp()
    except ValueError:
        return 0.0


def _text_chain(text: str):
    import astrbot.api.message_components as Comp
    from astrbot.api.event import MessageChain

    return MessageChain([Comp.Plain(text=text)])


def _serialize_history(record: Any) -> dict[str, Any]:
    """把 AstrBot 的历史记录转成 MaiBot 那套消息 dict 字段。"""

    if record is None:
        return {}
    content = getattr(record, "content", None)
    text = ""
    if isinstance(content, dict):
        parts = content.get("message") or content.get("parts") or []
        text = "".join(
            str(part.get("text") or "")
            for part in parts
            if isinstance(part, dict) and str(part.get("type") or "") in {"plain", "text"}
        )
    return {
        "message_id": str(getattr(record, "id", "") or ""),
        "timestamp": _parse_timestamp(getattr(record, "created_at", 0)),
        "sender_id": str(getattr(record, "sender_id", "") or ""),
        "sender_name": str(getattr(record, "sender_name", "") or ""),
        "text": text or str(getattr(record, "text", "") or ""),
    }


__all__ = ["ExtraCapabilityMixin", "inspect"]
