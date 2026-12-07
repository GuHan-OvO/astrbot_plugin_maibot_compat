"""MaiBot `stream_id` ↔ AstrBot `umo` 的注册表。

背景（B0 实测，见 `docs/B档转述方案.md` §3.1）：MaiBot 的 `stream_id` 就是
`session_id = md5("_".join([platform, *route, id...]))`（私聊末尾再加 `"private"`），
**md5 不可反解**。因此：

- `umo → stream_id`：按同一公式确定性计算（`stream_id_for_umo`）；
- `stream_id → umo`：只能靠索引（`resolve`），查不到就返回 `None`（调用方必须明确报错，
  不允许猜）。

本模块**不做任何网络请求、不碰数据库**：索引由宿主喂进来（在线平台实例 + 历史表 distinct），
缓存 60 秒，`open_session` 或收到新消息时由宿主调用 `invalidate()`。
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass, field
from typing import Any, Iterable

# AstrBot 平台名 → MaiBot 平台名（MaiBot 默认 `qq`）
PLATFORM_TO_MAIBOT: dict[str, str] = {
    "aiocqhttp": "qq",
    "napcat": "qq",
    "onebot": "qq",
    "onebot_v11": "qq",
    "qq": "qq",
    "webchat": "webchat",
    "telegram": "telegram",
    "discord": "discord",
    "slack": "slack",
    "lark": "lark",
    "dingtalk": "dingtalk",
    "wecom": "wecom",
    "matrix": "matrix",
    "misskey": "misskey",
}

# MaiBot 平台名 → AstrBot 平台名前缀（反查用；`qq` 优先落到 aiocqhttp）
MAIBOT_TO_PLATFORM: dict[str, str] = {
    "qq": "aiocqhttp",
    "webchat": "webchat",
    "telegram": "telegram",
    "discord": "discord",
    "slack": "slack",
    "lark": "lark",
    "dingtalk": "dingtalk",
    "wecom": "wecom",
    "matrix": "matrix",
    "misskey": "misskey",
}

GROUP_MESSAGE_TYPES = {"groupmessage", "group_message", "group"}

# umo 里 webchat 的 session 段形如 `webchat!astrbot!<uuid>`，这段只是会话标识，不是 QQ 号
_SESSION_SEPARATOR = "!"


def maibot_platform(platform: str) -> str:
    """AstrBot 平台名 → MaiBot 平台名；未知平台原样返回（小写）。"""

    name = str(platform or "").strip().lower()
    return PLATFORM_TO_MAIBOT.get(name, name)


def astrbot_platform(platform: str) -> str:
    """MaiBot 平台名 → AstrBot 平台名前缀；未知平台原样返回（小写）。"""

    name = str(platform or "").strip().lower()
    return MAIBOT_TO_PLATFORM.get(name, name)


@dataclass(frozen=True)
class StreamId:
    """解析出来的 umo 结构。"""

    platform: str  # AstrBot 平台名（umo 第一段）
    message_type: str  # umo 第二段，原样保留（FriendMessage / GroupMessage / …）
    session_id: str  # umo 第三段（可能是 webchat!bot!uuid 形态）
    is_group: bool
    user_id: str = ""
    group_id: str = ""

    @property
    def maibot_platform(self) -> str:
        return maibot_platform(self.platform)

    @property
    def chat_type(self) -> str:
        return "group" if self.is_group else "private"

    @property
    def peer_id(self) -> str:
        """群聊返回群号，私聊返回用户号。"""

        return self.group_id if self.is_group else self.user_id


def parse_umo(umo: str) -> StreamId | None:
    """把 umo 拆成结构化信息；格式不对返回 `None`（不抛异常）。"""

    text = str(umo or "").strip()
    if not text:
        return None
    parts = text.split(":")
    if len(parts) < 3:
        return None
    platform, message_type = parts[0].strip(), parts[1].strip()
    session_id = ":".join(parts[2:]).strip()
    if not platform or not message_type or not session_id:
        return None
    is_group = message_type.strip().lower() in GROUP_MESSAGE_TYPES
    if is_group:
        return StreamId(platform, message_type, session_id, True, "", session_id)
    # 私聊：webchat 的 session 是 `webchat!bot!uuid`，用户段取 uuid
    user_id = session_id.split(_SESSION_SEPARATOR)[-1] if _SESSION_SEPARATOR in session_id else session_id
    return StreamId(platform, message_type, session_id, False, user_id, "")


def calculate_stream_id(
    platform: str,
    *,
    user_id: str | None = None,
    group_id: str | None = None,
    account_id: str | None = None,
    scope: str | None = None,
) -> str:
    """按 MaiBot `SessionUtils.calculate_session_id` 的规则算 md5。

    与上游唯一差异：`platform` 先做 AstrBot → MaiBot 的名字映射（`aiocqhttp` → `qq`），
    否则同一会话在两边会算出不同 md5。
    """

    maibot_name = maibot_platform(platform)
    if not user_id and not group_id:
        raise ValueError("user_id 与 group_id 至少给一个")
    route: list[str] = []
    if account_id:
        route.append(f"account:{account_id}")
    if scope:
        route.append(f"scope:{scope}")
    if group_id:
        components = [maibot_name, *route, str(group_id)]
    else:
        components = [maibot_name, *route, str(user_id), "private"]
    return hashlib.md5("_".join(components).encode()).hexdigest()


def stream_id_for_umo(umo: str, *, account_id: str | None = None, scope: str | None = None) -> str:
    """umo → stream_id；umo 不合法时抛 `ValueError`。"""

    parsed = parse_umo(umo)
    if parsed is None:
        raise ValueError(f"不是合法的 umo: {umo!r}")
    if parsed.is_group:
        return calculate_stream_id(
            parsed.platform, group_id=parsed.group_id, account_id=account_id, scope=scope
        )
    return calculate_stream_id(
        parsed.platform, user_id=parsed.user_id, account_id=account_id, scope=scope
    )


def looks_like_stream_id(value: str) -> bool:
    """32 位小写 hex 视为 stream_id（MaiBot 的 md5 形态）。"""

    text = str(value or "")
    return len(text) == 32 and all(char in "0123456789abcdef" for char in text)


@dataclass
class StreamEntry:
    """一个已知会话：既可能是历史表里的，也可能是在线平台实例的。"""

    umo: str
    platform: str
    is_group: bool
    peer_id: str
    user_id: str = ""
    group_id: str = ""
    user_nickname: str = ""
    group_name: str = ""
    account_id: str = ""
    scope: str = ""
    source: str = "event"  # event / history / platform / opened

    @property
    def stream_id(self) -> str:
        return stream_id_for_umo(self.umo, account_id=self.account_id or None, scope=self.scope or None)


@dataclass
class StreamRegistry:
    """双索引：`stream_id → StreamEntry`、`umo → StreamEntry`，带 TTL。"""

    ttl_seconds: float = 60.0
    _by_stream: dict[str, StreamEntry] = field(default_factory=dict)
    _by_umo: dict[str, StreamEntry] = field(default_factory=dict)
    _built_at: float = 0.0

    # ---------------------------------------------------------------- 写入

    def add(self, entry: StreamEntry) -> StreamEntry:
        """登记/更新一条会话；同 umo 覆盖，同 stream_id 优先保留 event/opened 来源。"""

        existing = self._by_stream.get(entry.stream_id)
        if existing is not None and existing.source in {"event", "opened"} and entry.source in {
            "history",
            "platform",
        }:
            return existing
        self._by_stream[entry.stream_id] = entry
        self._by_umo[entry.umo] = entry
        return entry

    def invalidate(self) -> None:
        """标记缓存过期（下次 `list_entries` 时宿主应重建）。"""

        self._built_at = 0.0

    def mark_built(self) -> None:
        self._built_at = time.monotonic()

    def clear(self) -> None:
        self._by_stream.clear()
        self._by_umo.clear()
        self._built_at = 0.0

    # ---------------------------------------------------------------- 读

    @property
    def stale(self) -> bool:
        if self.ttl_seconds <= 0:
            return True
        return (time.monotonic() - self._built_at) > self.ttl_seconds or not self._by_stream

    def resolve(self, stream_id: str) -> str | None:
        """stream_id → umo；查不到返回 `None`（**不猜**）。"""

        entry = self._by_stream.get(str(stream_id or ""))
        return entry.umo if entry is not None else None

    def entry(self, stream_id: str) -> StreamEntry | None:
        return self._by_stream.get(str(stream_id or ""))

    def entry_by_umo(self, umo: str) -> StreamEntry | None:
        return self._by_umo.get(str(umo or ""))

    def list_entries(
        self,
        *,
        platform: str = "",
        is_group: bool | None = None,
    ) -> list[StreamEntry]:
        """列会话；`platform` 传空或 `all_platforms` 表示不过滤（大小写不敏感）。"""

        wanted = str(platform or "").strip().lower()
        all_platforms = wanted in {"", "all", "all_platforms"}
        items = [
            entry
            for entry in self._by_stream.values()
            if (all_platforms or entry.platform.lower() == wanted or maibot_platform(entry.platform) == wanted)
            and (is_group is None or entry.is_group is is_group)
        ]
        items.sort(key=lambda item: (item.platform, item.is_group, item.peer_id))
        return items

    def find_group(self, group_id: str, platform: str = "") -> StreamEntry | None:
        for entry in self.list_entries(platform=platform, is_group=True):
            if str(entry.group_id) == str(group_id):
                return entry
        return None

    def find_user(self, user_id: str, platform: str = "") -> list[StreamEntry]:
        """按用户号查私聊会话：**可能多义**，返回全部候选，由调用方决定报 ambiguous。"""

        return [
            entry
            for entry in self.list_entries(platform=platform, is_group=False)
            if str(entry.user_id) == str(user_id)
        ]

    def add_many(self, entries: Iterable[StreamEntry]) -> int:
        count = 0
        for entry in entries:
            self.add(entry)
            count += 1
        return count


def entry_from_umo(umo: str, *, source: str = "event", **extra: Any) -> StreamEntry | None:
    """由 umo 构造 `StreamEntry`；umo 不合法返回 `None`。"""

    parsed = parse_umo(umo)
    if parsed is None:
        return None
    return StreamEntry(
        umo=umo,
        platform=parsed.platform,
        is_group=parsed.is_group,
        peer_id=parsed.peer_id,
        user_id=parsed.user_id,
        group_id=parsed.group_id,
        source=source,
        **extra,
    )


__all__ = [
    "MAIBOT_TO_PLATFORM",
    "PLATFORM_TO_MAIBOT",
    "StreamEntry",
    "StreamId",
    "StreamRegistry",
    "astrbot_platform",
    "calculate_stream_id",
    "entry_from_umo",
    "looks_like_stream_id",
    "maibot_platform",
    "parse_umo",
    "stream_id_for_umo",
]
