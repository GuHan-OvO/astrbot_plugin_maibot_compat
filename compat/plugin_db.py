"""插件私有 SQLite 存储（`database.*` 能力的后端）。

MaiBot 的 `database.*` 走的是它自己的 ORM 模型（`model_name` + `filters`）。兼容层没有那套 schema，
改成**每插件一个目录、每个「模型名/库 id」一个 SQLite 文件**：

    <plugin_data>/<插件 id>/plugin_dbs/<sanitized id>.db
    表 records(id INTEGER PK, data TEXT /* JSON */, created_at REAL, updated_at REAL)

安全边界（硬要求）：
- 只允许插件访问**自己**目录；`plugin_id` 来自宿主注入的 `_maibot_plugin_id`
- `db_id` / `model_name` 只允许 `[A-Za-z0-9_.-]`，拒绝绝对路径、`..`、分隔符
- `realpath` 校验最终路径仍在插件私有目录内
- 查询一律参数化（`WHERE` 由列名白名单 + 占位符拼装，值走 `?`）
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from pathlib import Path
from typing import Any

_ID_PATTERN = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
_RESERVED = {"records", "id", "data", "created_at", "updated_at"}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS records (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    data TEXT NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_records_updated ON records(updated_at);
"""


class DatabaseAccessError(Exception):
    """路径/标识校验失败。"""


def sanitize_id(value: str, *, what: str = "db_id") -> str:
    """校验库/模型标识：只允许安全字符，拒绝穿越与绝对路径。"""

    text = str(value or "").strip()
    if not text:
        raise DatabaseAccessError(f"缺少必要参数 {what}")
    if os.path.isabs(text):
        raise DatabaseAccessError(f"{what} 不允许绝对路径: {text!r}")
    if text in {".", ".."} or ".." in text or "/" in text or "\\" in text:
        raise DatabaseAccessError(f"{what} 不允许包含路径片段: {text!r}")
    if not _ID_PATTERN.match(text):
        raise DatabaseAccessError(f"{what} 只允许字母数字与 _ . -: {text!r}")
    return text


class PluginDatabase:
    """单个插件私有库的读写（同步实现，由调用方 `asyncio.to_thread` 包住）。"""

    def __init__(self, plugin_data_dir: Path, plugin_id: str) -> None:
        self.plugin_id = str(plugin_id or "")
        if not self.plugin_id:
            raise DatabaseAccessError("缺少插件标识（宿主未注入 _maibot_plugin_id）")
        self.root = Path(plugin_data_dir).resolve() / self.plugin_id / "plugin_dbs"
        self.root.mkdir(parents=True, exist_ok=True)

    # ---------------------------------------------------------------- 路径

    def path_for(self, db_id: str) -> Path:
        safe = sanitize_id(db_id, what="db_id 或 model_name")
        candidate = (self.root / f"{safe}.db").resolve()
        root = self.root.resolve()
        if root != candidate.parent:
            raise DatabaseAccessError(f"拒绝越界访问: {candidate}")
        return candidate

    def _connect(self, db_id: str) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path_for(db_id))
        connection.row_factory = sqlite3.Row
        connection.executescript(_SCHEMA)
        return connection

    # ---------------------------------------------------------------- 写

    def save(self, db_id: str, data: dict[str, Any], key_field: str = "", key_value: Any = None) -> dict[str, Any]:
        if not isinstance(data, dict) or not data:
            raise DatabaseAccessError("save 需要非空 dict 类型的 data")
        now = time.time()
        connection = self._connect(db_id)
        try:
            row_id = None
            if key_field and key_value is not None:
                rows = connection.execute("SELECT id, data FROM records").fetchall()
                for row in rows:
                    payload = json.loads(row["data"])
                    if isinstance(payload, dict) and payload.get(key_field) == key_value:
                        row_id = row["id"]
                        payload.update(data)
                        connection.execute(
                            "UPDATE records SET data = ?, updated_at = ? WHERE id = ?",
                            (json.dumps(payload, ensure_ascii=False), now, row_id),
                        )
                        connection.commit()
                        return {"id": row_id, **payload}
            stored = dict(data)
            cursor = connection.execute(
                "INSERT INTO records (data, created_at, updated_at) VALUES (?, ?, ?)",
                (json.dumps(stored, ensure_ascii=False), now, now),
            )
            connection.commit()
            return {"id": int(cursor.lastrowid), **stored}
        finally:
            connection.close()

    def delete(self, db_id: str, filters: dict[str, Any]) -> int:
        if not isinstance(filters, dict) or not filters:
            raise DatabaseAccessError("delete 需要非空 filters（不允许无条件删除）")
        connection = self._connect(db_id)
        try:
            ids = self._match_ids(connection, filters)
            if not ids:
                return 0
            placeholders = ",".join("?" for _ in ids)
            connection.execute(f"DELETE FROM records WHERE id IN ({placeholders})", ids)
            connection.commit()
            return len(ids)
        finally:
            connection.close()

    # ---------------------------------------------------------------- 读

    def get(
        self,
        db_id: str,
        filters: dict[str, Any] | None = None,
        limit: int | None = None,
        order_by: str | None = None,
        single_result: bool = False,
    ) -> Any:
        connection = self._connect(db_id)
        try:
            rows = connection.execute("SELECT id, data, created_at, updated_at FROM records").fetchall()
        finally:
            connection.close()
        records: list[dict[str, Any]] = []
        for row in rows:
            payload = json.loads(row["data"])
            if not isinstance(payload, dict):
                continue
            if filters and not _matches(payload, filters):
                continue
            records.append(
                {"id": row["id"], **payload, "_created_at": row["created_at"], "_updated_at": row["updated_at"]}
            )
        records = _sort_records(records, order_by)
        if limit and isinstance(limit, int) and limit > 0:
            records = records[:limit]
        if single_result:
            return records[0] if records else None
        return records

    def count(self, db_id: str, filters: dict[str, Any] | None = None) -> int:
        return len(self.get(db_id, filters))

    # ---------------------------------------------------------------- 内部

    def _match_ids(self, connection: sqlite3.Connection, filters: dict[str, Any]) -> list[int]:
        ids: list[int] = []
        for row in connection.execute("SELECT id, data FROM records").fetchall():
            payload = json.loads(row["data"])
            if isinstance(payload, dict) and _matches(payload, filters):
                ids.append(int(row["id"]))
        return ids


def _matches(payload: dict[str, Any], filters: dict[str, Any]) -> bool:
    """等值过滤；值带 `__in` 前缀时按包含判断。参数化查询在 SQL 层不可行（数据是 JSON），
    这里等价于「取出后过滤」，语义与 MaiBot 的 `filters` 等值匹配一致。"""

    for key, expected in filters.items():
        if key not in payload:
            return False
        actual = payload[key]
        if isinstance(expected, dict) and "in" in expected:
            if actual not in expected["in"]:
                return False
            continue
        if actual != expected:
            return False
    return True


def _sort_records(records: list[dict[str, Any]], order_by: str | None) -> list[dict[str, Any]]:
    if not order_by:
        return records
    text = str(order_by).strip()
    descending = text.startswith("-")
    field = text.lstrip("-+").strip()
    if field in {"", "id"}:
        return sorted(records, key=lambda item: item.get("id") or 0, reverse=descending)
    if field in {"created_at", "_created_at"}:
        return sorted(records, key=lambda item: item.get("_created_at") or 0, reverse=descending)
    if field in {"updated_at", "_updated_at"}:
        return sorted(records, key=lambda item: item.get("_updated_at") or 0, reverse=descending)
    return sorted(
        records,
        key=lambda item: (item.get(field) is None, str(item.get(field))),
        reverse=descending,
    )


def resolve_plugin_data_dir(base: Path | None, plugin_id: str) -> Path:
    """插件数据根：`<maibot_instance>/../plugin_data` 若存在则用它，否则回落到 `<maibot_instance>/plugin_data`。"""

    if base is None:
        raise DatabaseAccessError("宿主未提供实例目录，database.* 不可用")
    instance = Path(base)
    candidate = instance.parent / "plugin_data"
    if candidate.is_dir():
        return candidate
    candidate.mkdir(parents=True, exist_ok=True)
    return candidate


__all__ = [
    "DatabaseAccessError",
    "PluginDatabase",
    "resolve_plugin_data_dir",
    "sanitize_id",
]
