"""插件 `config.toml` 的读取、归一化与写回（自带 Runner 用）。

上游两份相关逻辑：
- `runner/plugin_enabled.py`：只看 `[plugin].enabled`，读不到文件就当启用
- `runner_main._apply_plugin_config`：把磁盘配置交给插件自己的
  `normalize_plugin_config()` 归一化，必要时写回，最后 `set_plugin_config()`

我们照同样的顺序做，但把「写回」限制为两种情形：文件不存在（用插件默认值落盘）、
归一化后有字段变化（例如补了新键）。写回用本文件里的极简 TOML 序列化，
避免为写文件引入 tomlkit 依赖；代价是重写会丢掉原有注释——所以只在必要时写。
"""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any

CONFIG_FILENAME = "config.toml"


def config_path(plugin_dir: Path) -> Path:
    return plugin_dir / CONFIG_FILENAME


def load_config(plugin_dir: Path) -> dict[str, Any]:
    """读取插件配置；文件不存在时返回空字典。"""

    path = config_path(plugin_dir)
    if not path.is_file():
        return {}
    try:
        with path.open("rb") as handle:
            data = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise ValueError(f"解析 {path} 失败: {exc}") from exc
    return data if isinstance(data, dict) else {}


def is_disabled(config: dict[str, Any]) -> bool:
    """`[plugin].enabled` 明确为假才算禁用；缺省/无该节都视为启用。"""

    section = config.get("plugin")
    if not isinstance(section, dict) or "enabled" not in section:
        return False
    value = section["enabled"]
    if isinstance(value, bool):
        return not value
    if isinstance(value, str):
        return value.strip().lower() in {"0", "false", "no", "off"}
    return not bool(value)


def write_config(plugin_dir: Path, data: dict[str, Any]) -> Path:
    """把配置字典写成 TOML（覆盖写）。"""

    path = config_path(plugin_dir)
    path.write_text(dumps_toml(data), encoding="utf-8")
    return path


# ---------------------------------------------------------------- TOML 序列化


def dumps_toml(data: dict[str, Any]) -> str:
    """把嵌套字典序列化成 TOML 文本。"""

    lines: list[str] = []

    def emit_table(table: dict[str, Any], prefix: list[str]) -> None:
        scalars = {key: value for key, value in table.items() if not _is_table_value(value)}
        nested = {key: value for key, value in table.items() if _is_table_value(value)}

        if prefix and (scalars or not nested):
            lines.append("")
            lines.append(f"[{'.'.join(prefix)}]")
        for key, value in scalars.items():
            if isinstance(value, list) and value and all(isinstance(item, dict) for item in value):
                continue
            lines.append(f"{_format_key(key)} = {_format_value(value)}")

        for key, value in nested.items():
            if isinstance(value, dict):
                emit_table(value, [*prefix, str(key)])
            else:  # list[dict] -> 数组表
                for item in value:
                    lines.append("")
                    lines.append(f"[[{'.'.join([*prefix, str(key)])}]]")
                    for sub_key, sub_value in item.items():
                        if isinstance(sub_value, dict):
                            emit_table(sub_value, [*prefix, str(key), str(sub_key)])
                        elif isinstance(sub_value, list) and sub_value and all(
                            isinstance(entry, dict) for entry in sub_value
                        ):
                            emit_table({sub_key: sub_value}, [*prefix, str(key)])
                        else:
                            lines.append(f"{_format_key(sub_key)} = {_format_value(sub_value)}")

    emit_table(data, [])
    text = "\n".join(lines).strip("\n")
    return text + "\n" if text else ""


def _is_table_value(value: Any) -> bool:
    if isinstance(value, dict):
        return True
    return isinstance(value, list) and bool(value) and all(isinstance(item, dict) for item in value)


def _format_key(key: str) -> str:
    if key and all(character.isalnum() or character in "-_" for character in key):
        return key
    return '"' + str(key).replace('"', '\\"') + '"'


def _format_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int,)):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        escaped = (
            value.replace("\\", "\\\\")
            .replace('"', '\\"')
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t")
        )
        return f'"{escaped}"'
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_format_value(item) for item in value) + "]"
    if value is None:
        # TOML 没有 null，用空字符串占位并保留语义给调用方自行处理
        return '""'
    if hasattr(value, "isoformat"):
        return f'"{value.isoformat()}"'
    return f'"{value}"'
