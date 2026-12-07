"""用 MaiBot venv 里真实的 msgpack 生成对照样本。

用法（必须用带 msgpack 的解释器，即 MaiBot 的 venv）：

    C:\\Github\\MaiBot\\.venv\\Scripts\\python.exe tests\\crosscheck_msgpack_gen.py

输出 `tests/fixtures/msgpack_crosscheck.json`，每项含：
- name: 用例名
- value: 期望的 Python 值（JSON 表示）
- hex: 真实 msgpack 编码结果的十六进制

`tests/test_protocol.py` 会用它验证纯 Python 实现的 decode/encode 与官方逐字节一致。
字节串与 datetime 这类无法直接放进 JSON 的值单列 kind 字段处理。
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import msgpack

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "msgpack_crosscheck.json"

DATETIME_EXT_CODE = 42


def _encode_ext(obj):
    """与 MaiBot `MsgPackCodec._encode_ext_type` 一致：datetime 走 ext 42。"""

    if isinstance(obj, datetime):
        return msgpack.ExtType(DATETIME_EXT_CODE, obj.isoformat().encode("utf-8"))
    raise TypeError(f"can not serialize {type(obj).__name__!r} object")


CASES: list[tuple[str, object, str]] = [
    # (名称, 值, kind)
    ("none", None, "json"),
    ("true", True, "json"),
    ("false", False, "json"),
    ("int_zero", 0, "json"),
    ("int_127", 127, "json"),
    ("int_128", 128, "json"),
    ("int_255", 255, "json"),
    ("int_256", 256, "json"),
    ("int_65535", 65535, "json"),
    ("int_65536", 65536, "json"),
    ("int_2^31-1", 2**31 - 1, "json"),
    ("int_2^31", 2**31, "json"),
    ("int_2^63-1", 2**63 - 1, "json"),
    ("int_minus_1", -1, "json"),
    ("int_minus_32", -32, "json"),
    ("int_minus_33", -33, "json"),
    ("int_minus_128", -128, "json"),
    ("int_minus_129", -129, "json"),
    ("int_minus_32768", -32768, "json"),
    ("int_minus_32769", -32769, "json"),
    ("int_minus_2^31", -(2**31), "json"),
    ("int_minus_2^31-1", -(2**31) - 1, "json"),
    ("float_zero", 0.0, "json"),
    ("float_neg", -1.5, "json"),
    ("float_pi", 3.141592653589793, "json"),
    ("float_big", 1e300, "json"),
    ("str_empty", "", "json"),
    ("str_one", "a", "json"),
    ("str_cn", "何意味", "json"),
    ("str_len31", "x" * 31, "json"),
    ("str_len32", "x" * 32, "json"),
    ("str_len255", "x" * 255, "json"),
    ("str_len256", "x" * 256, "json"),
    ("str_len65535", "y" * 65535, "json"),
    ("array_empty", [], "json"),
    ("array_small", [1, 2, 3], "json"),
    ("array_15", list(range(15)), "json"),
    ("array_16", list(range(16)), "json"),
    ("map_empty", {}, "json"),
    ("map_small", {"a": 1, "b": [1, {"c": None}]}, "json"),
    ("map_cn", {"何": "意义", "数": 12}, "json"),
    ("map_15", {f"k{i}": i for i in range(15)}, "json"),
    ("map_16", {f"k{i}": i for i in range(16)}, "json"),
    ("envelope_like", {
        "protocol_version": "1.0.0",
        "request_id": 42,
        "message_type": "request",
        "method": "plugin.invoke_command",
        "plugin_id": "apcrotedev.hyw",
        "timestamp_ms": 1764500000000,
        "timeout_ms": 30000,
        "payload": {"component_name": "hyw", "args": {"text": "/hyw", "stream_id": "webchat:fx:GroupMessage:1"}},
        "error": None,
    }, "json"),
    ("bytes", bytes(range(8)), "bytes"),
    ("datetime", datetime(2026, 12, 1, 10, 30, 0), "datetime"),
]


def main() -> None:
    records = []
    for name, value, kind in CASES:
        packed = msgpack.packb(value, use_bin_type=True, default=_encode_ext)
        record = {"name": name, "kind": kind, "hex": packed.hex()}
        if kind == "json":
            record["value"] = value
        elif kind == "bytes":
            record["hex_value"] = value.hex()
        elif kind == "datetime":
            record["value"] = value.isoformat()
        records.append(record)

    FIXTURE_PATH.parent.mkdir(parents=True, exist_ok=True)
    FIXTURE_PATH.write_text(
        json.dumps({"msgpack_version": getattr(msgpack, "version", None), "cases": records}, ensure_ascii=False, indent=1),
        encoding="utf-8",
    )
    print(f"已写入 {FIXTURE_PATH}（{len(records)} 个用例）")


if __name__ == "__main__":
    main()
