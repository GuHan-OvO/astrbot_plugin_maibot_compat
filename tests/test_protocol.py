"""协议层测试：与官方 msgpack 逐字节对照 + 信封校验 + 分帧。

跑法（用 AstrBot 的 venv，即生产环境里跑本插件的那一个）：

    <实例>\\venv\\Scripts\\python.exe -m unittest discover -s tests -v
"""

from __future__ import annotations

import asyncio
import json
import sys
import unittest
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from compat import msgpack_lite, protocol  # noqa: E402

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "msgpack_crosscheck.json"


class MsgPackCrossCheckTest(unittest.TestCase):
    """与 MaiBot venv 里真实 msgpack 的编码结果对齐。"""

    @classmethod
    def setUpClass(cls) -> None:
        if not FIXTURE_PATH.is_file():
            raise unittest.SkipTest(f"缺少对照样本 {FIXTURE_PATH}，先跑 tests/crosscheck_msgpack_gen.py")
        cls.cases = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))["cases"]

    def _expected(self, case: dict) -> object:
        kind = case["kind"]
        if kind == "bytes":
            return bytes.fromhex(case["hex_value"])
        if kind == "datetime":
            return datetime.fromisoformat(case["value"])
        return case["value"]

    def test_decode_matches_official_encoder(self) -> None:
        for case in self.cases:
            with self.subTest(case["name"]):
                decoded = msgpack_lite.unpackb(bytes.fromhex(case["hex"]))
                self.assertEqual(decoded, self._expected(case))

    def test_encode_matches_official_encoder_bytes(self) -> None:
        for case in self.cases:
            with self.subTest(case["name"]):
                packed = msgpack_lite.packb(self._expected(case))
                self.assertEqual(packed.hex(), case["hex"])

    def test_large_container_markers(self) -> None:
        """str/array/map 的 0xdb/0xdc/0xdd/0xde/0xdf 分支自往返。"""

        samples = [
            "z" * 70000,
            list(range(70000)),
            {f"k{i}": i for i in range(70000)},
        ]
        for sample in samples:
            with self.subTest(kind=type(sample).__name__):
                self.assertEqual(msgpack_lite.unpackb(msgpack_lite.packb(sample)), sample)

    def test_rejects_trailing_bytes(self) -> None:
        with self.assertRaises(msgpack_lite.MsgPackError):
            msgpack_lite.unpackb(b"\x01\x02")


class EnvelopeTest(unittest.TestCase):
    """信封结构、校验与错误响应。"""

    def test_roundtrip(self) -> None:
        envelope = protocol.build_envelope(
            request_id=7,
            message_type=protocol.REQUEST,
            method="cap.call",
            plugin_id="apcrotedev.hyw",
            payload={"capability": "send.text", "args": {"text": "何意味"}},
        )
        decoded = protocol.decode_envelope(protocol.encode_envelope(envelope))
        self.assertEqual(decoded["request_id"], 7)
        self.assertEqual(decoded["payload"]["args"]["text"], "何意味")

    def test_response_carries_request_identity(self) -> None:
        request = protocol.build_envelope(
            request_id=11, message_type=protocol.REQUEST, method="cap.call", plugin_id="p.1"
        )
        response = protocol.build_response(request, {"success": True, "result": {"value": 1}})
        self.assertEqual(response["request_id"], 11)
        self.assertEqual(response["message_type"], protocol.RESPONSE)
        self.assertEqual(response["plugin_id"], "p.1")
        self.assertIsNone(response["error"])

    def test_error_response_shape(self) -> None:
        request = protocol.build_envelope(request_id=12, message_type=protocol.REQUEST, method="cap.call")
        response = protocol.build_error_response(request, "E_CAPABILITY_DENIED", "未声明能力")
        self.assertEqual(response["error"]["code"], "E_CAPABILITY_DENIED")
        self.assertEqual(response["error"]["message"], "未声明能力")
        self.assertEqual(response["error"]["details"], {})

    def test_rejects_unknown_message_type(self) -> None:
        raw = {"request_id": 1, "message_type": "nope", "payload": {}}
        with self.assertRaises(protocol.ProtocolError):
            protocol.decode_envelope(msgpack_lite.packb(raw))

    def test_rejects_missing_request_id(self) -> None:
        raw = {"message_type": "request", "payload": {}}
        with self.assertRaises(protocol.ProtocolError):
            protocol.decode_envelope(msgpack_lite.packb(raw))


class FramingTest(unittest.TestCase):
    """4 字节大端长度前缀 + payload 的分帧。"""

    def test_frame_roundtrip(self) -> None:
        async def scenario() -> None:
            captured: list[bytes] = []

            async def handler(conn: protocol.Connection) -> None:
                captured.append(await conn.recv_frame())
                await conn.send_frame(b"pong")

            server, address = await protocol.start_server(handler)
            host, port = address.rsplit(":", 1)
            reader, writer = await asyncio.open_connection(host, int(port))
            client = protocol.Connection(reader, writer)
            try:
                await client.send_frame(b"ping" * 1000)
                self.assertEqual(await client.recv_frame(), b"pong")
            finally:
                await client.close()
                server.close()
                await server.wait_closed()

            self.assertEqual(captured, [b"ping" * 1000])

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
