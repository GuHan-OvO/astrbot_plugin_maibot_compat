"""无 AstrBot 的兼容层验证宿主：拉真 MaiBot Runner + 真插件，跑一遍协议。

这是 P0 的协议验证入口，宿主能力用可记录的桩实现（不依赖 AstrBot 实例）：

    python tests/harness_host.py \
        --source C:\\Github\\MaiBot \
        --python C:\\Github\\MaiBot\\.venv\\Scripts\\python.exe \
        --plugins <插件根目录> \
        --instance <实例目录> \
        --command hyw --text "/hyw"

退出码：0 = 协议跑通且命令被执行；1 = 有失败（原因打印到 stdout/stderr）。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from compat.runtime import MaiBotCompatRuntime  # noqa: E402
from compat.supervisor import RunnerSettings  # noqa: E402


class RecordingHost:
    """记录 send.text / config.get / llm.generate 的桩宿主。"""

    def __init__(self, config: dict[str, Any] | None = None, llm_text: str = "") -> None:
        self.config = config or {}
        self.llm_text = llm_text
        self.sent: list[dict[str, Any]] = []
        self.config_reads: list[dict[str, Any]] = []
        self.llm_calls: list[dict[str, Any]] = []

    async def send_text(self, stream_id: str, text: str) -> dict[str, Any]:
        self.sent.append({"stream_id": stream_id, "text": text})
        return {"sent": True, "message_id": f"stub-{len(self.sent)}", "error": ""}

    def get_config_value(self, key: str, default: Any = None) -> Any:
        node: Any = self.config
        for part in [item for item in str(key).split(".") if item]:
            if isinstance(node, dict) and part in node:
                node = node[part]
            else:
                self.config_reads.append({"key": key, "found": False})
                return default
        self.config_reads.append({"key": key, "found": True})
        return node

    async def llm_generate(
        self,
        *,
        prompt: Any,
        model_name: str,
        temperature: Any,
        max_tokens: Any,
    ) -> dict[str, Any]:
        self.llm_calls.append(
            {
                "prompt": prompt if isinstance(prompt, str) else json.dumps(prompt, ensure_ascii=False),
                "model_name": model_name,
                "temperature": temperature,
                "max_tokens": max_tokens,
            }
        )
        return {
            "success": True,
            "response": self.llm_text or "stub-llm-response",
            "reasoning": "",
            "model_name": model_name or "stub-provider",
            "prompt_tokens": 0,
            "completion_tokens": 0,
            "total_tokens": 0,
        }


async def run(args: argparse.Namespace) -> int:
    host = RecordingHost(config=json.loads(args.config) if args.config else {}, llm_text=args.llm_text)
    instance_dir = Path(args.instance).expanduser().resolve()
    settings = RunnerSettings(
        source_dir=Path(args.source).expanduser().resolve(),
        python_executable=Path(args.python).expanduser().resolve(),
        plugin_dirs=[Path(args.plugins).expanduser().resolve()],
        instance_dir=instance_dir,
        host_version=args.host_version,
        force_compatibility=not args.strict_version,
        runner_mode=args.runner_mode,
        runner_env_dir=Path(args.runner_env_dir).expanduser().resolve()
        if args.runner_env_dir
        else instance_dir / "runner_env",
        runner_python=Path(args.runner_python).expanduser().resolve() if args.runner_python else None,
        startup_timeout=args.timeout,
        health_interval=max(args.timeout, 30),
        max_restart_attempts=1,
    )
    runtime = MaiBotCompatRuntime(settings, host)
    summary: dict[str, Any] = {"ok": False}

    try:
        await runtime.start()
        state = runtime.status()
        summary["status"] = state
        print("== 运行时就绪 ==")
        print(json.dumps(state, ensure_ascii=False, indent=1))

        print("== 已注册插件 ==")
        for plugin_id, registration in sorted(runtime.registrations.items()):
            print(
                json.dumps(
                    {
                        "plugin_id": plugin_id,
                        "version": registration.version,
                        "capabilities": registration.capabilities,
                        "config_error": registration.config_error,
                        "components": [
                            {
                                "name": component.name,
                                "type": component.component_type,
                                "pattern": component.pattern,
                                "handler": component.metadata.get("handler_name"),
                            }
                            for component in registration.components
                        ],
                    },
                    ensure_ascii=False,
                )
            )

        if args.command:
            match = runtime.match_command(args.text or f"/{args.command}", is_group=not args.private)
            if match is None:
                print(f"!! 未能把 {args.text!r} 匹配到任何命令组件", file=sys.stderr)
                return 1
            print(f"== 命中命令: {match.plugin_id}:{match.component.name} ==")

            invoke_args = {
                "text": args.text,
                "stream_id": args.stream_id,
                "group_id": args.group_id,
                "platform": "harness",
                "user_id": "10001",
                "is_local_operator": False,
                "matched_groups": match.matched_groups,
                "plugin_config": runtime.registrations[match.plugin_id].default_config,
            }
            payload = await runtime.invoke_command(match.plugin_id, match.component.name, invoke_args)
            print("== 命令返回 ==")
            print(json.dumps(payload, ensure_ascii=False))

        summary["sent"] = host.sent
        summary["config_reads"] = host.config_reads
        summary["llm_calls"] = host.llm_calls
        summary["ok"] = True
        print("== 宿主收到的调用 ==")
        print(json.dumps({"sent": host.sent, "config_reads": host.config_reads, "llm_calls": host.llm_calls}, ensure_ascii=False, indent=1))

        if args.hold > 0:
            print(f"== 保持运行 {args.hold:g}s（供宿主强杀测试）==", flush=True)
            await asyncio.sleep(args.hold)
        return 0

    finally:
        await runtime.stop()
        print("== 汇总 ==")
        print(json.dumps({key: value for key, value in summary.items() if key != "status"}, ensure_ascii=False))


def main() -> None:
    parser = argparse.ArgumentParser(description="MaiBot 插件兼容层协议验证宿主")
    parser.add_argument("--source", default=r"C:\Github\MaiBot", help="MaiBot 源码目录")
    parser.add_argument(
        "--python", default=r"C:\Github\MaiBot\.venv\Scripts\python.exe", help="MaiBot venv 的 python"
    )
    parser.add_argument("--plugins", required=True, help="MaiBot 插件根目录（其下每个子目录一个插件）")
    parser.add_argument("--instance", required=True, help="MaiBot 实例目录（data/temp/logs）")
    parser.add_argument("--host-version", default="1.4.9")
    parser.add_argument(
        "--runner-mode",
        choices=["embedded", "maibot"],
        default="embedded",
        help="embedded=自带 Runner（不需要 MaiBot 源码）；maibot=复用 MaiBot 的 runner（A/B 对照）",
    )
    parser.add_argument("--runner-env-dir", default="", help="embedded 模式的专用 venv 目录")
    parser.add_argument("--runner-python", default="", help="embedded 模式显式指定的解释器（需已装 maibot-plugin-sdk）")
    parser.add_argument("--strict-version", action="store_true", help="不跳过插件 manifest 的版本校验")
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument("--command", default="", help="要触发的命令组件名")
    parser.add_argument("--text", default="", help="触发命令的消息文本")
    parser.add_argument("--stream-id", default="harness:10001")
    parser.add_argument("--group-id", default="90001")
    parser.add_argument("--private", action="store_true")
    parser.add_argument("--config", default="", help="config.get 用的宿主配置 JSON")
    parser.add_argument("--llm-text", default="", help="llm.generate 的桩返回文本")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--hold", type=float, default=0.0, help="跑完后保持运行 N 秒（0 = 立即退出）")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    sys.exit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
