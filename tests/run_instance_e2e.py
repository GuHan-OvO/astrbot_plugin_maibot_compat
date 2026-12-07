"""在**独立的测试实例**里跑一次真实端到端：AstrBot 管线 -> 兼容层 -> MaiBot 插件 -> 回消息。

做法（不碰任何现网实例）：
1. 用 `ASTRBOT_ROOT` 指一个临时 root，让 AstrBot 的 data 落在那里（现网实例的 data 不共享）
2. 把本工程复制成测试实例的插件；同时装一个测试用探针插件
3. 把市场插件 `apcrotedev.hyw` 放进兼容层的 MaiBot 插件目录（`[plugin] enabled=true`）
4. 配置里启用内置 webchat 平台（没有真实聊天平台时唯一能走的入站通道）
5. 起真实 AstrBot 进程；探针插件往 webchat 队列投一条 `/hyw`，把 bot 的回复抓回来
6. 校验结果文件里出现插件回复「何意味」，然后结束进程树并检查没有残留 Runner

用法：

    <实例venv python> tests/run_instance_e2e.py
    <实例venv python> tests/run_instance_e2e.py --keep-root     # 保留测试实例现场
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

_INST = str(next((__import__("pathlib").Path(os.environ.get("USERPROFILE", ".")) / ".astrbot_launcher" / "instances").glob("*")))

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PROBE_PLUGIN = PROJECT_ROOT / "tests" / "probe_plugin"
DEFAULT_CORE = Path(
    _INST + r"\core"
)
DEFAULT_PYTHON = Path(
    _INST + r"\venv\Scripts\python.exe"
)
DEFAULT_MAIBOT_PLUGINS = Path(r"C:\Github\.dsh-tmp\maicompat-test\plugins")
DEFAULT_ROOT = Path(r"C:\Github\.dsh-tmp\astrbot-test-root")

PLUGIN_DIR_NAME = "astrbot_plugin_maibot_compat"
MARKET_PLUGIN_NAME = "apcrotedev.hyw"


def _copy_plugin_source(target: Path) -> None:
    ignore = shutil.ignore_patterns("__pycache__", "*.pyc", "tests", "data", ".git")
    shutil.copytree(PROJECT_ROOT, target, ignore=ignore, dirs_exist_ok=True)


def _install_market_plugin(plugins_dir: Path, source: Path) -> Path:
    target = plugins_dir / MARKET_PLUGIN_NAME
    shutil.copytree(source, target, dirs_exist_ok=True)
    shutil.rmtree(target / ".git", ignore_errors=True)
    config = target / "config.toml"
    config.write_text(
        '[plugin]\nenabled = true\nconfig_version = "1.0.0"\n\n[hyw]\nreply_text = "何意味"\n',
        encoding="utf-8",
    )
    return target


def _write_instance_config(root: Path, port: int) -> None:
    config = {
        "platform": [
            {
                "id": "webchat",
                "type": "webchat",
                "enable": True,
                "webchat_link_path": "",
                "webchat_present_type": "fullscreen",
            }
        ],
        "dashboard": {"port": port, "username": "astrbot"},
    }
    (root / "data").mkdir(parents=True, exist_ok=True)
    (root / "data" / "cmd_config.json").write_text(
        json.dumps(config, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def _port_is_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        return sock.connect_ex(("127.0.0.1", port)) != 0


def _tail(path: Path, limit: int = 40) -> list[str]:
    if not path.is_file():
        return []
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    return lines[-limit:]


def main() -> int:
    parser = argparse.ArgumentParser(description="在独立测试实例里跑 MaiBot 插件兼容层端到端")
    parser.add_argument("--root", default=str(DEFAULT_ROOT))
    parser.add_argument("--core", default=str(DEFAULT_CORE))
    parser.add_argument("--python", default=str(DEFAULT_PYTHON))
    parser.add_argument("--maibot-plugins", default=str(DEFAULT_MAIBOT_PLUGINS), help="市场插件源码目录（含子目录）")
    parser.add_argument("--port", type=int, default=6199)
    parser.add_argument("--trigger", default="/hyw", help="探针投递的消息文本")
    parser.add_argument("--expect", default="何意味", help="期望在回复里出现的内容")
    parser.add_argument("--timeout", type=float, default=240.0)
    parser.add_argument("--keep-root", action="store_true")
    args = parser.parse_args()

    root = Path(args.root)
    core = Path(args.core)
    python = Path(args.python)
    market_source = Path(args.maibot_plugins) / MARKET_PLUGIN_NAME

    if not core.is_dir():
        print(f"!! core 不存在: {core}")
        return 1
    if not python.is_file():
        print(f"!! venv python 不存在: {python}")
        return 1
    if not (market_source / "plugin.py").is_file():
        print(f"!! 市场插件源码不存在: {market_source}")
        return 1
    if not _port_is_free(args.port):
        print(f"!! 端口 {args.port} 已被占用，请换 --port")
        return 1

    if not args.keep_root and root.exists():
        shutil.rmtree(root, ignore_errors=True)
    logs_dir = root / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)

    plugin_target = root / "data" / "plugins" / PLUGIN_DIR_NAME
    print(f"== 安装兼容层插件 -> {plugin_target} ==")
    _copy_plugin_source(plugin_target)

    probe_target = root / "data" / "plugins" / "astrbot_plugin_maibot_e2e_probe"
    shutil.copytree(PROBE_PLUGIN, probe_target, dirs_exist_ok=True)
    print(f"== 安装探针插件 -> {probe_target} ==")

    maibot_plugins_dir = root / "data" / "plugin_data" / PLUGIN_DIR_NAME / "maibot_plugins"
    maibot_plugins_dir.mkdir(parents=True, exist_ok=True)
    installed = _install_market_plugin(maibot_plugins_dir, market_source)
    print(f"== 安装市场插件 -> {installed}（[plugin] enabled=true） ==")

    _write_instance_config(root, args.port)
    result_path = root / "e2e-result.json"
    if result_path.exists():
        result_path.unlink()

    stdout_path = logs_dir / "instance-stdout.log"
    stderr_path = logs_dir / "instance-stderr.log"
    env = os.environ.copy()
    env.update(
        {
            "ASTRBOT_ROOT": str(root),
            "DASHBOARD_PORT": str(args.port),
            "MAI_E2E_RESULT": str(result_path),
            "MAI_E2E_TRIGGER": args.trigger,
            "MAI_E2E_EXPECT": args.expect,
            "PYTHONIOENCODING": "utf-8",
            "PYTHONUTF8": "1",
        }
    )

    print(f"== 启动测试实例: {python} main.py (cwd={core}, ASTRBOT_ROOT={root}, port={args.port}) ==")
    with stdout_path.open("w", encoding="utf-8") as out, stderr_path.open("w", encoding="utf-8") as err:
        process = subprocess.Popen(
            [str(python), "main.py"],
            cwd=str(core),
            env=env,
            stdout=out,
            stderr=err,
        )

    ok = False
    payload: dict = {}
    try:
        deadline = time.time() + args.timeout
        while time.time() < deadline:
            if process.poll() is not None:
                print(f"!! 实例已退出，returncode={process.returncode}")
                break
            if result_path.is_file():
                try:
                    payload = json.loads(result_path.read_text(encoding="utf-8"))
                except json.JSONDecodeError:
                    time.sleep(0.5)
                    continue
                ok = bool(payload.get("ok"))
                break
            time.sleep(1.0)
    finally:
        print("== 结束测试实例（进程树） ==")
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(process.pid)], capture_output=True, check=False)
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()

    time.sleep(2.0)
    leftovers = subprocess.run(
        [
            "powershell",
            "-NoProfile",
            "-Command",
            "(Get-CimInstance Win32_Process -Filter \"Name='python.exe'\" | "
            "Where-Object { $_.CommandLine -like '*runner_bootstrap*' }).Count",
        ],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()

    print("== 结果文件 ==")
    print(json.dumps(payload, ensure_ascii=False, indent=1) if payload else "（没有结果文件）")
    print("== 实例日志尾部（兼容层相关） ==")
    for line in _tail(stdout_path, 400):
        if any(key in line for key in ("兼容层", "mai-compat", "probe", "Runner", "插件已注册", "ERROR", "Traceback")):
            print("  " + line)
    print("== 残留 runner_bootstrap 进程数:", leftovers, "==")

    if ok and leftovers == "0":
        print("PASS: AstrBot 管线 -> 兼容层 -> MaiBot 插件 -> 回消息 全链路通过")
        return 0
    print("FAIL: 见上面日志与结果文件")
    if not args.keep_root:
        print(f"（现场保留在 {root}，可用 --keep-root 复用同一 root 排查）")
    return 1


if __name__ == "__main__":
    sys.exit(main())
