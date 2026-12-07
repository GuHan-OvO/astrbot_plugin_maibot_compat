"""验证「宿主被强杀后 Runner 不残留」——硬约束要求的能力。

做法：把 harness_host.py 作为子进程起起来，等它就绪后**强杀宿主进程**
（模拟 AstrBot 被终止、terminate() 没被调用），然后观察 Runner 进程是否在
看门狗间隔内自行退出。

跑法：

    python tests/verify_orphan_guard.py --plugins <插件根目录> --instance <实例目录>
"""

from __future__ import annotations

import argparse
import contextlib
import re
import subprocess
import sys
import time
from pathlib import Path

HARNESS = Path(__file__).with_name("harness_host.py")


def _single_process_python() -> Path:
    """解析掉 venv 的 python.exe 转发器，拿到真正被启动的那个解释器。"""

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from compat.supervisor import resolve_interpreter

    interpreter, _ = resolve_interpreter(Path(sys.executable))
    return interpreter


def _runner_pid(output: str) -> int | None:
    match = re.search(r"Runner 已拉起: pid=(\d+)", output)
    return int(match.group(1)) if match else None


def _alive(pid: int) -> bool:
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    handle = kernel32.OpenProcess(0x00100000, False, wintypes.DWORD(pid))  # SYNCHRONIZE
    if not handle:
        return False
    try:
        return kernel32.WaitForSingleObject(handle, 0) == 0x102  # WAIT_TIMEOUT
    finally:
        kernel32.CloseHandle(handle)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--plugins", required=True)
    parser.add_argument("--instance", required=True)
    parser.add_argument(
        "--python",
        default="",
        help="跑 harness 的解释器；留空时自动解析掉 venv 转发器，保证 harness 是单进程，便于只杀宿主",
    )
    parser.add_argument("--wait", type=float, default=20.0, help="等待 Runner 消失的上限（秒）")
    args = parser.parse_args()

    harness_python = Path(args.python) if args.python else _single_process_python()
    print(f"== harness 解释器: {harness_python} ==")

    process = subprocess.Popen(
        [
            str(harness_python),
            str(HARNESS),
            "--plugins",
            args.plugins,
            "--instance",
            args.instance,
            "--command",
            "",
            "--hold",
            "120",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )

    runner_pid: int | None = None
    deadline = time.time() + 90
    while time.time() < deadline:
        line = process.stdout.readline()
        if not line:
            if process.poll() is not None:
                print("!! harness 提前退出，输出如下：")
                print(process.stdout.read())
                return 1
            continue
        print(line.rstrip())
        if "运行时就绪" in line:
            # 就绪后会继续打印状态；再读几行以拿到 pid
            pass
        pid = _runner_pid(line)
        if pid:
            runner_pid = pid
        if runner_pid and "运行时就绪" in line:
            break

    if runner_pid is None:
        print("!! 没能从输出里拿到 Runner pid")
        process.kill()
        return 1

    print(f"== 宿主 pid={process.pid}，Runner pid={runner_pid} ==")
    print("== 只强杀宿主进程本身（不杀进程树，模拟 terminate() 未被调用）==")
    process.kill()
    with contextlib.suppress(Exception):
        process.wait(timeout=10)

    started = time.time()
    while time.time() - started < args.wait:
        if not _alive(runner_pid):
            elapsed = time.time() - started
            print(f"PASS: Runner 在宿主被强杀后 {elapsed:.1f}s 内自行退出")
            return 0
        time.sleep(0.5)

    print(f"FAIL: Runner (pid={runner_pid}) 在宿主消失 {args.wait:g}s 后仍存活")
    return 1


if __name__ == "__main__":
    sys.exit(main())
