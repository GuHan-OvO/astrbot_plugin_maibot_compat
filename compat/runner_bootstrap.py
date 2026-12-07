"""Runner 进程入口包装：真正跑 MaiBot 的 `runner_main`，并额外装一个宿主存活看门狗。

为什么需要这一层（实测）：Windows 上把子进程加入 Job Object 会因宿主已在别的 job 里
而 `AssignProcessToJobObject` 返回 ERROR_ACCESS_DENIED，所以 Job Object 不能当作唯一防线。
MaiBot 的 Runner 在宿主进程消失后**不会自己退出**（`_wait_for_shutdown` 只看
`_shutting_down`，而 Windows 下没有信号处理器），因此会残留成孤儿进程。

本脚本在 Runner 进程内起一个 daemon 线程，定期检查宿主 PID；宿主一旦消失就硬退出。
这样即便宿主被强制结束、`terminate()` 没被调用、Job Object 也用不上，Runner 也会在
一个检查间隔内自行结束。

用法（由 `compat/supervisor.py` 拉起，cwd 必须是 MaiBot 源码根目录）：

    python <本文件> --host-pid 12345 --interval 2.0
"""

from __future__ import annotations

import argparse
import ctypes
import os
import runpy
import sys
import threading
import time
import traceback

RUNNER_MODULE = "src.plugin_runtime.runner.runner_main"
SYNCHRONIZE = 0x00100000
WAIT_TIMEOUT = 0x102
WAIT_OBJECT_0 = 0x00000000


def _process_alive(pid: int) -> bool:
    """用 WaitForSingleObject 判断进程是否还活着（Windows）。"""

    if pid <= 0:
        return True
    if sys.platform != "win32":
        try:
            os.kill(pid, 0)
        except OSError:
            return False
        return True

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    handle = kernel32.OpenProcess(SYNCHRONIZE, False, pid)
    if not handle:
        return False
    try:
        return kernel32.WaitForSingleObject(handle, 0) == WAIT_TIMEOUT
    finally:
        kernel32.CloseHandle(handle)


def _watch_host(pid: int, interval: float) -> None:
    """宿主进程消失后硬退出整个 Runner。

    注意：宿主已经死了，stderr 管道多半也断了，`sys.stderr.write` 会抛 BrokenPipe；
    所以退出必须写在 finally 里，不能指望日志写成功。异常逃出这个线程会
    让看门狗失效、进程变孤儿。
    """

    while True:
        try:
            time.sleep(interval)
            if _process_alive(pid):
                continue
            try:
                sys.stderr.write(f"[mai-compat-bootstrap] 宿主进程 {pid} 已退出，Runner 自行终止\n")
                sys.stderr.flush()
            finally:
                os._exit(3)
        except Exception:
            # 单轮检查出任何意外都不许让看门狗线程退出
            continue


def main() -> None:
    parser = argparse.ArgumentParser(description="MaiBot Runner 包装入口")
    parser.add_argument("--host-pid", type=int, default=int(os.environ.get("MAIBOT_HOST_PID", "0") or 0))
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument(
        "--module",
        default=RUNNER_MODULE,
        help="要运行的入口模块：MaiBot 的 runner_main，或自带的 compat.runner.entry",
    )
    args = parser.parse_args()

    # 以脚本方式启动时 sys.path[0] 是脚本目录；目标模块所在根目录（cwd）需要在路径上
    source_dir = os.getcwd()
    if source_dir not in sys.path:
        sys.path.insert(0, source_dir)

    if args.host_pid > 0:
        threading.Thread(
            target=_watch_host,
            args=(args.host_pid, max(args.interval, 0.5)),
            name="mai-compat-host-watchdog",
            daemon=True,
        ).start()

    sys.argv = ["-m", args.module]
    try:
        runpy.run_module(args.module, run_name="__main__", alter_sys=True)
    except SystemExit:
        raise
    except BaseException:
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
