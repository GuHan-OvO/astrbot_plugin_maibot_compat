"""Runner 子进程托管（对应 MaiBot 的 `host/supervisor.py` 里进程那一半）。

硬约束：AstrBot 的 `terminate()` 不保证被调用（`star_manager.py:1947-1966`），
所以子进程必须自己兜底，这里叠了三层：

1. **Windows Job Object + KILL_ON_JOB_CLOSE**：宿主进程无论怎么死（含被强杀），
   句柄关闭时内核会一并杀掉 Runner。
2. **atexit 钩子**：解释器正常退出时主动 TerminateProcess。
3. **心跳**：宿主活着但 Runner 卡死/崩溃时，按 `plugin.health` 结果重启。

Job Object 创建失败（例如宿主本身在限制性 job 里）时只记录警告并继续，
此时还剩第 2、3 层兜底。
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import json
import logging
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .rpc import HostRpcServer, RpcError

logger = logging.getLogger("astrbot_plugin_maibot_compat.supervisor")

ENV_IPC_ADDRESS = "MAIBOT_IPC_ADDRESS"
ENV_SESSION_TOKEN = "MAIBOT_SESSION_TOKEN"
ENV_PLUGIN_DIRS = "MAIBOT_PLUGIN_DIRS"
ENV_PLUGIN_TYPE_FILTER = "MAIBOT_PLUGIN_TYPE_FILTER"
ENV_TRUSTED_PLUGIN_DIRS = "MAIBOT_TRUSTED_PLUGIN_DIRS"
ENV_HOST_VERSION = "MAIBOT_HOST_VERSION"
ENV_HOST_PID = "MAIBOT_HOST_PID"
ENV_FORCE_PLUGIN_COMPATIBILITY = "MAIBOT_FORCE_PLUGIN_COMPATIBILITY"
ENV_EXTERNAL_PLUGIN_IDS = "MAIBOT_EXTERNAL_PLUGIN_IDS"
ENV_BLOCKED_PLUGIN_REASONS = "MAIBOT_BLOCKED_PLUGIN_REASONS"
ENV_RUNNER_GROUP = "MAIBOT_RUNNER_GROUP"
ENV_INSTANCE_DIR = "MAIBOT_INSTANCE_DIR"

RUNNER_MODULE = "src.plugin_runtime.runner.runner_main"
# 自带 Runner 的入口模块（不依赖 MaiBot 源码）
EMBEDDED_RUNNER_MODULE = "compat.runner.entry"
# Runner 的包装入口：真正跑目标模块，并在 Runner 进程内装宿主存活看门狗
BOOTSTRAP_PATH = Path(__file__).with_name("runner_bootstrap.py")
# 插件根目录：自带 Runner 以它为 cwd，`compat` 包才 import 得到
PLUGIN_ROOT = Path(__file__).resolve().parents[1]


@dataclass
class RunnerSettings:
    """拉起 Runner 所需的全部参数。"""

    source_dir: Path
    python_executable: Path
    plugin_dirs: list[Path]
    instance_dir: Path
    host_version: str = "1.4.9"
    force_compatibility: bool = True
    plugin_type_filter: str = "not_adapter"
    runner_group: str = "astrbot_compat"
    runner_mode: str = "embedded"
    """embedded = 自带 Runner（不依赖 MaiBot 源码）；maibot = 复用 MaiBot 的 runner（A/B 对照）"""

    runner_env_dir: Path = field(default_factory=lambda: Path("."))
    """venv 模式专用目录（只装 maibot-plugin-sdk 与插件依赖）"""

    runner_env_mode: str = "vendored"
    """vendored=宿主解释器 + 内置 SDK（默认，零网络）；venv=专用 venv + pip 安装"""

    runner_python: Path | None = None
    """显式指定解释器（应已装 maibot-plugin-sdk）；留空则用 runner_env_dir 里的 venv"""

    runner_sdk_spec: str = "maibot-plugin-sdk>=2.23.0,<3"
    runner_env_auto_install: bool = True
    """环境缺失时是否自动建 venv 并 pip 安装 SDK"""

    auto_install_plugin_deps: bool = False
    """插件 manifest 声明的 Python 依赖缺失时，是否自动装到 `<plugin_dir>/.deps`（默认关）"""

    startup_timeout: float = 60.0
    health_interval: float = 30.0
    max_restart_attempts: int = 3
    stop_drain_timeout_ms: int = 3000
    host_watchdog_interval: float = 2.0
    extra_env: dict[str, str] = field(default_factory=dict)

    def build_env(self, ipc_address: str, session_token: str) -> dict[str, str]:
        """构造 Runner 子进程环境变量。"""

        env = os.environ.copy()
        env.update(
            {
                ENV_IPC_ADDRESS: ipc_address,
                ENV_SESSION_TOKEN: session_token,
                ENV_PLUGIN_DIRS: os.pathsep.join(str(path) for path in self.plugin_dirs),
                ENV_PLUGIN_TYPE_FILTER: self.plugin_type_filter,
                ENV_TRUSTED_PLUGIN_DIRS: "",
                ENV_HOST_VERSION: self.host_version,
                ENV_HOST_PID: str(os.getpid()),
                ENV_FORCE_PLUGIN_COMPATIBILITY: "1" if self.force_compatibility else "",
                ENV_EXTERNAL_PLUGIN_IDS: json.dumps({}, ensure_ascii=False),
                ENV_BLOCKED_PLUGIN_REASONS: json.dumps({}, ensure_ascii=False),
                ENV_RUNNER_GROUP: self.runner_group,
                ENV_INSTANCE_DIR: str(self.instance_dir),
                "MAIBOT_AUTO_INSTALL_DEPS": "1" if self.auto_install_plugin_deps else "",
                # 插件/日志里有中文，统一 UTF-8，避免在 GBK 控制台炸掉
                "PYTHONIOENCODING": "utf-8",
                "PYTHONUTF8": "1",
            }
        )
        env.update(self.extra_env)
        return env


class RunnerSupervisor:
    """管理一个 Runner 子进程的生命周期。"""

    def __init__(
        self,
        settings: RunnerSettings,
        rpc: HostRpcServer,
        ready_event: asyncio.Event,
        state_provider: Any,
    ) -> None:
        """初始化。

        Args:
            settings: 启动参数。
            rpc: 已启动的 RPC 服务端。
            ready_event: `runner.ready` 到达时由 Runtime 置位。
            state_provider: 返回当前加载状态 dict 的可调用对象，用于失败诊断。
        """

        self._settings = settings
        self._rpc = rpc
        self._ready_event = ready_event
        self._state_provider = state_provider

        self._process: asyncio.subprocess.Process | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._health_task: asyncio.Task[None] | None = None
        self._wait_task: asyncio.Task[None] | None = None
        self._job = WindowsJobObject()
        self._atexit_registered = False
        self._running = False
        self._restart_attempts = 0
        self._exit_reason = ""

    # ------------------------------------------------------------ 状态

    @property
    def pid(self) -> int | None:
        process = self._process
        if process is None or process.returncode is not None:
            return None
        return process.pid

    @property
    def is_alive(self) -> bool:
        process = self._process
        return process is not None and process.returncode is None

    @property
    def exit_reason(self) -> str:
        return self._exit_reason

    # ------------------------------------------------------------ 生命周期

    async def start(self) -> None:
        """拉起 Runner 并等待 `runner.ready`。"""

        if self._settings.runner_mode == "maibot":
            if not self._settings.source_dir.is_dir():
                raise RuntimeError(f"MaiBot 源码目录不存在: {self._settings.source_dir}")
            if not self._settings.python_executable.is_file():
                raise RuntimeError(f"MaiBot venv 的 python 不存在: {self._settings.python_executable}")
        self._running = True
        self._restart_attempts = 0
        await self._spawn()
        try:
            await self._wait_ready(self._settings.startup_timeout)
        except Exception:
            await self.shutdown(reason="startup_failed")
            raise

        self._health_task = asyncio.create_task(self._health_loop(), name="maibot-compat-health")

    async def shutdown(self, reason: str = "normal") -> None:
        """优雅停掉 Runner；必要时 terminate/kill。"""

        self._running = False
        self._exit_reason = reason

        if self._health_task is not None:
            self._health_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._health_task
            self._health_task = None

        process = self._process
        if process is None:
            return

        drain_ms = self._settings.stop_drain_timeout_ms
        if process.returncode is None and self._rpc.is_connected:
            payload = {"reason": reason, "drain_timeout_ms": drain_ms}
            for method in ("plugin.prepare_shutdown", "plugin.shutdown"):
                try:
                    await self._rpc.send_request(method, payload=payload, timeout_ms=drain_ms)
                except RpcError as exc:
                    logger.warning("Runner %s 失败: %s", method, exc.message)
                except Exception as exc:
                    logger.warning("Runner %s 异常: %s", method, exc)

        if process.returncode is None:
            try:
                await asyncio.wait_for(process.wait(), timeout=max(drain_ms / 1000.0, 1.0))
            except asyncio.TimeoutError:
                logger.warning("Runner 优雅退出超时，发送 terminate")
                with contextlib.suppress(ProcessLookupError):
                    process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=3.0)
                except asyncio.TimeoutError:
                    logger.warning("Runner terminate 超时，kill")
                    with contextlib.suppress(ProcessLookupError):
                        process.kill()
                    with contextlib.suppress(Exception):
                        await asyncio.wait_for(process.wait(), timeout=3.0)

        logger.info("Runner 已退出: pid=%s returncode=%s reason=%s", process.pid, process.returncode, reason)
        self._process = None

        if self._stderr_task is not None:
            if not self._stderr_task.done():
                self._stderr_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._stderr_task
            self._stderr_task = None

        if self._wait_task is not None:
            self._wait_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._wait_task
            self._wait_task = None

        self._job.close()

    async def restart(self, reason: str) -> bool:
        """整进程重启，受 `max_restart_attempts` 限制。"""

        if not self._running:
            return False
        if self._restart_attempts >= self._settings.max_restart_attempts:
            logger.error("Runner 重启次数已达上限(%s)，不再重启", self._settings.max_restart_attempts)
            return False

        self._restart_attempts += 1
        logger.warning("重启 Runner（第 %s 次），原因: %s", self._restart_attempts, reason)
        await self.shutdown(reason=reason)
        self._ready_event.clear()
        self._running = True
        try:
            await self._spawn()
            await self._wait_ready(self._settings.startup_timeout)
        except Exception as exc:
            logger.error("Runner 重启失败: %s: %s", type(exc).__name__, exc)
            await self.shutdown(reason="restart_failed")
            return False
        self._restart_attempts = 0
        if self._health_task is None or self._health_task.done():
            self._health_task = asyncio.create_task(self._health_loop(), name="maibot-compat-health")
        logger.info("Runner 已恢复")
        return True

    # ------------------------------------------------------------ 内部

    async def _spawn(self) -> None:
        settings = self._settings
        env = settings.build_env(self._rpc.address, self._rpc.session_token)
        settings.instance_dir.mkdir(parents=True, exist_ok=True)

        command: list[str]
        cwd: Path
        if settings.runner_mode == "embedded":
            from .env import resolve_runner_interpreter

            interpreter = await asyncio.to_thread(
                resolve_runner_interpreter,
                mode=settings.runner_env_mode,
                env_dir=settings.runner_env_dir,
                explicit_python=settings.runner_python,
                sdk_spec=settings.runner_sdk_spec,
                auto_install=settings.runner_env_auto_install,
            )
            env.update(interpreter.extra_env)
            logger.info("自带 Runner 解释器: %s", interpreter.describe())
            command = [
                str(interpreter.python),
                str(BOOTSTRAP_PATH),
                "--host-pid",
                str(os.getpid()),
                "--interval",
                f"{max(settings.host_watchdog_interval, 0.5):g}",
                "--module",
                EMBEDDED_RUNNER_MODULE,
            ]
            cwd = PLUGIN_ROOT
        else:
            interpreter_path, extra_env = resolve_interpreter(settings.python_executable)
            env.update(extra_env)
            command = [
                str(interpreter_path),
                str(BOOTSTRAP_PATH),
                "--host-pid",
                str(os.getpid()),
                "--interval",
                f"{max(settings.host_watchdog_interval, 0.5):g}",
                "--module",
                RUNNER_MODULE,
            ]
            cwd = settings.source_dir

        logger.info("拉起 Runner: %s (cwd=%s)", " ".join(command), cwd)
        self._process = await asyncio.create_subprocess_exec(
            *command,
            cwd=str(cwd),
            env=env,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        self._job.assign(self._process.pid)
        self._ensure_atexit_cleanup()

        assert self._process.stderr is not None
        self._stderr_task = asyncio.create_task(
            self._drain_stderr(self._process.stderr), name="maibot-compat-stderr"
        )
        self._wait_task = asyncio.create_task(self._watch_exit(), name="maibot-compat-wait")
        logger.info("Runner 已拉起: pid=%s", self._process.pid)

    async def _wait_ready(self, timeout: float) -> None:
        """等待 `runner.ready`。超时则附带进程状态报错。"""

        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            if self._ready_event.is_set():
                return
            process = self._process
            if process is None or process.returncode is not None:
                code = None if process is None else process.returncode
                raise RuntimeError(f"Runner 进程已退出（returncode={code}），未能就绪")
            if not self._rpc.is_connected:
                rejected = self._rpc.last_handshake_rejection
                if rejected:
                    raise RuntimeError(f"Runner 握手被拒绝: {rejected}")
            if asyncio.get_running_loop().time() >= deadline:
                state = self._state_provider()
                raise TimeoutError(
                    f"等待 Runner 就绪超时（{timeout:g}s）；当前状态: "
                    f"loaded={state.get('loaded')} failed={state.get('failed')}"
                )
            await asyncio.sleep(0.1)

    async def _drain_stderr(self, stream: asyncio.StreamReader) -> None:
        try:
            while True:
                line = await stream.readline()
                if not line:
                    return
                text = line.decode("utf-8", errors="replace").rstrip()
                if text:
                    logger.warning("[runner-stderr] %s", text)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("读取 Runner stderr 失败: %s", exc)

    async def _watch_exit(self) -> None:
        """Runner 意外退出时记录原因（重启由心跳循环负责，避免两条路径抢着重启）。"""

        process = self._process
        if process is None:
            return
        with contextlib.suppress(asyncio.CancelledError):
            returncode = await process.wait()
            if self._running and self._exit_reason == "":
                logger.error("Runner 进程意外退出: returncode=%s", returncode)
                self._exit_reason = f"runner_exited:{returncode}"

    async def _health_loop(self) -> None:
        interval = max(float(self._settings.health_interval), 5.0)
        while self._running:
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                return
            if not self._running:
                return

            if not self.is_alive or not self._rpc.is_connected:
                if await self.restart(reason="runner_process_missing"):
                    continue
                return

            try:
                response = await self._rpc.send_request("plugin.health", timeout_ms=int(interval * 1000))
            except RpcError as exc:
                logger.warning("Runner 健康检查失败: %s", exc.message)
                if await self.restart(reason="health_check_failed"):
                    continue
                return

            payload = response.get("payload") or {}
            if not payload.get("healthy", False):
                logger.warning("Runner 报告不健康: %s", payload)
                if await self.restart(reason="health_unhealthy"):
                    continue
                return

    def _ensure_atexit_cleanup(self) -> None:
        """解释器正常退出时的最后一次兜底（进程被强杀时由 Runner 内看门狗负责）。"""

        if self._atexit_registered:
            return
        self._atexit_registered = True
        job = self._job
        supervisor = self

        def _cleanup() -> None:
            job.close()
            pid = supervisor.pid
            if pid:
                _terminate_process(pid)

        atexit.register(_cleanup)


def resolve_interpreter(venv_python: Path) -> tuple[Path, dict[str, str]]:
    """解析真正要启动的解释器。

    Windows 上 `venv\\Scripts\\python.exe` 只是个转发器：它会把 base python 再拉起一次
    当孙进程，自己留作等待。直接用它启动会带来两个真实问题：
    1. `process.pid` 是转发器的 pid，杀它不会杀掉真正干活的孙进程 → 残留孤儿；
    2. 孙进程不继承转发器的控制台句柄设置。
    所以这里读 `pyvenv.cfg` 的 home，直接用 base python，并用 `__PYVENV_LAUNCHER__`
    让它仍把 venv 当作自己的 prefix（等价于转发器做的事）。

    Returns:
        (要启动的 python 路径, 需要补充的环境变量)
    """

    venv_python = venv_python.expanduser()
    if sys.platform != "win32":
        return venv_python, {}

    venv_root = venv_python.parent.parent
    config_path = venv_root / "pyvenv.cfg"
    if not config_path.is_file():
        return venv_python, {}

    home = ""
    try:
        for line in config_path.read_text(encoding="utf-8", errors="replace").splitlines():
            key, _, value = line.partition("=")
            if key.strip().lower() == "home":
                home = value.strip()
                break
    except OSError as exc:
        logger.warning("读取 %s 失败，回退到 venv 转发器: %s", config_path, exc)
        return venv_python, {}

    if not home:
        return venv_python, {}
    base_python = Path(home) / "python.exe"
    if not base_python.is_file():
        logger.warning("pyvenv.cfg 指向的 base python 不存在(%s)，回退到 venv 转发器", base_python)
        return venv_python, {}
    return base_python, {"__PYVENV_LAUNCHER__": str(venv_python)}


def _terminate_process(pid: int) -> bool:
    """按 PID 强杀进程（只用于 atexit 兜底，失败不影响主流程）。"""

    if pid <= 0:
        return False
    if sys.platform != "win32":
        try:
            os.kill(pid, 9)
            return True
        except OSError:
            return False
    try:
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        process_terminate = 0x0001
        handle = kernel32.OpenProcess(process_terminate, False, wintypes.DWORD(pid))
        if not handle:
            return False
        try:
            return bool(kernel32.TerminateProcess(handle, 1))
        finally:
            kernel32.CloseHandle(handle)
    except Exception:
        return False


class WindowsJobObject:
    """Windows Job Object 封装；非 Windows 或创建失败时退化为空操作。"""
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9

    def __init__(self) -> None:
        self._handle: int | None = None
        self._warned = False

    def _create(self) -> int | None:
        if sys.platform != "win32":
            return None
        try:
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

            class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
                _fields_ = [
                    ("PerProcessUserTimeLimit", wintypes.LARGE_INTEGER),
                    ("PerJobUserTimeLimit", wintypes.LARGE_INTEGER),
                    ("LimitFlags", wintypes.DWORD),
                    ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t),
                    ("ActiveProcessLimit", wintypes.DWORD),
                    ("Affinity", ctypes.c_size_t),
                    ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD),
                ]

            class IO_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("ReadOperationCount", ctypes.c_uint64),
                    ("WriteOperationCount", ctypes.c_uint64),
                    ("OtherOperationCount", ctypes.c_uint64),
                    ("ReadTransferCount", ctypes.c_uint64),
                    ("WriteTransferCount", ctypes.c_uint64),
                    ("OtherTransferCount", ctypes.c_uint64),
                ]

            class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
                _fields_ = [
                    ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
                    ("IoInfo", IO_COUNTERS),
                    ("ProcessMemoryLimit", ctypes.c_size_t),
                    ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t),
                    ("PeakJobMemoryUsed", ctypes.c_size_t),
                ]

            handle = kernel32.CreateJobObjectW(None, None)
            if not handle:
                raise ctypes.WinError(ctypes.get_last_error())

            info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
            info.BasicLimitInformation.LimitFlags = self.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            ok = kernel32.SetInformationJobObject(
                handle,
                self.JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                ctypes.byref(info),
                ctypes.sizeof(info),
            )
            if not ok:
                raise ctypes.WinError(ctypes.get_last_error())
            return int(handle)
        except Exception as exc:
            if not self._warned:
                logger.warning("创建 Job Object 失败（子进程仍有 terminate/atexit 兜底）: %s", exc)
                self._warned = True
            return None

    def assign(self, pid: int) -> None:
        """把子进程加入 job。"""

        if sys.platform != "win32":
            return
        if self._handle is None:
            self._handle = self._create()
        if self._handle is None:
            return
        try:
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            process_rights = 0x0100 | 0x0200  # PROCESS_SET_QUOTA | PROCESS_TERMINATE
            process_handle = kernel32.OpenProcess(process_rights, False, wintypes.DWORD(pid))
            if not process_handle:
                raise ctypes.WinError(ctypes.get_last_error())
            try:
                if not kernel32.AssignProcessToJobObject(self._handle, process_handle):
                    raise ctypes.WinError(ctypes.get_last_error())
            finally:
                kernel32.CloseHandle(process_handle)
        except Exception as exc:
            if not self._warned:
                logger.warning("把子进程加入 Job Object 失败（仍有 terminate/atexit 兜底）: %s", exc)
                self._warned = True

    def close(self) -> None:
        """关闭 job 句柄；KILL_ON_JOB_CLOSE 会顺手杀掉仍在运行的子进程。"""

        handle = self._handle
        if handle is None:
            return
        self._handle = None
        try:
            import ctypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.CloseHandle(handle)
        except Exception:
            pass
