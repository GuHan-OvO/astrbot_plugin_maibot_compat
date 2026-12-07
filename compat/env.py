"""Runner 运行环境解析：默认直接用宿主解释器 + 内置的 `maibot_sdk`。

三种模式：
- `vendored`（默认）：宿主解释器（venv 的 base python）+ `PYTHONPATH=<插件目录>/vendor`。
  插件内置了 `maibot_sdk`（纯 Python，LGPL-3.0-only，未改动），因此**不需要 MaiBot 源码、
  也不需要额外 venv 或 pip**。代价：插件自己的第三方依赖不能随便装（留给 P2 的隔离目录）。
- `venv`：建一个专用 venv 并 `pip install maibot-plugin-sdk`，隔离性最好，但首次需要网络。
- `configured`：用户用 `runner_python` 指定一个已装好 SDK 的解释器。

注意：`venv` 模式在本机遇到过 pip 卡在 `*.whl.metadata` 下载的问题（环境代理所致），
所以默认不走它；`vendored` 模式完全不碰网络。
"""

from __future__ import annotations

import logging
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from .supervisor import PLUGIN_ROOT, resolve_interpreter

logger = logging.getLogger("maibot_compat.env")

DEFAULT_SDK_SPEC = "maibot-plugin-sdk>=2.23.0,<3"
MARKER_FILENAME = ".maibot_sdk_ready"
VENDOR_DIR = PLUGIN_ROOT / "vendor"
VENV_CREATE_TIMEOUT = 180.0
PIP_INSTALL_TIMEOUT = 900.0
_VERSION_PATTERN = re.compile(r"""__version__\s*=\s*["']([^"']+)["']""")


@dataclass
class RunnerInterpreter:
    """自带 Runner 要用的解释器与环境变量。"""

    python: Path
    extra_env: dict[str, str]
    source: str
    sdk_version: str = ""

    def describe(self) -> str:
        return f"{self.source}: {self.python} (sdk={self.sdk_version or '?'})"


def resolve_runner_interpreter(
    *,
    mode: str = "vendored",
    env_dir: Path | None = None,
    explicit_python: Path | None = None,
    sdk_spec: str = DEFAULT_SDK_SPEC,
    auto_install: bool = True,
) -> RunnerInterpreter:
    """按模式解析解释器；失败抛 RuntimeError（信息给到可操作的建议）。"""

    mode = (mode or "vendored").strip().lower()
    if explicit_python is not None:
        if not explicit_python.is_file():
            raise RuntimeError(f"配置的运行解释器不存在: {explicit_python}")
        python, extra_env = resolve_interpreter(explicit_python)
        merged = dict(extra_env)
        merged.update(_vendor_pythonpath())
        return RunnerInterpreter(
            python=python, extra_env=merged, source="configured", sdk_version=_vendored_sdk_version()
        )

    if mode == "venv":
        if env_dir is None:
            raise RuntimeError("venv 模式需要 runner_env_dir")
        return _resolve_venv(env_dir=env_dir, sdk_spec=sdk_spec, auto_install=auto_install)

    return _resolve_vendored()


def _resolve_vendored() -> RunnerInterpreter:
    """宿主解释器 + 内置 SDK。"""

    if not (VENDOR_DIR / "maibot_sdk" / "__init__.py").is_file():
        raise RuntimeError(
            f"内置 SDK 缺失: {VENDOR_DIR / 'maibot_sdk'}（应随插件一起分发，见 vendor/README.md）"
        )
    try:
        import pydantic  # noqa: F401  仅用于确认宿主环境满足 SDK 的依赖
    except ImportError as exc:  # pragma: no cover - AstrBot 一定带 pydantic
        raise RuntimeError(f"宿主环境缺少 pydantic（SDK 需要 >=2）: {exc}") from exc

    python, extra_env = resolve_interpreter(Path(sys.executable))
    merged = dict(extra_env)
    merged.update(_vendor_pythonpath())
    return RunnerInterpreter(
        python=python, extra_env=merged, source="vendored", sdk_version=_vendored_sdk_version()
    )


def _vendor_pythonpath() -> dict[str, str]:
    entries = [str(VENDOR_DIR)]
    existing = str(os.environ.get("PYTHONPATH", "") or "")
    if existing:
        entries.extend(entry for entry in existing.split(os.pathsep) if entry and entry != str(VENDOR_DIR))
    return {"PYTHONPATH": os.pathsep.join(entries)}


def _vendored_sdk_version() -> str:
    try:
        text = (VENDOR_DIR / "maibot_sdk" / "__init__.py").read_text(encoding="utf-8")
    except OSError:
        return ""
    match = _VERSION_PATTERN.search(text)
    return match.group(1) if match else ""


# ---------------------------------------------------------------- venv 模式


def venv_python_path(env_dir: Path) -> Path:
    if sys.platform == "win32":
        return env_dir / "Scripts" / "python.exe"
    return env_dir / "bin" / "python"


def _resolve_venv(*, env_dir: Path, sdk_spec: str, auto_install: bool) -> RunnerInterpreter:
    env_dir = env_dir.expanduser()
    python_path = venv_python_path(env_dir)
    marker = env_dir / MARKER_FILENAME
    if python_path.is_file() and marker.is_file():
        python, extra_env = resolve_interpreter(python_path)
        return RunnerInterpreter(
            python=python,
            extra_env=extra_env,
            source="venv",
            sdk_version=marker.read_text(encoding="utf-8", errors="replace").strip(),
        )
    if not auto_install:
        raise RuntimeError(
            f"自带 Runner 的 venv 不存在: {env_dir}"
            "（可开启 runner_env_auto_install，或把 runner_env_mode 设为 vendored）"
        )

    logger.info("创建 Runner 专用 venv: %s", env_dir)
    _create_venv(env_dir)
    version = _install_sdk(python_path, sdk_spec)
    marker.write_text(version, encoding="utf-8")
    logger.info("Runner venv 就绪: sdk=%s", version)
    python, extra_env = resolve_interpreter(python_path)
    return RunnerInterpreter(python=python, extra_env=extra_env, source="venv", sdk_version=version)


def _base_interpreter() -> Path:
    interpreter, _ = resolve_interpreter(Path(sys.executable))
    return interpreter


def _create_venv(env_dir: Path) -> None:
    env_dir.parent.mkdir(parents=True, exist_ok=True)
    command = [str(_base_interpreter()), "-m", "venv", str(env_dir)]
    logger.info("执行: %s", " ".join(command))
    result = _run(command, timeout=VENV_CREATE_TIMEOUT)
    if result.returncode != 0:
        raise RuntimeError(
            f"创建 venv 失败（exit={result.returncode}）: {(result.stderr or result.stdout).strip()[-800:]}"
        )


def _install_sdk(python_path: Path, sdk_spec: str) -> str:
    command = [
        str(python_path),
        "-m",
        "pip",
        "install",
        "--disable-pip-version-check",
        "--no-input",
        "--quiet",
        sdk_spec,
    ]
    logger.info("安装插件 SDK: %s", sdk_spec)
    result = _run(command, timeout=PIP_INSTALL_TIMEOUT)
    if result.returncode != 0:
        raise RuntimeError(
            "安装 maibot-plugin-sdk 失败（需要网络）"
            f"（exit={result.returncode}）: {(result.stderr or result.stdout).strip()[-800:]}"
        )
    probe = _run(
        [str(python_path), "-c", "import maibot_sdk;print(getattr(maibot_sdk, '__version__', ''))"],
        timeout=60,
    )
    if probe.returncode != 0:
        raise RuntimeError(f"安装后仍无法导入 maibot_sdk: {(probe.stderr or '').strip()[-400:]}")
    return (probe.stdout or "").strip() or "unknown"


def _run(command: list[str], *, timeout: float) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.setdefault("PYTHONIOENCODING", "utf-8")
    env.setdefault("PYTHONUTF8", "1")
    env.pop("PYTHONPATH", None)
    # 本机的 http(s)_proxy 指向一个不通的本地端口，会让 pip 卡在 metadata 下载上；
    # 直连可用，所以这里对 pip 的子进程去掉代理（失败时上层会重试并保留代理）。
    for name in ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        env.pop(name, None)
    try:
        return subprocess.run(
            command,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            env=env,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"命令超时（{timeout:g}s）: {' '.join(command)}") from exc
