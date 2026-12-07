"""插件自有 Python 依赖的隔离安装（P2）。

策略：按 manifest 的 `python_package` 依赖，用 `pip install --target <plugin_dir>/.deps`
装到插件私有目录，Runner 导入插件前把 `.deps` 放到 `sys.path` 最前面。
既不污染 AstrBot venv，也不污染共享的 Runner 环境；卸载插件=删目录。

注意本机网络：`http(s)_proxy` 指向不通的端口会让 pip 卡在 metadata 下载，
所以这里沿用 `compat/env.py` 的做法——pip 子进程去掉代理变量。
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from pathlib import Path

from .manifest import PythonDependency

logger = logging.getLogger("maibot_compat.runner.deps")

DEPS_DIRNAME = ".deps"
INSTALL_TIMEOUT = 900.0


def deps_dir(plugin_dir: Path) -> Path:
    return plugin_dir / DEPS_DIRNAME


def activate_deps(plugin_dir: Path) -> Path | None:
    """把插件的私有依赖目录放到 `sys.path` 最前；不存在时返回 None。"""

    target = deps_dir(plugin_dir)
    if not target.is_dir():
        return None
    normalized = str(target)
    if normalized in sys.path:
        sys.path.remove(normalized)
    sys.path.insert(0, normalized)
    return target


def missing_packages(dependencies: list[PythonDependency]) -> list[str]:
    """粗判哪些包在当前解释器里 import 不到（只按顶层模块名判断）。"""

    missing: list[str] = []
    for dependency in dependencies:
        module_name = dependency.name.replace("-", "_").split("[", 1)[0]
        try:
            __import__(module_name)
        except Exception:
            missing.append(dependency.name)
    return missing


def install_dependencies(
    plugin_dir: Path,
    dependencies: list[PythonDependency],
    *,
    timeout: float = INSTALL_TIMEOUT,
) -> tuple[bool, str]:
    """把依赖装进 `<plugin_dir>/.deps`，返回 (成功, 说明)。"""

    if not dependencies:
        return True, "无依赖"
    target = deps_dir(plugin_dir)
    target.mkdir(parents=True, exist_ok=True)
    command = [
        sys.executable,
        "-m",
        "pip",
        "install",
        "--disable-pip-version-check",
        "--no-input",
        "--quiet",
        "--target",
        str(target),
    ]
    command.extend(_requirement(dependency) for dependency in dependencies)
    logger.info("安装插件私有依赖: %s -> %s", [dep.name for dep in dependencies], target)
    env = os.environ.copy()
    env.setdefault("PYTHONIOENCODING", "utf-8")
    env.setdefault("PYTHONUTF8", "1")
    for name in ("http_proxy", "https_proxy", "all_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        env.pop(name, None)
    try:
        result = subprocess.run(
            command,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            env=env,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return False, f"安装超时（{timeout:g}s）"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()[-600:]
        return False, f"pip 退出码 {result.returncode}: {detail}"
    activate_deps(plugin_dir)
    return True, "安装完成"


def _requirement(dependency: PythonDependency) -> str:
    spec = dependency.version_spec.strip()
    return f"{dependency.name}{spec}" if spec else dependency.name
