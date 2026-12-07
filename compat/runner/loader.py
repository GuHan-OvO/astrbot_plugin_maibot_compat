"""插件发现与导入（自带 Runner 用）。

对齐 `MaiBot/src/plugin_runtime/runner/plugin_loader.py` 的关键行为：
- 插件目录的判定：目录里同时有 `plugin.py`（存在即可）→ 读 `_manifest.json` 校验
- 导入方式：`spec_from_file_location(module, plugin.py, submodule_search_locations=[plugin_dir])`，
  并临时把插件父目录放进 `sys.path`（插件可能 import 同目录的兄弟模块）
- 实例化：优先 `create_plugin()`，否则走旧版 `BasePlugin` + SDK 的 `LegacyPluginAdapter`
- 契约校验：`on_load` / `on_unload` / `on_config_update` 必须被覆盖，订阅声明必须合法
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator

from . import manifest as manifest_module
from .manifest import Manifest

PLUGIN_ENTRY_FILENAME = "plugin.py"
RESERVED_DIR_NAMES = {"__pycache__", ".git", ".github", "node_modules", ".venv", "venv"}


@dataclass
class PluginCandidate:
    """扫描阶段发现的候选插件。"""

    plugin_dir: Path
    manifest: Manifest
    plugin_path: Path

    @property
    def plugin_id(self) -> str:
        return self.manifest.plugin_id


@dataclass
class LoadedPlugin:
    """已导入成功的插件（尚未注入上下文/执行 on_load）。"""

    plugin_id: str
    plugin_dir: Path
    module_name: str
    instance: Any
    manifest: Manifest
    component_handlers: dict[str, str] = field(default_factory=dict)
    llm_provider_handlers: dict[str, str] = field(default_factory=dict)
    explicitly_disabled: bool = False
    config_error: str = ""


class PluginLoader:
    """负责发现、过滤、导入插件。"""

    def __init__(self, *, plugin_type_filter: str = "") -> None:
        self._plugin_type_filter = str(plugin_type_filter or "").strip().lower()
        self._compat_hook_installed = False

    # ------------------------------------------------------------ 发现

    def discover(
        self,
        plugin_dirs: list[Path],
    ) -> tuple[dict[str, PluginCandidate], dict[str, str]]:
        """扫描目录，返回 (候选插件, 失败原因)。"""

        candidates: dict[str, PluginCandidate] = {}
        failures: dict[str, str] = {}
        duplicates: dict[str, list[Path]] = {}

        for base_dir in plugin_dirs:
            if not base_dir.is_dir():
                failures[f"<dir>{base_dir}"] = f"插件目录不存在: {base_dir}"
                continue
            for plugin_dir in sorted(entry for entry in base_dir.iterdir() if entry.is_dir()):
                if plugin_dir.name in RESERVED_DIR_NAMES:
                    continue
                plugin_path = plugin_dir / PLUGIN_ENTRY_FILENAME
                if not plugin_path.is_file():
                    continue
                if not self._matches_type_filter(plugin_dir):
                    continue

                manifest, error = manifest_module.load_manifest(plugin_dir)
                if manifest is None:
                    plugin_id = self._guess_plugin_id(plugin_dir)
                    failures[plugin_id] = f"manifest 校验失败: {error}"
                    continue
                if manifest.plugin_id in duplicates:
                    duplicates[manifest.plugin_id].append(plugin_dir)
                    candidates.pop(manifest.plugin_id, None)
                    continue
                previous = candidates.get(manifest.plugin_id)
                if previous is not None:
                    duplicates[manifest.plugin_id] = [previous.plugin_dir, plugin_dir]
                    candidates.pop(manifest.plugin_id, None)
                    continue
                candidates[manifest.plugin_id] = PluginCandidate(
                    plugin_dir=plugin_dir, manifest=manifest, plugin_path=plugin_path
                )

        for plugin_id, paths in duplicates.items():
            failures[plugin_id] = "检测到重复插件 ID: " + ", ".join(str(path) for path in paths)
        return candidates, failures

    def _matches_type_filter(self, plugin_dir: Path) -> bool:
        mode = self._plugin_type_filter
        if not mode:
            return True
        plugin_type = manifest_module.read_raw_plugin_type(plugin_dir)
        if mode == "not_adapter":
            return plugin_type != "adapter"
        if mode == "trusted_or_adapter":
            return plugin_type == "adapter"
        return plugin_type == mode

    @staticmethod
    def _guess_plugin_id(plugin_dir: Path) -> str:
        try:
            raw = json.loads(
                (plugin_dir / manifest_module.MANIFEST_FILENAME).read_text(encoding="utf-8")
            )
            if isinstance(raw, dict) and raw.get("id"):
                return str(raw["id"])
        except Exception:
            pass
        return f"<dir>{plugin_dir.name}"

    # ------------------------------------------------------------ 导入

    def import_plugin(self, candidate: PluginCandidate) -> LoadedPlugin:
        """导入插件模块并实例化；失败时抛异常。"""

        self._ensure_compat_hook()
        module_name = self._module_name(candidate.plugin_id)
        spec = importlib.util.spec_from_file_location(
            module_name,
            str(candidate.plugin_path),
            submodule_search_locations=[str(candidate.plugin_dir)],
        )
        if spec is None or spec.loader is None:
            raise ImportError(f"无法为 {candidate.plugin_path} 创建模块 spec")

        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        try:
            with self._temporary_sys_path(candidate.plugin_dir.parent):
                spec.loader.exec_module(module)

                create_plugin = getattr(module, "create_plugin", None)
                if create_plugin is not None:
                    instance = create_plugin()
                    self._validate_sdk_contract(candidate.plugin_id, instance)
                    return LoadedPlugin(
                        plugin_id=candidate.plugin_id,
                        plugin_dir=candidate.plugin_dir,
                        module_name=module_name,
                        instance=instance,
                        manifest=candidate.manifest,
                    )

                legacy_instance = self._try_load_legacy(module, candidate.plugin_id)
                if legacy_instance is not None:
                    return LoadedPlugin(
                        plugin_id=candidate.plugin_id,
                        plugin_dir=candidate.plugin_dir,
                        module_name=module_name,
                        instance=legacy_instance,
                        manifest=candidate.manifest,
                    )
                raise ImportError("插件缺少 create_plugin 工厂函数，且未检测到旧版 BasePlugin")
        except BaseException:
            sys.modules.pop(module_name, None)
            raise

    def unload_modules(self, loaded: LoadedPlugin) -> None:
        """从 sys.modules 里清掉这个插件的模块，便于重载。"""

        prefix = loaded.module_name
        for name in [
            key for key in sys.modules if key == prefix or key.startswith(prefix + ".")
        ]:
            sys.modules.pop(name, None)

    @staticmethod
    def _module_name(plugin_id: str) -> str:
        safe = "".join(character if character.isalnum() or character == "_" else "_" for character in plugin_id)
        return f"maibot_compat_plugin_{safe}"

    @staticmethod
    @contextlib.contextmanager
    def _temporary_sys_path(path: Path) -> Iterator[None]:
        normalized = str(path.resolve())
        inserted = normalized not in sys.path
        if inserted:
            sys.path.insert(0, normalized)
        try:
            yield
        finally:
            if inserted:
                with contextlib.suppress(ValueError):
                    sys.path.remove(normalized)

    def _ensure_compat_hook(self) -> None:
        """安装旧版 `src.plugin_system` 导入钩子（幂等，缺失就跳过）。"""

        if self._compat_hook_installed:
            return
        self._compat_hook_installed = True
        try:
            from maibot_sdk.compat._import_hook import install_hook
        except ImportError:
            return
        with contextlib.suppress(Exception):
            install_hook()

    @staticmethod
    def _validate_sdk_contract(plugin_id: str, instance: Any) -> None:
        """校验 SDK 插件必须覆盖的生命周期方法。"""

        try:
            from maibot_sdk.plugin import MaiBotPlugin
        except ImportError:
            return
        if not isinstance(instance, MaiBotPlugin):
            return
        if type(instance).on_load is MaiBotPlugin.on_load:
            raise TypeError(f"插件 {plugin_id} 必须实现 on_load()")
        if type(instance).on_unload is MaiBotPlugin.on_unload:
            raise TypeError(f"插件 {plugin_id} 必须实现 on_unload()")
        if type(instance).on_config_update is MaiBotPlugin.on_config_update:
            raise TypeError(f"插件 {plugin_id} 必须实现 on_config_update()")
        instance.get_config_reload_subscriptions()

    @staticmethod
    def _try_load_legacy(module: Any, plugin_id: str) -> Any:
        """旧版插件（`@register_plugin` 标记的 BasePlugin 子类）走 SDK 适配器。"""

        legacy_class = getattr(module, "_legacy_plugin_class", None)
        if legacy_class is None:
            try:
                from maibot_sdk.compat.base.base_plugin import BasePlugin as LegacyBasePlugin
            except ImportError:
                return None
            for attribute in dir(module):
                candidate = getattr(module, attribute, None)
                if (
                    isinstance(candidate, type)
                    and issubclass(candidate, LegacyBasePlugin)
                    and candidate is not LegacyBasePlugin
                ):
                    legacy_class = candidate
                    break
        if legacy_class is None:
            return None
        try:
            from maibot_sdk.compat.legacy_adapter import LegacyPluginAdapter

            return LegacyPluginAdapter(legacy_class())
        except Exception:
            return None
