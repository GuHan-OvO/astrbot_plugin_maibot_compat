"""MaiBot 插件 Manifest v2 的解析与校验（自带 Runner 用，不 import MaiBot）。

规则对齐 `MaiBot/src/plugin_runtime/runner/manifest_validator.py`：
- 必填字段齐备、未知字段一律报错（上游用 `extra="forbid"`）
- `id` 形如 `author.plugin`，只允许字母/数字/下划线 + 点号/横线分隔
- `version` / `host_application.*` / `sdk.*` 必须是严格三段式版本号
- `author.url`、`urls.repository`、`i18n.default_locale` 不能为空
- `capabilities` 去重、不能有空项
- `dependencies` 按 `type` 分为 `plugin` / `python_package` 两种

这里不用 pydantic：宿主侧（AstrBot 进程）也要能读清单做自检，
而校验规则本身足够简单，手写反而没有版本耦合。
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PLUGIN_ID_PATTERN = re.compile(r"^[A-Za-z0-9_]+(?:[.-][A-Za-z0-9_]+)+$")
_SEMVER_PATTERN = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:[-+][0-9A-Za-z.\-+]+)?$")
_URL_PATTERN = re.compile(r"^https?://\S+$", re.IGNORECASE)

MANIFEST_FILENAME = "_manifest.json"

_REQUIRED_TOP_LEVEL = (
    "manifest_version",
    "id",
    "version",
    "name",
    "description",
    "author",
    "license",
    "urls",
    "host_application",
    "sdk",
    "capabilities",
    "i18n",
)
_OPTIONAL_TOP_LEVEL = ("dependencies", "llm_providers", "plugin_type", "type", "display", "changelog")
_KNOWN_TOP_LEVEL = set(_REQUIRED_TOP_LEVEL) | set(_OPTIONAL_TOP_LEVEL)


class ManifestError(ValueError):
    """清单不合法。"""


@dataclass(frozen=True)
class VersionRange:
    """闭区间版本范围。"""

    min_version: str
    max_version: str

    def contains(self, version: str) -> bool:
        try:
            candidate = parse_version(version)
            return parse_version(self.min_version) <= candidate <= parse_version(self.max_version)
        except ValueError:
            return False


@dataclass(frozen=True)
class PluginDependency:
    """插件级依赖。"""

    plugin_id: str
    version_spec: str


@dataclass(frozen=True)
class PythonDependency:
    """Python 包依赖。"""

    name: str
    version_spec: str


@dataclass
class Manifest:
    """解析后的插件清单。"""

    plugin_id: str
    version: str
    name: str
    description: str
    author_name: str
    author_url: str
    license: str
    repository: str
    host_application: VersionRange
    sdk: VersionRange
    capabilities: list[str]
    plugin_type: str = "extension"
    default_locale: str = "zh-CN"
    supported_locales: list[str] = field(default_factory=list)
    dependencies: list[PluginDependency] = field(default_factory=list)
    python_dependencies: list[PythonDependency] = field(default_factory=list)
    llm_provider_client_types: list[str] = field(default_factory=list)
    changelog: str = ""

    @property
    def plugin_dependency_ids(self) -> list[str]:
        return [dependency.plugin_id for dependency in self.dependencies]


# ---------------------------------------------------------------- 版本


def parse_version(version: str) -> tuple[int, int, int]:
    """把版本号解析成三段整数元组，非法时抛 ValueError。"""

    match = _SEMVER_PATTERN.match(str(version or "").strip())
    if match is None:
        raise ValueError(f"不是严格三段式版本号: {version!r}")
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def is_valid_version(version: str) -> bool:
    try:
        parse_version(version)
    except ValueError:
        return False
    return True


def version_matches_specifier(version: str, spec: str) -> bool:
    """判断版本是否满足依赖表达式（PEP 440 的常用子集）。

    支持 `>= <= > < == !=`、逗号分隔的多条件、`x`/`*` 通配。
    遇到无法理解的条件时返回 True（与其拦掉，不如让插件自己报错）。
    """

    spec = str(spec or "").strip()
    if not spec:
        return True
    try:
        candidate = parse_version(version)
    except ValueError:
        return False

    for raw_clause in spec.split(","):
        clause = raw_clause.strip()
        if not clause:
            continue
        operator = "=="
        for prefix in (">=", "<=", "==", "!=", "~=", ">", "<"):
            if clause.startswith(prefix):
                operator = prefix
                clause = clause[len(prefix) :].strip()
                break
        clause = clause.replace("*", "0").replace("x", "0").replace("X", "0")
        try:
            target = parse_version(clause)
        except ValueError:
            continue
        if operator == ">=" and candidate < target:
            return False
        if operator == "<=" and candidate > target:
            return False
        if operator == ">" and candidate <= target:
            return False
        if operator == "<" and candidate >= target:
            return False
        if operator == "==" and candidate != target:
            return False
        if operator == "!=" and candidate == target:
            return False
        if operator == "~=" and candidate[:2] != target[:2]:
            return False
    return True


# ---------------------------------------------------------------- 解析


def _require_mapping(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ManifestError(f"字段 {name} 必须是对象")
    return value


def _require_text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ManifestError(f"字段 {name} 校验失败: 不能为空")
    return value.strip()


def _reject_unknown(mapping: dict[str, Any], allowed: set[str], name: str) -> None:
    unknown = sorted(set(mapping) - allowed)
    if unknown:
        raise ManifestError(f"字段 {name} 存在不支持的子字段: {', '.join(unknown)}")


def _parse_version_range(raw: Any, name: str) -> VersionRange:
    mapping = _require_mapping(raw, name)
    _reject_unknown(mapping, {"min_version", "max_version"}, name)
    minimum = _require_text(mapping.get("min_version"), f"{name}.min_version")
    maximum = _require_text(mapping.get("max_version"), f"{name}.max_version")
    if not is_valid_version(minimum) or not is_valid_version(maximum):
        raise ManifestError(f"字段 {name} 的版本号必须为严格三段式，例如 1.0.0")
    if parse_version(minimum) > parse_version(maximum):
        raise ManifestError(f"字段 {name}.min_version 不能大于 max_version")
    return VersionRange(min_version=minimum, max_version=maximum)


def _parse_dependencies(raw: Any) -> tuple[list[PluginDependency], list[PythonDependency]]:
    plugin_dependencies: list[PluginDependency] = []
    python_dependencies: list[PythonDependency] = []
    if raw is None:
        return plugin_dependencies, python_dependencies
    if not isinstance(raw, list):
        raise ManifestError("字段 dependencies 必须是数组")
    for index, item in enumerate(raw):
        entry = _require_mapping(item, f"dependencies[{index}]")
        dependency_type = str(entry.get("type") or "").strip()
        if dependency_type == "plugin":
            _reject_unknown(entry, {"type", "id", "version_spec"}, f"dependencies[{index}]")
            plugin_id = _require_text(entry.get("id"), f"dependencies[{index}].id")
            if not PLUGIN_ID_PATTERN.fullmatch(plugin_id):
                raise ManifestError(f"dependencies[{index}].id 格式非法: {plugin_id!r}")
            plugin_dependencies.append(
                PluginDependency(
                    plugin_id=plugin_id,
                    version_spec=str(entry.get("version_spec") or "").strip(),
                )
            )
        elif dependency_type == "python_package":
            _reject_unknown(entry, {"type", "name", "version_spec"}, f"dependencies[{index}]")
            python_dependencies.append(
                PythonDependency(
                    name=_require_text(entry.get("name"), f"dependencies[{index}].name"),
                    version_spec=str(entry.get("version_spec") or "").strip(),
                )
            )
        else:
            raise ManifestError(f"dependencies[{index}].type 不支持: {dependency_type!r}")
    return plugin_dependencies, python_dependencies


def parse_manifest(data: dict[str, Any]) -> Manifest:
    """把 `_manifest.json` 的字典解析成 `Manifest`，不合法时抛 ManifestError。"""

    if not isinstance(data, dict):
        raise ManifestError("清单根节点必须是对象")
    _reject_unknown(data, _KNOWN_TOP_LEVEL, "manifest")

    missing = [key for key in _REQUIRED_TOP_LEVEL if key not in data]
    if missing:
        raise ManifestError(f"缺少必需字段: {', '.join(missing)}")

    if data.get("manifest_version") != 2:
        raise ManifestError(f"不支持的 manifest_version: {data.get('manifest_version')!r}（当前只支持 2）")

    plugin_id = _require_text(data.get("id"), "id")
    if not PLUGIN_ID_PATTERN.fullmatch(plugin_id):
        raise ManifestError("字段 id 校验失败: 必须用字母/数字/下划线，并以点号或横线分隔，例如 github.author.plugin")

    version = _require_text(data.get("version"), "version")
    if not is_valid_version(version):
        raise ManifestError("字段 version 校验失败: 必须为严格三段式版本号，例如 1.0.0")

    author = _require_mapping(data.get("author"), "author")
    _reject_unknown(author, {"name", "url"}, "author")
    author_url = _require_text(author.get("url"), "author.url")
    if not _URL_PATTERN.match(author_url):
        raise ManifestError("字段 author.url 校验失败: 必须是 http(s) 地址")

    urls = _require_mapping(data.get("urls"), "urls")
    _reject_unknown(urls, {"repository", "homepage", "documentation", "issues"}, "urls")
    repository = _require_text(urls.get("repository"), "urls.repository")
    if not _URL_PATTERN.match(repository):
        raise ManifestError("字段 urls.repository 校验失败: 必须是 http(s) 地址")
    for optional_key in ("homepage", "documentation", "issues"):
        if optional_key in urls and urls[optional_key] is not None:
            _require_text(urls[optional_key], f"urls.{optional_key}")

    i18n = _require_mapping(data.get("i18n"), "i18n")
    _reject_unknown(i18n, {"default_locale", "locales_path", "supported_locales"}, "i18n")
    default_locale = _require_text(i18n.get("default_locale"), "i18n.default_locale")
    supported_locales = i18n.get("supported_locales") or []
    if not isinstance(supported_locales, list):
        raise ManifestError("字段 i18n.supported_locales 必须是数组")

    capabilities_raw = data.get("capabilities")
    if not isinstance(capabilities_raw, list):
        raise ManifestError("字段 capabilities 必须是数组")
    capabilities: list[str] = []
    for capability in capabilities_raw:
        normalized = str(capability or "").strip()
        if not normalized:
            raise ManifestError("capabilities 中存在空能力名")
        if normalized not in capabilities:
            capabilities.append(normalized)

    plugin_dependencies, python_dependencies = _parse_dependencies(data.get("dependencies"))

    llm_providers = data.get("llm_providers") or []
    if not isinstance(llm_providers, list):
        raise ManifestError("字段 llm_providers 必须是数组")
    llm_client_types = [
        str(item.get("client_type") or "").strip()
        for item in llm_providers
        if isinstance(item, dict) and str(item.get("client_type") or "").strip()
    ]

    return Manifest(
        plugin_id=plugin_id,
        version=version,
        name=_require_text(data.get("name"), "name"),
        description=_require_text(data.get("description"), "description"),
        author_name=_require_text(author.get("name"), "author.name"),
        author_url=author_url,
        license=_require_text(data.get("license"), "license"),
        repository=repository,
        host_application=_parse_version_range(data.get("host_application"), "host_application"),
        sdk=_parse_version_range(data.get("sdk"), "sdk"),
        capabilities=capabilities,
        plugin_type=str(data.get("plugin_type") or data.get("type") or "extension").strip().lower()
        or "extension",
        default_locale=default_locale,
        supported_locales=[str(item) for item in supported_locales],
        dependencies=plugin_dependencies,
        python_dependencies=python_dependencies,
        llm_provider_client_types=llm_client_types,
        changelog=str(data.get("changelog") or ""),
    )


def load_manifest(plugin_dir: Path) -> tuple[Manifest | None, str]:
    """读取并校验插件目录里的 `_manifest.json`。

    Returns:
        (Manifest | None, 错误文本)；解析成功时错误文本为空。
    """

    manifest_path = plugin_dir / MANIFEST_FILENAME
    if not manifest_path.is_file():
        return None, f"缺少 {MANIFEST_FILENAME}"
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, f"读取 {MANIFEST_FILENAME} 失败: {exc}"
    try:
        return parse_manifest(raw), ""
    except ManifestError as exc:
        return None, str(exc)


def read_raw_plugin_type(plugin_dir: Path) -> str:
    """在完整校验前轻量读取 plugin_type，用于类型过滤。"""

    try:
        raw = json.loads((plugin_dir / MANIFEST_FILENAME).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return "extension"
    if not isinstance(raw, dict):
        return "extension"
    return str(raw.get("plugin_type") or raw.get("type") or "extension").strip().lower() or "extension"


def check_compatibility(
    manifest: Manifest,
    *,
    host_version: str,
    sdk_version: str,
    force: bool,
) -> tuple[list[str], list[str]]:
    """校验 Host / SDK 版本区间，返回 (错误列表, 警告列表)。"""

    errors: list[str] = []
    warnings: list[str] = []

    if force:
        warnings.append(
            "已开启强制插件兼容，跳过版本校验"
            f"（插件声明 Host {manifest.host_application.min_version}-{manifest.host_application.max_version}、"
            f"SDK {manifest.sdk.min_version}-{manifest.sdk.max_version}，"
            f"当前 Host {host_version} / SDK {sdk_version}）"
        )
        return errors, warnings

    if not manifest.host_application.contains(host_version):
        errors.append(
            f"Host 版本不兼容: {host_version} 不在 "
            f"[{manifest.host_application.min_version}, {manifest.host_application.max_version}] 内"
        )
    if not manifest.sdk.contains(sdk_version):
        warnings.append(
            f"SDK 版本超出插件声明范围，已放行: {sdk_version} 不在 "
            f"[{manifest.sdk.min_version}, {manifest.sdk.max_version}] 内"
        )
    return errors, warnings
