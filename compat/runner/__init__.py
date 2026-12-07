"""自带 Runner：让 MaiBot 插件不再依赖 MaiBot 源码树。

对齐的上游契约只有两处：
- `_manifest.json`（Manifest v2，见 `compat/runner/manifest.py`）
- `maibot_sdk`（PyPI 包 `maibot-plugin-sdk`，提供 `MaiBotPlugin` / `PluginContext` / 组件装饰器）

模块划分：
- `manifest`：清单解析与版本区间校验
- `loader`：扫描目录、导入 `plugin.py`、校验 SDK 契约
- `config_store`：插件 `config.toml` 的读、归一化、写
- `client`：Runner 侧 RPC 客户端（连宿主 / 握手 / 请求响应 / 广播）
- `entry`：进程入口，装配以上并跑插件生命周期
"""
