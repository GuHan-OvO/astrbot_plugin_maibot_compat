# vendor/maibot_sdk —— MaiBot 插件 SDK（原样内置）

- 来源：PyPI `maibot-plugin-sdk` **2.23.0**（仓库 https://github.com/Mai-with-u/maibot-plugin-sdk ）
- 许可：**LGPL-3.0-only**，见 `maibot_sdk/LICENSE.txt`（本项目为 AGPL-3.0-or-later，LGPL 允许这样组合使用）
- 是否改动：**没有改动任何一行**。升级方式就是把新版本的同名目录整体替换进来：
  ```powershell
  pip download --no-deps -d %TEMP%\wheels maibot-plugin-sdk==<新版本>
  # 解压 wheel 里的 maibot_sdk/ 覆盖本目录
  ```
  LGPL 要求使用者能替换该库，这里以「独立目录 + 未修改源码」的形式满足。

## 为什么内置

自带 Runner 需要 `maibot_sdk`（`MaiBotPlugin` / `PluginContext` / 组件装饰器）。
它只依赖 `pydantic>=2`（AstrBot 自带），本身是纯 Python（约 700 KB），
所以直接内置可以让插件**不需要 MaiBot 源码、也不需要额外 venv/pip** 就能跑。

插件自己声明的第三方依赖不放在这里——那是 P2 的隔离安装目录（`runner_env`）。
