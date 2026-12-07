# astrbot_plugin_maibot_compat · MaiBot 插件兼容层

在 AstrBot 里**直接加载并运行 MaiBot 插件**。MaiBot 插件跑在 MaiBot 自己的 venv 子进程里
（`src/plugin_runtime/runner/runner_main.py`），宿主能力由 AstrBot 提供。

## 现在能做什么（P0）

- 搬了 MaiBot 的插件运行协议：信封（envelope）+ Host 侧 RPC 分发 + 握手 + 能力调用
- 实现了 3 个能力：`send.text`、`config.get`、`llm.generate`
- 能加载真实市场插件并把命令接起来（用市场插件 `apcrotedev.hyw`「何意味」验证过）

目前**没有**实现的能力（调用会返回 `E_METHOD_NOT_ALLOWED`，并在加载时打 warning）：
`chat.*`、`database.*`、`emoji.*`、`web.*`、`api.get/list`、`tool` 的 schema 校验等。
已接入（复用 AstrBot 现成接口）：`api.call`、`message.get_by_id`/`get_by_time*`、`maisaka.proactive.trigger`、`render.html2png`、`tool.register`/`tool.get_definitions`。
声明 `gateway.*` 的适配器类插件属于 D 档，`host.route_message` 直接拒绝。

## 硬约束（本实现怎么守）

| 约束 | 做法 |
|---|---|
| 不把 MaiBot 核心 import 进 AstrBot 进程 | 只重写协议这三层（`compat/protocol.py`、`compat/rpc.py`、`compat/capabilities.py`），不 import `src.*` |
| 不把 MaiBot 的依赖装进 AstrBot venv | 协议用纯 Python 的 `compat/msgpack_lite.py`（AstrBot venv 里没有 msgpack），插件依赖只会落在 MaiBot venv |
| `terminate()` 不保证被调用 | 三层兜底：Windows Job Object（KILL_ON_JOB_CLOSE）+ 宿主 `atexit` + **Runner 进程内的宿主存活看门狗**（`compat/runner_bootstrap.py`） |
| 已连 NapCat 时不能启用 MaiBot 的 OneBot 适配器 | 默认 `plugin_type_filter=not_adapter`，Runner 根本不加载声明 adapter 的插件 |

## 目录

```
main.py                     AstrBot 插件本体（Star 生命周期、消息入口、宿主能力实现）
compat/msgpack_lite.py      纯 Python MessagePack（编解码与官方 packb 逐字节对齐）
compat/protocol.py          信封 / 编解码 / 4 字节长度前缀分帧
compat/rpc.py               Host 侧 RPC 服务端（握手、方法分发、请求-响应关联）
compat/capabilities.py      send.text / config.get / llm.generate
compat/runtime.py           组件注册、命令匹配、invoke
compat/supervisor.py        子进程托管（解释器解析、Job Object、心跳、atexit）
compat/runner_bootstrap.py  Runner 入口包装 + 宿主存活看门狗
tests/                      协议对照测试、胶水测试、真实 Runner 验证宿主
```

## 安装

1. 把本目录放到 `<AstrBot 实例>/core/data/plugins/astrbot_plugin_maibot_compat/`
   （或用 dashboard 的插件上传热装）。
2. 改插件配置（默认值就是本机路径，换机器才需要改）：
   - `maibot_source_dir`：MaiBot 源码根目录（含 `src/plugin_runtime`）
   - `maibot_venv_python`：MaiBot venv 的 `python.exe`
   - `maibot_plugins_dir`：MaiBot 插件安装目录（留空 = 插件数据目录下的 `maibot_plugins`）
   - `maibot_instance_dir`：Runner 的数据/临时/日志目录（留空 = 插件数据目录下的 `maibot_instance`）
3. 装一个 MaiBot 插件：在 `maibot_plugins_dir` 下建一个子目录，放插件自己的
   `_manifest.json` + `plugin.py`（+ `config.toml`，记得把 `[plugin] enabled` 置为 `true`）。
4. 重载本插件（WebUI 保存配置即触发 reload，`initialize()` 是幂等的）。

`/maicompat` 查状态：就绪、Runner pid、已加载/失败插件、注册到的命令与声明能力。

## 验证

```powershell
# 协议层（与官方 msgpack 逐字节对照 + 信封 + 分帧）
<实例>\venv\Scripts\python.exe -m unittest discover -s tests -t . -v

# 真 Runner + 真市场插件（--plugins 指向装了 MaiBot 插件的根目录）
<实例>\venv\Scripts\python.exe tests\harness_host.py `
    --plugins <插件根目录> --instance <临时实例目录> --command hyw --text "/hyw"

# 宿主被强杀后 Runner 不残留
<实例>\venv\Scripts\python.exe tests\verify_orphan_guard.py `
    --plugins <插件根目录> --instance <临时实例目录>
```

`tests/fixtures/msgpack_crosscheck.json` 是 `tests/crosscheck_msgpack_gen.py` 用
**MaiBot venv 里真实的 msgpack** 生成的对照样本，改协议相关代码后要重生成。

### 在运行中的实例里验证（dashboard 通道，不需要测试插件）

登录 WebUI 同一个接口发一句话，等价于人在聊天框里输入：

```powershell
<实例>\venv\Scripts\python.exe tests\dashboard_chat_probe.py `
    --base http://127.0.0.1:<dashboard端口> --user astrbot --password <密码> `
    --message /hyw --expect 何意味
```

注意 `--password` 走命令行参数，不要写进任何文件。

### 装进一个隔离的临时实例（不动现网）

```powershell
<实例>\venv\Scripts\python.exe tests\run_instance_e2e.py --port <空闲端口> [--trigger /hyw]
```

它用 `ASTRBOT_ROOT` 把 data 指到 `C:\Github\.dsh-tmp\astrbot-test-root`，装好兼容层插件、
一个探针插件与市场插件，跑完自动结束进程树并检查 Runner 不残留。

## 已知限制

- **AstrBot 会剥掉 wake_prefix**：`waking_check` 阶段把 `event.message_str` 里的 `/` 去掉，
  原始文本留在 `event.message_obj.message_str`。本插件两种文本都试，所以 `^/hyw$` 这类
  MaiBot 正则才匹配得上——如果以后改这里，别只看 `event.message_str`。
- 命令匹配由本插件做（MaiBot 是在聊天核心里做的）：优先用组件声明的 `command_pattern` 正则，
  没有 pattern 时按 `name`/`aliases` 做前缀匹配。`chat_scope` 已生效，`platforms` 未做过滤
  （AstrBot 的平台名与 MaiBot 的 `napcat` 等不是一套）。
- `llm.generate` 只映射到 AstrBot 的 chat provider：`model_name` 能匹配 provider id 或模型名时用它，
  否则用当前会话/全局默认 provider；token 统计不回填。
- `config.get` 查的是 AstrBot 的全局配置（`plugin.*` 前缀指向本插件配置）。MaiBot 的
  `bot.*` / `model.*` 键没有对应物，会拿到调用方给的 default。
- 命令参数里的 `message` 是精简构造的 SessionMessage 字典，不是 MaiBot 的完整结构。
- 插件自带的 Python 依赖还没自动安装（P0 只验证了 `dependencies: []` 的插件）。

## 卸载

```powershell
# dashboard 里的「插件管理」点卸载，或走 API：
curl -X DELETE "<base>/api/v1/plugins/astrbot_plugin_maibot_compat" -H "Authorization: Bearer <token>"
```

卸载后 Runner 子进程会随 `terminate()` 结束；就算 `terminate()` 没被调用，
Runner 里的宿主存活看门狗也会在 2 秒内让它退出。
- `send.custom` 只支持 `text`/`image`/`emoji`/`face`/`at`/`record`；其它类型（`reply`/`file`/`dict`/自定义）**整条失败并返回错误**，不会降级成纯文本。
- **表情库为降级实现**：AstrBot 没有 MaiBot 那样的表情资产库，`emoji.get_all` 恒返回 `[]`、
  `emoji.get_count` 恒为 `0`；`emoji.get_random` / `emoji.get_by_description` 只在配置了 `emoji_dir`
  时按文件名匹配返回 base64，`emoji.get_emotions` / `emoji.get_info` 恒为空。

## 不兼容清单（明确不支持，不是待办）

> 覆盖率 452/480（94.2%）是「能力名可路由」口径。下表第 3~6 条是**能路由但为占位或明确报错**的实现，第 1、2、7 条是**结构性缺失**。看覆盖率数字时请一并读这张表。

1. **28 个适配器类插件**（声明 `gateway.*` / `register_platform_adapter`）：兼容层不注入虚拟 Platform，
   这类插件能加载但不工作。
2. **表达学习缺失**：`maisaka.reply.generate` 用宿主 LLM + 人格生成，**没有 MaiBot 的表达选择/学习链路**，
   语气与用词不保证与原 bot 一致。
3. **桌宠占位**：`desktop_pet.*` 5 项返回占位值（`running:false` / `animations:[]`），不驱动任何宠物进程。
4. **WebUI 自定义页面占位**：`custom_pages` / `declarative_basic` / `structured_arguments` 返回合法空 schema，
   面板里不会出现插件自定义页面。
5. **表情库降级**：`emoji.get_all` 恒 `[]`、`emoji.get_count` 恒 `0`；只有配了 `emoji_dir` 时
   `get_random` / `get_by_description` 能按文件名返回图片。
6. **组件启停不可用**：`component.disable` / `component.reload_plugin` 返回明确错误（AstrBot 未暴露启停 API）。
7. **注入依赖 webchat 回执桥接**：`maisaka.context.append(replyable=True)` 会注入事件（受总开关 + 10s 限频约束），
   并自建 back queue 把 bot 的回复转成主动消息落库（实测已走通，见进度文档 T36）。
   但该桥接是按 AstrBot webchat 适配器的内部结构实现的，**其他平台未验证**；桥接失败时退化为「只写历史」。
