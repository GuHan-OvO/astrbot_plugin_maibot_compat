# B 档（需要转述）能力方案

> 工程：`C:\Github\astrbot_plugin_maibot_compat`
> 定稿：2026-12-01。范围：AstrBot 有对应物、但语义不同、需要「转述」的能力。
> 不做：`maisaka.*`（Planner/Replyer 无对应物）、`desktop_pet.*`、`gateway.*`/适配器类。

## 1. 范围与总量

| 域 | 种类 | 调用点 | 结论 |
|---|---|---|---|
| `chat.*` | 8 | **285** | 主体，占 B 档 84% |
| `knowledge.search` | 1 | 14 | 语义不同，只能形似 |
| `emoji.*` | 5 | 18 | AstrBot 无资产库 → 降级 |
| `web.search` / `web.fetch` | 2 | 14 | fetch 可做；search 需外部后端 |
| `personality.get_current` | 1 | 4 | 可映射 |
| `person.get_id_by_name` | 1 | 3 | 依赖平台成员表 |
| `send_message` / `send.command` / `hook.send_service.before_send` | 3 | 6 | 便宜，顺手做 |

**总量：约 6 天**（含 0.5 天设计）。

## 2. 共性设计（B0，0.5 天）

### 2.1 `stream_id ↔ unified_msg_origin` 双向映射

「查得到会话但发错地方」是这一档最大的事故源，所以先建地基。

- AstrBot 侧：umo 形如 `platform_id:MessageType:session_id`
  （例：`aiocqhttp:GroupMessage:123456`、`webchat:FriendMessage:webchat!user!conv`）
- MaiBot 侧：`stream_id` 有它自己的编码，**必须读**
  `C:\Github\MaiBot\src\plugin_runtime\capabilities\core.py` 的 `_cap_chat_*` 抄规则，不要按猜的写
- 新增 `compat/streams.py`：`StreamRegistry`
  - `umo → stream_id`：解析后按 MaiBot 规则编码
  - `stream_id → umo`：反向解码
  - 数据源：`platform_manager.platform_insts`（在线）+ `platform_message_history`（历史 distinct）
  - 缓存 60s；`open_session` 与新消息到达时失效

### 2.2 字段对齐表

`ChatStream` 的字段（`stream_id / platform / session_id / is_group_session / group_id / user_id / group_name / user_name / account_id`）
必须与 MaiBot 结构一一对齐；**对不齐的字段显式返回 null 并在本文档记录**，不许自创字段名。

### 2.3 平台能力矩阵

不可用时返回明确错误，**不要返回空假装成功**：

| 能力 | aiocqhttp | webchat | telegram 等 |
|---|---|---|---|
| `get_stream_by_group_id` | 可用（session_id 即群号） | 不可用（无群概念） | 可用 |
| `get_avatar` | `get_stranger_info` / `get_group_member_info` | 不可用 | 视适配器 |
| `open_session` | 可用 | 可用 | 可用 |

## 3. 逐能力方案

### 3.1 `chat.*`（8 种 / 285）

| 能力 | 实现路径 | 失败模式 | 估时 |
|---|---|---|---|
| `get_all_streams` | StreamRegistry 全量（在线 + 历史 distinct） | 无数据 → `[]` + note | 0.5d |
| `get_group_streams` / `get_private_streams` | 同上按 `is_group_session` 过滤 | 同上 | 0.25d |
| `get_stream_by_group_id(gid)` | registry 按 group_id 匹配；aiocqhttp 直接 `session_id == gid` | 找不到 → `{"success": false, "error": "no stream for group ..."}` | 0.25d |
| `get_stream_by_user_id(uid)` | 私聊会话匹配（同用户可能跨平台多会话） | 多义 → 返回列表或报 ambiguous | 0.25d |
| `open_session(...)` | 已存在直接返回；否则建逻辑会话并回填 registry | **有副作用**：限频，且不触碰真实平台会话 | 0.5d |
| `get_avatar(user_id)` | aiocqhttp `call_action("get_stranger_info")`；失败回退空串 | 平台不支持 → `""` | 0.25d |
| `chat(3)` | **先查清它是什么**（可能是通用发送/查询入口）；查不清就明确不支持 | — | 0.25d |

### 3.2 `knowledge.search`（14）

- AstrBot 源：`context.kb_manager`
- 映射：MaiBot 返回 `[{content, score, source}]`；AstrBot 返回带 `kb_id`/chunk 的结果
- 语义差：MaiBot 是「记忆检索」（人/时间/关系），AstrBot 是「文档库检索」
- 策略：做，但标注**形似**；「记忆类型/时间范围」等参数忽略并写 warning
- 估时 0.5d

### 3.3 `web.fetch`（7）

- httpx/aiohttp 抓取 + 简单正文提取
- 返回 `{success, content, url, status}`
- 限制：超时 15s、最大 2MB、**拒绝非 http(s) 与内网地址（SSRF 防护，必须做）**
- 估时 0.5d

### 3.4 `web.search`（7）

- 三条路，按顺序：①检测已装搜索插件（如 `astrbot_plugin_anysearch`）的 extension API；
  ②配置 `web_search_endpoint` + key；③都没有 → `{"success": false, "error": "未配置搜索后端"}`
- **不许**偷偷用免费接口
- 估时 0.5d

### 3.5 `emoji.*`（5 种 / 18）→ 降级

| 能力 | 返回 |
|---|---|
| `get_all` / `get_count` | `[]` / `0` |
| `get_random` | 配了 `emoji_dir` 就随机取一个文件，否则 `[]` |
| `get_by_description` | 在本地文件名上做关键词/子串匹配（非语义） |
| `get_emotions` / `get_info` | `[]` / `null` |

README 必须写「表情库为降级实现」。估时 0.5d。

### 3.6 `personality.get_current`（4）

AstrBot `persona_mgr` → 当前 persona；映射 `{name, prompt, ...}`，缺的字段留空。估时 0.25d。

### 3.7 `person.get_id_by_name`（3）

平台成员表（aiocqhttp `get_group_member_list`）按昵称/名片匹配；多匹配返回第一个 +
`ambiguous: true`；webchat 明确报错。估时 0.25d。

### 3.8 三个便宜转述（6）

| 能力 | 做法 |
|---|---|
| `send_message` | 等价 `send.hybrid`（按段发送） |
| `send.command` | 发文本时前置平台 wake_prefix（`/`） |
| `hook.send_service.before_send` | 挂 AstrBot `on_decorating_result`（发送前最后一步） |

估时 0.25d。

## 4. 阶段划分与判据

| 阶段 | 内容 | 判据 |
|---|---|---|
| **B0** | 读 MaiBot `_cap_chat_*` + AstrBot 会话/平台源码；产出字段映射表、stream 编码规则、`chat(3)` 定性 | 一页文档，能据此写代码，不留猜测 |
| **B1** | `compat/streams.py` + 单测 | 双向映射 20 例通过；缓存失效正确 |
| **B2** | `chat.*` 六查询 + `get_avatar` + `open_session` | 每能力单测；真机 `/extras` 能列出会话 |
| **B3** | 三个便宜转述 + `personality` + `person.get_id_by_name` | 单测；`/maicompat` 能力数上升 |
| **B4** | `knowledge.search` + `web.fetch` + `web.search` | SSRF 用例（`http://127.0.0.1`、`file://`）必须被拒 |
| **B5** | `emoji.*` 降级 + 文档 | 五能力都有明确返回值；README 标注降级 |

**总验收**
1. `unittest` 全绿（≥69，只增不减）
2. `coverage.py` 重算：**252 → 约 380~400 / 480**
3. `/maicompat` 能力数：40 → 约 58
4. 每个 B 档能力在测试文档矩阵里都有「成功 / 明确失败 + 原因」两种已知行为

## 5. 验证插件

从 `C:\Github\.dsh-tmp\maibot-plugin-details.json` 按能力筛真实市场插件，**每个阶段至少 1 个**：

- `chat.*`：用 `chat.get_stream_by_group_id` 的群管/复读类
- `knowledge.search`：记忆/知识类
- `web.search/fetch`：搜索类（多依赖 `tool.register`，已实现）

验不了的写「未验证 + 原因」，不许算通过。

## 6. 风险与不做

| 风险 | 处理 |
|---|---|
| `chat.*` 语义偏差 | B0 先出字段表；对不齐的字段显式 null 并记录 |
| `open_session` 副作用 | 限频 + 只建逻辑会话 |
| `knowledge.search` 质量 | 标注形似，不承诺 |
| `emoji.*` 无资产 | 降级 + 文档 |
| 平台差异 | 每能力声明可用性矩阵，不可用即明确报错 |

**明确不做**：`maisaka.*`、`desktop_pet.*`、`gateway.*`/适配器类（与 NapCat 双连接冲突）。

## 7. 执行顺序

**B0 → B1 → B2（3 天）→ B3（0.5 天）→ B4（1 天）→ B5（0.5 天）**

`chat.*` 是唯一能把覆盖率从 55.8% 推到 ~80% 的块，先做；B3/B4/B5 是补全与收尾。


---

## 3. B0 实测结论（T23，2026-12-01）

> 以下全部来自读源码后的转录，不是推断；每条都注明出处文件与方法。

### 3.1 `stream_id` 的真实编码（**决定性发现：不可反解**）

出处：`C:\Github\MaiBot\src\common\utils\utils_session.py::SessionUtils.calculate_session_id`

```python
components = [platform, *route_components, group_id]            # 群聊
components = [platform, *route_components, user_id, "private"]  # 私聊
return hashlib.md5("_".join(components).encode()).hexdigest()
```

- `route_components` 依次是 `account:<account_id>`、`scope:<scope>`（有才加）
- 因此：`qq` 私聊给 `user_id=1000000000` → `md5("qq_1000000000_private")`；
  `qq` 群给 `group_id=123456` → `md5("qq_123456")`；带账号时是 `md5("qq_account:bot1_123456")`
- **`session_id` 就是 `stream_id`**（`_serialize_stream` 里两个键同值），是 **32 位 md5 hex**

一对示例对照（可直接当单测向量）：

| 方向 | 输入 | 输出 |
|---|---|---|
| umo → stream_id | `qq:GroupMessage:123456`（平台名按 MaiBot 的 `qq`） | `md5("qq_123456")` = 需调用同一公式计算 |
| stream_id → umo | `md5("qq_123456")` | **无法反解**：md5 单向，只能查注册表索引 |

**结论（推翻原方案的「双向直解」假设）**：
1. `umo → stream_id` 可确定性计算（按上面的公式 + 平台名映射）；
2. `stream_id → umo` **只能靠索引**（在线平台实例 + `platform_message_history` 的 distinct 会话 +
   运行期见过的消息），查不到就**明确报错**，不能猜；
3. **连带影响（重要）**：一旦 `chat.*` 对外暴露，插件会拿 md5 作为 `stream_id` 回来调用
   `send.*`。当前 `_send_chain` 把 `stream_id` 当 umo 直接用 → 会 `send_message` 失败。
   所以 **StreamRegistry 不是可选优化，是 `chat.*` 的前置依赖**，且 `_send_chain` 必须先过注册表解析。

### 3.2 `chat.*` 字段映射表（MaiBot → AstrBot）

出处：`capabilities\data.py`（`_serialize_stream` / `_list_sessions` / `_cap_chat_*`）

MaiBot 返回结构：
- `get_all_streams` / `get_group_streams` / `get_private_streams` → `{"success": True, "streams": [...]}`
- `get_stream_by_group_id` / `get_stream_by_user_id` → `{"success": True, "stream": <obj|null>}`
- `open_session` → 参数 `platform`(默认 `"qq"`) / `chat_type|type|group_id|user_id` / `account_id` / `scope`
- `get_avatar` → `{"success": True, "avatar": <dict>}`，参数 `platform` / `target_id` / `target_type`(默认 user) /
  `account_id` / `scope` / `force_refresh`
- 列表过滤：`platform == "all_platforms"` 表示不过滤

`stream` 对象的 12 个字段与 AstrBot 的可得性：

| 字段 | 来源 | AstrBot 可得性 |
|---|---|---|
| `session_id` / `stream_id` | 同值 | 由 umo 按 3.1 计算 |
| `platform` | MaiBot 平台名 | umo 前缀映射（`aiocqhttp`→`qq`？见 §3.3 待定） |
| `user_id` | 会话对端 QQ | umo 第 3 段解析（`platform:Type:...`）或 DB `user_id` |
| `user_nickname` | 昵称 | DB `sender_name` / 平台成员表；**拿不到返回 `null`** |
| `user_cardname` | 群名片 | 一般拿不到 → `null` |
| `group_id` | 群号 | umo（群消息）或 DB `user_id` 形态判定 |
| `group_name` | 群名 | 需 `get_group_info` Action；webchat 无 → `null` |
| `account_id` | 机器人账号 | 平台实例 `meta().id` 不是账号；**拿不到 → `null`** |
| `scope` | 路由作用域 | 无对应概念 → `null` |
| `is_group_session` | 是否群聊 | umo 的 `GroupMessage` 段判定 |
| `chat_type` | `"group"`/`"private"` | 同上派生 |

**必须返回 `null` 的字段**：`user_cardname`、`group_name`、`account_id`、`scope`（后两者在 webchat 恒为 null）。
`user_nickname` 尽力取，取不到 `null`。

### 3.3 尚未确认（不能当作已定）

1. **平台名映射**：MaiBot 默认 `platform="qq"`，AstrBot 的 umo 前缀是 `aiocqhttp`/`webchat`。
   需要一张 `aiocqhttp ↔ qq` 映射表；`napcat`/`onebot` 等同理（已有 `_PLATFORM_ALIASES` 可复用）。
2. **`chat`（第 8 个能力）**：仓库里没有 `_cap_chat` 这个 handler（只有 `chat.get_*` / `open_session` /
   `get_avatar` 等）。按任务要求记为**不支持**，写进 §6；等确认上游别名（可能是 `chat.*` 之外的
   历史名）再补。
3. `open_session` 的返回键名（`stream` + `created`？）未在本轮读全，实现前需再确认一次。

### 3.4 估时对照（实际）

| 阶段 | 原估 | 实际 | 说明 |
|---|---|---|---|
| B0 | 1h | ~40min | 关键产出是「md5 不可反解」，直接改了 B1 的设计前提 |
| B1–B5 | 各 1–3h | **未开始** | 本轮上下文预算耗尽，未动代码；基线仍 69 passed |

**下一步（按依赖顺序）**：
1. `compat/streams.py`（注册表 + 正算 md5 + 索引反查），并让 `_send_chain` 先解析 stream_id；
2. `chat.*` 8 项（除 `chat` 本体，记不支持）；
3. 便宜项 B3、知识/web B4（含 SSRF 4 条）、emoji 降级 B5。


### 3.5 实际落地对照（T24）

| 阶段 | 计划 | 实际 | 差异原因 |
|---|---|---|---|
| B0 | 读源码抄字段 | 完成 | 「md5 不可反解」是意外发现，改了 B1 设计 |
| B1 StreamRegistry | 60s 缓存 + 双向 | 完成（`compat/streams.py`，32 例单测） | `umo→stream_id` 确定性算；`stream_id→umo` 靠索引，查不到明确报错 |
| B2 `chat.*` | 8 项 | 7 项 + `chat` 明确不支持（MaiBot 无该 handler） | 历史库只能恢复私聊会话；群聊无群号来源，需事件补充 |
| B3 便宜项 | 5 项 | 5 项，单测覆盖 | `hook` 只能替换消息段、不能取消发送（已写进返回 note） |
| B4 知识 + web | 3 项 | 3 项，SSRF 6 条拒绝全过 | `knowledge.search` 无真实知识库可测；`web.fetch` 成功分支未跑 |
| B5 emoji | 6 项 | 6 项降级 | AstrBot 无表情资产库，按计划降级并写 README |

**额外改动**：`host_send_text` 也统一走 `_send_chain`（去掉 event 快路径），
否则 `send.text` 仍保留 T17 修掉的那类「静默成功」。
