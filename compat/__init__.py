"""MaiBot 插件兼容层的宿主侧实现（不 import MaiBot 任何代码）。

模块划分：
- `protocol` / `msgpack_lite`：RPC 信封、MsgPack 编解码、分帧传输
- `rpc`：Host 侧 RPC 服务端（握手 / 方法分发 / 请求-响应关联）
- `capabilities`：能力实现（P0 只做 send.text / config.get / llm.generate）
- `supervisor`：Runner 子进程托管（Job Object + atexit + 心跳）
- `runtime`：把以上粘起来，并负责插件组件注册与命令匹配
"""

from .runtime import MaiBotCompatRuntime
from .supervisor import RunnerSettings

__all__ = ["MaiBotCompatRuntime", "RunnerSettings"]
