"""通过 dashboard 的原生登录 + 聊天接口验证兼容层（真正的产品通道，不需要测试插件）。

等价于人在 WebUI 聊天框里发一句话：登录 -> 新建会话 -> POST /api/chat/send -> 读 SSE。

用法（密码走参数，不要写进文件）：

    <实例venv python> tests/dashboard_chat_probe.py \
        --base http://127.0.0.1:10000 --user astrbot --password *** \
        --message /hyw --expect 何意味

退出码 0 = 回复里出现期望文本。
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request


def _open(request: urllib.request.Request, timeout: float):
    return urllib.request.urlopen(request, timeout=timeout)


def _post_json(url: str, payload: dict, headers: dict | None = None, timeout: float = 30.0):
    request = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), method="POST")
    request.add_header("Content-Type", "application/json")
    for key, value in (headers or {}).items():
        request.add_header(key, value)
    return _open(request, timeout)


def _get(url: str, headers: dict | None = None, timeout: float = 30.0):
    request = urllib.request.Request(url, method="GET")
    for key, value in (headers or {}).items():
        request.add_header(key, value)
    return _open(request, timeout)


def main() -> int:
    parser = argparse.ArgumentParser(description="用 AstrBot dashboard 聊天通道验证 MaiBot 插件兼容层")
    parser.add_argument("--base", default="http://127.0.0.1:10000")
    parser.add_argument("--user", default="astrbot")
    parser.add_argument("--password", required=True)
    parser.add_argument("--message", default="/hyw")
    parser.add_argument("--expect", default="何意味")
    parser.add_argument("--send-path", default="/api/chat/send")
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    try:
        with _post_json(
            args.base + "/api/v1/auth/login", {"username": args.user, "password": args.password}
        ) as response:
            login_payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        print("!! 登录失败:", exc.code, exc.read().decode("utf-8", "replace")[:300])
        return 1

    token = (login_payload.get("data") or {}).get("token")
    if not token:
        print("!! 登录未返回 token:", json.dumps(login_payload, ensure_ascii=False)[:300])
        return 1
    headers = {"Authorization": f"Bearer {token}"}
    print("login: ok")

    with _get(args.base + "/api/v1/chat/sessions/new", headers=headers) as response:
        session_payload = json.loads(response.read().decode("utf-8"))
    session_id = (session_payload.get("data") or {}).get("session_id")
    print("session:", session_id)

    payload = {"message": args.message}
    if session_id:
        payload["session_id"] = session_id

    try:
        stream = _post_json(args.base + args.send_path, payload, headers=headers, timeout=args.timeout)
    except urllib.error.HTTPError as exc:
        print("!! 发送失败:", exc.code, exc.read().decode("utf-8", "replace")[:400])
        return 1

    matched = False
    with stream:
        for raw in stream:
            line = raw.decode("utf-8", "replace").strip()
            if not line:
                continue
            if args.verbose or args.expect in line:
                print("SSE:", line[:400])
            if args.expect in line:
                matched = True

    print("MATCHED" if matched else "NOT MATCHED")
    return 0 if matched else 1


if __name__ == "__main__":
    sys.exit(main())
