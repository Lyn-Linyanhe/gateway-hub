#!/usr/bin/env python3
"""CodeArts / WorkBuddy 迁移后的冒烟测试。

在 WorkBuddy 升级、网关重启或 CodeArts 账号异常后跑一遍：

    python -I -B codearts_smoke_test.py
    python -I -B codearts_smoke_test.py --no-chat   # 不消耗积分

检查：WorkBuddy 健康、CodeArts 账号池、gateway 模型目录、CodeArts 聊天、
gateway 平台状态。只使用本机回环地址，不打印 Key/密码/完整 token。
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(HERE, "config.json")


class CheckError(Exception):
    pass


def _opener():
    # 本机引擎必须直连，避免系统代理把回环请求带偏。
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _request(opener, method, url, body=None, token=None, panel=None, timeout=120):
    headers = {"Accept": "application/json", "User-Agent": "codearts-smoke/1.0"}
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = "Bearer " + token
    if panel:
        headers["X-Panel-Token"] = panel
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw.decode("utf-8")) if raw else {}
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read()
            detail = json.loads(raw.decode("utf-8")) if raw else {}
        except Exception:
            detail = {}
        raise CheckError("%s %s -> HTTP %s %s" % (
            method, url, exc.code, str(detail)[:240]))


def _upstream(config, name):
    for item in config.get("upstreams") or []:
        if item.get("name") == name:
            return item
    raise CheckError("config.json 缺少 upstream `%s`" % name)


def main():
    parser = argparse.ArgumentParser(description="CodeArts/WorkBuddy smoke test")
    parser.add_argument("--no-chat", action="store_true", help="跳过真实聊天，不消耗积分")
    parser.add_argument("--model", default="codearts/deepseek-v4.1-flash-1017")
    parser.add_argument("--timeout", type=float, default=180.0)
    args = parser.parse_args()

    try:
        with open(CONFIG_PATH, encoding="utf-8") as handle:
            config = json.load(handle)
    except Exception as exc:
        print("FAIL 读取 config.json：%s: %s" % (type(exc).__name__, exc))
        return 2

    try:
        gateway = "http://127.0.0.1:%s" % config.get("listen_port", 8787)
        workbuddy = _upstream(config, "workbuddy")
        codearts = _upstream(config, "codearts")
        if str(codearts.get("codearts_backend") or "").lower() != "workbuddy":
            raise CheckError("codearts_backend 不是 workbuddy")
        wb_base = str(workbuddy.get("base_url") or "").rstrip("/")
        if not wb_base:
            raise CheckError("workbuddy.base_url 为空")
        api_key = str(config.get("api_key") or "")
        if not api_key:
            raise CheckError("gateway api_key 为空")
        panel_password = str(workbuddy.get("panel_password") or "")
        opener = _opener()

        # 1. WorkBuddy 健康
        status, health = _request(opener, "GET", wb_base + "/health",
                                  timeout=10)
        if status != 200 or not health.get("ok"):
            raise CheckError("WorkBuddy /health 未返回 ok: %s" % health)
        print("PASS WorkBuddy /health")

        # 2. CodeArts 账号池
        if not panel_password:
            raise CheckError("workbuddy.panel_password 为空")
        status, login = _request(opener, "POST", wb_base + "/panel/login",
                                 body={"password": panel_password}, timeout=15)
        panel = str(login.get("token") or "")
        if not panel:
            raise CheckError("WorkBuddy 面板登录没有返回 token")
        status, overview = _request(opener, "GET", wb_base + "/codearts/overview",
                                    panel=panel, timeout=30)
        accounts = overview.get("accounts") or []
        if not accounts:
            raise CheckError("CodeArts 账号池为空")
        bad = []
        for account in accounts:
            uid = str(account.get("name") or account.get("uid") or "?")[-6:]
            if account.get("disabled"):
                bad.append("%s disabled" % uid)
            if account.get("needs_relogin"):
                bad.append("%s needs_relogin" % uid)
        if bad:
            raise CheckError("CodeArts 账号异常: " + "; ".join(bad))
        credits = sum(float((a.get("credits") or {}).get("remain") or 0)
                      for a in accounts)
        print("PASS CodeArts overview: %d accounts, credits=%.2f" %
              (len(accounts), credits))

        # 3. gateway 模型目录
        status, models = _request(opener, "GET", gateway + "/v1/models",
                                  token=api_key, timeout=30)
        ids = [str(row.get("id")) for row in (models.get("data") or [])
               if isinstance(row, dict)]
        codearts_ids = [mid for mid in ids if mid.startswith("codearts/")]
        if args.model not in codearts_ids:
            raise CheckError("gateway /v1/models 没有 %s（当前 codearts=%s）" %
                             (args.model, ", ".join(codearts_ids[:12]) or "无"))
        print("PASS gateway /v1/models: %d 个 CodeArts 模型" % len(codearts_ids))

        # 4. gateway 真实聊天
        if not args.no_chat:
            body = {
                "model": args.model,
                "messages": [{"role": "user", "content": "只回复：OK"}],
                "stream": False,
                "max_tokens": 256,
                "temperature": 0,
            }
            status, chat = _request(opener, "POST", gateway + "/v1/chat/completions",
                                    body=body, token=api_key, timeout=args.timeout)
            usage = chat.get("usage") or {}
            choices = chat.get("choices") or []
            content = ""
            if choices and isinstance(choices[0], dict):
                content = str((choices[0].get("message") or {}).get("content") or "")
            if not content and not usage.get("total_tokens"):
                raise CheckError("CodeArts 聊天 200 但没有内容/usage: %s" % str(chat)[:240])
            print("PASS CodeArts 聊天: tokens=%s content=%r" %
                  (usage.get("total_tokens"), content[:40]))
        else:
            print("SKIP CodeArts 聊天（--no-chat）")

        # 5. gateway 平台状态
        status, status_body = _request(opener, "GET", gateway + "/api/status",
                                       token=api_key, timeout=30)
        row = next((p for p in (status_body.get("platforms") or [])
                    if p.get("name") == "codearts"), None)
        if row is None:
            raise CheckError("/api/status 没有 codearts")
        if row.get("codearts_backend") != "workbuddy":
            raise CheckError("status codearts_backend=%s" % row.get("codearts_backend"))
        if not row.get("health"):
            raise CheckError("status codearts health=false: %s" % row.get("error"))
        if not (row.get("accounts") or []):
            raise CheckError("status codearts 没有账号")
        print("PASS gateway /api/status: backend=workbuddy, accounts=%d" %
              len(row.get("accounts") or []))
        print("RESULT PASS")
        return 0
    except CheckError as exc:
        print("FAIL %s" % exc)
        return 1
    except Exception as exc:
        print("FAIL %s: %s" % (type(exc).__name__, exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())