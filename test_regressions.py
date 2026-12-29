"""Offline regression tests. No credentials, sockets or upstream requests."""
import ast
import hashlib
import io
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from urllib.parse import quote
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler

ROOT = Path(__file__).resolve().parent

#: dashboard.html 快照：三个看板用例让 node 现场读文件，若读取瞬间文件正在被
#: 更新/替换会读到截断内容，表现为随机的 returncode=1。统一用导入时的快照，
#: 并从 stdin 注入脚本（HTML 太大，不能走命令行参数）。
_DASHBOARD_HTML = (ROOT / "dashboard.html").read_text(encoding="utf-8")

#: 源码快照：一次测试运行只读一次盘。
#:
#: 之前在 isolated() 里每个用例都重新 read_text+parse router.py，整套跑一遍
#: 会跨很长时间窗、读几十次。如果此时工作树正在被编辑（改代码/自更新替换文件），
#: 不同用例会看到不同版本的源码，表现为「偶发失败、每次失败用例不同、单跑必过」。
#: 快照后同一轮所有用例看到同一份源码，也避免被自更新的逐文件 os.replace 干扰。
_SOURCE_AST = {}


def _ast_for(path):
    key = str(Path(path).resolve())
    tree = _SOURCE_AST.get(key)
    if tree is None:
        tree = _SOURCE_AST[key] = ast.parse(Path(path).read_text(encoding="utf-8"))
    return tree


def isolated(path, names, extra=None):
    tree = _ast_for(path)
    wanted = set(names)
    nodes = [n for n in tree.body
             if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in wanted]
    # 以前这里静默忽略缺失符号，导致「测试要的符号在源码里没找到」变成随机
    # 用例里的 NameError/断言失败。现在直接指名道姓报错。
    missing = wanted - {n.name for n in nodes}
    if missing:
        raise AssertionError(
            "%s missing symbols: %s" % (Path(path).name, sorted(missing)))
    scope = dict(json=json, re=re, os=os, subprocess=subprocess, secrets=secrets, time=time,
                 BaseHTTPRequestHandler=BaseHTTPRequestHandler,
                 HTTPException=HTTPException, CONFIG={}, log=lambda *_: None,
                 datetime=datetime)
    scope.update(extra or {})
    # 归一函数（normalize_wb/trae/codearts）会调 split_engine_error 做「瞬时网络错误 vs
    # 真异常」分类；它的两个正则常量是 ast.Assign，isolated() 默认只收 FunctionDef/
    # ClassDef，所以这里显式补进来——否则每个用归一函数的隔离作用域都要手写一遍，
    # 漏一个就是 NameError（本项目已踩过）。
    if path.name == "router.py":
        helper = [n for n in tree.body
                  if isinstance(n, ast.FunctionDef) and n.name == "split_engine_error"]
        if helper:
            scope["_TRANSIENT_ERROR_RE"] = constant(path, "_TRANSIENT_ERROR_RE")
            scope["_CREDENTIAL_ERROR_RE"] = constant(path, "_CREDENTIAL_ERROR_RE")
            exec(compile(ast.Module(body=helper, type_ignores=[]), str(path), "exec"), scope)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), scope)
    return scope


def constant(path, name):
    """读 router.py 里的模块级常量。

    `re.compile("...")` 形态的常量（正则白名单）用 literal_eval 读不了，
    这里额外支持：把调用节点的唯一字符串参数取出来重新 compile。
    这样测试用的就是源码里那份模式本身，不必在测试里抄一遍 ——
    抄一遍的话源码改了测试还是绿的（本项目踩过这个坑）。
    """
    tree = _ast_for(path)
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(target, ast.Name) and target.id == name
                   for target in node.targets):
            continue
        value = node.value
        if (isinstance(value, ast.Call)
                and isinstance(value.func, ast.Attribute)
                and value.func.attr == "compile"
                and getattr(value.func.value, "id", "") == "re"
                and len(value.args) == 1
                and isinstance(value.args[0], ast.Constant)
                and isinstance(value.args[0].value, str)):
            return re.compile(value.args[0].value)
        return ast.literal_eval(value)
    raise KeyError(name)


class GatewayTests(unittest.TestCase):
    def setUp(self):
        self.ns = isolated(ROOT / "router.py", {
            "_rewrite_sse_model", "_rewrite_sse_chunks", "forward", "_action_status", "Handler",
            "_num", "_known_num", "_checkin_tally", "_wb_route_realm", "_wb_usable_realms",
            "estimate_snapshot", "_estimate_model_entry", "_official_vs_ours", "_credit_rate", "_wallet_rate", "_split_free_rows",
            "_purchase_economics",
            "_read_wallet_history", "_estimate_public_model", "_qwen_sample",
            "_row_multiplier", "normalize_wb", "normalize_qoder", "_wb_account_realms",
            "_wb_pool_fetch", "_wb_dual_prefer", "normalize_raccoon", "_shanghai_today",
            "_raccoon_checkin_result", "_iso_epoch", "_codearts_usage_rows",
            "_checkin_command", "_run_checkin_command",
            "_merge_codearts_usage", "_read_codearts_usage", "normalize_trae",
            "_disabled_platforms", "platform_enabled", "active_upstreams", "_upstream_by_name",
            "_launch_spec", "_raccoon_billing_rows", "_read_raccoon_billing_links",
            "_attach_raccoon_bills", "_record_raccoon_billing_link",
            "_raccoon_bill_link_for_request", "_raccoon_response_id",
            "_raccoon_session_key",
            "_estimate_at", "_action_status", "_request_target",
            "_infer_trae_cache_rows", "_official_price_spec", "_official_cost_cny",
            "_media_supports_tag", "_trae_consumption_rate", "_trae_spend_rate",
            "_trae_consumed_amount",
            "_media_link_signature", "_media_download_allowed", "_media_link_target_ok",
            "_media_url_to_local_path",
            "_media_multipart_reject", "_oversized_function_names",
            "_parse_token_remaining", "_codearts_workbuddy",
            "_checkin_spec",
            "_api_key_hash", "_api_key_default_limits", "_api_keys_state",
            "_save_api_keys", "_api_key_find", "_api_key_usage_state",
            "_save_api_key_usage", "_api_key_usage_row", "_api_key_usage_add",
            "_api_key_usage_log", "_api_key_note_usage", "_api_key_seconds_to_midnight",
            "_api_key_admit", "_api_key_release", "_api_key_public",
            "_api_key_model_allowed", "_api_key_path_allowed", "_api_key_parse_limits",
            "_api_key_new_record", "_usage_from_payload", "_merge_usage",
            "split_engine_error", "note_daily_chat_failure"},
            {"QWEN_WALLET_HISTORY": "", "RACCOON_WALLET_HISTORY": "",
             "CHECKIN_RESULT_PREFIX": constant(ROOT / "router.py", "CHECKIN_RESULT_PREFIX"),
             "TRAE_WALLET_HISTORY": "", "TRAE_SPEND_HISTORY": "",
             "RACCOON_BILLING_LINKS": "",
             "API_KEYS_FILE": "", "API_KEY_USAGE_FILE": "", "API_KEY_USAGE_LOG": "",
             "API_KEY_USAGE_LOG_KEEP": constant(ROOT / "router.py", "API_KEY_USAGE_LOG_KEEP"),
             "API_KEY_DEFAULT_LIMITS": constant(ROOT / "router.py", "API_KEY_DEFAULT_LIMITS"),
             "_api_keys_lock": threading.RLock(),
             "_api_keys_cache": {"mtime": None, "state": {"version": 1, "keys": []}},
             "_api_key_usage_lock": threading.RLock(),
             "_api_key_usage_log_lock": threading.Lock(),
             "_api_key_usage_cache": None,
             "_api_key_windows": {},
             "_api_key_active": {},
             "collections": __import__("collections"),
             "fnmatch": __import__("fnmatch"),
             "PLATFORM_BALANCE_UNIT": constant(ROOT / "router.py", "PLATFORM_BALANCE_UNIT"),
             "ESTIMATE_EXCLUDED": constant(ROOT / "router.py", "ESTIMATE_EXCLUDED"),
             "CODECARTS_FUNCTION_NAME_LIMIT":
                 constant(ROOT / "router.py", "CODECARTS_FUNCTION_NAME_LIMIT"),
             "_MEDIA_LINK_VIDEO_RE": constant(ROOT / "router.py", "_MEDIA_LINK_VIDEO_RE"),
             "_MEDIA_LINK_IMAGE_RE": constant(ROOT / "router.py", "_MEDIA_LINK_IMAGE_RE"),
             "_MEDIA_LINK_SUFFIX_RE": constant(ROOT / "router.py", "_MEDIA_LINK_SUFFIX_RE"),
             "CHECKIN_PATHS": constant(ROOT / "router.py", "CHECKIN_PATHS"),
             "_estimate_context": type("EstimateContext", (), {})(),
             "os": __import__('os'), "HERE": str(ROOT),
             "_config_lock": threading.RLock(),
             "QWEN_MODEL_PRICES": constant(ROOT / "router.py", "QWEN_MODEL_PRICES"),
             "hashlib": __import__('hashlib'),
             "hmac": __import__('hmac'), "_media_link_secret": b'offline-test-only',
             "datetime": datetime,
             "timedelta": timedelta,
             "urlsplit": __import__("urllib.parse", fromlist=["urlsplit"]).urlsplit,
             "MEDIA_POST_PATHS": constant(ROOT / "router.py", "MEDIA_POST_PATHS"),
             "_TRANSIENT_ERROR_RE": constant(ROOT / "router.py", "_TRANSIENT_ERROR_RE"),
             "_CREDENTIAL_ERROR_RE": constant(ROOT / "router.py", "_CREDENTIAL_ERROR_RE")})

    def test_loopback_bypasses_proxy(self):
        import urllib.request
        from urllib.parse import urlsplit
        from unittest.mock import Mock, patch
        opener = Mock()
        scope = isolated(ROOT / 'router.py', {'_urlopen'},
                         {'urllib': __import__('urllib.request'), 'urlsplit': urlsplit, '_local_opener': opener})
        with patch('urllib.request.urlopen') as external:
            for url in ('http://127.0.0.1:8788/health', 'http://localhost:8790/health', 'http://[::1]:8792/health'):
                scope['_urlopen'](urllib.request.Request(url), timeout=5)
            self.assertEqual(opener.open.call_count, 3)
            external.assert_not_called()
            scope['_urlopen']('https://example.com/updates', timeout=5)
            external.assert_called_once()

    def test_sse_newlines_and_nested_models(self):
        for nl in (b"\n", b"\r\n", b"\r"):
            stream = nl.join([b": ping", b"", b'data: {"message":{"model":"old"}}', b"",
                              b'data: {"response":{"model":"old"}}', b"", b'data: {"model":"old"}', b"", b""])
            chunks = [stream[i:i+1] for i in range(len(stream))]
            result = b"".join(self.ns['_rewrite_sse_chunks'](chunks, 'public/m'))
            self.assertEqual(result.count(b'public/m'), 3)
            self.assertIn(b': ping' + nl, result)

    def test_sse_yields_before_end(self):
        def upstream():
            yield b'data: {"model":"old"}\r\n\r\n'
            raise AssertionError('must not fetch next chunk before yielding')
        it = self.ns['_rewrite_sse_chunks'](upstream(), 'public/m')
        self.assertIn(b'public/m', next(it))

    def test_lowercase_content_type(self):
        class Response:
            status = 200
            def getheaders(self): return [('content-type', 'text/event-stream')]
            def read(self): raise AssertionError('must not buffer SSE')
            def read1(self, _): return b''
        class Connection:
            def request(self, *args, **kwargs): pass
            def getresponse(self): return Response()
            def close(self): pass
        self.ns.update(_connect=lambda *_, **__: Connection(), _upstream_headers=lambda *_, **__: {},
                       _upstream_path=lambda _, p:p, HOP_HEADERS=set())
        status, headers, body = self.ns['forward']({}, 'POST', '/', b'{}', {}, True)
        self.assertEqual(status, 200)
        self.assertNotIsInstance(body, bytes)
        list(body)

    def test_business_status(self):
        status = self.ns['_action_status']
        self.assertFalse(status({'ok':False, 'message':'denied'})['ok'])
        self.assertTrue(status({'cn_checkin':{'results':[{'ok':True}]},
                                'intl_daily_chat':{'error':'timeout'}})['partial'])
        self.assertFalse(status({'claimed':[{'result':{'ok':False}}]})['ok'])
        self.assertTrue(status({'ok':True, 'accounts':[{'error':'old'}]})['ok'])

    def test_cache_unknown(self):
        row = self.ns['Handler']._norm_usage_row(None, 'qwenwork', {'prompt_tokens':100,'total_tokens':100})
        self.assertIsNone(row['cached'])

    def test_cache_known(self):
        for value, expected in ((80, 80), (0, 0)):
            row = self.ns['Handler']._norm_usage_row(
                None, 'qwenwork',
                {'prompt_tokens':100,'total_tokens':100,'cached_tokens':value})
            self.assertEqual(row['cached'], expected)

    def test_trae_unreported_cache_is_unknown_not_zero(self):
        """引擎报 cached_reported=False 时，cached_tokens 的 0 是占位不是实测。

        当成已知 0 会让看板算出 100% 覆盖 / 0% 命中，把「不知道」说成结论。
        """
        norm = self.ns['Handler']._norm_usage_row
        unreported = norm(None, 'trae', {'prompt_tokens': 80000, 'total_tokens': 80000,
                                         'cached_tokens': 0, 'cached_reported': False})
        reported_zero = norm(None, 'trae', {'prompt_tokens': 80000, 'total_tokens': 80000,
                                            'cached_tokens': 0, 'cached_reported': True})
        reported_hit = norm(None, 'trae', {'prompt_tokens': 80000, 'total_tokens': 80000,
                                           'cached_tokens': 64000, 'cached_reported': True})
        legacy = norm(None, 'trae', {'prompt_tokens': 80000, 'total_tokens': 80000,
                                     'cached_tokens': 0})
        missing = norm(None, 'trae', {'usage_missing': True, 'prompt_tokens': 0,
                                      'total_tokens': 0, 'cached_tokens': 0,
                                      'cached_reported': False})
        self.assertIsNone(unreported['cached'])
        self.assertEqual(reported_zero['cached'], 0)
        self.assertEqual(reported_hit['cached'], 64000)
        self.assertEqual(legacy['cached'], 0)  # 旧行无该键：沿用历史语义
        self.assertIsNone(missing['cached'])
        # 其它平台不受 trae 的 cached_reported 语义影响
        self.assertEqual(norm(None, 'qwenwork',
                              {'prompt_tokens': 100, 'total_tokens': 100,
                               'cached_tokens': 0})['cached'], 0)

    def test_trae_cache_inference_uses_session_continuity(self):
        """Trae 的 0 是占位：同账号同 system prompt 的连续会话应回填上一轮前缀。"""
        infer = self.ns['_infer_trae_cache_rows']
        base = {'platform': 'trae', 'account': 'a', 'system_sha': 'sys',
                'cached': 0, 'at': 1000.0}
        rows = [
            dict(base, n_msgs=1, prompt=1000),
            dict(base, n_msgs=3, prompt=1500, at=1010.0),
            dict(base, n_msgs=5, prompt=2200, at=1020.0),
            # 账号不同，不能跨账号复用
            dict(base, account='b', n_msgs=3, prompt=1800, at=1030.0),
            # 间隔超过窗口，不能当同一次会话
            dict(base, n_msgs=7, prompt=2600, at=5000.0),
            # 非 Trae 平台不动
            dict(base, platform='workbuddy', n_msgs=2, prompt=9999, at=1030.0),
        ]
        self.assertEqual(infer(rows), 2)
        self.assertEqual(rows[0]['cached'], 0)
        self.assertEqual(rows[1]['cached'], 1000)
        self.assertEqual(rows[2]['cached'], 1500)
        self.assertEqual(rows[3]['cached'], 0)
        self.assertEqual(rows[4]['cached'], 0)
        self.assertEqual(rows[5]['cached'], 0)
        self.assertEqual(rows[1]['cache_source'], 'inferred_session')

    def test_official_cost_supports_trae_version_suffix(self):
        """Trae 的 -1214 后缀应命中 deepseek-v4.1-flash 的官方三档价。"""
        self.ns['CONFIG'] = {'official_pricing': {'models': {
            'deepseek-v4.1-flash': {'unit': 1000000, 'cache_hit': 0.04,
                                     'cache_miss': 2.0, 'output': 8.0}}}}
        cost = self.ns['_official_cost_cny']
        self.assertAlmostEqual(cost('DeepSeek-V4.1-Flash-1214', 1000000, 500000, 100000),
                               1.82, places=6)
        self.assertIsNone(cost('unknown-model', 1000000, 0, 0))

    def test_trae_unpriced_zero_cost_is_unknown(self):
        """引擎 priced=false 的 0 不是免费，网关要显示未知而不是 ¥0。"""
        row = self.ns['Handler']._norm_usage_row(None, 'trae', {
            'prompt_tokens': 1000, 'total_tokens': 1000,
            'cost_cny': 0, 'priced': False, 'cached_tokens': 0,
            'cached_reported': True})
        self.assertIsNone(row['cost_cny'])

    def test_trae_numeric_status_is_failure(self):
        """Trae 的 status=502 必须转成 http 502，不能被前端当成成功。"""
        row = self.ns['Handler']._norm_usage_row(None, 'trae', {
            'prompt_tokens': 0, 'total_tokens': 0, 'status': 502})
        self.assertEqual(row['outcome'], 'http 502')

    def test_bearer_scheme_is_case_insensitive(self):
        import email.message
        self.ns['CONFIG'] = {'api_key': 'synthetic-only'}
        handler = object.__new__(self.ns['Handler'])
        for header in ('Bearer synthetic-only', 'bearer synthetic-only',
                       'BEARER synthetic-only', 'Bearer  synthetic-only'):
            handler.headers = email.message.Message()
            handler.headers['Authorization'] = header
            with self.subTest(header=header):
                self.assertTrue(handler._authorized())

    def test_anthropic_key(self):
        self.ns['CONFIG']={'api_key':'synthetic-only'}
        obj=object.__new__(self.ns['Handler'])
        obj.headers={'x-api-key':'synthetic-only'}
        self.assertTrue(obj._authorized())

    def test_api_key_create_list_redacts_secret(self):
        import tempfile
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as tmp:
            self.ns["API_KEYS_FILE"] = os.path.join(tmp, "api_keys.json")
            self.ns["API_KEY_USAGE_FILE"] = os.path.join(tmp, "api_key_usage.json")
            self.ns["API_KEY_USAGE_LOG"] = os.path.join(tmp, "api_key_usage.jsonl")
            handler = object.__new__(self.ns['Handler'])
            handler._post_body = {"name": "朋友A", "daily_tokens": 1000,
                                  "concurrency": 1, "allowed_models": ["workbuddy/*"]}
            handler._send_json = Mock()
            handler._deny = Mock()
            handler._api_keys_create()
            self.assertEqual(handler._deny.call_count, 0)
            code, payload = handler._send_json.call_args.args[:2]
            self.assertEqual(code, 200)
            secret = payload["secret"]
            self.assertTrue(secret.startswith("sk-gw-"))
            self.assertEqual(payload["key"]["limits"]["daily_tokens"], 1000)
            stored = Path(self.ns["API_KEYS_FILE"]).read_text(encoding="utf-8")
            self.assertNotIn(secret, stored)
            self.assertIn("hash", stored)
            handler._api_keys_list()
            listed = handler._send_json.call_args.args[1]
            self.assertEqual(len(listed["keys"]), 1)
            self.assertNotIn("hash", listed["keys"][0])
            self.assertNotIn(secret, json.dumps(listed))

    def test_api_key_role_split_and_admin_path_block(self):
        import email.message
        import tempfile
        from unittest.mock import Mock
        with tempfile.TemporaryDirectory() as tmp:
            self.ns["API_KEYS_FILE"] = os.path.join(tmp, "api_keys.json")
            self.ns["API_KEY_USAGE_FILE"] = os.path.join(tmp, "api_key_usage.json")
            self.ns["API_KEY_USAGE_LOG"] = os.path.join(tmp, "api_key_usage.jsonl")
            raw, record = self.ns["_api_key_new_record"](
                "friend", self.ns["_api_key_default_limits"]())
            state = self.ns["_api_keys_state"]()
            state["keys"].append(record)
            self.ns["_save_api_keys"](state)
            self.ns["CONFIG"] = {"api_key": "admin-key"}
            admin = object.__new__(self.ns['Handler'])
            admin.headers = email.message.Message()
            admin.headers["Authorization"] = "Bearer admin-key"
            self.assertTrue(admin._authorized())
            self.assertEqual(admin.auth_role, "admin")
            user = object.__new__(self.ns['Handler'])
            user.headers = email.message.Message()
            user.headers["Authorization"] = "Bearer " + raw
            self.assertTrue(user._authorized())
            self.assertEqual(user.auth_role, "user")
            self.assertEqual(user.auth_key_id, record["id"])
            blocked = object.__new__(self.ns['Handler'])
            blocked.auth_role = "user"
            blocked.auth_key = record
            blocked._deny = Mock()
            blocked.close_connection = False
            ok, slot = blocked._key_request_begin("/api/status")
            self.assertFalse(ok)
            self.assertIsNone(slot)
            self.assertEqual(blocked._deny.call_args.args[0], 403)

    def test_api_key_limits_rpm_concurrency_daily_tokens(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            self.ns["API_KEYS_FILE"] = os.path.join(tmp, "api_keys.json")
            self.ns["API_KEY_USAGE_FILE"] = os.path.join(tmp, "api_key_usage.json")
            self.ns["API_KEY_USAGE_LOG"] = os.path.join(tmp, "api_key_usage.jsonl")
            self.ns["_api_key_windows"].clear()
            self.ns["_api_key_active"].clear()
            rpm_record = {"id": "k_rpm", "name": "rpm", "enabled": True,
                          "limits": {"daily_tokens": 0, "daily_requests": 0,
                                     "concurrency": 0, "rpm": 2, "allowed_models": []}}
            self.assertTrue(self.ns["_api_key_admit"](rpm_record)[0])
            self.assertTrue(self.ns["_api_key_admit"](rpm_record)[0])
            ok, code, message, retry = self.ns["_api_key_admit"](rpm_record)
            self.assertFalse(ok)
            self.assertEqual(code, 429)
            self.assertIn("每分钟", message)
            self.assertGreaterEqual(retry, 1)
            self.ns["_api_key_windows"].clear()
            self.ns["_api_key_active"].clear()
            conc_record = {"id": "k_conc", "name": "conc", "enabled": True,
                           "limits": {"daily_tokens": 0, "daily_requests": 0,
                                      "concurrency": 1, "rpm": 0, "allowed_models": []}}
            self.assertTrue(self.ns["_api_key_admit"](conc_record)[0])
            ok, code, message, _ = self.ns["_api_key_admit"](conc_record)
            self.assertFalse(ok)
            self.assertEqual(code, 429)
            self.assertIn("并发", message)
            self.ns["_api_key_release"]("k_conc")
            token_record = {"id": "k_tok", "name": "tok", "enabled": True,
                            "limits": {"daily_tokens": 100, "daily_requests": 0,
                                       "concurrency": 0, "rpm": 0, "allowed_models": []}}
            self.ns["_api_key_usage_add"]("k_tok", tokens=100)
            ok, code, message, _ = self.ns["_api_key_admit"](token_record)
            self.assertFalse(ok)
            self.assertEqual(code, 429)
            self.assertIn("token", message)

    def test_usage_from_payload_openai_and_anthropic(self):
        usage = self.ns["_usage_from_payload"]
        self.assertEqual(usage({"usage": {"prompt_tokens": 10, "completion_tokens": 5,
                                          "total_tokens": 15}}),
                         {"prompt_tokens": 10, "completion_tokens": 5,
                          "total_tokens": 15, "cached_tokens": 0})
        self.assertEqual(usage({"usage": {"input_tokens": 12, "output_tokens": 3}}),
                         {"prompt_tokens": 12, "completion_tokens": 3,
                          "total_tokens": 15, "cached_tokens": 0})
        self.assertEqual(usage({"message": {"usage": {"input_tokens": 7,
                                                      "output_tokens": 2}}}),
                         {"prompt_tokens": 7, "completion_tokens": 2,
                          "total_tokens": 9, "cached_tokens": 0})
        self.assertIsNone(usage({}))
        merged = self.ns["_merge_usage"]({"prompt_tokens": 10, "completion_tokens": 0,
                                          "total_tokens": 10, "cached_tokens": 0},
                                         {"prompt_tokens": 0, "completion_tokens": 5,
                                          "total_tokens": 5, "cached_tokens": 0})
        self.assertEqual(merged["total_tokens"], 15)

    def test_api_key_model_allowlist(self):
        allow = self.ns["_api_key_model_allowed"]
        record = {"limits": {"allowed_models": ["workbuddy/*"]}}
        self.assertTrue(allow(record, "workbuddy/glm-5.3", "workbuddy", "glm-5.3"))
        self.assertFalse(allow(record, "codearts/x", "codearts", "x"))
        self.assertTrue(allow({"limits": {"allowed_models": []}}, "anything", "codearts", "x"))

    def test_api_key_usage_rolls_over_day(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            self.ns["API_KEY_USAGE_FILE"] = os.path.join(tmp, "api_key_usage.json")
            self.ns["_api_key_usage_cache"] = {
                "day": "2000-01-01", "month": time.strftime("%Y-%m"),
                "keys": {"k": {"tokens_day": 99, "requests_day": 2,
                               "tokens_month": 99, "requests_month": 2}}}
            state = self.ns["_api_key_usage_state"]()
            self.assertEqual(state["keys"]["k"]["tokens_day"], 0)
            self.assertEqual(state["keys"]["k"]["requests_day"], 0)
            self.assertEqual(state["keys"]["k"]["tokens_month"], 99)

    def test_realm_membership(self):
        self.ns.update(_wb_realm_meta=lambda:{'m':{'realms':['cn','intl'],'pro':['intl']}},
                       _wb_pool_state=lambda:{'realms':{'cn':{'paid':True},'intl':{'paid':False}}},
                       _wb_dual_prefer=lambda:'intl')
        self.assertEqual(self.ns['_wb_route_realm']('m'), 'cn')

    def test_unknown_cost_is_not_estimated(self):
        self.ns.update(_estimate_lock=threading.Lock(),_estimate_cache={'data':None},ESTIMATE_TTL=120,
            CONFIG={'upstreams':[{'name':'qwenwork'}]},
            public_catalog=lambda:[{'platform':'qwenwork','public':'pro','upstream':'pro','row':{}}],
            platform_status=lambda _: {'health':True,'accounts':[{'enabled':True,'remain':100}]},
            _estimate_rows=lambda _: [{'created_at':time.time(),'model':'pro','total_tokens':2000}],
            _estimate_at=lambda r:r['created_at'],_model_hidden=lambda *_:False,
            _read_wallet_history=lambda:[])
        model=self.ns['estimate_snapshot'](True)['platforms'][0]['models'][0]
        self.assertIsNone(model['rate_per_mtok'])
        self.assertIsNone(model['est_tokens'])
        self.assertIn('暂不估算',model['note'])

    def estimate(self, accounts, rows=(), history=(), platform='qwenwork',
                 catalog=None, purchase=None):
        conf={'upstreams':[{'name':platform}]}
        if purchase is not None:
            conf['account_purchase']={platform:purchase}
        self.ns.update(
            _estimate_lock=threading.Lock(), _estimate_cache={'data':None}, ESTIMATE_TTL=120,
            CONFIG=conf,
            public_catalog=lambda: catalog or [
                {'platform':platform,'public':'pro','upstream':'pro','row':{}}],
            platform_status=lambda _: {'health':True,'accounts':accounts},
            _estimate_rows=lambda _: list(rows), _estimate_at=lambda r:r['created_at'],
            _model_hidden=lambda *_:False, _read_wallet_history=lambda:list(history),
            _wb_usable_realms=lambda _:['cn'])
        return self.ns['estimate_snapshot'](True)['platforms'][0]

    def test_unknown_balance_stays_unknown(self):
        rows=[{'created_at':time.time(),'model':'q','total_tokens':1000,'credit':1}
              for _ in range(3)]
        catalog=[{'platform':'workbuddy','public':'q','upstream':'q','row':{}}]
        item=self.estimate([{'enabled':True,'remain':None}], rows,
                           platform='workbuddy', catalog=catalog)
        self.assertIsNone(item['balance'])
        self.assertEqual((item['known'],item['total']),(0,1))
        model=item['models'][0]
        # 单价仍可由扣费样本算出，但余额未知时不出预计 token。
        self.assertEqual(model['rate_per_mtok'],1000.0)
        self.assertIsNone(model['est_tokens'])
        self.assertIn('待测',model['note'])
        item=self.estimate([{'enabled':True,'remain':None},{'enabled':True,'remain':5}],
                           rows, platform='workbuddy', catalog=catalog)
        self.assertIsNone(item['balance'])
        self.assertEqual(item['known_balance'],5.0)
        self.assertFalse(item['balance_complete'])
        self.assertIsNone(item['models'][0]['est_tokens'])

    def test_estimate_uses_measured_credit_rate(self):
        rows=[{'created_at':time.time(),'model':'ds','total_tokens':10000,'credit':0.02}
              for _ in range(4)]
        item=self.estimate([{'enabled':True,'remain':100,'realm':'cn'}], rows,
                           platform='workbuddy',
                           catalog=[{'platform':'workbuddy','public':'ds',
                                     'upstream':'ds','row':{}}])
        model=item['models'][0]
        self.assertEqual(model['rate_source'],'measured')
        self.assertEqual(model['rate_per_mtok'],2.0)
        self.assertEqual(model['samples'],4)
        self.assertEqual(model['sample_tokens'],40000)
        self.assertEqual(model['est_tokens'],50_000_000)
        self.assertIn('Σ实扣',model['note'])

    def test_free_limited_rows_do_not_dilute_model_rate(self):
        """限免请求（credit=0）的 token 不能进单价分母，否则预测虚高。"""
        now=time.time()
        rows=[
            {'created_at':now-40,'model':'ds','total_tokens':1000,'credit':1},
            {'created_at':now-30,'model':'ds','total_tokens':1000,'credit':1},
            {'created_at':now-20,'model':'ds','total_tokens':1000,'credit':2},
            # 限免期：同样记账 token，但 0 积分。
            {'created_at':now-10,'model':'ds','total_tokens':9000,'credit':0},
            {'created_at':now-5,'model':'ds','total_tokens':9000,'credit':0},
        ]
        item=self.estimate([{'enabled':True,'remain':120,'realm':'cn'}], rows,
                           platform='workbuddy',
                           catalog=[{'platform':'workbuddy','public':'ds',
                                     'upstream':'ds','row':{}}])
        model=item['models'][0]
        # 收费期单价 = 4 积分 / 3000 token = 1333.33 分/Mtok；
        # 若把 18000 限免 token 计入分母会被稀释到约 190。
        self.assertEqual(model['rate_per_mtok'],round(4/3000*1_000_000,4))
        self.assertEqual(model['samples'],3)
        self.assertEqual(model['sample_tokens'],3000)
        self.assertEqual(model['free_tokens'],18000)
        self.assertEqual(model['est_tokens'],int(120/(4/3000*1_000_000)*1_000_000))
        self.assertIn('限免',model['note'])
        paid, free=self.ns['_split_free_rows'](rows)
        self.assertEqual((len(paid),len(free)),(3,2))
        # credit 未知（None）两边都不进：未知不等于免费。
        paid, free=self.ns['_split_free_rows'](
            [{'total_tokens':10,'credit':None},{'total_tokens':10,'credit':0}])
        self.assertEqual((len(paid),len(free)),(0,1))

    def test_purchase_cost_converts_to_rmb_per_mtok(self):
        """买号价 ÷ 初始积分 × 实测积分/Mtok = 人民币/Mtok。"""
        now=time.time()
        rows=[
            {'created_at':now-30,'model':'ds','total_tokens':1000,'credit':2},
            {'created_at':now-20,'model':'ds','total_tokens':1000,'credit':1},
            {'created_at':now-10,'model':'ds','total_tokens':1000,'credit':1},
        ]
        item=self.estimate([{'enabled':True,'remain':120,'realm':'cn'}], rows,
                           platform='workbuddy',
                           catalog=[{'platform':'workbuddy','public':'ds',
                                     'upstream':'ds','row':{}}],
                           purchase={'price_cny':6,'initial_credits':2000})
        model=item['models'][0]
        # 4 积分 / 3000 token = 1333.33 分/Mtok；× (6/2000 元/分) = 4 元/Mtok。
        self.assertEqual(model['rate_per_mtok'],round(4/3000*1_000_000,4))
        self.assertEqual(model['rmb_per_mtok'],4.0)
        self.assertEqual(model['rmb_per_100m'],400.0)
        self.assertEqual(model['tokens_per_cny'],250_000)
        self.assertEqual(item['purchase']['rmb_per_credit'],0.003)
        data=self.ns['estimate_snapshot'](True)
        self.assertEqual(data['rmb_comparison'][0]['rmb_per_mtok'],4.0)
        self.assertEqual(data['rmb_comparison'][0]['rmb_per_100m'],400.0)
        # 签到摊薄：默认 20 天；6 元买 2000，签到 100/天 × 20 天 → 4000 积分。
        item=self.estimate([{'enabled':True,'remain':120,'realm':'cn'}], rows,
                           platform='workbuddy',
                           catalog=[{'platform':'workbuddy','public':'ds',
                                     'upstream':'ds','row':{}}],
                           purchase={'price_cny':6,'initial_credits':2000,
                                     'daily_checkin_credits':100})
        model=item['models'][0]
        self.assertEqual(item['purchase']['effective_credits'],4000.0)
        self.assertEqual(model['rmb_per_mtok'],4.0)
        self.assertEqual(model['rmb_per_mtok_checkin'],2.0)
        self.assertEqual(model['rmb_per_100m_checkin'],200.0)
        self.assertEqual(model['tokens_per_cny_checkin'],500_000)
        self.assertEqual(model['daily_checkin_credits'],100)
        self.assertEqual(model['checkin_days'],20)
        # 没配置采购价时不出人民币字段，不拿官方价猜。
        item=self.estimate([{'enabled':True,'remain':120,'realm':'cn'}], rows,
                           platform='workbuddy',
                           catalog=[{'platform':'workbuddy','public':'ds',
                                     'upstream':'ds','row':{}}])
        self.assertIsNone(item['models'][0]['rmb_per_mtok'])
        self.assertIsNone(item['purchase'])
        data=self.ns['estimate_snapshot'](True)
        self.assertEqual(data['rmb_comparison'],[])

    def test_purchase_economics_rejects_incomplete_values(self):
        scope=isolated(ROOT/'router.py',{'_purchase_economics'},
                       {'CONFIG':{'account_purchase':{
                           'ok':{'price_cny':6,'initial_credits':2000},
                           'zero':{'price_cny':0,'initial_credits':2000},
                           'missing':{'price_cny':6},
                           'cnonly':{'price_cny':6,'initial_credits':2000,
                                     'realms':['cn'],
                                     'daily_checkin_credits':{'cn':100}}}},
                        '_known_num':self.ns['_known_num']})
        self.assertEqual(scope['_purchase_economics']('ok')['rmb_per_credit'],0.003)
        self.assertIsNone(scope['_purchase_economics']('zero'))
        self.assertIsNone(scope['_purchase_economics']('missing'))
        self.assertIsNone(scope['_purchase_economics']('absent'))
        # 只买国内号：国际版模型不能套这个采购价。
        self.assertIsNotNone(scope['_purchase_economics']('cnonly','cn'))
        self.assertIsNone(scope['_purchase_economics']('cnonly','intl'))

    def test_dual_realm_model_splits_into_two_rows(self):
        """双区同名模型按区各出一行：单价与余额不能跨区混用。"""
        now=time.time()
        rows=[
            # 国内：正常扣费。
            {'created_at':now-40,'model':'ds','total_tokens':1000,'credit':1,'realm':'cn'},
            {'created_at':now-30,'model':'ds','total_tokens':1000,'credit':1,'realm':'cn'},
            {'created_at':now-20,'model':'ds','total_tokens':1000,'credit':2,'realm':'cn'},
            # 国际：限免期，0 积分。
            {'created_at':now-10,'model':'ds','total_tokens':9000,'credit':0,'realm':'intl'},
        ]
        scope=self.ns
        scope.update(
            _estimate_lock=threading.Lock(), _estimate_cache={'data':None},
            ESTIMATE_TTL=120,
            CONFIG={'upstreams':[{'name':'workbuddy'}]},
            public_catalog=lambda: [{'platform':'workbuddy','public':'ds',
                                     'upstream':'ds','row':{}}],
            platform_status=lambda _: {'health':True,'accounts':[
                {'enabled':True,'remain':100,'realm':'cn'},
                {'enabled':True,'remain':50,'realm':'intl'}]},
            _estimate_rows=lambda _: list(rows),
            _estimate_at=lambda r:r['created_at'],
            _model_hidden=lambda *_:False,
            _wb_usable_realms=lambda _:['cn','intl'])
        models=scope['estimate_snapshot'](True)['platforms'][0]['models']
        by={m['model']:m for m in models}
        cn, intl = by['ds（国内）'], by['ds（国际）']
        self.assertEqual(cn['rate_per_mtok'],round(4/3000*1_000_000,4))
        self.assertEqual(cn['model_balance'],100.0)
        self.assertEqual(cn['balance_scope'],'仅国内')
        self.assertIsNotNone(cn['est_tokens'])
        # 国际只有限免样本：没有单价，余额 50 也出不了预测。
        self.assertIsNone(intl['rate_per_mtok'])
        self.assertEqual(intl['model_balance'],50.0)
        self.assertEqual(intl['balance_scope'],'仅国际')
        self.assertIsNone(intl['est_tokens'])
        self.assertEqual(intl['free_tokens'],9000)
        self.assertIn('限免',intl['note'])

    def test_infer_cache_tokens_from_session_continuity(self):
        """上游不报缓存时，用 n_msgs 递增 + 时间窗判定续聊，推算可复用前缀。"""
        scope=isolated(ROOT/'router.py',{'_infer_cache_tokens'},
                       {'_num':self.ns['_num']})
        infer=scope['_infer_cache_tokens']
        # 同一会话连续三轮：n_msgs 与 prompt 都递增，间隔 60 秒。
        rows=[
            {'system_sha':'s1','n_msgs':10,'prompt_tokens':1000,'at':1000.0},
            {'system_sha':'s1','n_msgs':12,'prompt_tokens':1500,'at':1060.0},
            {'system_sha':'s1','n_msgs':14,'prompt_tokens':2000,'at':1120.0},
        ]
        hit,miss,pairs=infer(rows)
        # 第一轮全未命中；第二轮复用 1000；第三轮复用 1500。
        self.assertEqual(pairs,2)
        self.assertEqual(hit,2500)
        self.assertEqual(miss,1000+500+500)
        # 超出时间窗不算续聊。
        rows[2]['at']=1120.0+4000
        hit2,miss2,pairs2=infer(rows)
        self.assertEqual(pairs2,1)
        self.assertEqual(miss2,1000+500+2000)
        # n_msgs 不递增（并发/乱序）也不算。
        rows=[
            {'system_sha':'s1','n_msgs':10,'prompt_tokens':1000,'at':1000.0},
            {'system_sha':'s1','n_msgs':10,'prompt_tokens':1500,'at':1060.0},
        ]
        _,_,pairs3=infer(rows)
        self.assertEqual(pairs3,0)
        # 不同 system 提示不互相复用。
        rows=[
            {'system_sha':'a','n_msgs':10,'prompt_tokens':1000,'at':1000.0},
            {'system_sha':'b','n_msgs':12,'prompt_tokens':1500,'at':1060.0},
        ]
        _,_,pairs4=infer(rows)
        self.assertEqual(pairs4,0)

    def test_official_ratio_falls_back_to_inferred_cache(self):
        """上游全报 0 命中且样本足够时，改用本地推算并标记来源。"""
        scope=isolated(ROOT/'router.py',{'_official_vs_ours','_infer_cache_tokens'},
            {'CONFIG':{'official_pricing':{'models':{
                'm1':{'currency':'CNY','unit':1000000,'cache_hit':0.04,
                      'cache_miss':2.0,'output':8.0}}}},
             '_num':self.ns['_num']})
        purchase={'effective_rmb_per_credit':0.001}
        rows=[{'system_sha':'s1','n_msgs':10+i*2,'prompt_tokens':1000+i*500,
               'at':1000.0+i*60,'cached_tokens':0,'completion_tokens':10}
              for i in range(5)]
        result=scope['_official_vs_ours']('trae','m1','m1',rows,purchase,2.0)
        self.assertEqual(result['cache_source'],'inferred_session')
        self.assertGreater(result['inferred_pairs'],0)
        self.assertGreater(result['hit_tokens'],0)
        # 上游真报了缓存时不能覆盖。
        rows[1]['cached_tokens']=800
        result=scope['_official_vs_ours']('trae','m1','m1',rows,purchase,2.0)
        self.assertEqual(result['cache_source'],'upstream')
        self.assertEqual(result['hit_tokens'],800)
        # 续聊对太少（<3）时保持上游值，不硬推。
        few=[{'system_sha':'s1','n_msgs':10,'prompt_tokens':1000,'at':1000.0,
              'cached_tokens':0,'completion_tokens':5},
             {'system_sha':'s1','n_msgs':12,'prompt_tokens':1500,'at':1060.0,
              'cached_tokens':0,'completion_tokens':5}]
        result=scope['_official_vs_ours']('trae','m1','m1',few,purchase,2.0)
        self.assertEqual(result['cache_source'],'upstream')
        self.assertEqual(result['hit_tokens'],0)

    def test_official_ratio_marks_cache_unknown(self):
        """上游没给 cached_tokens 且无会话字段时标 unknown，倍率是保守下界。"""
        scope=isolated(ROOT/'router.py',{'_official_vs_ours','_infer_cache_tokens'},
            {'CONFIG':{'official_pricing':{'models':{
                'm1':{'currency':'CNY','unit':1000000,'cache_hit':0.5,
                      'cache_miss':10.0,'output':30.0}}}},
             '_num':self.ns['_num']})
        purchase={'effective_rmb_per_credit':0.001}
        # 小浣熊账单行的形状：有 prompt，没有 cached_tokens，也没有会话字段。
        rows=[{'prompt_tokens':10000,'completion_tokens':100,
               'cached_tokens':None,'credit':1.0}
              for _ in range(4)]
        result=scope['_official_vs_ours']('raccoon','m1','m1',rows,purchase,30.0)
        self.assertEqual(result['cache_source'],'unknown')
        self.assertEqual(result['hit_tokens'],0)
        self.assertEqual(result['miss_tokens'],40000)
        # 官方全按未命中算：40000/1e6*10 + 400/1e6*30 = 0.4 + 0.012
        self.assertAlmostEqual(result['official_cny'],0.412,places=6)
        # 上游真给了 0（不是 None）且无会话字段：仍然是 upstream，不是 unknown。
        rows0=[dict(r,cached_tokens=0) for r in rows]
        result0=scope['_official_vs_ours']('raccoon','m1','m1',rows0,purchase,30.0)
        self.assertEqual(result0['cache_source'],'upstream')

    def test_official_ratio_uses_real_token_structure(self):
        """官方倍率必须用真实 token 结构重算，不能拿我们的单价除官方某档价。"""
        scope=isolated(ROOT/'router.py',{'_official_vs_ours'},
            {'CONFIG':{'official_pricing':{'models':{
                'm1':{'currency':'CNY','unit':1000000,'cache_hit':0.04,
                      'cache_miss':2.0,'output':8.0,'band':'peak'}}}},
             '_num':self.ns['_num']})
        purchase={'effective_rmb_per_credit':0.0015}
        rows=[
            # 100 万 prompt，90 万命中 / 10 万未命中；输出 1 万。
            {'prompt_tokens':1_000_000,'cached_tokens':900_000,
             'completion_tokens':10_000},
        ]
        # 我们的单价按「全 token 一个价」：2 积分/Mtok。
        result=scope['_official_vs_ours']('workbuddy','m1','m1',rows,purchase,2.0)
        # 官方：0.9*0.04 + 0.1*2.0 + 0.01*8.0 = 0.036 + 0.2 + 0.08 = 0.316
        self.assertAlmostEqual(result['official_cny'],0.316,places=6)
        # 我们：1.01Mtok * 2 * 0.0015 = 0.00303
        self.assertAlmostEqual(result['our_cny'],0.00303,places=6)
        self.assertAlmostEqual(result['ratio'],0.0096,places=4)
        self.assertEqual(result['hit_tokens'],900_000)
        self.assertEqual(result['miss_tokens'],100_000)
        self.assertEqual(result['output_tokens'],10_000)
        self.assertEqual(result['hit_rate'],90.0)
        # 缓存大于 prompt 时按 prompt 截断，不虚增命中量。
        result=scope['_official_vs_ours'](
            'workbuddy','m1','m1',
            [{'prompt_tokens':100,'cached_tokens':999,'completion_tokens':0}],
            purchase,2.0)
        self.assertEqual(result['hit_tokens'],100)
        self.assertEqual(result['miss_tokens'],0)
        # 没有官方价 / 没有样本 / 没有采购价 都不出数。
        self.assertIsNone(scope['_official_vs_ours']('workbuddy','unknown','unknown',rows,purchase,2.0))
        self.assertIsNone(scope['_official_vs_ours']('workbuddy','m1','m1',[],purchase,2.0))
        self.assertIsNone(scope['_official_vs_ours']('workbuddy','m1','m1',rows,None,2.0))

    def test_shared_balance_pool_is_annotated(self):
        """同一区多个模型共用余额时，预计 token 要标明是独占上限。"""
        now=time.time()
        rows=[]
        for model in ('ds','mm'):
            rows += [{'created_at':now-i,'model':model,'total_tokens':1000,
                      'credit':1,'realm':'cn'} for i in (40,30,20)]
        scope=self.ns
        scope.update(
            _estimate_lock=threading.Lock(), _estimate_cache={'data':None},
            ESTIMATE_TTL=120,
            CONFIG={'upstreams':[{'name':'workbuddy'}]},
            public_catalog=lambda: [
                {'platform':'workbuddy','public':m,'upstream':m,'row':{}}
                for m in ('ds','mm')],
            platform_status=lambda _: {'health':True,'accounts':[
                {'enabled':True,'remain':1000,'realm':'cn'}]},
            _estimate_rows=lambda _: list(rows),
            _estimate_at=lambda r:r['created_at'],
            _model_hidden=lambda *_:False,
            _wb_usable_realms=lambda _:['cn'])
        models=scope['estimate_snapshot'](True)['platforms'][0]['models']
        self.assertEqual(len(models),2)
        for m in models:
            self.assertIsNotNone(m['est_tokens'])
            self.assertIn('共用同一份余额',m['note'])
            # 两个模型各自报「独占 1000 分能跑多少」，不能相加。
            self.assertEqual(m['model_balance'],1000.0)

    def test_qwen_model_without_sample_price_is_unknown(self):
        now=time.time()
        rows=[{'created_at':now-3600,'account_name':'a','total_tokens':5_000_000}]
        history=[{'ts':now-7200,'account':'a','balance':1000.0},
                 {'ts':now-60,'account':'a','balance':500.0}]
        item=self.estimate([{'enabled':True,'remain':900}], rows, history,
                           catalog=[{'platform':'qwenwork','public':'pro',
                                     'upstream':'pro','row':{}}])
        model=item['models'][0]
        self.assertIsNone(model['rate_per_mtok'])
        self.assertIsNone(model['est_tokens'])
        self.assertIn('无短样本价',model['note'])

    def test_qwen_prices_are_anchored_to_wallet_rate(self):
        self.ns['QWEN_MODEL_PRICES'] = {
            'm1': {'public':'m1','miss_per_ktok':0.05},
            'm2': {'public':'m2','miss_per_ktok':0.01},
        }
        now=time.time()
        rows=[{'created_at':now-3600,'account_name':'a','total_tokens':5_000_000,'model':'m1'},
              {'created_at':now-3600,'account_name':'a','total_tokens':5_000_000,'model':'m2'}]
        history=[{'ts':now-7200,'account':'a','balance':1000.0},
                 {'ts':now-60,'account':'a','balance':400.0}]
        catalog=[{'platform':'qwenwork','public':'m1','upstream':'m1','row':{}},
                 {'platform':'qwenwork','public':'m2','upstream':'m2','row':{}}]
        item=self.estimate([{'enabled':True,'remain':100}], rows, history,
                           catalog=catalog)
        by={m['model']:m for m in item['models']}
        self.assertEqual(by['m1']['rate_source'],'anchored')
        self.assertAlmostEqual(by['m1']['rate_per_mtok'],100.0)
        self.assertAlmostEqual(by['m2']['rate_per_mtok'],20.0)
        self.assertEqual(by['m1']['est_tokens'],1_000_000)
        self.assertEqual(by['m2']['est_tokens'],5_000_000)
        self.assertIn('锚定',by['m1']['note'])

    def test_model_with_insufficient_samples_is_unknown(self):
        rows=[{'created_at':time.time(),'model':'other','total_tokens':10000,'credit':0.02}
              for _ in range(4)]
        catalog=[{'platform':'workbuddy','public':'other','upstream':'other','row':{}},
                 {'platform':'workbuddy','public':'thin','upstream':'thin','row':{}}]
        item=self.estimate([{'enabled':True,'remain':100,'realm':'cn'}], rows,
                           platform='workbuddy', catalog=catalog)
        by={m['model']:m for m in item['models']}
        self.assertIsNotNone(by['other']['est_tokens'])
        self.assertIsNone(by['thin']['rate_per_mtok'])
        self.assertIsNone(by['thin']['est_tokens'])
        self.assertIn('样本不足',by['thin']['note'])

    def test_wallet_rate_ignores_stagnant_balance_window(self):
        """余额是缓存值时，静止期不能被当成零成本。

        实测场景：Trae 余额只在最初 5 秒从 1982.66 降到 1972.00，之后 2500 秒
        一直是 1972.00，但 token 持续累积到 3422 万。用「首末快照」会把
        10.66 点摊到 3422 万 token 上，算出 0.31 分/Mtok 这种假单价。
        正确口径：只统计余额真正下降的那一对相邻快照。
        """
        now=time.time()
        history=[{'ts':now-1000,'account':'a','balance':100.0},
                 {'ts':now-990,'account':'a','balance':90.0},   # 真实扣费 10 点
                 {'ts':now-500,'account':'a','balance':90.0},   # 静止
                 {'ts':now,'account':'a','balance':90.0}]       # 静止
        rows=[{'created_at':now-995,'account_name':'a','total_tokens':200_000},  # 下降区间内
              {'created_at':now-400,'account_name':'a','total_tokens':5_000_000}, # 静止区间：必须排除
              {'created_at':now-10,'account_name':'a','total_tokens':5_000_000}]
        rate, accounts, tokens, hours = self.ns['_wallet_rate'](rows, history)
        self.assertEqual(accounts, 1)
        self.assertEqual(tokens, 200_000)          # 只算下降区间内的 token
        self.assertAlmostEqual(rate, 50.0, places=6)  # 10 / 200000 * 1e6

    def test_wallet_rate_requires_real_decline(self):
        """余额全程不变：不能产出任何单价（引擎没在刷新积分快照）。"""
        now=time.time()
        history=[{'ts':now-1000,'account':'a','balance':90.0},
                 {'ts':now,'account':'a','balance':90.0}]
        rows=[{'created_at':now-500,'account_name':'a','total_tokens':900_000}]
        rate, accounts, tokens, hours = self.ns['_wallet_rate'](rows, history)
        self.assertIsNone(rate)
        self.assertEqual(accounts, 0)

    def test_estimate_reports_unit_and_incomparable_note(self):
        """每个平台必须带自己的余额单位；顶层要说明跨平台不可比。"""
        self.estimate([{'enabled':True,'remain':100}])
        self.ns.update(CONFIG={'upstreams':[{'name':'raccoon'}]},
            public_catalog=lambda:[{'platform':'raccoon','public':'m','upstream':'m','row':{}}],
            _estimate_rows=lambda _: [],
            _estimate_at=lambda r:0)
        data=self.ns['estimate_snapshot'](True)
        platform=data['platforms'][0]
        self.assertEqual(platform['balance_unit'],'小浣熊积分点')
        self.assertIn('不可直接比较', data['unit_note'])

    def test_wallet_rate_skips_topups_and_insufficient_samples(self):
        now=time.time()
        rows=[{'created_at':now-3600,'account_name':'a','total_tokens':200_000}]
        history=[{'ts':now-7200,'account':'a','balance':100.0},
                 {'ts':now-60,'account':'a','balance':150.0}]
        item=self.estimate([{'enabled':True,'remain':100}], rows, history,
                           catalog=[{'platform':'qwenwork','public':'pro',
                                     'upstream':'pro','row':{}}])
        self.assertIsNone(item['models'][0]['rate_per_mtok'])
        self.assertIsNone(item['models'][0]['est_tokens'])

    def test_estimate_zero_balance_is_zero_tokens(self):
        rows=[{'created_at':time.time(),'model':'q','total_tokens':1000,'credit':1}
              for _ in range(3)]
        item=self.estimate([{'enabled':True,'remain':0}], rows,
                           platform='qoder',
                           catalog=[{'platform':'qoder','public':'q',
                                     'upstream':'q','row':{}}])
        self.assertEqual(item['balance'],0.0)
        self.assertEqual(item['models'][0]['est_tokens'],0)

    def test_catalog_multiplier_is_not_absolute_price(self):
        self.estimate([{'enabled':True,'remain':100}])
        self.ns.update(CONFIG={'upstreams':[{'name':'qoder'}]},
            public_catalog=lambda:[{'platform':'qoder','public':'m','upstream':'m',
                                    'row':{'price_factor':0.5}}],
            _estimate_rows=lambda _: [{'created_at':time.time(),'model':'m',
                                       'total_tokens':2000}],
            _estimate_at=lambda r:r['created_at'])
        model=self.ns['estimate_snapshot'](True)['platforms'][0]['models'][0]
        self.assertIsNone(model['rate_per_mtok'])
        self.assertIsNone(model['est_tokens'])

    def test_raccoon_est_tokens_range_matches_unit(self):
        """双价模型的「可跑 token」区间必须与综合估值同量纲。

        单价是「分/Mtok」，余额是「分」：token = 余额 ÷ (分/Mtok) × 1e6。
        这里锁住这个换算 —— 写错一处就会出现「6 万亿亿 token」这种数字。
        """
        snapshot = {"rate": 15.0, "miss_rate": 58.0, "cached_rate": 7.2,
                    "cache_share": 0.86, "tokens": 1_000_000,
                    "accounts": 5}
        entry = self.ns["_estimate_model_entry"](
            "raccoon", "sn-deepseek-v4-1-flash-1017",
            "sn-deepseek-v4-1-flash-1017", [], 35504.0, "",
            now=time.time(), raccoon_snapshot=snapshot)
        # 综合：35504 ÷ 15 × 1e6 ≈ 2.37e9
        self.assertAlmostEqual(entry["est_tokens"] / 2.367e9, 1.0, places=2)
        lo, hi = entry["est_tokens_range"]
        # 全未缓存最贵 → 最少 token；全缓存最便宜 → 最多
        self.assertAlmostEqual(lo / (35504 / 58.0 * 1e6), 1.0, places=6)
        self.assertAlmostEqual(hi / (35504 / 7.2 * 1e6), 1.0, places=6)
        self.assertLess(lo, entry["est_tokens"])
        self.assertLess(entry["est_tokens"], hi)
        # 两个分价必须原样透出，前端据此展示真实计价单位
        self.assertAlmostEqual(entry["miss_rate_per_mtok"], 58.0)
        self.assertAlmostEqual(entry["cached_rate_per_mtok"], 7.2)

    def test_account_balance_unknown_and_zero(self):
        for name in ('normalize_wb','normalize_qoder'):
            normalize=self.ns[name]
            for value in (None, '', 'invalid', True, float('nan'), float('inf')):
                self.assertIsNone(normalize({'credits':{'remain':value}})['remain'])
            self.assertIsNone(normalize({})['remain'])
            self.assertEqual(normalize({'credits':{'remain':0}})['remain'],0)

    def test_wb_normalize_passes_engine_error_marks(self):
        """引擎账号行的错误标记必须透传：面板「当前禁用」的数据源同款。

        引擎 /accounts 已输出 lastError/modelCaps(6004)/disabledModels/cooldownUntil，
        但 normalize_wb 此前全部丢弃——十二月账号的 ds 配额耗尽在网关账号页
        看不到任何标记。
        """
        normalize = self.ns['normalize_wb']
        row = normalize({
            'nickname': '十二月',
            'lastError': 'stream limit (model throttled)',
            'cooldownUntil': 1000.5,
            'modelCaps': {'deepseek-v4.1-flash': {'at': 111.0, 'reset': 222.0}},
            'disabledModels': ['hy4preview'],
        })
        self.assertEqual(row['last_error'], 'stream limit (model throttled)')
        self.assertEqual(row['cooldown_until'], 1000.5)
        self.assertEqual(row['model_caps'],
                         {'deepseek-v4.1-flash': {'at': 111.0, 'reset': 222.0}})
        self.assertEqual(row['disabled_models'], ['hy4preview'])
        # 没有错误标记的账号字段保持空态，不制造假异常
        clean = normalize({'nickname': '青'})
        self.assertIsNone(clean['last_error'])
        self.assertEqual(clean['model_caps'], {})
        self.assertEqual(clean['disabled_models'], [])

    def test_engine_error_split_keeps_transient_out_of_account_issues(self):
        """传输层瞬时失败必须与凭证/额度异常分开。

        2026-12-16 实测：三个 WB 号只是后台刷积分时上游掐断连接（RemoteDisconnected /
        Errno 10054），引擎把它们写进 lastError，网关原样当「账号异常」挂了一整天，
        而号本身余额、签到、请求全部正常。分类规则：整条文案都是传输层失败才算瞬时，
        只要带凭证/额度/限流语义就按真异常（宁可多报，不把失效账号洗白）。
        """
        split = self.ns['split_engine_error']
        transient_samples = [
            "connection: RemoteDisconnected: Remote end closed connection without response",
            "connection: URLError: [Errno 10054] 远程主机强迫关闭了一个现有的连接。",
            "connection: Read timed out. (read timeout=30)",
            "SSLEOFError: EOF occurred in violation of protocol",
        ]
        for text in transient_samples:
            real, flaky = split(text)
            self.assertIsNone(real, text)
            self.assertEqual(flaky, text)

        real_samples = [
            "stream limit (model throttled)",
            "登录已过期 (HTTP 401)，请重新登录",
            "HTTP 403 (account banned)",
            "refresh token 已被吊销 (invalid_grant)，请重新扫码登录",
            "6004 配额耗尽",
            # 连接字样 + 凭证语义并存：必须按真异常
            "connection: HTTP 401 token expired",
        ]
        for text in real_samples:
            real, flaky = split(text)
            self.assertEqual(real, text, text)
            self.assertIsNone(flaky, text)

        self.assertEqual(split(""), (None, None))
        self.assertEqual(split(None), (None, None))

    def test_wb_normalize_routes_transport_error_to_transient_field(self):
        """normalize_wb：连接抖动写 transient_error，last_error 留空。"""
        normalize = self.ns['normalize_wb']
        flaky = normalize({
            'nickname': '33e215c7',
            'lastError': 'connection: RemoteDisconnected: Remote end closed connection',
        })
        self.assertIsNone(flaky['last_error'])
        self.assertEqual(
            flaky['transient_error'],
            'connection: RemoteDisconnected: Remote end closed connection',
        )
        broken = normalize({
            'nickname': '青',
            'lastError': '登录已过期 (HTTP 401)，请重新登录',
        })
        self.assertEqual(broken['last_error'], '登录已过期 (HTTP 401)，请重新登录')
        self.assertIsNone(broken['transient_error'])

    def test_wb_can_checkin_false_after_signed_today(self):
        """引擎 canCheckin 是静态标记：签到后仍为 true，不能直接透传。

        否则账号行同时出现「今日已签」和「待签」，KPI 分母也被抬高。
        """
        normalize = self.ns['normalize_wb']
        today = time.strftime("%Y-%m-%d")
        signed = normalize({'uid': 'u1', 'realm': 'cn', 'enabled': True,
                            'canCheckin': True,
                            'credits': {'checkin': {'today_checked_in': True}}})
        self.assertTrue(signed['checked_in'])
        self.assertFalse(signed['can_checkin'])
        pending = normalize({'uid': 'u2', 'realm': 'cn', 'enabled': True,
                             'canCheckin': True,
                             'credits': {'checkin': {'today_checked_in': False}}})
        self.assertFalse(pending['checked_in'])
        self.assertTrue(pending['can_checkin'])
        # 余额快照可能停在签到前；lastCheckin 是今天就必须算已签，
        # 与引擎 can_checkin() 的日期闸门保持一致。
        signed_by_time = normalize({'uid': 'u2b', 'realm': 'cn', 'enabled': True,
                                    'lastCheckin': today + ' 09:00:00',
                                    'credits': {'checkin': {'today_checked_in': False}}})
        self.assertTrue(signed_by_time['checked_in'])
        self.assertFalse(signed_by_time['can_checkin'])
        # 国际版没有签到动作：即使未签到也不显示「待签」
        intl = normalize({'uid': 'u3', 'realm': 'intl', 'enabled': True,
                          'canCheckin': True, 'canDailyChat': True,
                          'credits': {'checkin': {'today_checked_in': False}}})
        self.assertFalse(intl['can_checkin'])
        # 停用账号不显示「待签」
        off = normalize({'uid': 'u4', 'realm': 'cn', 'enabled': False,
                         'credits': {'checkin': {'today_checked_in': False}}})
        self.assertFalse(off['can_checkin'])

    def test_raccoon_can_checkin_false_after_signed_today(self):
        norm = self.ns['normalize_raccoon']
        today = self.ns['_shanghai_today']()
        signed = norm({'uid': 'u1', 'credits': 10, 'checked_in': today})
        self.assertTrue(signed['checked_in'])
        self.assertFalse(signed['can_checkin'])
        pending = norm({'uid': 'u2', 'credits': 10, 'checked_in': '2020-01-01'})
        self.assertFalse(pending['checked_in'])
        self.assertTrue(pending['can_checkin'])
        paused = norm({'uid': 'u3', 'credits': 10, 'checked_in': '', 'paused': True})
        self.assertFalse(paused['can_checkin'])
        unbound = norm({'uid': 'u4', 'credits': 100, 'checked_in': '2020-01-01',
                        'device_bound': 'unbound'})
        self.assertFalse(unbound['checked_in'])
        self.assertFalse(unbound['can_checkin'])
        self.assertEqual(unbound['device_bound'], 'unbound')
        bound = norm({'uid': 'u5', 'credits': 100, 'checked_in': '2020-01-01',
                      'device_bound': 'bound'})
        self.assertTrue(bound['can_checkin'])
        self.assertEqual(bound['device_bound'], 'bound')

    def test_known_pool_routes_only_to_present_accounts(self):
        self.ns.update(_wb_realm_meta=lambda:{'m':{'realms':['cn','intl'],'pro':[]}},
            _wb_pool_state=lambda:{'known':True,'realms':{'intl':{'paid':False}}})
        self.assertEqual(self.ns['_wb_route_realm']('m'),'intl')
        self.ns['_wb_pool_state']=lambda:{'known':False,'realms':{}}
        self.assertEqual(self.ns['_wb_route_realm']('m'),'cn')
        self.ns['_wb_pool_state']=lambda:{'known':True,'realms':{}}
        self.assertIsNone(self.ns['_wb_route_realm']('m'))

    def test_pool_failure_is_unknown_not_empty(self):
        self.ns.update(_wb_state_lock=threading.Lock(),_wb_state_cache={'state':{}},
            engine_request=lambda *args:{'unexpected':[]})
        self.assertFalse(self.ns['_wb_pool_fetch']({})['known'])
        self.ns['engine_request']=lambda *args:{'accounts':[]}
        self.assertTrue(self.ns['_wb_pool_fetch']({'name':'workbuddy'})['known'])
        self.ns['engine_request']=lambda *args:{'accounts':[{'realm':'intl'}]}
        self.assertIn('intl',self.ns['_wb_pool_fetch']({'name':'workbuddy'})['realms'])

    def test_estimate_keeps_realm_balances_and_unknown_region(self):
        self.estimate([{'enabled':True,'remain':100}])
        self.ns.update(CONFIG={'upstreams':[{'name':'workbuddy'}]},
            public_catalog=lambda:[{'platform':'workbuddy','public':'m',
                                    'upstream':'m','row':{}}],
            _wb_usable_realms=lambda _:['intl'],
            platform_status=lambda _: {'health':True,'accounts':[
                {'enabled':True,'remain':100,'realm':'intl'},
                {'enabled':True,'remain':50}]},
            _estimate_rows=lambda _: [])
        item=self.ns['estimate_snapshot'](True)['platforms'][0]
        self.assertEqual(item['realm_balances']['intl'],100)
        self.assertEqual(item['realm_balances']['unknown'],50)
        self.assertEqual(item['balance'],150)
        self.assertEqual(item['models'][0]['balance_scope'],'仅国际')

    def test_raccoon_account_normalization(self):
        norm = self.ns['normalize_raccoon']
        today = self.ns['_shanghai_today']()
        a = norm({'uid': 'u1', 'nickname': 'nick', 'credits': 120,
                  'checked_in': today, 'realm': 'cn', 'in_flight': 2})
        self.assertEqual((a['name'], a['remain'], a['checked_in'], a['enabled'], a['realm']),
                         ('nick', 120, True, True, 'cn'))
        self.assertEqual(a['inflight'], 2)
        paused = norm({'uid': 'u2', 'credits': None, 'checked_in': '2020-01-01',
                       'paused': True})
        self.assertFalse(paused['enabled'])
        self.assertIsNone(paused['remain'])
        self.assertFalse(paused['checked_in'])
        self.assertEqual(paused['name'], 'u2')

    def test_raccoon_multiplier_and_iso_time(self):
        self.assertEqual(self.ns['_row_multiplier']('raccoon', {'credits': 'x0.05'}),
                         {'factor': 0.05})
        self.assertIsNone(self.ns['_row_multiplier']('raccoon', {}))
        self.assertGreater(self.ns['_iso_epoch']('2026-11-18T22:00:00+08:00'), 0)
        self.assertEqual(self.ns['_iso_epoch']('not-a-time'), 0.0)
        self.assertEqual(self.ns['_iso_epoch'](None), 0.0)

    def test_raccoon_checkin_result_counts(self):
        result = self.ns['_raccoon_checkin_result']({'ok': 2, 'failed': 1, 'skipped': 3})
        self.assertEqual(len(result['results']), 6)
        self.assertEqual(self.ns['_checkin_tally'](result), (5, 6))
        status = self.ns['_action_status'](result)
        self.assertFalse(status['ok'])
        self.assertTrue(status['partial'])

    def test_raccoon_checkin_skipped_unbound_summary_and_whitelist(self):
        from unittest.mock import Mock
        conv = self.ns['_raccoon_checkin_result']
        skipped = conv({
            'ok': 0, 'failed': 0, 'skipped': 2, 'job': 'checkin',
            'details': [
                '用户a(u1): unbound — 账号未绑定可信设备，上游不会发放每日积分',
                '用户b(u2): unbound — 账号未绑定可信设备，上游不会发放每日积分',
            ],
        })
        self.assertTrue(skipped.get('skipped'))
        self.assertIn('2 个未绑可信设备', skipped.get('msg', ''))
        # 浏览器领取脚本的跳过原因是 claimed（今日已领），不能继续沿用
        # 「未绑设备」的文案——那会让每天的日志都像出了故障。
        claimed = conv({'ok': 0, 'failed': 0, 'skipped': 2,
                        'details': ['小浣熊 8061923: claimed', '小浣熊 8062795: claimed']})
        self.assertIn('2 个今日已领取', claimed.get('msg', ''))
        self.assertTrue(self.ns['_action_status'](skipped)['ok'])
        auto_scope = isolated(ROOT / "router.py", {"_automation_summary"})
        summary = auto_scope["_automation_summary"]({"ok": True, "result": skipped})
        self.assertIn("未绑可信设备", summary)
        handler = object.__new__(self.ns["Handler"])
        handler._send_json = Mock()
        handler._deny = Mock()
        self.assertIn("panel/api/accounts/bind-device-all",
                      handler.ENGINE_WHITELIST["raccoon"])
        cleared = []
        self.ns.update(
            CONFIG={"upstreams": [{"name": "raccoon", "base_url": "http://127.0.0.1:7867"}]},
            platform_enabled=lambda name: True,
            engine_request=Mock(return_value={"ok": 2, "results": [{"uid": "u1", "ok": True}, {"uid": "u2", "ok": True}]}),
            _clear_status_cache=lambda: cleared.append(1),
            log=lambda *_: None,
        )
        handler._post_body = {"platform": "raccoon", "path": "panel/api/accounts/bind-device-all", "method": "POST"}
        handler._api_engine()
        self.assertEqual(cleared, [1])
        self.assertEqual(self.ns["engine_request"].call_args.kwargs.get("auth"), "bearer")
        self.assertEqual(self.ns["engine_request"].call_args.kwargs.get("timeout"), 300)
        self.assertTrue(handler._send_json.call_args.args[1]["ok"])

    def test_raccoon_checkin_result_requires_valid_counts(self):
        conv = self.ns['_raccoon_checkin_result']
        for bad in ({}, {'error': 'boom'}, {'ok': True, 'failed': 0, 'skipped': 0},
                    {'ok': 1, 'failed': 0}, {'ok': 0, 'failed': -1, 'skipped': 0},
                    {'ok': 'true', 'failed': 0, 'skipped': 0}, None):
            result = conv(bad)
            self.assertIsInstance(result, dict)
            self.assertTrue(result.get('error'))
            self.assertFalse(self.ns['_action_status'](result)['ok'])
        zero = conv({'ok': 0, 'failed': 0, 'skipped': 0})
        self.assertEqual(zero, {'results': [], 'details': [], 'job': 'checkin'})

    def test_checkin_command_config_normalization(self):
        """checkin.command 只认非空字符串列表；单个字符串归一成一项。

        小浣熊的滑块领取没法在引擎里做（captcha_param 只能由真浏览器产生），
        签到改成外部进程后，配置形状错（空列表、非字符串、缺命令）必须
        安静回落到引擎签到，而不是拉起一个必定失败的进程。
        """
        scope = isolated(ROOT / "router.py", {"_checkin_command"})
        cmd = scope["_checkin_command"]
        self.assertIsNone(cmd(None))
        self.assertIsNone(cmd({}))
        self.assertIsNone(cmd({"checkin": "node x.mjs"}))
        self.assertIsNone(cmd({"checkin": {}}))
        self.assertIsNone(cmd({"checkin": {"command": []}}))
        self.assertIsNone(cmd({"checkin": {"command": ["node", ""]}}))
        self.assertIsNone(cmd({"checkin": {"command": ["node", 1]}}))
        single = cmd({"checkin": {"command": "node x.mjs"}})
        self.assertEqual(single, {"command": ["node x.mjs"]})
        spec = {"command": ["node", "x.mjs"], "cwd": "d", "env": {"A": "1"}}
        self.assertEqual(cmd({"checkin": spec}), spec)
        # 返回的是副本：调用方改了 command 不会污染 CONFIG。
        got = cmd({"checkin": spec})
        got["command"].append("y")
        self.assertEqual(spec["command"], ["node", "x.mjs"])

    def test_run_checkin_command_parses_result_json(self):
        """外部签到脚本的 RESULT_JSON 契约：解析计数与逐账号明细。"""
        import subprocess
        import sys
        scope = isolated(ROOT / "router.py",
                         {"_checkin_command", "_run_checkin_command"},
                         extra={"os": os, "subprocess": subprocess,
                                "CHECKIN_RESULT_PREFIX": constant(ROOT / "router.py",
                                                                  "CHECKIN_RESULT_PREFIX")})
        run = scope["_run_checkin_command"]
        payload = ('{"ok":2,"failed":1,"skipped":3,'
                   '"accounts":[{"label":"小浣熊 8061923","status":"ok +300"},'
                   '{"label":"小浣熊 8062795","status":"skip"}]}')
        script = (f"import sys; print('log line'); "
                  f"print('RESULT_JSON ' + {payload!r}); sys.exit(1)")
        up = {"checkin": {"command": [sys.executable, "-c", script]}}
        out = run(up, 30)
        self.assertEqual((out["ok"], out["failed"], out["skipped"]), (2, 1, 3))
        self.assertEqual(out["details"],
                         ["小浣熊 8061923: ok +300", "小浣熊 8062795: skip"])
        # 进 Raccoon 的 JobResult 归一化后必须能被 _action_status 判成部分成功。
        scope2 = isolated(ROOT / "router.py", {"_raccoon_checkin_result", "_action_status"})
        status = scope2["_action_status"](scope2["_raccoon_checkin_result"](out))
        self.assertFalse(status["ok"])
        self.assertTrue(status["partial"])

    def test_run_checkin_command_failure_modes(self):
        """启动失败/无 RESULT_JSON/超时都要转成显式错误，不能静默当成功。"""
        import subprocess
        import sys
        scope = isolated(ROOT / "router.py",
                         {"_checkin_command", "_run_checkin_command"},
                         extra={"os": os, "subprocess": subprocess,
                                "CHECKIN_RESULT_PREFIX": constant(ROOT / "router.py",
                                                                  "CHECKIN_RESULT_PREFIX")})
        run = scope["_run_checkin_command"]
        self.assertIsNone(run({}, 5))
        bad = run({"checkin": {"command": [sys.executable, "-c", "print('no json here')"]}}, 30)
        self.assertFalse(bad["ok"])
        self.assertIn("RESULT_JSON", bad["error"])
        broken = run({"checkin": {"command": ["definitely-not-a-real-binary-xyz"]}}, 30)
        self.assertFalse(broken["ok"])
        self.assertIn("启动失败", broken["error"])
        slow = run({"checkin": {"command": [sys.executable, "-c",
                                            "import time; time.sleep(5)"]}}, 0.3)
        self.assertTrue(slow.get("unknown"))
        self.assertIn("未知", slow["error"])

    def test_raccoon_checkin_reports_missing_results(self):
        import urllib.error
        from unittest.mock import Mock

        handler = object.__new__(self.ns['Handler'])
        handler._send_json = Mock()
        self.ns.update(urllib=urllib,
                       CONFIG={'upstreams': [{'name': 'raccoon'}]},
                       CHECKIN_PATHS={'raccoon': ('/panel/api/checkin_all', 'bearer')},
                       _checkin_timeout=lambda name: 600)
        for upstream_result in ({}, {'ok': False, 'failed': 0}, None):
            with self.subTest(result=upstream_result):
                self.ns['engine_request'] = Mock(return_value=upstream_result)
                handler._api_checkin('raccoon')
                body = handler._send_json.call_args.args[1]
                self.assertFalse(body['ok'])
                self.assertTrue(body['error'])

    def test_raccoon_login_requires_state_and_link(self):
        import urllib.error
        from urllib.parse import urlsplit
        from unittest.mock import Mock

        handler = object.__new__(self.ns['Handler'])
        handler._raccoon_upstream = lambda: {'name': 'raccoon'}
        handler.path = '/api/raccoon/login/poll?state=flow'
        handler._send_json = Mock()
        handler._deny = Mock()
        self.ns.update(urllib=urllib, urlsplit=urlsplit)
        for upstream_result in (None, {'id': 'flow'}, {'id': '', 'url': 'https://example.invalid/login'}):
            with self.subTest(result=upstream_result):
                self.ns['engine_request'] = Mock(return_value=upstream_result)
                handler._api_raccoon_login_start()
                code, body = handler._send_json.call_args.args
                self.assertEqual(code, 502)
                self.assertFalse(body['ok'])
                self.assertTrue(body['error'])
        self.ns['engine_request'] = Mock(return_value={'id': 'flow', 'url': 'https://example.invalid/login'})
        handler._api_raccoon_login_start()
        self.assertEqual(handler._send_json.call_args.args,
                         (200, {'ok': True, 'state': 'flow', 'authUrl': 'https://example.invalid/login'}))
        for upstream_result in ({}, {'status': '等待浏览器授权'}, None):
            with self.subTest(poll_result=upstream_result):
                self.ns['engine_request'] = Mock(return_value=upstream_result)
                handler._api_raccoon_login_poll()
                code, body = handler._send_json.call_args.args
                self.assertEqual(code, 502)
                self.assertFalse(body['ok'])
                self.assertTrue(body['error'])
        pending = {'done': False, 'status': '等待浏览器授权'}
        self.ns['engine_request'] = Mock(return_value=pending)
        handler._api_raccoon_login_poll()
        self.assertEqual(handler._send_json.call_args.args, (200, {'ok': True, 'result': pending}))

    def test_workbuddy_usage_keeps_successful_realm_when_other_fails(self):
        from unittest.mock import Mock

        handler = object.__new__(self.ns['Handler'])
        handler.path = '/api/usage?limit=10'
        handler._send_json = Mock()
        account = {'uid': 'u1', 'nickname': 'User'}
        row = {'at': 1000, 'model': 'm', 'account': 'u1', 'total_tokens': 5,
               'prompt_tokens': 3, 'completion_tokens': 2, 'status_code': 200}

        def fake(up, method, path, body=None, auth=None, timeout=None):
            if path == '/accounts?realm=all':
                return {'accounts': [account]}
            if 'realm=cn' in path:
                return {'rows': [row]}
            if 'realm=intl' in path:
                raise TimeoutError('intl unavailable')
            raise AssertionError(path)

        self.ns.update(active_upstreams=lambda: [{'name': 'workbuddy'}],
                       engine_request=fake, _num=lambda n: float(n or 0), time=time)
        handler._api_usage()
        code, payload = handler._send_json.call_args.args
        self.assertEqual(code, 200)
        self.assertEqual(len(payload['rows']), 1)
        self.assertEqual(payload['rows'][0]['account'], 'User')
        self.assertIn('intl', payload['errors']['workbuddy'])
        # intl 失败时 coverage 仍要带每个源的真实行数，不能整平台消失
        self.assertIn('cn', payload['coverage']['workbuddy'])
        self.assertIn('intl', payload['coverage']['workbuddy'])
        self.assertFalse(payload['truncated'])

    def test_trae_spend_rate_uses_consumed_counter_delta(self):
        """Trae 的 Σ实扣来自累计计数器增量，不是余额差。

        实测：引擎对每个请求都写 credit_reported=false，逐请求实扣拿不到；
        但 entitlement.usage_summary.consumed_amount 单调递增（单次请求后
        369.86 → 371.25），是平台结算的真实扣费。取增量 ÷ 同期 token 就是
        WorkBuddy 同口径的 Σ实扣 ÷ Σtoken。
        """
        now = time.time()
        history = [{'ts': now - 300, 'account': '4052', 'balance': 100.0},
                   {'ts': now - 200, 'account': '4052', 'balance': 120.0},
                   {'ts': now - 100, 'account': '4052', 'balance': 150.0},
                   {'ts': now, 'account': '4052', 'balance': 200.0}]
        rows = [{'at': now - 250, 'account': '1414412225494052', 'total_tokens': 100_000},
                {'at': now - 150, 'account': '1414412225494052', 'total_tokens': 100_000},
                {'at': now - 50, 'account': '1414412225494052', 'total_tokens': 100_000}]
        rate, accounts, tokens, hours = self.ns['_trae_spend_rate'](rows, history)
        self.assertEqual(accounts, 1)
        self.assertEqual(tokens, 300_000)
        # 三段增量 20+30+50 = 100 点，摊到 30 万 token
        self.assertAlmostEqual(rate, 100 / 300_000 * 1_000_000, places=6)

    def test_trae_spend_rate_ignores_flat_counter(self):
        """计数器没动说明区间内没有结算，不能当成零成本样本。"""
        now = time.time()
        history = [{'ts': now - 300, 'account': '4052', 'balance': 100.0},
                   {'ts': now - 200, 'account': '4052', 'balance': 100.0},
                   {'ts': now - 100, 'account': '4052', 'balance': 100.0},
                   {'ts': now, 'account': '4052', 'balance': 100.0}]
        rows = [{'at': now - 250, 'account': '1414412225494052', 'total_tokens': 900_000}]
        rate, accounts, tokens, hours = self.ns['_trae_spend_rate'](rows, history)
        self.assertIsNone(rate)
        self.assertEqual(accounts, 0)

    def test_trae_spend_rate_requires_minimum_sample(self):
        """不足 10 万 token 保持待测：单区间样本太薄，单价没有统计意义。"""
        now = time.time()
        history = [{'ts': now - 200, 'account': '4052', 'balance': 100.0},
                   {'ts': now - 100, 'account': '4052', 'balance': 130.0},
                   {'ts': now, 'account': '4052', 'balance': 170.0}]
        rows = [{'at': now - 150, 'account': '1414412225494052', 'total_tokens': 1_000},
                {'at': now - 50, 'account': '1414412225494052', 'total_tokens': 1_000}]
        rate, accounts, tokens, hours = self.ns['_trae_spend_rate'](rows, history)
        self.assertIsNone(rate)
        self.assertEqual(tokens, 2_000)

    def test_trae_consumed_amount_reads_entitlement(self):
        read = self.ns['_trae_consumed_amount']
        raw = {'entitlement': {'ent_usage': {'usage_summary': {'consumed_amount': 371.25}}}}
        self.assertEqual(read(raw), 371.25)
        self.assertIsNone(read({}))                       # 缺失不是 0
        self.assertIsNone(read({'entitlement': {'ent_usage': {}}}))
        self.assertIsNone(read({'entitlement': None}))

    def test_trae_consumption_rate_lookup(self):
        lookup = self.ns['_trae_consumption_rate']
        catalog = [
            {'platform': 'trae', 'public': 'DeepSeek-V4.1-Flash',
             'upstream': 'deepseek-v4.1-flash',
             'row': {'consumption_rate': 0.06}},
            {'platform': 'trae', 'public': 'Kimi-K3', 'upstream': 'kimi-k3',
             'row': {'consumption_rate': 1.83}},
            {'platform': 'trae', 'public': 'NoRate', 'upstream': 'no-rate', 'row': {}},
            {'platform': 'trae', 'public': 'Bool', 'upstream': 'bool-rate',
             'row': {'consumption_rate': True}},
            {'platform': 'workbuddy', 'public': 'Other', 'upstream': 'other',
             'row': {'consumption_rate': 9.9}},
        ]
        self.assertEqual(lookup(catalog, 'deepseek-v4.1-flash'), 0.06)
        self.assertEqual(lookup(catalog, 'DeepSeek-V4.1-Flash'), 0.06)
        self.assertEqual(lookup(catalog, 'kimi-k3'), 1.83)
        self.assertIsNone(lookup(catalog, 'no-rate'))
        self.assertIsNone(lookup(catalog, 'bool-rate'))
        self.assertIsNone(lookup(catalog, 'other'))
        self.assertIsNone(lookup(catalog, 'missing'))

    def test_trae_estimate_keeps_model_rates_unknown(self):
        """Trae 官方消费倍率只用于展示；没有逐请求实扣就保持待测。"""
        scope = isolated(ROOT / 'router.py', {'estimate_snapshot', '_estimate_model_entry',
                                              '_official_vs_ours', '_split_free_rows',
                                              '_purchase_economics',
                                              '_trae_consumption_rate',
                                              '_trae_spend_rate',
                                              '_wallet_rate', '_credit_rate',
                                              '_estimate_public_model', '_estimate_at',
                                              '_num', '_known_num'},
                         {'time': time, 'json': json,
                          'ESTIMATE_TTL': 120.0,
                          '_estimate_lock': threading.Lock(),
                          '_estimate_cache': {'ts': 0.0, 'data': None},
                          'CONFIG': {'hidden_models': []},
                          'ESTIMATE_EXCLUDED': constant(ROOT / "router.py", "ESTIMATE_EXCLUDED"),
                          'active_upstreams': lambda: [{'name': 'trae'}],
                          'public_catalog': lambda: [
                              {'platform': 'trae', 'public': 'Flash',
                               'upstream': 'flash', 'row': {'consumption_rate': 0.06}},
                              {'platform': 'trae', 'public': 'Kimi',
                               'upstream': 'kimi', 'row': {'consumption_rate': 1.83}}],
                          'platform_status': lambda _: {'health': True, 'accounts': [
                              {'enabled': True, 'remain': 1000.0, 'realm': 'cn'}]},
                          '_estimate_rows': lambda _: [
                              {'model': 'flash', 'total_tokens': 100_000,
                               'account': 'a', 'at': 100.0, 'credit': None},
                              {'model': 'kimi', 'total_tokens': 100_000,
                               'account': 'a', 'at': 200.0, 'credit': None}],
                          '_read_wallet_history': lambda path=None, metric='balance': [
                              {'ts': 100.0, 'account': 'a', 'balance': 1000.0},
                              {'ts': 200.0, 'account': 'a', 'balance': 1010.0}],
                          '_model_hidden': lambda *a: False,
                          'TRAE_SPEND_HISTORY': '',
                          'QWEN_WALLET_HISTORY': '',
                          'PLATFORM_BALANCE_UNIT': constant(ROOT / 'router.py',
                                                            'PLATFORM_BALANCE_UNIT'),
                          '_wb_usable_realms': lambda *a: []})
        data = scope['estimate_snapshot'](True)
        platform = data['platforms'][0]
        # 实扣取自累计计数器增量（1000→1010），不是余额差。区间是开区间
        # (prev.ts, cur.ts]，所以 at=100.0 那条不计入，只剩 at=200.0 的 10 万 token。
        self.assertEqual(platform['rate_source'], 'measured_credits')
        self.assertAlmostEqual(platform['rate_per_mtok'], 10 / 100_000 * 1_000_000, places=4)
        models = {m['model']: m for m in platform['models']}
        flash, kimi = models['Flash'], models['Kimi']
        for model in (flash, kimi):
            self.assertIsNone(model['rate_per_mtok'])
            self.assertEqual(model['rate_source'], 'unknown')
            self.assertIsNone(model['est_tokens'])
            self.assertIn('样本不足', model['note'])

    def test_trae_dominant_model_uses_measured_platform_rate(self):
        """单一模型占绝对多数 token 时，用实测平台均价代表它，不造伪模型。"""
        scope=isolated(ROOT/'router.py',
                       {'_estimate_model_entry','_credit_rate','_split_free_rows',
                        '_estimate_at'},
                       {'_num':self.ns['_num'],'_known_num':self.ns['_known_num'],
                        '_split_free_rows':self.ns['_split_free_rows'],
                        '_credit_rate':self.ns['_credit_rate'],
                        '_estimate_at':self.ns['_estimate_at']})
        entry=scope['_estimate_model_entry'](
            'trae','DeepSeek-V4.1-Flash','DeepSeek-V4.1-Flash',[],100,'仅国内',
            dominant={'model':'DeepSeek-V4.1-Flash','share':0.996,'rate':7.5,
                      'samples':2,'sample_tokens':200000,'sample_hours':3.0})
        self.assertEqual(entry['rate_per_mtok'],7.5)
        self.assertEqual(entry['rate_source'],'measured_dominant')
        self.assertEqual(entry['sample_tokens'],200000)
        self.assertIn('99.60%',entry['note'])
        self.assertIn('未按官方倍率拆分',entry['note'])

    def test_trae_multiplier(self):
        self.assertEqual(self.ns['_row_multiplier']('trae', {'consumption_rate': 0.78}),
                         {'factor': 0.78})
        self.assertEqual(self.ns['_row_multiplier']('trae', {'consumption_rate': 0}),
                         {'factor': 0.0})
        self.assertIsNone(self.ns['_row_multiplier']('trae', {}))
        self.assertIsNone(self.ns['_row_multiplier']('trae', {'consumption_rate': 'bad'}))

    def test_trae_account_normalization(self):
        norm = self.ns['normalize_trae']
        cn = norm({'uid': '…1234', 'uidHash': 'hash', 'realm': 'cn',
                   'realmName': '国内版', 'enabled': True, 'status': 'ready',
                   'inflight': 3,
                   'credits': {'remain': 120.5, 'limit': 200, 'plan': 'Pro',
                               'checked_in': False},
                   'account': {'username': 'u***@example.com'}})
        self.assertEqual(cn['name'], 'u***@example.com')
        self.assertEqual(cn['uid'], 'hash')
        self.assertEqual((cn['remain'], cn['size'], cn['realm']),
                         (120.5, 200, 'cn'))
        self.assertEqual(cn['inflight'], 3)
        self.assertTrue(cn['can_checkin'])
        self.assertFalse(cn['checked_in'])
        checked = norm({'realm': 'cn', 'enabled': True, 'status': 'ready',
                        'credits': {'remain': 0, 'limit': 0, 'checked_in': True}})
        self.assertTrue(checked['checked_in'])
        self.assertFalse(checked['can_checkin'])
        # 国际版没有签到接口：checked_in 必须是 None，才不会进「今日签到」分母
        intl = norm({'realm': 'intl', 'enabled': True, 'status': 'cooldown',
                     'credits': {'remain': 10, 'limit': 10, 'checked_in': False}})
        self.assertIsNone(intl['checked_in'])
        self.assertFalse(intl['can_checkin'])
        disabled = norm({'realm': 'cn', 'enabled': False, 'status': 'disabled',
                         'credits': {}})
        self.assertFalse(disabled['enabled'])
        self.assertIsNone(disabled['remain'])

    def test_trae_stale_rate_limit_is_a_note_not_an_account_issue(self):
        """4011 只冷却 60 秒；引擎已 ready 且无冷却时，旧 lastError 不能算账号异常。"""
        norm = self.ns['normalize_trae']
        stale = norm({'realm': 'cn', 'enabled': True, 'status': 'ready',
                      'credits': {'remain': 10, 'limit': 100},
                      'lastError': 'Trae 4011: rate limited'})
        self.assertIsNone(stale['last_error'])
        self.assertEqual(stale['last_note'], 'Trae 4011: rate limited')
        hot = norm({'realm': 'cn', 'enabled': True, 'status': 'ready',
                    'cooldownFor': 60,
                    'credits': {'remain': 10, 'limit': 100},
                    'lastError': 'Trae 4011: rate limited'})
        self.assertEqual(hot['last_error'], 'Trae 4011: rate limited')

    def test_daily_chat_network_failure_is_flaky_not_account_issue(self):
        """每日对话的 SSL 握手超时是网络问题，不能写成 daily_chat_error。"""
        note = self.ns['note_daily_chat_failure']
        row = {}
        note(row, '每日活跃对话未完成（网页通道失败：TimeoutError: _ssl.c:993: '
                  'The handshake operation timed out（已重试 1 次））', 123)
        self.assertNotIn('daily_chat_error', row)
        self.assertIn('每日活跃对话未完成', row['transient_error'])
        self.assertNotIn('每日活跃对话：每日活跃对话', row['transient_error'])
        business = {}
        note(business, '每日活跃对话未完成（余额不足）', 456)
        self.assertEqual(business['daily_chat_error'], '每日活跃对话未完成（余额不足）')
        self.assertEqual(business['daily_chat_error_at'], 456)

    def test_trae_wiring(self):
        paths = constant(ROOT / 'router.py', 'CHECKIN_PATHS')
        self.assertEqual(paths['trae'], ('/accounts/checkin', 'panel'))
        handler = self.ns['Handler']
        self.assertEqual(handler.LOGIN_START['trae'], {})
        self.assertIn('trae', handler.ENGINE_WHITELIST)
        self.assertIn('accounts/refresh', handler.ENGINE_WHITELIST['trae'])
        self.assertIn('tasks/travel', handler.ENGINE_WHITELIST['trae'])

    def test_raccoon_billing_rows_are_read_only_and_account_scoped(self):
        calls = []
        now = time.time()

        def fake(up, method, path, body=None, auth=None, timeout=None):
            calls.append((method, path, auth))
            if path.endswith("/overview"):
                return {"accounts": [{"uid": "acct-a"}, {"uid": "acct-b"}]}
            if "acct-a" in path:
                return {"bills": [{"bill_id": "bill-a", "biz_id": "biz-a",
                                   "event_name": "任务消耗 · gw-marker",
                                   "points": -2, "created_at": "2026-11-19T01:00:00Z"},
                                  {"bill_id": "grant-a", "points": 10}]}
            return {"bills": [{"bill_id": "bill-b", "event_name": "对话消耗",
                                "points": -3, "created_at": "2026-11-19T01:01:00Z"}]}

        scope = isolated(ROOT / "router.py", {"_raccoon_billing_rows"}, {
            "engine_request": fake, "_raccoon_billing_lock": threading.Lock(),
            "_raccoon_billing_cache": {"ts": 0.0, "rows": []},
            "RACCOON_BILLING_TTL": 300,
            "RACCOON_BILLING_LINKS": str(ROOT / "raccoon_billing_links-test.jsonl"),
            "quote": quote, "time": time,
            "_known_num": self.ns["_known_num"], "_iso_epoch": self.ns["_iso_epoch"]})
        rows = scope["_raccoon_billing_rows"]({"name": "raccoon"})
        self.assertEqual([(r["account"], r["bill_id"], r["points"]) for r in rows],
                         [("acct-b", "bill-b", -3), ("acct-a", "bill-a", -2)])
        self.assertTrue(all(method == "GET" and auth == "bearer" for method, _, auth in calls))
        self.assertEqual(sum(path.endswith("/overview") for _, path, _ in calls), 1)
        self.assertEqual(len(calls), 3)

    def test_raccoon_billing_matches_only_unique_id_marker_account_and_time(self):
        scope = isolated(ROOT / "router.py", {"_attach_raccoon_bills", "_estimate_at"}, {
            "_num": self.ns["_num"], "_known_num": self.ns["_known_num"]})
        marker = "gw-0123456789abcdef0123456789abcdef"
        event = {"id": "req-1", "uid": "acct-a", "model": "sn-qwen4-max",
                 "created_at": 2000.0, "total_tokens": 250, "credit": None}
        bill = {"account": "acct-a", "bill_id": "bill-1", "event_name": f"任务消耗 · {marker}",
                "points": -2, "created_at": 2001.0}
        link = {"request_id": "req-1", "marker": marker,
                "model": "sn-qwen4-max", "at": 2000.0}
        attached = scope["_attach_raccoon_bills"]([dict(event)], [bill], [link])[0]
        self.assertEqual(attached["credit"], 2)
        self.assertEqual(attached["credit_source"], "matched_bill")
        for bad_event, bad_bills, bad_links in (
                ([dict(event)], [bill, {**bill, "bill_id": "bill-2"}], [link]),
                ([dict(event)], [bill], [link, {**link, "request_id": "req-2"}]),
                ([{**event, "uid": "other"}], [bill], [link]),
                ([{**event, "uid": ""}], [bill], [link]),
                ([{**event, "created_at": 5000.0}], [bill], [link]),
                ([{**event, "id": "legacy"}], [bill], [link]),
                ([{**event, "total_tokens": 0}], [bill], [link])):
            self.assertIsNone(scope["_attach_raccoon_bills"](
                bad_event, bad_bills, bad_links)[0].get("credit"))

    def test_raccoon_aggregate_rate_uses_spent_and_usage_when_request_log_empty(self):
        fixed_now = time.mktime(time.strptime("2026-12-07 15:00:00", "%Y-%m-%d %H:%M:%S"))
        scope = isolated(ROOT / "router.py", {"_raccoon_aggregate_rate"}, {
            "_raccoon_points_audit": lambda up: {
                "acct-a": {"spent_7d": 629},
                "acct-b": {"spent_7d": 633},
            },
            "_raccoon_usage_snapshot": lambda up: {"days": [
                {"date": "2026-11-01", "total_tokens": 99999999},  # 窗口外，不能计入
                {"date": "2026-12-01", "total_tokens": 27258786},
                {"date": "2026-12-02", "total_tokens": 40487210},
                {"date": "2026-12-03", "total_tokens": 54232},
                {"date": "2026-12-04", "total_tokens": 8590065},
            ]},
            "_known_num": self.ns["_known_num"], "_iso_epoch": self.ns["_iso_epoch"],
        })
        result = scope["_raccoon_aggregate_rate"]({"name": "raccoon"}, fixed_now)
        self.assertAlmostEqual(result["rate"], 1262 / 76390293 * 1000000, places=4)
        self.assertEqual(result["spent"], 1262)
        self.assertEqual(result["tokens"], 76390293)
        self.assertEqual(result["days"], 4)
        # 任一侧没有数据都返回 None，不能拿 0 冒充「零消耗」。
        empty = isolated(ROOT / "router.py", {"_raccoon_aggregate_rate"}, {
            "_raccoon_points_audit": lambda up: {},
            "_raccoon_usage_snapshot": lambda up: {"days": []},
            "_known_num": self.ns["_known_num"], "_iso_epoch": self.ns["_iso_epoch"],
        })
        self.assertIsNone(empty["_raccoon_aggregate_rate"]({"name": "raccoon"}, fixed_now))

    def test_raccoon_request_link_uses_random_marker_without_prompt(self):
        scope = isolated(ROOT / "router.py", {"_raccoon_bill_link_for_request"}, {
            "secrets": secrets, "time": time})
        first = scope["_raccoon_bill_link_for_request"]("sn-qwen4-max", 1)
        second = scope["_raccoon_bill_link_for_request"]("sn-qwen4-max", 1)
        self.assertNotEqual(first["marker"], second["marker"])
        self.assertEqual(len(first["request_id"]), 32)
        self.assertTrue(first["marker"].startswith("gw-"))
        self.assertNotIn("prompt", first)

    def test_raccoon_and_wb_use_identical_measured_estimates(self):
        now=time.time()
        rows=[
            {'created_at':now-30,'model':'ds','total_tokens':100_000,
             'credit':1,'credit_source':'matched_bill'},
            {'created_at':now-20,'model':'ds','total_tokens':200_000,
             'credit':3,'credit_source':'matched_bill'},
            # A large request stays in the same token-weighted sample set.
            {'created_at':now-10,'model':'ds','total_tokens':700_000,
             'credit':6,'credit_source':'matched_bill'},
            {'created_at':now-5,'model':'qwen','total_tokens':1_000_000,'credit':None},
        ]
        estimates=[]
        for platform in ('workbuddy','raccoon'):
            catalog=[{'platform':platform,'public':model,'upstream':model,'row':{}}
                     for model in ('ds','qwen')]
            item=self.estimate([{'enabled':True,'remain':100,'realm':'cn'}],rows,
                               platform=platform,catalog=catalog)
            models={m['model']:m for m in item['models']}
            ds=models['ds']
            # Ten credits buy one million sampled tokens: 100 credits buy ten million.
            self.assertEqual(ds['rate_per_mtok'],10.0)
            self.assertEqual(ds['est_tokens'],10_000_000)
            self.assertEqual(ds['samples'],3)
            self.assertEqual(ds['sample_tokens'],1_000_000)
            self.assertEqual(ds['rate_source'],'measured')
            self.assertIsNone(models['qwen']['rate_per_mtok'])
            self.assertIsNone(models['qwen']['est_tokens'])
            estimates.append(tuple(ds[k] for k in (
                'rate_per_mtok','est_tokens','samples','sample_tokens','rate_source')))
        self.assertEqual(estimates[0],estimates[1])

    def test_raccoon_measured_rate_uses_only_unique_matched_bills(self):
        """小浣熊按 WB 的 Σ实扣/Σtoken 汇总，只计入明确关联到账单的请求。"""
        now=time.time()
        rows=[
            {'created_at':now-30,'model':'sn-deepseek-v4-1-flash-1017',
             'total_tokens':1000,'credit':2,'credit_source':'matched_bill'},
            {'created_at':now-20,'model':'sn-deepseek-v4-1-flash-1017',
             'total_tokens':1000,'credit':1,'credit_source':'matched_bill'},
            {'created_at':now-10,'model':'sn-deepseek-v4-1-flash-1017',
             'total_tokens':1000,'credit':1,'credit_source':'matched_bill'},
            # Numeric credit without the strict request↔bill marker link is untrusted.
            {'created_at':now-5,'model':'sn-deepseek-v4-1-flash-1017',
             'total_tokens':10_000,'credit':100,'credit_source':None},
        ]
        catalog=[{'platform':'raccoon','public':'sn-deepseek-v4-1-flash-1017',
                  'upstream':'sn-deepseek-v4-1-flash-1017','row':{}}]
        platform=self.estimate([{'enabled':True,'remain':18_420}],rows,
                               platform='raccoon',catalog=catalog)
        model=platform['models'][0]
        expected=4/3000*1_000_000
        self.assertEqual(platform['rate_per_mtok'],round(expected,4))
        self.assertEqual(platform['samples'],3)
        self.assertEqual(platform['sample_tokens'],3000)
        self.assertEqual(model['rate_per_mtok'],round(expected,4))
        self.assertEqual(model['samples'],3)
        self.assertEqual(model['sample_tokens'],3000)
        self.assertEqual(model['rate_source'],'measured')

    def test_raccoon_models_without_bills_stay_unknown(self):
        """官方 credits 倍率只用于展示，不参与模型单价推算。"""
        now=time.time()
        rows=[
            {'created_at':now-30,'model':'sn-qwen4-max',
             'total_tokens':1000,'credit':2,'credit_source':'matched_bill'},
            {'created_at':now-20,'model':'sn-qwen4-max',
             'total_tokens':1000,'credit':1,'credit_source':'matched_bill'},
            {'created_at':now-10,'model':'sn-qwen4-max',
             'total_tokens':1000,'credit':1,'credit_source':'matched_bill'},
        ]
        catalog=[
            {'platform':'raccoon','public':'sn-qwen4-max',
             'upstream':'sn-qwen4-max','row':{'credits':'x0.75'}},
            {'platform':'raccoon','public':'sn-deepseek-v4-1-flash-1017',
             'upstream':'sn-deepseek-v4-1-flash-1017','row':{'credits':'x0.25'}},
            {'platform':'raccoon','public':'sn-kimi-k3-1-pro',
             'upstream':'sn-kimi-k3-1-pro','row':{'credits':'x1'}},
        ]
        platform=self.estimate([{'enabled':True,'remain':18_420,'realm':'cn'}],
                               rows,platform='raccoon',catalog=catalog)
        by={m['model']:m for m in platform['models']}
        measured=4/3000*1_000_000
        self.assertEqual(platform['rate_per_mtok'],round(measured,4))
        self.assertEqual(platform['samples'],3)
        self.assertEqual(by['sn-qwen4-max']['rate_source'],'measured')
        self.assertEqual(by['sn-qwen4-max']['rate_per_mtok'],round(measured,4))
        for model in ('sn-deepseek-v4-1-flash-1017','sn-kimi-k3-1-pro'):
            self.assertIsNone(by[model]['rate_per_mtok'])
            self.assertEqual(by[model]['rate_source'],'unknown')
            self.assertIsNone(by[model]['est_tokens'])
            self.assertIn('样本不足',by[model]['note'])

    def test_raccoon_aggregate_rate_uses_spent_and_recent_tokens(self):
        now=time.time()
        day1=time.strftime('%Y-%m-%d',time.localtime(now-86400))
        day2=time.strftime('%Y-%m-%d',time.localtime(now-2*86400))
        old=time.strftime('%Y-%m-%d',time.localtime(now-8*86400))
        scope=isolated(ROOT/'router.py',{'_raccoon_aggregate_rate'},
            {'time':time,'_known_num':self.ns['_known_num'],
             '_iso_epoch':self.ns['_iso_epoch'],
             '_raccoon_points_audit':lambda up:{
                 'acct-a':{'spent_7d':100.0},'acct-b':{'spent_7d':100.0}},
             '_raccoon_usage_snapshot':lambda up:{'days':[
                 {'date':day1,'total_tokens':1_000_000},
                 {'date':day2,'total_tokens':1_000_000},
                 {'date':old,'total_tokens':9_000_000}]}})
        result=scope['_raccoon_aggregate_rate']({'name':'raccoon'},now=now)
        self.assertEqual(result['spent'],200.0)
        self.assertEqual(result['tokens'],2_000_000)
        self.assertEqual(result['days'],2)
        self.assertEqual(result['rate'],100.0)
        scope['_raccoon_points_audit']=lambda up:{'acct-a':{'spent_7d':0}}
        self.assertIsNone(scope['_raccoon_aggregate_rate']({'name':'raccoon'},now=now))

    def test_raccoon_response_id_requires_success(self):
        scope = isolated(ROOT / "router.py", {"_raccoon_response_id"}, {"json": json})
        self.assertEqual(scope["_raccoon_response_id"](500, {}, b'{"id":"req"}'), "")
        self.assertEqual(scope["_raccoon_response_id"](
            200, {"x-request-id": "req-header"}, b'{"id":"req-body"}'), "req-header")
        self.assertEqual(scope["_raccoon_response_id"](200, {}, b'{"id":"req-body"}'), "req-body")

    def test_trae_usage_missing_credit_is_unknown_not_free(self):
        norm = self.ns["Handler"]._norm_usage_row
        missing = norm(None, "trae", {"usage_missing": True, "credit": 0,
                                         "credit_reported": False, "total_tokens": 1000, "model": "m"})
        old = norm(None, "trae", {"usage_missing": False, "credit": 0,
                                     "total_tokens": 1000, "model": "m"})
        known_zero = norm(None, "trae", {"usage_missing": False, "credit": 0,
                                           "credit_reported": True, "total_tokens": 1000, "model": "m"})
        priced = norm(None, "trae", {"usage_missing": False, "credit": 2,
                                      "credit_reported": True, "total_tokens": 1000, "model": "m"})
        self.assertIsNone(missing["credit"])
        self.assertIsNone(old["credit"])
        self.assertEqual(known_zero["credit"], 0)
        self.assertEqual(priced["credit"], 2)
        rate, samples, tokens = self.ns["_credit_rate"]([missing, old, known_zero, priced])
        self.assertIsNone(rate)
        self.assertEqual((samples, tokens), (2, 2000))

    def test_estimate_filters_trae_usage_missing_rows(self):
        self.ns.update(_estimate_lock=threading.Lock(), _estimate_cache={"data": None}, ESTIMATE_TTL=120,
            CONFIG={"upstreams": [{"name": "trae"}]},
            public_catalog=lambda: [{"platform":"trae","public":"m","upstream":"m","row":{}}],
            platform_status=lambda _: {"health":True,"accounts":[{"enabled":True,"remain":100}]},
            _estimate_rows=lambda _: [
                {"created_at":time.time(),"model":"m","total_tokens":1000,"credit":0,
                 "usage_missing":True,"credit_reported":False},
                {"created_at":time.time(),"model":"m","total_tokens":1000,"credit":2,
                 "usage_missing":False,"credit_reported":False},
                *[{"created_at":time.time(),"model":"m","total_tokens":1000,"credit":1,
                   "usage_missing":False,"credit_reported":True} for _ in range(3)]],
            _estimate_at=lambda r:r["created_at"], _model_hidden=lambda *_:False,
            _read_wallet_history=lambda *a, **k:[])
        model=self.ns["estimate_snapshot"](True)["platforms"][0]["models"][0]
        self.assertEqual(model["rate_per_mtok"],1000.0)
        self.assertEqual(model["samples"],3)
        self.assertEqual(model["sample_tokens"],3000)
        self.assertEqual(model["rate_source"],"measured")

    def test_raccoon_estimate_rows_join_only_unique_new_bill_link(self):
        calls=[]
        def fake(up, method, path, body=None, auth=None, timeout=None):
            calls.append(path)
            if path.endswith("/requests?limit=1000"):
                return {"events":[
                    {"id":"req-1","uid":"acct-a","status":200,"time":"2026-11-19T01:00:00Z",
                     "model":"sn-qwen4-max","total_tokens":1000},
                    {"uid":"legacy","status":200,"time":"2026-11-19T01:01:00Z",
                     "model":"sn-qwen4-max","total_tokens":1000}]}
            if path.endswith("/overview"):
                return {"accounts":[{"uid":"acct-a"}]}
            if path.endswith("/bills?limit=200"):
                return {"bills":[{"bill_id":"b1","points":-2,
                                   "event_name":"任务消耗 · gw-0123456789abcdef0123456789abcdef",
                                   "created_at":"2026-11-19T01:00:01Z"}]}
            raise AssertionError(path)
        scope = isolated(ROOT / "router.py", {"_estimate_rows", "_raccoon_billing_rows", "_read_raccoon_billing_links", "_attach_raccoon_bills", "_iso_epoch", "_estimate_at"}, {
            "datetime": datetime, "engine_request": fake, "time":time, "json":json,
            "RACCOON_BILLING_LINKS": str(ROOT / "raccoon_billing_links-test.jsonl"),
            "quote": quote, "_num": self.ns["_num"], "_known_num": self.ns["_known_num"],
            "_estimate_at": self.ns["_estimate_at"], "RACCOON_BILLING_TTL":300,
            "_raccoon_billing_lock":threading.Lock(), "_raccoon_billing_cache":{"ts":0,"rows":[]},
            "_read_raccoon_billing_links":lambda:[]})
        scope["_read_raccoon_billing_links"] = lambda: [{
            "request_id": "req-1", "marker": "gw-0123456789abcdef0123456789abcdef",
            "model": "sn-qwen4-max", "at": self.ns["_iso_epoch"]("2026-11-19T01:00:00Z")
        }]
        rows=scope["_estimate_rows"]({"name":"raccoon"})
        self.assertEqual(rows[0]["credit"],2)
        self.assertEqual(rows[0]["credit_source"],"matched_bill")
        self.assertIsNone(rows[1]["credit"])
        self.assertTrue(all(path.endswith("/requests?limit=1000") or path.endswith("/overview")
                            or path.endswith("/bills?limit=200") for path in calls))


    def test_raccoon_estimate_rows_keep_credit_unknown(self):
        scope = isolated(ROOT / 'router.py', {'_estimate_rows', '_iso_epoch'},
            {'datetime': datetime, '_raccoon_billing_rows': lambda *_: [],
             '_attach_raccoon_bills': self.ns['_attach_raccoon_bills'],
             '_read_raccoon_billing_links': lambda: [],
             '_estimate_at': lambda row: self.ns['_iso_epoch'](row.get('time')),
             '_num': self.ns['_num'], '_known_num': self.ns['_known_num'],
             'engine_request': lambda up, method, path, body=None, auth=None, timeout=None: {
                 'events': [
                     {'time': '2026-11-18T22:00:00+08:00', 'status': 200,
                      'model': 'raccoon-chat-ml-5-5', 'total_tokens': 100,
                      'prompt_tokens': 80, 'completion_tokens': 20},
                     {'time': '2026-11-18T22:01:00+08:00', 'status': 502,
                      'model': 'raccoon-chat-ml-5-5', 'total_tokens': 10},
                 ]}})
        rows = scope['_estimate_rows']({'name': 'raccoon'})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['model'], 'raccoon-chat-ml-5-5')
        self.assertEqual(rows[0]['total_tokens'], 100)
        self.assertIsNone(rows[0]['credit'])
        self.assertIsNone(rows[0]['cached_tokens'])
        self.assertGreater(rows[0]['created_at'], 0)

    def test_raccoon_archive_dir_derives_from_engine_config(self):
        tmp = Path(tempfile.mkdtemp())
        try:
            cfg = tmp / "config.json"
            cfg.write_text(json.dumps({"state_file": "./data/state.json"}),
                           encoding="utf-8")
            up = {"launch": {"command": ["xhx2api.exe", "-config", str(cfg)],
                             "cwd": str(tmp)}}
            # 推导目录得真实存在才走推导分支；不存在时才会回落到 media 一侧。
            (tmp / "data" / "requests").mkdir(parents=True)
            scope = isolated(ROOT / "router.py",
                             {"_raccoon_archive_dir", "_raccoon_media_archive_dir"},
                             {"os": os, "json": json})
            self.assertEqual(scope["_raccoon_archive_dir"](up),
                             str(tmp / "data" / "requests"))
            explicit = str(tmp / "custom-requests")
            self.assertEqual(
                scope["_raccoon_archive_dir"]({"request_archive": explicit}),
                explicit)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_raccoon_archive_dir_falls_back_to_media_side(self):
        """双引擎：base_url 是 FRA、归档在 xhx2api 侧时不能推出空目录。

        launch.command 是 .bat 字符串（清单式 -config 推导不出来），cwd 指向
        FRA 目录，于是推导出的 .../free-riding-agent/data/requests 不存在。
        必须回落到 media 一侧，否则单价样本全被清零、行情器显示「样本不足」。
        """
        tmp = Path(tempfile.mkdtemp())
        try:
            fra_cwd = tmp / "fra"
            media_cwd = tmp / "xhx2api"
            fra_cwd.mkdir()
            (media_cwd / "data" / "requests").mkdir(parents=True)
            scope = isolated(ROOT / "router.py",
                             {"_raccoon_archive_dir", "_raccoon_media_archive_dir"},
                             {"os": os, "json": json})
            up = {"launch": {"command": str(fra_cwd / "run.bat"), "cwd": str(fra_cwd)},
                  "media_cwd": str(media_cwd)}
            self.assertEqual(scope["_raccoon_archive_dir"](up),
                             str(media_cwd / "data" / "requests"))
            # 显式 media_request_archive 优先于推导
            self.assertEqual(
                scope["_raccoon_archive_dir"](dict(up, media_request_archive=str(tmp / "x"))),
                str(tmp / "x") if (tmp / "x").is_dir() else str(media_cwd / "data" / "requests"))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_raccoon_snapshot_rates_from_daily_credit_and_logs(self):
        """FRA 双引擎下 matched_bill 永远为空，单价改由「限时积分已用」得到。

        口径：限时池按日重置，`used` 就是当天真实扣费（余额差会被签到污染，
        不能用）。分母只统计当天只跑一个模型的账号；多模型账号无法拆分。
        """
        import datetime as _dt
        tmp = Path(tempfile.mkdtemp())
        try:
            data = tmp / "data"
            data.mkdir()
            logs = []
            for ts, acc, model, prompt, cached in (
                    # 单模型账号：未缓存 600k + 缓存 400k = 1M token
                    ("2026-12-08T02:00:00.000Z", "acc-spent", "sn-qwen4-max",
                     600000, 0),
                    ("2026-12-08T03:00:00.000Z", "acc-spent", "sn-qwen4-max",
                     400000, 400000),
                    # 多模型账号：两个模型各占一半，必须排除
                    ("2026-12-08T02:00:00.000Z", "acc-mixed", "sn-qwen4-max",
                     500000, 0),
                    ("2026-12-08T03:00:00.000Z", "acc-mixed", "sn-kimi-k3-1-pro",
                     500000, 0)):
                logs.append(json.dumps({
                    "ts": ts, "accountId": acc, "model": model, "status": 200,
                    "promptTokens": prompt, "completionTokens": 0,
                    "cachedTokens": cached}))
            (data / "request-log-2026-12-08.jsonl").write_text(
                "\n".join(logs) + "\n", encoding="utf-8")

            def fake_fetch(up, method, path, original, body, timeout):
                # 只有 acc-spent 当天用了限时积分（100 点）；acc-mixed 的积分
                # 无法在模型间拆分，代码应直接跳过它。
                return {"data": {"quotas": [
                    {"id": "acc-spent", "provider": "xiaohuanxiong",
                     "quotas": {"限时积分": {"used": 100, "total": 300,
                                             "remaining": 200}}},
                    {"id": "acc-mixed", "provider": "xiaohuanxiong",
                     "quotas": {"限时积分": {"used": 100, "total": 300,
                                             "remaining": 200}}},
                ]}}

            scope = isolated(
                ROOT / "router.py",
                {"_raccoon_snapshot_rates", "_raccoon_quota_pools",
                 "_raccoon_credit_daily_dir", "_raccoon_log_account_models",
                 "_msg_tokens", "_known_num", "_iso_epoch",
                 "_raccoon_two_price_fit"},
                {"os": os, "json": json, "log": lambda *a, **k: None,
                 "_fra_fetch": fake_fetch,
                 "RACCOON_FIT_MIN_ACCOUNTS": constant(
                     ROOT / "router.py", "RACCOON_FIT_MIN_ACCOUNTS"),
                 "RACCOON_FIT_MAX_REL_ERROR": constant(
                     ROOT / "router.py", "RACCOON_FIT_MAX_REL_ERROR"),
                 "RACCOON_FIT_MAX_BIAS": constant(
                     ROOT / "router.py", "RACCOON_FIT_MAX_BIAS")})
            rates = scope["_raccoon_snapshot_rates"]({"data_dir": str(data)})
            self.assertIn("sn-qwen4-max", rates)
            slot = rates["sn-qwen4-max"]
            # 100 点 ÷ 1,000,000 token = 100 分/Mtok
            self.assertAlmostEqual(slot["rate"], 100.0, places=6)
            self.assertEqual(slot["accounts"], 1)
            self.assertEqual(slot["tokens"], 1_000_000)
            self.assertAlmostEqual(slot["cache_share"], 0.4, places=6)
            self.assertEqual(slot["cached"], 400_000)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_raccoon_two_price_fit_separates_cache_price(self):
        """缓存与未缓存分开计价，且拟合质量差时必须作废。

        小浣熊的限时积分消耗对「未缓存 token」和「缓存 token」是两套价，
        实测约 15 倍差。只给综合单价会让余量预测随命中率摆动 3 倍。
        """
        scope = isolated(
            ROOT / "router.py", {"_raccoon_two_price_fit"},
            {"RACCOON_FIT_MIN_ACCOUNTS": constant(
                ROOT / "router.py", "RACCOON_FIT_MIN_ACCOUNTS"),
             "RACCOON_FIT_MAX_REL_ERROR": constant(
                ROOT / "router.py", "RACCOON_FIT_MAX_REL_ERROR"),
             "RACCOON_FIT_MAX_BIAS": constant(
                ROOT / "router.py", "RACCOON_FIT_MAX_BIAS")})
        fit = scope["_raccoon_two_price_fit"]
        # 构造真实比例：未缓存 58 分/Mtok、缓存 7.3 分/Mtok（本机实测值）
        miss_rate, cached_rate = 58e-6, 7.3e-6
        points = []
        for miss, cached in ((400_000, 1_740_000), (2_500_000, 4_510_000),
                             (900_000, 5_340_000), (740_000, 8_680_000)):
            points.append((miss, cached, miss_rate * miss + cached_rate * cached))
        out = fit(points)
        self.assertIsNotNone(out)
        self.assertAlmostEqual(out["miss_rate"], 58.0, places=3)
        self.assertAlmostEqual(out["cached_rate"], 7.3, places=3)
        self.assertLess(out["fit_error"], 0.01)
        self.assertEqual(out["fit_accounts"], 4)
        # 账号不足 3 个解不出两个价格 → 不给分价
        self.assertIsNone(fit(points[:2]))
        # 一半以上账号混入**与 token 无关**的固定扣费（如按张计费的生图）
        # → 两价格模型解释不了：中位残差和残差均值都会超标
        polluted = [(m, c, u + 400.0) for m, c, u in points]
        self.assertIsNone(fit(polluted))
        # 单个账号混入大额对话外扣费也会被挡：该点的残差把均值拉偏。
        # 这是保守行为——宁可只给综合单价，也不输出被带偏的分价。
        self.assertIsNone(fit(points + [(100_000, 200_000, 900.0)]))
        # 但真实数据里「一个账号偏 38%」仍应通过（残差均值只有 -7%）：
        # 实测 5 个账号的 (未缓存, 缓存, 实扣)。
        real = [(400381, 1740416, 58), (2499855, 4512384, 174),
                (898629, 5344640, 94), (736221, 8684800, 100),
                (195307, 5893888, 56)]
        got = fit(real)
        self.assertIsNotNone(got)
        self.assertGreater(got["miss_rate"], got["cached_rate"])
        self.assertLess(got["fit_error"], 0.10)

    def test_fra_logs_carry_link_key_but_no_fake_request_id(self):
        """FRA 日志没有上游请求 id；翻译层必须给本地关联键，且不得伪造 id。"""
        scope = isolated(ROOT / "router.py", {"_fra_logs_to_requests"}, {})
        out = scope["_fra_logs_to_requests"]({"data": {"logs": [{
            "ts": "2026-12-09T14:54:14.898Z", "accountId": "acct-a",
            "model": "sn-qwen4-max", "status": 200,
            "promptTokens": 100, "completionTokens": 10, "cachedTokens": 0,
            "cachedReported": True}]}})["requests"]
        self.assertEqual(len(out), 1)
        row = out[0]
        self.assertEqual(row["id"], "")
        self.assertTrue(row["link_key"].startswith("fra-"))
        self.assertIn("acct-a", row["link_key"])
        self.assertIn("sn-qwen4-max", row["link_key"])


        tmp = Path(tempfile.mkdtemp())
        try:
            older = tmp / "requests-2026-12-01.jsonl"
            newer = tmp / "requests-2026-12-02.jsonl"
            older.write_text(json.dumps({
                "id": "req-old", "time": "2026-12-01T10:00:00+08:00",
                "status": 200, "model": "sn-qwen4-max", "uid": "acct-a",
                "total_tokens": 100}) + "\n", encoding="utf-8")
            rows = [
                {"id": "req-new-1", "time": "2026-12-02T10:00:00+08:00",
                 "status": 200, "model": "sn-qwen4-max", "uid": "acct-a",
                 "total_tokens": 200, "prompt_tokens": 150,
                 "completion_tokens": 50},
                {"id": "req-failed", "time": "2026-12-02T10:01:00+08:00",
                 "status": 500, "model": "sn-qwen4-max", "uid": "acct-a",
                 "total_tokens": 300},
                {"id": "req-new-2", "time": "2026-12-02T10:02:00+08:00",
                 "status": 200, "model": "sn-qwen4-max", "uid": "acct-a",
                 "total_tokens": 400},
            ]
            newer.write_text("\n".join(json.dumps(row) for row in rows) + "\n",
                             encoding="utf-8")
            os.utime(older, (1000, 1000))
            os.utime(newer, (2000, 2000))
            scope = isolated(ROOT / "router.py",
                             {"_raccoon_archive_events", "_raccoon_archive_dir",
                              "_iso_epoch"},
                             {"os": os, "json": json, "datetime": datetime})
            events = scope["_raccoon_archive_events"](
                {"request_archive": str(tmp)}, 2)
            self.assertEqual([e["id"] for e in events], ["req-new-1", "req-new-2"])
            self.assertEqual(events[0]["total_tokens"], 200)
            self.assertEqual(events[0]["prompt_tokens"], 150)
            self.assertIsNone(events[0]["credit"])
            self.assertIsNone(events[0]["cached_tokens"])
            self.assertGreater(events[0]["created_at"], 0)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_raccoon_estimate_rows_use_archive_when_ring_empty(self):
        marker = "gw-0123456789abcdef0123456789abcdef"
        archived = {"id": "req-1", "created_at": 2000.0,
                    "model": "sn-qwen4-max", "uid": "acct-a",
                    "account": "acct-a", "total_tokens": 1000,
                    "prompt_tokens": 900, "completion_tokens": 100,
                    "cached_tokens": None, "credit": None}
        bill = {"account": "acct-a", "bill_id": "bill-1",
                "event_name": "任务消耗 · " + marker, "points": -2,
                "created_at": 2001.0}
        link = {"request_id": "req-1", "marker": marker,
                "model": "sn-qwen4-max", "at": 2000.0}
        scope = isolated(ROOT / "router.py", {"_estimate_rows", "_iso_epoch"},
                         {"engine_request": lambda *a, **k: {"events": []},
                          "_raccoon_archive_events": lambda up, limit: [dict(archived)],
                          "_raccoon_billing_rows": lambda up: [dict(bill)],
                          "_read_raccoon_billing_links": lambda: [dict(link)],
                          "_attach_raccoon_bills": self.ns["_attach_raccoon_bills"],
                          "_num": self.ns["_num"], "_known_num": self.ns["_known_num"],
                          "_estimate_at": self.ns["_estimate_at"]})
        rows = scope["_estimate_rows"]({"name": "raccoon"})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["id"], "req-1")
        self.assertEqual(rows[0]["created_at"], 2000.0)
        self.assertEqual(rows[0]["credit"], 2)
        self.assertEqual(rows[0]["credit_source"], "matched_bill")

    def test_raccoon_platform_status_reads_overview(self):
        import urllib.request
        class Resp:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self): return b'{"status":"ok"}'
        scope = isolated(ROOT / 'router.py',
                         {'platform_status', 'normalize_raccoon', '_shanghai_today',
                          '_known_num', '_raccoon_points_audit', '_codearts_workbuddy',
                          '_fra_is_engine', '_health_request'},
                         {'urllib': __import__('urllib.request'),
                          'CONFIG': {'upstreams': [{'name': 'raccoon',
                                                    'base_url': 'http://127.0.0.1:7867',
                                                    'api_key': 'synthetic'}]},
                          '_inflight': {}, 'NORMALIZERS': {},
                          'normalize_buddy': lambda a: a,
                          '_urlopen': lambda req, timeout: Resp(),
                          '_raccoon_points_lock': threading.Lock(),
                          '_raccoon_points_cache': {'ts': 0.0, 'by_uid': {}, 'fail_ts': 0.0},
                          'RACCOON_POINTS_TTL': 300.0,
                          'RACCOON_POINTS_FAIL_TTL': 60.0,
                          'engine_request': lambda up, method, path, body=None,
                                                    auth=None, timeout=None: {
                              'accounts': [{'uid': 'u1', 'nickname': 'nick',
                                            'credits': 5, 'realm': 'cn',
                                            'checked_in': self.ns['_shanghai_today']()}]}})
        scope['NORMALIZERS']['raccoon'] = scope['normalize_raccoon']
        out = scope['platform_status']({'name': 'raccoon',
                                        'base_url': 'http://127.0.0.1:7867'})
        self.assertTrue(out['health'])
        self.assertEqual(len(out['accounts']), 1)
        self.assertEqual(out['accounts'][0]['remain'], 5)
        self.assertTrue(out['accounts'][0]['checked_in'])

    def test_expiry_helpers_normalize_units_and_keep_burn_separate(self):
        scope = isolated(ROOT / "router.py",
                         {"_epoch_seconds", "_expiry_row", "_trae_pack_name", "_known_num"})
        epoch = scope["_epoch_seconds"]
        self.assertEqual(epoch(1795622399), 1795622399.0)
        # 毫秒（小浣熊 overview 的凭证 expires_at）归一成秒
        self.assertEqual(epoch(1797606605000), 1797606605.0)
        for bad in (None, "", 0, -5, True, "abc", 5e12, float("nan")):
            self.assertIsNone(epoch(bad), bad)

        now = time.time()
        row = scope["_expiry_row"]("nick", "包", 100.004, now + 6.4 * 86400, 374.7)
        self.assertEqual(row["remain"], 100.0)
        self.assertEqual(row["days_left"], 6.4)
        # 上游的 days_left（按燃烧速度）必须单独放，不能顶替距过期天数
        self.assertEqual(row["burn_days"], 374.7)
        self.assertNotEqual(row["days_left"], row["burn_days"])
        self.assertRegex(row["expire"], r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}$")
        self.assertIsNone(scope["_expiry_row"]("a", "b", 1, now)["burn_days"])

        name = scope["_trae_pack_name"]
        self.assertEqual(name({"product_extra": {"package_extra":
                                                 {"package_name": "福利积分"}}}), "福利积分")
        self.assertEqual(name({"product_extra": {"subscription_extra":
                                                 {"package_name": "订阅"}}}), "订阅")
        self.assertEqual(name({}), "")

    def test_raccoon_expiring_uses_point_expiry_not_burn_days(self):
        import urllib.request
        class Resp:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self): return b'{"status":"ok"}'
        expire = int(time.time() + 6.4 * 86400)

        def fake(up, method, path, body=None, auth=None, timeout=None):
            if path.endswith("/panel/api/points"):
                # remain 是总余额（含不会过期的奖励分），expire_points 才是
                # 最早那批每日积分的额度。临期行必须用后者。
                return {"accounts": [{"uid": "u1", "audit": {
                    "remain": 9421, "expire": expire, "expire_points": 300,
                    "days_left": 374.7}}]}
            return {"accounts": [{"uid": "u1", "nickname": "nick", "credits": 9421,
                                  "realm": "cn", "expires_at": 1797606605000}]}

        scope = isolated(ROOT / 'router.py',
                         {'platform_status', 'normalize_raccoon', '_shanghai_today',
                          '_known_num', '_epoch_seconds', '_expiry_row',
                          '_raccoon_points_audit', '_codearts_workbuddy',
                          '_fra_is_engine', '_health_request'},
                         {'urllib': __import__('urllib.request'),
                          'CONFIG': {'upstreams': [{'name': 'raccoon',
                                                    'base_url': 'http://127.0.0.1:7867'}]},
                          '_inflight': {}, 'NORMALIZERS': {},
                          'normalize_buddy': lambda a: a,
                          '_urlopen': lambda req, timeout: Resp(),
                          '_raccoon_points_lock': threading.Lock(),
                          '_raccoon_points_cache': {'ts': 0.0, 'by_uid': {}, 'fail_ts': 0.0},
                          'RACCOON_POINTS_TTL': 300.0,
                          'RACCOON_POINTS_FAIL_TTL': 60.0,
                          'engine_request': fake})
        scope['NORMALIZERS']['raccoon'] = scope['normalize_raccoon']
        out = scope['platform_status']({'name': 'raccoon',
                                        'base_url': 'http://127.0.0.1:7867'})
        self.assertEqual(len(out['expiring']), 1)
        row = out['expiring'][0]
        self.assertEqual(row['account'], 'nick')
        self.assertEqual(row['remain'], 300.0)    # 最早到期批次，不是总余额 9421
        self.assertEqual(row['days_left'], 6.4)   # 积分到期，不是 374 天
        self.assertEqual(row['burn_days'], 374.7)
        self.assertIn('每日积分', row['name'])

    def test_raccoon_expiring_skips_when_engine_lacks_expire_points(self):
        """老引擎的 audit 没有 expire_points：宁可不显示临期行，也不拿总余额冒充。"""
        import urllib.request
        class Resp:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self): return b'{"status":"ok"}'
        expire = int(time.time() + 2.4 * 86400)

        def fake(up, method, path, body=None, auth=None, timeout=None):
            if path.endswith("/panel/api/points"):
                return {"accounts": [{"uid": "u1", "audit": {
                    "remain": 5972, "expire": expire, "days_left": 140.8}}]}
            return {"accounts": [{"uid": "u1", "nickname": "nick", "credits": 5972}]}

        scope = isolated(ROOT / 'router.py',
                         {'platform_status', 'normalize_raccoon', '_shanghai_today',
                          '_known_num', '_epoch_seconds', '_expiry_row',
                          '_raccoon_points_audit', '_codearts_workbuddy',
                          '_fra_is_engine', '_health_request'},
                         {'urllib': __import__('urllib.request'),
                          'CONFIG': {'upstreams': [{'name': 'raccoon',
                                                    'base_url': 'http://127.0.0.1:7867'}]},
                          '_inflight': {}, 'NORMALIZERS': {},
                          'normalize_buddy': lambda a: a,
                          '_urlopen': lambda req, timeout: Resp(),
                          '_raccoon_points_lock': threading.Lock(),
                          '_raccoon_points_cache': {'ts': 0.0, 'by_uid': {}, 'fail_ts': 0.0},
                          'RACCOON_POINTS_TTL': 300.0,
                          'RACCOON_POINTS_FAIL_TTL': 60.0,
                          'engine_request': fake})
        scope['NORMALIZERS']['raccoon'] = scope['normalize_raccoon']
        out = scope['platform_status']({'name': 'raccoon',
                                        'base_url': 'http://127.0.0.1:7867'})
        self.assertEqual(out['expiring'], [])      # 不显示，而不是显示 5972
        self.assertEqual(out['accounts'][0]['remain'], 5972)  # 余额照常展示

    def test_raccoon_expiring_survives_points_endpoint_failure(self):
        import urllib.request
        class Resp:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self): return b'{"status":"ok"}'

        def fake(up, method, path, body=None, auth=None, timeout=None):
            if path.endswith("/panel/api/points"):
                raise OSError("points endpoint down")
            return {"accounts": [{"uid": "u1", "nickname": "nick", "credits": 5}]}

        scope = isolated(ROOT / 'router.py',
                         {'platform_status', 'normalize_raccoon', '_shanghai_today',
                          '_known_num', '_epoch_seconds', '_expiry_row',
                          '_raccoon_points_audit', '_codearts_workbuddy',
                          '_fra_is_engine', '_health_request'},
                         {'urllib': __import__('urllib.request'),
                          'CONFIG': {'upstreams': [{'name': 'raccoon',
                                                    'base_url': 'http://127.0.0.1:7867'}]},
                          '_inflight': {}, 'NORMALIZERS': {},
                          'normalize_buddy': lambda a: a,
                          '_urlopen': lambda req, timeout: Resp(),
                          '_raccoon_points_lock': threading.Lock(),
                          '_raccoon_points_cache': {'ts': 0.0, 'by_uid': {}, 'fail_ts': 0.0},
                          'RACCOON_POINTS_TTL': 300.0,
                          'RACCOON_POINTS_FAIL_TTL': 60.0,
                          'engine_request': fake})
        scope['NORMALIZERS']['raccoon'] = scope['normalize_raccoon']
        out = scope['platform_status']({'name': 'raccoon',
                                        'base_url': 'http://127.0.0.1:7867'})
        self.assertEqual(len(out['accounts']), 1)   # 账号聚合不受影响
        self.assertEqual(out['accounts'][0]['remain'], 5)
        self.assertEqual(out['expiring'], [])       # 只是缺临期行

    def test_codearts_normalize_keeps_balance_unknown(self):
        """没有浏览器同步快照时，remain 必须留 None 而不是 0。

        引擎的 credits=0 是占位；真实余额只能来自浏览器同步的快照文件
        （上游 WAF 拦截非浏览器客户端）。快照缺失 ≠ 余额为零。
        """
        scope = isolated(ROOT / 'router.py',
                         {'normalize_codearts', '_shanghai_today', '_iso_epoch', '_known_num'},
                         {'datetime': datetime, 'time': time, 'os': __import__('os'),
                          'json': json,
                          '_codearts_credits_snapshot': lambda: None})
        norm, today = scope['normalize_codearts'], scope['_shanghai_today']()
        row = norm({"uid": "8063", "name": "acct", "nickname": "用户abc",
                    "disabled": False, "cooling": False, "cool_until": "",
                    "cool_kind": "", "credits": 0, "token_remaining": "23h0m0s",
                    "checkin": {"ok": True, "checked_at": today + "T09:00:00+08:00"},
                    "active_concurrent": 1, "max_concurrent": 3})
        self.assertIsNone(row['remain'])          # 不能显示成「已用完」
        self.assertIsNone(row['size'])
        self.assertTrue(row['enabled'])
        self.assertTrue(row['checked_in'])
        self.assertEqual(row['inflight'], 1)
        self.assertEqual(row['concurrency_limit'], 3)
        self.assertIn("23h0m0s", row['sub'])
        # 冷却中的账号要把 RFC3339 冷却截止转成 epoch 秒
        cooled = norm({"uid": "u2", "nickname": "n2", "disabled": False,
                       "cooling": True, "cool_until": "2026-11-27T00:00:00+08:00",
                       "cool_kind": "soft", "token_remaining": "1h"})
        self.assertGreater(cooled['cooldown_until'], 0)
        self.assertEqual(cooled['cooldown_kind'], 'soft')
        # 禁用账号即使有 checkin 记录也不参与调度
        self.assertFalse(norm({"uid": "u3", "disabled": True})['enabled'])

    def test_codearts_normalize_uses_browser_credits_snapshot(self):
        """有快照时用真实余额（16455.19），并带上同步时间与到期日。"""
        now = time.time()
        snap = {"remain": 16455.19, "size": 16600.0, "used": 144.81,
                "expiring": 0.0, "end_date": "2026-12-27",
                "synced_at": now - 60, "stale": False, "basic": {}, "bonus": {}}
        scope = isolated(ROOT / 'router.py',
                         {'normalize_codearts', '_shanghai_today', '_iso_epoch', '_known_num'},
                         {'datetime': datetime, 'time': time, 'os': __import__('os'),
                          'json': json,
                          '_codearts_credits_snapshot': lambda: snap})
        row = scope['normalize_codearts']({"uid": "8063", "nickname": "acct",
                                           "credits": 0, "token_remaining": "23h0m0s"})
        self.assertEqual(row['remain'], 16455.19)   # 不是引擎的占位 0
        self.assertEqual(row['size'], 16600.0)
        self.assertAlmostEqual(float(row['pct'].rstrip('%')), 99.1, places=1)
        self.assertEqual(row['credits_end_date'], '2026-12-27')
        self.assertFalse(row['credits_stale'])
        self.assertEqual(row['credits_expiring'], 0.0)
        self.assertIn('到期 2026-12-27', row['sub'])       # 到期日要透到账号行
        self.assertIn('余额同步于', row['sub'])

    def test_codearts_normalize_flags_stale_snapshot(self):
        """快照超过 24h：账号行必须提示「数据陈旧」，不能把旧余额当实时值。"""
        now = time.time()
        snap = {"remain": 100.0, "size": 200.0, "used": 100.0, "expiring": 0.0,
                "end_date": "2026-12-27", "synced_at": now - 30 * 3600,
                "stale": True, "basic": {}, "bonus": {}}
        scope = isolated(ROOT / 'router.py',
                         {'normalize_codearts', '_shanghai_today', '_iso_epoch', '_known_num'},
                         {'datetime': datetime, 'time': time, 'os': __import__('os'),
                          'json': json,
                          '_codearts_credits_snapshot': lambda: snap})
        row = scope['normalize_codearts']({"uid": "u1", "nickname": "acct",
                                           "credits": 0, "token_remaining": "1h"})
        self.assertIn('数据陈旧', row['sub'])
        self.assertTrue(row['credits_stale'])

    def test_codearts_credits_sync_cfg(self):
        """同步间隔：默认 30 分钟、0 关闭、非法值回退、下限 5 分钟。"""
        scope = isolated(ROOT / 'router.py', {'_codearts_credits_sync_cfg'},
                         {'CONFIG': {}, 'CODECARTS_CREDITS_SYNC_MINUTES': 30})
        cfg = scope['_codearts_credits_sync_cfg']
        self.assertEqual(cfg(), 1800.0)
        scope['CONFIG'] = {'codearts_credits_sync_minutes': 0}
        self.assertEqual(cfg(), 0)
        scope['CONFIG'] = {'codearts_credits_sync_minutes': 1}
        self.assertEqual(cfg(), 300.0)      # 下限 5 分钟
        scope['CONFIG'] = {'codearts_credits_sync_minutes': 'bad'}
        self.assertEqual(cfg(), 1800.0)

    def test_codearts_usage_extract_and_merge(self):
        """codearts 响应里的 usage → 账本行；再按时间/模型合并回引擎事件。"""
        scope = isolated(ROOT / 'router.py',
                         {'_codearts_usage_from_payload', '_merge_codearts_usage'},
                         {'_known_num': lambda v: (float(v) if isinstance(v, (int, float))
                                                   and not isinstance(v, bool) else None)})
        extract = scope['_codearts_usage_from_payload']
        # 正常 usage
        got = extract({"usage": {"prompt_tokens": 32, "completion_tokens": 38,
                                 "total_tokens": 70,
                                 "prompt_tokens_details": {"cached_tokens": 8}}})
        self.assertEqual(got, {"prompt_tokens": 32, "completion_tokens": 38,
                               "total_tokens": 70, "cached_tokens": 8})
        # 缺 total 时用 prompt+completion 兜底
        got = extract({"usage": {"prompt_tokens": 10, "completion_tokens": 5}})
        self.assertEqual(got["total_tokens"], 15)
        # 没有 usage / 全 0 → None（不能拿 0 冒充已知）
        self.assertIsNone(extract({}))
        self.assertIsNone(extract({"usage": {"prompt_tokens": 0, "completion_tokens": 0}}))

        merge = scope['_merge_codearts_usage']
        base = 1000.0
        rows = [{"at": base, "model": "m1", "total_tokens": 0, "outcome": "ok"},
                {"at": base + 60, "model": "m2", "total_tokens": 0, "outcome": "ok"}]
        recorded = [
            {"at": base + 2, "model": "m1", "prompt_tokens": 10, "completion_tokens": 5,
             "total_tokens": 15, "cached_tokens": 0},
            {"at": base + 500, "model": "m3", "prompt_tokens": 1, "completion_tokens": 2,
             "total_tokens": 3, "cached_tokens": 0},   # 引擎事件里没有 → 补成独立行
        ]
        merged = merge([dict(r) for r in rows], recorded)
        self.assertEqual(len(merged), 3)
        by_model = {r["model"]: r for r in merged}
        self.assertEqual(by_model["m1"]["total_tokens"], 15)   # 20s 窗口内按时间配对
        self.assertEqual(by_model["m2"]["total_tokens"], 0)    # 没配到就保持未知
        self.assertEqual(by_model["m3"]["total_tokens"], 3)
        self.assertEqual(merged[0]["model"], "m3")             # 按时间倒序

    def test_codearts_credits_snapshot_marks_stale_and_rejects_garbage(self):
        """快照超过 24h 标 stale；文件缺失/损坏/无 remain 一律返回 None。"""
        import tempfile
        now = time.time()
        cases = [
            ({"total": {"remain": 100, "amount": 200}, "synced_at": "2026-01-01T00:00:00Z"},
             True, 100),          # 旧快照 → stale
            ({"total": {"remain": 100, "amount": 200},
              "synced_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))},
             False, 100),         # 新快照
            ({"total": {}}, None, None),          # 没有 remain
            ({"synced_at": "x"}, None, None),     # 没有 total
        ]
        scope = isolated(ROOT / 'router.py', {'_codearts_credits_snapshot'},
                         {'datetime': datetime, 'time': time, 'os': __import__('os'),
                          'json': json,
                          '_known_num': lambda v: (float(v) if isinstance(v, (int, float))
                                                   and not isinstance(v, bool) else None),
                          'CODEARTS_CREDITS_FILE': '<tmp>',
                          'CODEARTS_CREDITS_STALE': 24 * 3600})
        with tempfile.NamedTemporaryFile('w', suffix='.json', delete=False,
                                         encoding='utf-8') as handle:
            path = handle.name
        try:
            scope['CODEARTS_CREDITS_FILE'] = path
            for payload, want_stale, want_remain in cases:
                with open(path, 'w', encoding='utf-8') as handle:
                    json.dump(payload, handle)
                got = scope['_codearts_credits_snapshot']()
                if want_remain is None:
                    self.assertIsNone(got, payload)
                    continue
                self.assertIsNotNone(got, payload)
                self.assertEqual(got['remain'], want_remain, payload)
                self.assertEqual(got['stale'], want_stale, payload)
            # 文件不存在
            os.unlink(path)
            self.assertIsNone(scope['_codearts_credits_snapshot']())
        finally:
            if os.path.exists(path):
                os.unlink(path)

    def test_codearts_status_uses_healthz_and_admin_overview(self):
        import urllib.request
        seen = {}

        class Resp:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self): return b'ok'   # codearts2api /healthz 是纯文本

        def fake_urlopen(req, timeout):
            seen['health_url'] = req.full_url
            return Resp()

        def fake_engine(up, method, path, body=None, auth=None, timeout=None):
            seen['engine'] = (method, path, auth)
            return {"accounts": [{"uid": "u1", "name": "acct", "nickname": "acct",
                                  "disabled": False, "cooling": False,
                                  "token_remaining": "5h0m0s", "credits": 0}]}

        scope = isolated(ROOT / 'router.py',
                         {'platform_status', 'normalize_codearts', '_shanghai_today',
                          '_known_num', '_num', '_epoch_seconds', '_expiry_row',
                          '_iso_epoch', '_trae_pack_name', '_codearts_workbuddy',
                          '_health_request', '_fra_is_engine'},
                         {'urllib': __import__('urllib.request'),
                          'datetime': datetime, 'time': time, 'os': __import__('os'),
                          'json': json,
                          # 本用例只验证端点选择与归一，不涉及余额快照
                          '_codearts_credits_snapshot': lambda: None,
                          'CONFIG': {'upstreams': [{'name': 'codearts',
                                                    'base_url': 'http://127.0.0.1:7866'}]},
                          '_inflight': {}, 'NORMALIZERS': {},
                          'normalize_buddy': lambda a: a,
                          '_urlopen': fake_urlopen,
                          'engine_request': fake_engine})
        scope['NORMALIZERS']['codearts'] = scope['normalize_codearts']
        out = scope['platform_status']({'name': 'codearts',
                                        'base_url': 'http://127.0.0.1:7866'})
        self.assertTrue(out['health'])
        self.assertTrue(seen['health_url'].endswith('/healthz'))   # 不是 /health
        self.assertEqual(seen['engine'], ('GET', '/admin/api/overview', 'bearer'))
        self.assertEqual(len(out['accounts']), 1)
        self.assertIsNone(out['accounts'][0]['remain'])
        self.assertEqual(out['expiring'], [])

    def test_codearts_workbuddy_status_reads_codearts_overview(self):
        """WorkBuddy 后端：健康走 /health，账号/余额走 /codearts/overview（panel）。"""
        import urllib.request
        seen = {}

        class Resp:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self): return b'{"ok": true}'

        def fake_urlopen(req, timeout):
            seen['health_url'] = req.full_url
            return Resp()

        def fake_engine(up, method, path, body=None, auth=None, timeout=None):
            seen['engine'] = (method, path, auth)
            return {"accounts": [{
                "uid": "u1", "nickname": "acct", "disabled": False,
                "token_remaining": "1h", "active_concurrent": 0,
                "max_concurrent": 1,
                "credits": {"remain": 100.0, "amount": 200.0,
                            "expiring": 5.0, "end_date": "2026-12-27",
                            "package": "体验版"},
                "checkin": {"ok": True, "checked_at": time.strftime("%Y-%m-%d") + "T09:00:00+08:00"},
            }]}

        scope = isolated(ROOT / 'router.py',
                         {'platform_status', 'normalize_codearts', '_shanghai_today',
                          '_known_num', '_num', '_epoch_seconds', '_expiry_row',
                          '_iso_epoch', '_trae_pack_name', '_codearts_workbuddy',
                          '_health_request', '_fra_is_engine'},
                         {'urllib': __import__('urllib.request'),
                          'datetime': datetime, 'time': time, 'os': __import__('os'),
                          'json': json,
                          '_codearts_credits_snapshot': lambda: None,
                          'CONFIG': {'upstreams': []},
                          '_inflight': {}, 'NORMALIZERS': {},
                          'normalize_buddy': lambda a: a,
                          '_urlopen': fake_urlopen,
                          'engine_request': fake_engine})
        scope['NORMALIZERS']['codearts'] = scope['normalize_codearts']
        up = {'name': 'codearts', 'base_url': 'http://127.0.0.1:8788',
              'codearts_backend': 'workbuddy'}
        out = scope['platform_status'](up)
        self.assertTrue(out['health'])
        self.assertTrue(seen['health_url'].endswith('/health'))
        self.assertNotIn('/healthz', seen['health_url'])
        self.assertEqual(seen['engine'], ('GET', '/codearts/overview', 'panel'))
        self.assertEqual(out['codearts_backend'], 'workbuddy')
        self.assertEqual(out['accounts'][0]['remain'], 100.0)
        self.assertEqual(out['accounts'][0]['size'], 200.0)
        self.assertEqual(out['accounts'][0]['credits_end_date'], '2026-12-27')
        self.assertTrue(out['accounts'][0]['checked_in'])
        self.assertEqual(out['expiry_state'], 'known')
        self.assertEqual(out['expiring'][0]['remain'], 5.0)

    def test_codearts_workbuddy_stop_refuses_to_kill_shared_engine(self):
        scope = isolated(ROOT / 'router.py',
                         {'_stop_platform_locked', '_codearts_workbuddy'})
        out = scope['_stop_platform_locked']({
            'name': 'codearts', 'base_url': 'http://127.0.0.1:8788',
            'codearts_backend': 'workbuddy',
        }, allow_external=True)
        self.assertFalse(out['ok'])
        self.assertIn('WorkBuddy', out['error'])

    def test_upstream_fixed_headers_are_merged(self):
        scope = isolated(ROOT / 'router.py', {'_upstream_headers'})
        headers = scope['_upstream_headers']({
            'api_key': 'synthetic-key',
            'headers': {'X-Realm': 'codearts'},
        })
        self.assertEqual(headers['Authorization'], 'Bearer synthetic-key')
        self.assertEqual(headers['X-Realm'], 'codearts')
        self.assertEqual(headers['Content-Type'], 'application/json')

    def test_codearts_workbuddy_checkin_spec_uses_panel_route(self):
        scope = isolated(ROOT / 'router.py', {'_checkin_spec', '_codearts_workbuddy'},
                         {'CHECKIN_PATHS': constant(ROOT / 'router.py', 'CHECKIN_PATHS')})
        self.assertEqual(scope['_checkin_spec'](
            'codearts', {'name': 'codearts', 'codearts_backend': 'workbuddy'}),
            ('/codearts/accounts/checkin', 'panel'))
        self.assertEqual(scope['_checkin_spec'](
            'codearts', {'name': 'codearts'}),
            ('/admin/api/checkin', 'bearer'))
        self.assertEqual(scope['_checkin_spec']('qoder', {'name': 'qoder'}),
                         ('/accounts/checkin', 'panel'))

    def test_codearts_upstream_health_probes_healthz(self):
        import urllib.request
        seen = {}

        class Resp:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self): return b'ok'

        def fake_urlopen(req, timeout):
            seen['url'] = req.full_url
            return Resp()

        scope = isolated(ROOT / 'router.py', {'_upstream_health', '_codearts_workbuddy', '_health_request', '_fra_is_engine'},
                         {'urllib': __import__('urllib.request'),
                          '_urlopen': fake_urlopen})
        self.assertTrue(scope['_upstream_health'](
            {'name': 'codearts', 'base_url': 'http://127.0.0.1:7866'}))
        self.assertTrue(seen['url'].endswith('/healthz'))

    def test_checkin_timeout_covers_long_claimers(self):
        scope = isolated(ROOT / 'router.py', {'_checkin_timeout'},
                         {'CHECKIN_TIMEOUTS': constant(ROOT / 'router.py', 'CHECKIN_TIMEOUTS')})
        timeout = scope['_checkin_timeout']
        self.assertEqual(timeout('raccoon'), 600)
        self.assertEqual(timeout('codearts'), 600)   # 多活动领取，15s 不够
        self.assertEqual(timeout('trae'), 15)

    def test_automation_daily_cfg_parses_and_falls_back(self):
        scope = isolated(ROOT / 'router.py', {'_automation_daily_cfg'},
                         {'CONFIG': {'automation_daily': {'enabled': True, 'time': '09:30'}}})
        cfg = scope['_automation_daily_cfg']()
        self.assertTrue(cfg['enabled'])
        self.assertEqual(cfg['time'], '09:30')
        self.assertEqual((cfg['hour'], cfg['minute']), (9, 30))
        bad = isolated(ROOT / 'router.py', {'_automation_daily_cfg'},
                       {'CONFIG': {'automation_daily': {'enabled': True, 'time': '25:99'}}})
        self.assertEqual(bad['_automation_daily_cfg']()['time'], '09:00')   # 笔误不影响定时器
        missing = isolated(ROOT / 'router.py', {'_automation_daily_cfg'}, {'CONFIG': {}})
        self.assertFalse(missing['_automation_daily_cfg']()['enabled'])

    def test_automation_daily_due_respects_time_and_last_run(self):
        scope = isolated(ROOT / 'router.py', {'_automation_daily_due'},
                         {'datetime': datetime, 'timedelta': timedelta, 'timezone': timezone,
                          'AUTOMATION_DAILY_MAX_ATTEMPTS': 6,
                          'AUTOMATION_DAILY_RETRY_MINUTES': 20})
        due = scope['_automation_daily_due']
        cfg = {'enabled': True, 'hour': 9, 'minute': 0}
        tz = timezone(timedelta(hours=8))
        empty = {'last_success': '', 'attempts': {}, 'last_attempt_at': ''}
        self.assertFalse(due(dict(cfg, enabled=False), empty,
                             datetime(2026, 11, 26, 10, 0, tzinfo=tz)))
        self.assertFalse(due(cfg, empty, datetime(2026, 11, 26, 8, 59, tzinfo=tz)))
        self.assertTrue(due(cfg, empty, datetime(2026, 11, 26, 9, 0, tzinfo=tz)))
        self.assertTrue(due(cfg, {'last_success': '2026-11-25', 'attempts': {},
                                  'last_attempt_at': ''},
                             datetime(2026, 11, 26, 9, 0, tzinfo=tz)))
        self.assertFalse(due(cfg, {'last_success': '2026-11-26', 'attempts': {},
                                   'last_attempt_at': ''},
                             datetime(2026, 11, 26, 18, 0, tzinfo=tz)))
        # 兼容旧格式：传字符串等价于「上次成功」
        self.assertFalse(due(cfg, '2026-11-26', datetime(2026, 11, 26, 18, 0, tzinfo=tz)))

    def test_automation_daily_retries_after_failure_but_caps_attempts(self):
        """失败当天可重试，但有间隔与次数上限；成功才记 last_success。"""
        scope = isolated(ROOT / 'router.py', {'_automation_daily_due'},
                         {'datetime': datetime, 'timedelta': timedelta, 'timezone': timezone,
                          'AUTOMATION_DAILY_MAX_ATTEMPTS': 6,
                          'AUTOMATION_DAILY_RETRY_MINUTES': 20})
        due = scope['_automation_daily_due']
        cfg = {'enabled': True, 'hour': 9, 'minute': 0}
        tz = timezone(timedelta(hours=8))
        now = datetime(2026, 11, 26, 11, 30, tzinfo=tz)
        # 刚失败过（5 分钟前）→ 不重试，等间隔
        self.assertFalse(due(cfg, {'last_success': '2026-11-25',
                                   'attempts': {'2026-11-26': 1},
                                   'last_attempt_at': '2026-11-26T11:25:00+08:00'}, now))
        # 超过间隔 → 重试
        self.assertTrue(due(cfg, {'last_success': '2026-11-25',
                                  'attempts': {'2026-11-26': 1},
                                  'last_attempt_at': '2026-11-26T11:00:00+08:00'}, now))
        # 达到次数上限 → 当天不再试
        self.assertFalse(due(cfg, {'last_success': '2026-11-25',
                                   'attempts': {'2026-11-26': 6},
                                   'last_attempt_at': '2026-11-26T10:00:00+08:00'}, now))

    def test_automation_daily_marks_success_only_when_no_failures(self):
        """每日任务收尾：整轮无失败才记「今天完成」；有失败则不记，等当天重试。

        旧实现是在任务**创建时**就写 last_run，导致网关晚启动（引擎还没拉起）
        时签到全失败也永不重试——实测小浣熊 checked_in 停滞 4~7 天。
        """
        path = ROOT / "router.py"
        marked = []

        def make_scope():
            return isolated(path, {"_automation_run_step", "_automation_now"},
                            {"_automation_jobs": {}, "_automation_idempotency": {},
                             "_automation_lock": threading.RLock(),
                             "_automation_summary": lambda result: "synthetic",
                             "_automation_safe_retry": lambda step: False,
                             "_automation_call_step": lambda step: {"ok": True},
                             "_automation_daily_mark_success": lambda day: marked.append(day),
                             "threading": threading})

        def job():
            return {"id": "j1", "status": "queued", "daily": True,
                    "daily_day": "2026-11-26", "counts": {}, "completed": 0,
                    "steps": [{"step_id": "a.checkin", "status": "queued",
                               "supported": True}]}

        # 成功 → 记 last_success
        scope = make_scope()
        scope["_automation_jobs"]["j1"] = ok_job = job()
        scope["_automation_run_step"]("j1", 0)
        self.assertEqual(marked, ["2026-11-26"])
        self.assertEqual(ok_job["status"], "succeeded")

        # 失败 → 不记，保持可重试
        marked.clear()
        scope = make_scope()
        scope["_automation_jobs"]["j1"] = bad_job = job()
        scope["_automation_call_step"] = lambda step: {"ok": False, "error": "引擎离线"}
        scope["_automation_run_step"]("j1", 0)
        self.assertEqual(marked, [])
        self.assertEqual(bad_job["status"], "failed")

        # 上游结果未知（传输失败）→ 同样不记（job 落 partial）
        marked.clear()
        scope = make_scope()
        scope["_automation_jobs"]["j1"] = unknown_job = job()
        def boom(step):
            raise OSError("loopback reset")
        scope["_automation_call_step"] = boom
        scope["_automation_run_step"]("j1", 0)
        self.assertEqual(marked, [])
        self.assertEqual(unknown_job["status"], "partial")

    def test_automation_daily_steps_only_checkin_and_supported(self):
        plan = {'steps': [
            {'step_id': 'a.checkin', 'kind': 'checkin', 'supported': True},
            {'step_id': 'b.checkin', 'kind': 'checkin', 'supported': False},
            {'step_id': 'a.task', 'kind': 'task', 'supported': True},
        ]}
        scope = isolated(ROOT / 'router.py', {'_automation_daily_steps'})
        steps = scope['_automation_daily_steps']
        self.assertEqual([s['step_id'] for s in steps(plan, [])], ['a.checkin'])
        # 显式列表也过滤掉未启用平台的步骤
        self.assertEqual([s['step_id'] for s in steps(plan, ['a.task', 'b.checkin'])], ['a.task'])

    def test_codearts_checkin_and_automation_specs_registered(self):
        paths = constant(ROOT / 'router.py', 'CHECKIN_PATHS')
        self.assertEqual(paths.get('codearts'), ('/admin/api/checkin', 'bearer'))
        specs = constant(ROOT / 'router.py', '_AUTOMATION_STEP_SPECS')
        ids = [s[0] for s in specs]
        self.assertIn('codearts.checkin', ids)
        step = next(s for s in specs if s[0] == 'codearts.checkin')
        self.assertEqual(step[2], 'checkin')
        self.assertEqual(step[3], 'codearts')

    def test_trae_expiring_lists_packs_with_remaining_credits(self):
        import urllib.request
        class Resp:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self): return b'{"status":"ok"}'
        now = time.time()

        def pack(desc, expire_in, limit, used, hide=False):
            return {"display_desc": desc, "expire_time": int(now + expire_in * 86400),
                    "is_hide": hide,
                    "entitlement_base_info": {"quota": {"credits_limit": limit}},
                    "usage": ({"credits_amount": used} if used is not None else {})}

        account = {"uid": "…4052", "uidHash": "hash", "realm": "cn", "enabled": True,
                   "status": "ready", "account": {"username": "u***@example.com"},
                   "credits": {"remain": 2100, "limit": 2100, "checked_in": True},
                   "entitlement": {"ent_usage": {"user_entitlement_pack_list": [
                       pack("每月登录赠送", 11.4, 500, 128.0048),
                       pack("签到奖励", 30.4, 100, None),
                       pack("已用尽", 5, 100, 100),
                       pack("隐藏包", 3, 100, 0, hide=True),
                       {"display_desc": "无到期", "entitlement_base_info":
                        {"quota": {"credits_limit": 10}}},
                   ]}}}

        scope = isolated(ROOT / 'router.py',
                         {'platform_status', 'normalize_trae', '_known_num',
                          '_epoch_seconds', '_expiry_row', '_trae_pack_name',
                          '_trae_consumed_amount', '_codearts_workbuddy',
                          '_health_request', '_fra_is_engine'},
                         {'urllib': __import__('urllib.request'),
                          'time': time,
                          'CONFIG': {'upstreams': [{'name': 'trae',
                                                    'base_url': 'http://127.0.0.1:8791'}]},
                          '_inflight': {}, 'NORMALIZERS': {},
                          'normalize_buddy': lambda a: a,
                          '_urlopen': lambda req, timeout: Resp(),
                          '_append_spend_snapshot': lambda *a, **k: None,
                          '_trae_wallet_account': lambda raw, row: "4052",
                          'os': __import__('os'), 'HERE': str(ROOT),
                          'TRAE_SPEND_HISTORY': '',
                          'TRAE_REFRESH_INTERVAL': 600.0,
                          '_trae_refresh_at': {'ts': time.time()},
                          'engine_request': lambda up, method, path, body=None,
                                                    auth=None, timeout=None: {
                              "accounts": [account]}})
        scope['NORMALIZERS']['trae'] = scope['normalize_trae']
        out = scope['platform_status']({'name': 'trae',
                                        'base_url': 'http://127.0.0.1:8791'})
        names = [r['name'] for r in out['expiring']]
        # 隐藏包、已用尽包、无到期包都不进表
        self.assertEqual(names, ['每月登录赠送', '签到奖励'])
        self.assertEqual(out['expiring'][0]['account'], 'u***@example.com')
        self.assertEqual(out['expiring'][0]['remain'], 372.0)   # 500 - 128.0048
        self.assertEqual(out['expiring'][0]['days_left'], 11.4)
        self.assertEqual(out['expiring'][1]['remain'], 100.0)   # 未消耗 = 全额
        self.assertIsNone(out['expiring'][0]['burn_days'])

    def test_raccoon_points_audit_is_cached_and_backs_off_on_failure(self):
        calls = []
        state = {"fail": False}

        def fake(up, method, path, body=None, auth=None, timeout=None):
            calls.append(path)
            if state["fail"]:
                raise OSError("points down")
            return {"accounts": [{"uid": "u1", "audit": {"remain": 5, "expire": 1795622399}},
                                 {"uid": "u2"},  # 没有 audit 的账号不进映射
                                 "junk"]}

        scope = isolated(ROOT / 'router.py', {'_raccoon_points_audit'}, {
            'engine_request': fake, 'time': time,
            '_raccoon_points_lock': threading.Lock(),
            '_raccoon_points_cache': {'ts': 0.0, 'by_uid': {}, 'fail_ts': 0.0},
            'RACCOON_POINTS_TTL': 300.0, 'RACCOON_POINTS_FAIL_TTL': 60.0})
        audit = scope['_raccoon_points_audit']
        self.assertEqual(list(audit({'name': 'raccoon'})), ['u1'])
        audit({'name': 'raccoon'})
        # 第二次命中缓存：慢端点（400-660ms）不能每轮询都打一次
        self.assertEqual(len(calls), 1)
        # 失败后退避 60 秒：端点挂掉时每轮轮询都等一次超时的代价更高
        state["fail"] = True
        scope['_raccoon_points_cache'].update(ts=0.0, by_uid={}, fail_ts=0.0)
        self.assertEqual(audit({'name': 'raccoon'}), {})
        self.assertEqual(audit({'name': 'raccoon'}), {})
        self.assertEqual(len(calls), 2)
        # 退避窗口过后仍会重试，恢复后重新写入缓存
        scope['_raccoon_points_cache']['fail_ts'] = time.time() - 61
        state["fail"] = False
        self.assertEqual(list(audit({'name': 'raccoon'})), ['u1'])
        self.assertEqual(len(calls), 3)

    def test_platform_toggle_filters_catalog_and_routing(self):
        scope = isolated(ROOT / "router.py", {
            "public_catalog", "platform_enabled", "active_upstreams",
            "_disabled_platforms", "_public_name", "_hidden_set", "_model_hidden",
            "_wb_entry_locked", "_wb_realm_meta", "resolve_model",
            "_model_in_disabled_platform"},
            {"CONFIG": {"upstreams": [{"name": "qoder"}, {"name": "workbuddy"}],
                        "disabled_platforms": ["workbuddy"]},
             "upstream_rows": lambda up: [{"id": "m-" + up["name"]}],
             "_catalog_lock": threading.Lock(),
             "_catalog_cache": {"workbuddy": (time.time(), [{"id": "m-workbuddy"}])},
             "_catalog_pub_lock": threading.Lock(), "_catalog_pub_cache": {},
             "_catalog_pub_generation": 0,
             "_wb_paid_any": lambda: False})
        self.assertEqual([u["name"] for u in scope["active_upstreams"]()], ["qoder"])
        entries = scope["public_catalog"]()
        self.assertEqual([e["platform"] for e in entries], ["qoder"])
        err = scope["resolve_model"]("workbuddy/m-workbuddy")[3]
        self.assertIn("停用", err)
        err = scope["resolve_model"]("m-workbuddy")[3]
        self.assertIn("停用", err)

    def test_launch_spec_validation(self):
        scope = isolated(ROOT / "router.py", {"_launch_spec"},
                         {"os": __import__("os"), "HERE": str(ROOT)})
        fn = scope["_launch_spec"]
        self.assertEqual(fn({"launch": {"command": ["python", "x.py"]}})["command"],
                         ["python", "x.py"])
        shell = (["cmd.exe", "/c", "python"] if __import__("os").name == "nt"
                 else ["/bin/sh", "-c", "python"])
        self.assertEqual(fn({"launch": {"command": "python"}})["command"], shell)
        self.assertIsNone(fn({}))
        self.assertIsNone(fn({"launch": {"command": []}}))
        self.assertIsNone(fn({"launch": {"command": ["python"], "cwd": "Z:/no-such-dir"}}))
        self.assertEqual(fn({"launch": {"command": ["python"], "cwd": "."}})["cwd"],
                         str(ROOT))
        self.assertEqual(fn({"launch": {"command": ["python"], "timeout": 9999}})["timeout"], 180)
        self.assertEqual(fn({"launch": {"command": ["python"], "timeout": 1}})["timeout"], 5)
        self.assertEqual(fn({"launch": {"command": "x", "env": {"QD_NO_PAUSE": "1"}}})["env"],
                         {"QD_NO_PAUSE": "1"})
        self.assertIsNone(fn({"launch": {"command": "x", "env": {"A": 1}}}))

    def test_platform_toggle_persists_to_config(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text('{"upstreams":[],"disabled_platforms":[]}', encoding="utf-8")
            scope = isolated(ROOT / "router.py", {"_set_platform_enabled", "save_config"}, {
                "os": __import__("os"), "CONFIG_PATH": str(path),
                "CONFIG": {"upstreams": [], "disabled_platforms": []},
                "_config_lock": threading.RLock(),
                "_catalog_pub_lock": threading.Lock(), "_catalog_pub_cache": {},
                "_catalog_pub_generation": 0,
                "_estimate_lock": threading.Lock(),
                "_estimate_cache": {"ts": 0.0, "data": None},
                "_updates_lock": threading.Lock(),
                "_updates_cache": {"ts": 0.0, "data": None}})
            scope["_set_platform_enabled"]("qoder", False)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["disabled_platforms"],
                             ["qoder"])
            scope["_set_platform_enabled"]("qoder", True)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["disabled_platforms"],
                             [])

    def test_platforms_endpoint_lists_and_toggles(self):
        self.ns.update(
            CONFIG={"upstreams": [
                {"name": "qoder", "base_url": "http://127.0.0.1:8790"},
                {"name": "workbuddy", "base_url": "http://127.0.0.1:8788"}],
                "disabled_platforms": ["workbuddy"]},
            _platform_process=lambda up: {"managed": False, "running": False,
                                          "pid": None, "launch_configured": False})
        handler = object.__new__(self.ns["Handler"])
        sent = {}
        handler._send_json = lambda code, payload: sent.update(code=code, payload=payload)
        handler._deny = lambda code, message, *args: sent.update(code=code, error=message)
        handler.command = "GET"
        handler._api_platforms()
        self.assertEqual(sent["code"], 200)
        self.assertEqual([p["name"] for p in sent["payload"]["platforms"]],
                         ["qoder", "workbuddy"])
        self.assertFalse(sent["payload"]["platforms"][1]["enabled"])
        self.assertEqual(sent["payload"]["disabled"], ["workbuddy"])

        self.ns["_set_platform_enabled"] = lambda name, enabled: ["workbuddy"]
        self.ns["_stop_platform"] = lambda up, allow_external=False: {
            "ok": True, "stopped": True, "managed": False, "pid": 123}
        handler.command = "POST"
        handler._post_body = {"name": "qoder", "enabled": False}
        handler._api_platforms()
        self.assertEqual(sent["code"], 200)
        self.assertFalse(sent["payload"]["enabled"])
        self.assertTrue(sent["payload"]["process"]["stopped"])

        # 启用时自动启动引擎
        self.ns["_upstream_health"] = lambda up: False
        self.ns["_launch_spec"] = lambda up: {"command": ["python"], "cwd": None,
                                              "timeout": 30, "env": {}, "shell": False}
        self.ns["_start_platform"] = lambda up: {"ok": True, "started": True, "pid": 456}
        handler._post_body = {"name": "qoder", "enabled": True}
        handler._api_platforms()
        self.assertTrue(sent["payload"]["process"]["started"])

        # 保存启动命令（恢复真实校验）
        real_launch_spec = isolated(ROOT / "router.py", {"_launch_spec"},
                                    {"os": __import__("os"), "HERE": str(ROOT)})["_launch_spec"]
        self.ns["_launch_spec"] = real_launch_spec
        saved = {}
        self.ns["save_config"] = lambda: saved.update(done=True)
        handler._post_body = {"name": "qoder", "launch": {
            "command": "cmd /c start.bat", "cwd": str(ROOT)}}
        handler._api_platforms()
        self.assertTrue(sent["payload"]["launch_configured"])
        self.assertEqual(self.ns["CONFIG"]["upstreams"][0]["launch"]["command"],
                         "cmd /c start.bat")
        self.assertTrue(saved.get("done"))

    def test_stop_managed_keeps_record_when_process_survives(self):
        class Proc:
            pid = 778
            def poll(self): return None
            def wait(self, timeout=None): return None
        proc = Proc()
        managed = {"p": proc}
        scope = isolated(ROOT / "router.py", {"_stop_platform", "_stop_platform_locked",
                                             "_command_matches_engine", "_codearts_workbuddy"}, {
            "_proc_lock": threading.Lock(), "_managed_procs": managed,
            "_platform_op_lock": lambda name: threading.Lock(),
            "_kill_tree": lambda pid: None,
            "subprocess": __import__("subprocess"),
            "log": lambda *_: None})
        out = scope["_stop_platform"]({"name": "p"}, allow_external=False)
        self.assertFalse(out["ok"])
        self.assertFalse(out["stopped"])
        self.assertIs(managed["p"], proc)

    def test_stop_external_verifies_process_identity(self):
        killed = []
        pids = [4321, 4321, None]
        scope = isolated(ROOT / "router.py", {"_stop_platform", "_stop_platform_locked",
                                             "_command_matches_engine", "_codearts_workbuddy"}, {
            "_proc_lock": threading.Lock(), "_managed_procs": {},
            "urlsplit": __import__("urllib.parse", fromlist=["urlsplit"]).urlsplit,
            "os": __import__("os"), "time": time, "log": lambda *_: None,
            "_port_listener_pid": lambda port, host=None: pids.pop(0) if pids else None,
            "_platform_op_lock": lambda name: threading.Lock(),
            "_process_command_line": lambda pid: "python qoder_proxy.py --port 8790",
            "_engine_identity_tokens": lambda up: {"qoder_proxy.py"},
            "subprocess": __import__("subprocess"),
            "os_name": "nt",
            "_kill_tree": lambda pid: killed.append(pid),
            "_platform_op_lock": lambda name: threading.Lock()})
        fn = scope["_stop_platform"]
        out = fn({"name": "qoder", "base_url": "http://127.0.0.1:8790"},
                 allow_external=True)
        self.assertTrue(out["ok"])
        self.assertEqual(killed, [4321])
        killed.clear()
        pids[:] = [4321, 4321]
        scope["_process_command_line"] = lambda pid: "python other.py"
        out = fn({"name": "qoder", "base_url": "http://127.0.0.1:8790"},
                 allow_external=True)
        self.assertFalse(out["ok"])
        self.assertEqual(killed, [])

    def test_missing_result_ok_is_not_success(self):
        status=self.ns['_action_status']
        missing=status({'results':[{'uid':'a'},{'ok':True}]})
        self.assertFalse(missing['ok'])
        self.assertTrue(missing['partial'])
        self.assertEqual(missing['unknown'],1)
        self.assertIn('ok', missing['error'])
        self.assertFalse(status({'results':[{'uid':'a'}]})['ok'])
        self.assertTrue(status({'results':[{'ok':True}]})['ok'])
        self.assertTrue(status({'ok':True,'accounts':[{'error':'snapshot'}]})['ok'])

    def test_checkin_zero_of_n_is_not_ok(self):
        from unittest.mock import Mock
        self.ns.update(CONFIG={'upstreams':[{'name':'qoder'}]},
                       CHECKIN_PATHS={'qoder':('/accounts/checkin','panel')},
                       _checkin_timeout=lambda name: 15)
        for payload, expected_ok, expected_partial in (
                ({'results':[{'uid':'a'},{'ok':False}]}, False, False),
                ({'results':[{'ok':True},{'ok':False}]}, False, True),
                ({'results':[{'ok':True}]}, True, False)):
            handler=object.__new__(self.ns['Handler'])
            handler._send_json=Mock(); handler._deny=Mock()
            self.ns['engine_request']=Mock(return_value=payload)
            handler._api_checkin('qoder')
            body=handler._send_json.call_args.args[1]
            self.assertEqual(body['ok'], expected_ok)
            self.assertEqual(body['partial'], expected_partial)
            self.assertEqual((body['checked'],body['total']),
                             (self.ns['_checkin_tally'](payload)))
            if not expected_ok:
                self.assertFalse(body['ok'] is True)

    def post(self, path, raw=b'{}', lengths=None, transfer=None):
        from email.message import Message
        from unittest.mock import Mock
        obj = object.__new__(self.ns['Handler'])
        obj.path, obj.command, obj.close_connection = path, 'POST', False
        obj.headers = Message()
        for length in lengths if lengths is not None else [str(len(raw))]:
            obj.headers['Content-Length'] = length
        if transfer:
            obj.headers['Transfer-Encoding'] = transfer
        obj.rfile = io.BytesIO(raw)
        obj._authorized = lambda: True
        obj._deny = Mock()
        for name in ('_api_checkin', '_api_qwenwork_reimport', '_api_tasks_post', '_api_login_start'):
            setattr(obj, name, Mock())
        return obj

    def test_multipart_rejection_closes_unread_connection(self):
        from unittest.mock import Mock
        body = b'--boundary\r\nfile content\r\nGET /v1/models HTTP/1.1\r\n\r\n'
        handler = self.post('/v1/images/edits', body)
        handler.headers['Content-Type'] = 'multipart/form-data; boundary=boundary'
        handler._media_post = Mock()
        handler.do_POST()
        handler._deny.assert_called_once()
        self.assertEqual(handler._deny.call_args.args[0], 400)
        self.assertTrue(handler.close_connection)
        self.assertEqual(handler.rfile.tell(), 0)
        handler._media_post.assert_not_called()

    def test_raccoon_billing_link_preserves_title_and_relay(self):
        import contextlib
        from unittest.mock import Mock
        for platform, path, title, stream in (
                ('raccoon', '/v1/chat/completions', None, False),
                ('raccoon', '/v1/chat/completions', None, True),
                ('raccoon', '/v1/chat/completions', 'Client title', True),
                ('raccoon', '/v1/responses', None, False),
                ('qoder', '/v1/chat/completions', None, False)):
            with self.subTest(platform=platform, path=path, title=title, stream=stream):
                request = {'model': platform + '/m', 'messages': [], 'stream': stream}
                if title is not None:
                    request['title'] = title
                forward = Mock(return_value=(200, {'X-Request-Id': 'engine-request'},
                                             iter([b'data: [DONE]\n\n']) if stream else b'{}'))
                record = Mock()
                self.ns.update(resolve_model=lambda _: ({'name': platform}, 'm', platform + '/m', None),
                               forward=forward, _record_raccoon_billing_link=record,
                               _platform_inflight=lambda _: contextlib.nullcontext())
                handler = self.post(path, json.dumps(request).encode())
                handler._relay_json = Mock()
                handler._relay_stream = Mock()
                handler.do_POST()
                forward.assert_called_once()
                sent = json.loads(forward.call_args.args[3])
                self.assertEqual(sent['model'], 'm')
                self.assertEqual(sent['messages'], [])
                if platform == 'raccoon' and path.endswith('/chat/completions') and title is None:
                    self.assertRegex(sent['title'], r'^gw-[a-f0-9]{32}$')
                    record.assert_called_once()
                    self.assertEqual(record.call_args.args[:3], ('engine-request', sent['title'], 'm'))
                else:
                    self.assertEqual(sent.get('title'), title)
                    record.assert_not_called()
                (handler._relay_stream if stream else handler._relay_json).assert_called_once()
                (handler._relay_json if stream else handler._relay_stream).assert_not_called()

    def test_raccoon_session_key_injected_as_x_session_id(self):
        """同一会话必须粘住一个账号：网关派生稳定的 X-Session-Id。

        ZCode 不发会话头，引擎的前缀指纹被 system 里的时间戳打穿（命中率 ~44%），
        同一会话在两个账号间轮番。网关用「第一条 user 消息」派生键——system 每轮
        都变但首问不变；覆盖客户端自带头，保证键由网关统一。
        """
        import contextlib
        from unittest.mock import Mock

        def run_case(first_user, system_text, client_header=None):
            request = {'model': 'raccoon/m',
                       'messages': [{'role': 'system', 'content': system_text},
                                    {'role': 'user', 'content': first_user}]}
            forward = Mock(return_value=(200, {}, b'{}'))
            self.ns.update(resolve_model=lambda _: ({'name': 'raccoon'}, 'm', 'raccoon/m', None),
                           forward=forward, _record_raccoon_billing_link=Mock(),
                           _platform_inflight=lambda _: contextlib.nullcontext())
            handler = self.post('/v1/chat/completions', json.dumps(request).encode())
            if client_header:
                handler.headers['X-Session-Id'] = client_header
            handler._relay_json = Mock()
            handler.do_POST()
            headers = forward.call_args.args[4]
            return headers.get('X-Session-Id') or ''

        # 同一会话：system 每轮都变（时间戳/目录），首问不变 → 键稳定
        sid_a = run_case('帮我写个爬虫', '当前时间 2026-11-22 10:00，cwd=/a')
        sid_b = run_case('帮我写个爬虫', '当前时间 2026-11-22 10:05，cwd=/a')
        self.assertTrue(sid_a.startswith('gw-'))
        self.assertEqual(sid_a, sid_b, 'same conversation must keep one session key')
        # 不同首问 → 新会话新键
        sid_c = run_case('查一下天气', '当前时间 2026-11-22 10:00，cwd=/a')
        self.assertNotEqual(sid_c, sid_a)
        # 客户端自带的 X-Session-Id 被网关派生键覆盖
        overridden = run_case('帮我写个爬虫', 'sys', client_header='client-key')
        self.assertNotEqual(overridden, 'client-key')
        self.assertTrue(overridden.startswith('gw-'))

    def test_invalid_bodies_never_dispatch(self):
        paths = ['/api/checkin/workbuddy', '/api/qwenwork/reimport',
                 '/api/tasks/run/workbuddy', '/api/login/start/qoder']
        cases = [(b'{}', ['9'], None), (b'{}', ['2', '2'], None),
                 (b'{}', ['2'], 'chunked'), (b'{}', ['-1'], None),
                 (b'{}', ['33554433'], None), (b'[]', None, None),
                 (b'false', None, None), (b'null', None, None), (b'{', None, None)]
        for path in paths:
            for raw, lengths, transfer in cases:
                with self.subTest(path=path, raw=raw, lengths=lengths):
                    obj = self.post(path, raw, lengths, transfer)
                    obj.do_POST()
                    obj._deny.assert_called_once()
                    for name in ('_api_checkin', '_api_qwenwork_reimport', '_api_tasks_post', '_api_login_start'):
                        getattr(obj, name).assert_not_called()
                    if lengths is not None:
                        self.assertTrue(obj.close_connection)

    def test_absolute_request_target_is_normalized(self):
        from unittest.mock import Mock
        self.ns['CONFIG'] = {'api_key': 'synthetic-only'}
        handler = object.__new__(self.ns['Handler'])
        handler.headers = {'x-api-key': 'synthetic-only'}
        handler._models = Mock()
        handler._deny = Mock()
        handler.path = 'http://127.0.0.1:8787/v1/models?x=1'
        handler.do_GET()
        handler._models.assert_called_once()
        handler._deny.assert_not_called()

    def test_chunked_json_is_decoded_before_dispatch(self):
        body = b'{}'
        wire = f'{len(body):x}\r\n'.encode() + body + b'\r\n0\r\n\r\n'
        obj = self.post('/api/checkin/workbuddy', wire, lengths=[], transfer='chunked')
        obj.do_POST()
        obj._api_checkin.assert_called_once_with('workbuddy')
        obj._deny.assert_not_called()

    def test_anthropic_auth_error_shape(self):
        from unittest.mock import Mock
        self.ns['CONFIG'] = {'api_key': 'synthetic-only'}
        handler = self.post('/v1/messages', b'{}')
        handler._authorized = lambda: False
        handler._send_json = Mock()
        handler._deny = self.ns['Handler']._deny.__get__(handler)
        handler.do_POST()
        code, payload = handler._send_json.call_args.args[:2]
        self.assertEqual(code, 401)
        self.assertEqual(payload.get('type'), 'error')
        self.assertEqual(payload['error']['type'], 'authentication_error')

    def test_body_timeout_and_early_return(self):
        from unittest.mock import Mock
        obj = self.post('/api/checkin/workbuddy')
        obj.rfile = Mock()
        obj.rfile.read.side_effect = TimeoutError()
        obj.do_POST()
        self.assertTrue(obj.close_connection)
        obj._api_checkin.assert_not_called()
        obj = self.post('/unknown', b'{}')
        obj.do_POST()
        self.assertEqual(obj.rfile.tell(), 2)
        self.assertEqual(obj._deny.call_args.args[0], 404)

    def test_valid_and_empty_body_dispatch_once(self):
        for raw in (b'{}', b''):
            obj = self.post('/api/checkin/workbuddy', raw)
            obj.do_POST()
            obj._api_checkin.assert_called_once_with('workbuddy')
            obj._deny.assert_not_called()

    def test_model_type_rejected_before_resolution(self):
        from unittest.mock import Mock
        self.ns['resolve_model'] = Mock(side_effect=AssertionError('must not resolve'))
        for model in ([], {}, 12, False, None):
            obj = self.post('/v1/chat/completions', json.dumps({'model':model}).encode())
            obj.do_POST()
            self.assertEqual(obj._deny.call_args.args[0], 400)
        self.ns['resolve_model'].assert_not_called()

    def test_wb_lock_only_applies_to_wb(self):
        from unittest.mock import Mock
        scope = isolated(ROOT / 'router.py', {'_wb_entry_locked'},
            {'CONFIG':{'hide_pro_locked':True}, '_wb_realm_meta':Mock(return_value={'shared':{'pro':['cn']}}),
             '_wb_usable_realms':lambda _: [], '_wb_paid_any':lambda:False})
        for platform in ('qoder', 'qwenwork'):
            self.assertFalse(scope['_wb_entry_locked']({'platform':platform, 'upstream':'shared','requires_pro':True}))
        scope['_wb_realm_meta'].assert_not_called()
        self.assertTrue(scope['_wb_entry_locked']({'platform':'workbuddy','upstream':'shared'}))

    def test_redirect_never_reaches_second_origin(self):
        import urllib.request
        import urllib.error
        from email.message import Message
        scope = isolated(ROOT / 'router.py', {'_NoRedirect'}, {'urllib':__import__('urllib')})
        class Transport(urllib.request.HTTPHandler):
            def __init__(self, code):
                super().__init__()
                self.calls, self.code = [], code
            def http_open(self, req):
                self.calls.append(req.full_url)
                headers = Message()
                headers['Location'] = 'http://other.invalid/stolen'
                response = urllib.response.addinfourl(io.BytesIO(b''), headers, req.full_url, self.code)
                response.msg = 'Redirect'
                return response
        for code in (301, 302, 303, 307, 308):
            transport = Transport(code)
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), scope['_NoRedirect'](), transport)
            request = urllib.request.Request('http://127.0.0.1/local',
                headers={'Authorization':'synthetic', 'X-Panel-Token':'synthetic'})
            with self.assertRaises(urllib.error.HTTPError):
                from unittest.mock import patch
                with patch('socket.create_connection', side_effect=AssertionError('offline test attempted socket')):
                    opener.open(request)
            self.assertEqual(transport.calls, ['http://127.0.0.1/local'])

    def test_audit_response_contracts(self):
        import urllib.request
        scope = isolated(ROOT / 'audit_platform.py', {'valid_response','run_checks'}, {'urllib':__import__('urllib')})
        valid = scope['valid_response']
        fixtures = {'/health':{'ok':True,'version':'test','platforms':{'fake':True}},
                    '/api/ping':{'ok':True}, '/api/catalog':{'ok':True,'items':[]},
                    '/v1/models':{'object':'list','data':[]},
                    '/api/gwconfig':{'ok':True,'hide_pro_locked':True,'wb_dual_prefer':'auto','wb_realms':{}}}
        for path, data in fixtures.items():
            self.assertTrue(valid(path, 200, 200, data))
            for bad in ({}, [], None, {'error':'failure'}):
                self.assertFalse(valid(path, 200, 200, bad))
            self.assertFalse(valid(path, 503, 200, data))
        self.assertTrue(valid('/api/ping',401,401,{'error':{'message':'denied'}}))
        calls=[]
        class Opener:
            def open(self, request, timeout):
                calls.append(request.full_url)
                response = io.BytesIO(b'{}')
                response.code = 401 if len(calls)==2 else 200
                return response
        from contextlib import redirect_stdout
        with redirect_stdout(io.StringIO()):
            self.assertEqual(scope['run_checks']('http://127.0.0.1', 'synthetic', Opener()), 1)
        self.assertEqual(len(calls),6)
        self.assertTrue(all(url.split('127.0.0.1')[1] in fixtures for url in calls))

    def test_audit_local_opener_bypasses_proxy(self):
        import os
        import urllib.request
        from unittest.mock import patch
        scope = isolated(ROOT / 'audit_platform.py', {'_NoRedirect', 'local_opener'},
                         {'urllib': __import__('urllib')})
        env = {'HTTP_PROXY':'http://proxy.invalid:9', 'HTTPS_PROXY':'http://proxy.invalid:9',
               'http_proxy':'http://proxy.invalid:9', 'https_proxy':'http://proxy.invalid:9'}
        with patch.dict(os.environ, env, clear=False):
            opener = scope['local_opener']()
            default = urllib.request.build_opener()
        proxies = [h for h in opener.handlers if isinstance(h, urllib.request.ProxyHandler)]
        # An empty ProxyHandler replaces the default one, so no proxy route exists at all.
        self.assertEqual(proxies, [])
        self.assertTrue(any(isinstance(h, urllib.request.ProxyHandler) for h in default.handlers))
        self.assertTrue(any(isinstance(h, scope['_NoRedirect']) for h in opener.handlers))

    def test_raw_media_download_does_not_require_sse(self):
        class Response:
            status = 200
            def getheaders(self): return [('content-type', 'video/mp4')]
            def read(self): raise AssertionError('video must not be buffered')
            def read1(self, size):
                if getattr(self, 'sent', False): return b''
                self.sent = True
                return b'video-bytes'
        class Connection:
            def request(self, *args, **kwargs):
                self.headers = kwargs['headers']
            def getresponse(self): return Response()
            def close(self): self.closed = True
        conn = Connection()
        self.ns.update(_connect=lambda *_, **__: conn, _upstream_headers=lambda *_, **__: {},
                       _upstream_path=lambda _, p:p, HOP_HEADERS=set())
        status, headers, chunks = self.ns['forward']({}, 'GET', '/', None, {}, 'raw')
        self.assertEqual(status, 200)
        self.assertEqual(headers['Content-Type'], 'video/mp4')
        self.assertNotEqual(conn.headers.get('Accept'), 'text/event-stream')
        self.assertEqual(b''.join(chunks), b'video-bytes')
        self.assertTrue(conn.closed)

    def test_media_model_resolution(self):
        scope = isolated(ROOT / "router.py", {"resolve_media_model", "_media_supports_tag"}, {
            "_media_supports_tag": self.ns["_media_supports_tag"],
            "CONFIG": {"upstreams": [{"name": "workbuddy"}]},
            "platform_enabled": lambda name: True,
            "public_media_catalog": lambda force=False: [
                {"public": "kling-video-v3", "id": "kling-video-v3",
                 "tags": ["text-to-video"], "kind": "video", "available": True},
                {"public": "hy-image-3.5", "id": "hy-image-3.5",
                 "tags": ["text-to-image"], "kind": "image", "available": False}],
            "_model_hidden": lambda platform, model: model == "hy-image-3.5"})
        fn = scope["resolve_media_model"]
        self.assertEqual(fn("workbuddy/kling-video-v3")[1], "kling-video-v3")
        self.assertEqual(fn("kling-video-v3")[2], "kling-video-v3")
        self.assertIn("隐藏", fn("workbuddy/hy-image-3.5")[3])
        self.assertIn("未知媒体平台", fn("qoder/kling-video-v3")[3])
        self.assertIn("未知媒体模型", fn("not-a-media-model")[3])
        up, upstream, facing, err = fn("")
        self.assertIs(up, scope["CONFIG"]["upstreams"][0])
        self.assertEqual((upstream, facing, err), ("kling-video-v3", "workbuddy/kling-video-v3", None))
        self.assertIsNone(fn("", "text-to-image")[0])
        scope["_model_hidden"] = lambda platform, model: False
        self.assertIn("当前媒体出口", fn("hy-image-3.5")[3])
        self.assertIn("不支持", fn("kling-video-v3", "text-to-image")[3])
        scope["_model_hidden"] = lambda platform, model: True
        self.assertIsNone(fn("")[0])

    def test_media_routes_raccoon_images(self):
        scope = isolated(ROOT / "router.py", {"resolve_media_model", "_media_supports_tag"}, {
            "_media_supports_tag": self.ns["_media_supports_tag"],
            "CONFIG": {"upstreams": [{"name": "workbuddy"}, {"name": "raccoon"}]},
            "platform_enabled": lambda name: True,
            "public_media_catalog": lambda force=False: [
                {"public": "wb-img", "platform": "workbuddy",
                 "tags": ["text-to-image"], "kind": "image", "available": True},
                {"public": "raccoon-image-gen", "platform": "raccoon",
                 "tags": ["text-to-image", "image-to-image"], "kind": "image",
                 "available": True,
                 "aliases": ["raccoon-image-gen", "gpt-image-1"]}],
            "_model_hidden": lambda platform, model: False})
        fn = scope["resolve_media_model"]
        up, wanted, facing, err = fn("raccoon/gpt-image-1", "text-to-image")
        self.assertEqual((up["name"], wanted, facing, err),
                         ("raccoon", "gpt-image-1", "raccoon/gpt-image-1", None))
        up, wanted, facing, err = fn("raccoon/raccoon-image-gen", "image-to-image")
        self.assertEqual((up["name"], wanted, err), ("raccoon", "raccoon-image-gen", None))
        self.assertIn("不支持", fn("raccoon/raccoon-image-gen", "text-to-video")[3])

    def test_raccoon_image_price_from_bills(self):
        calls = []

        def fake(up, path, timeout=None):
            calls.append(path)
            if path.endswith("/overview"):
                return {"accounts": [{"uid": "u1"}]}
            return {"bills": [
                {"created_at": "2026-11-19T01:38:52+08:00", "points": -20,
                 "event_name": "任务消耗 · 图片生成"},
                {"created_at": "2026-11-19T01:30:00+08:00", "points": -4,
                 "event_name": "对话消耗"},
            ]}

        scope = isolated(ROOT / "router.py", {"_raccoon_image_price"}, {
            "_media_panel_request": fake,
            "_raccoon_price_lock": threading.Lock(),
            "_raccoon_price_cache": {"ts": 0.0, "price": None},
            "RACCOON_PRICE_TTL": 300,
            "quote": quote})
        self.assertEqual(scope["_raccoon_image_price"]({"name": "raccoon"}), 20)
        self.assertEqual(len(calls), 2)
        # 缓存命中后不再打引擎
        self.assertEqual(scope["_raccoon_image_price"]({"name": "raccoon"}), 20)
        self.assertEqual(len(calls), 2)
        # 没有图片账单时返回 None，不猜
        scope["_raccoon_price_cache"].update(ts=0.0, price=None)
        scope["_media_panel_request"] = lambda up, path, timeout=None: (
            {"accounts": [{"uid": "u1"}]} if str(path).endswith("/overview")
            else {"bills": [{"created_at": "2026-11-19T01:30:00+08:00",
                             "points": -4, "event_name": "对话消耗"}]})
        self.assertIsNone(scope["_raccoon_image_price"]({"name": "raccoon"}))

    def test_raccoon_image_price_skips_failed_account(self):
        calls = []

        def fake(up, path, timeout=None):
            calls.append(path)
            if path.endswith("/overview"):
                return {"accounts": [{"uid": "u1"}, {"uid": "u2"}]}
            if "/u1/" in path:
                raise OSError("boom")
            return {"bills": [{"created_at": "2026-11-19T01:38:52+08:00", "points": -20,
                               "event_name": "任务消耗 · 图片生成"}]}

        scope = isolated(ROOT / "router.py", {"_raccoon_image_price"}, {
            "_media_panel_request": fake,
            "_raccoon_price_lock": threading.Lock(),
            "_raccoon_price_cache": {"ts": 0.0, "price": None},
            "RACCOON_PRICE_TTL": 300,
            "quote": quote})
        # 单账号账单失败只跳过该账号：不能中止整轮并把 None 缓存 5 分钟
        self.assertEqual(scope["_raccoon_image_price"]({"name": "raccoon"}), 20)
        self.assertEqual(sum(1 for p in calls if "/u1/" in p or "/u2/" in p), 2)

    def test_raccoon_media_fetch_unreachable_and_aliases(self):
        scope = isolated(ROOT / "router.py", {"_raccoon_media_fetch"}, {
            "CONFIG": {"upstreams": [{"name": "raccoon"}]},
            "platform_enabled": lambda name: True,
            "_upstream_by_name": lambda name: {"name": "raccoon"},
            "_media_model_rows": lambda up: None,
            "_raccoon_image_price": lambda up: None,
            "_raccoon_media_lock": threading.Lock(),
            "_raccoon_media_cache": {"ts": 0.0, "models": [], "errors": {}},
            "RACCOON_MEDIA_TTL": 30})
        # 引擎不可达（upstream_rows 返回 None）必须显式报错，而不是静默变空
        models, errors = scope["_raccoon_media_fetch"](force=True)
        self.assertEqual(models, [])
        self.assertIn("不可达", errors.get("active", ""))
        # 目录恢复：规范 id 排最前、其余保持引擎顺序；别名登记在规范行上供 fallback
        scope["_media_model_rows"] = lambda up: [
            {"id": "dall-e-2", "capabilities": {"image": True}},
            {"id": "raccoon-image-gen", "capabilities": {"image": True}},
            {"id": "gpt-image-1", "capabilities": {"image": True}}]
        models, errors = scope["_raccoon_media_fetch"](force=True)
        self.assertEqual(errors, {})
        self.assertEqual([m["id"] for m in models],
                         ["raccoon-image-gen", "dall-e-2", "gpt-image-1"])
        self.assertEqual(models[0]["aliases"], ["dall-e-2", "gpt-image-1"])
        self.assertEqual(models[1]["aliases"], [])

    def test_raccoon_image_count_is_not_silently_dropped(self):
        from unittest.mock import Mock

        handler = object.__new__(self.ns['Handler'])
        handler.path = '/v1/images/generations'
        handler.headers = {}
        handler._send_json = Mock()
        handler._relay_media_json = Mock()
        forward = Mock(return_value=(200, {}, b'{"ok":true}'))
        self.ns.update(resolve_media_model=lambda model, tag: (
                           {'name': 'raccoon'}, 'gpt-image-1', model, None),
                       forward=forward, log=lambda *_: None)
        handler._post_body = {'model': 'raccoon/gpt-image-1', 'prompt': 'synthetic', 'n': 2}
        handler._deny = Mock()
        handler._media_post()
        handler._deny.assert_called_once()
        self.assertEqual(handler._deny.call_args.args[0], 400)
        self.assertIn('不支持一次生成多张', handler._deny.call_args.args[1])
        forward.assert_not_called()

        handler._send_json.reset_mock()
        handler._relay_media_json.reset_mock()
        handler._deny.reset_mock()
        handler._post_body = {'model': 'raccoon/gpt-image-1', 'prompt': 'synthetic', 'n': 1}
        handler._media_post()
        body = json.loads(forward.call_args.args[3])
        self.assertNotIn('n', body)
        self.assertEqual(handler._relay_media_json.call_args.args[0], 200)

    def test_media_multipart_rejected(self):
        fn = self.ns["_media_multipart_reject"]
        self.assertTrue(fn("/v1/images/edits", "multipart/form-data; boundary=x"))
        self.assertTrue(fn("/images/edits", "multipart/form-data"))
        self.assertTrue(fn("/v1/videos", "multipart/form-data"))
        self.assertFalse(fn("/v1/images/edits", "application/json"))
        self.assertFalse(fn("/v1/chat/completions", "multipart/form-data"))
        self.assertFalse(fn("/api/checkin/workbuddy", "multipart/form-data"))

    def test_wb_claim_query_business_error_is_not_skipped(self):
        accounts = [{"uid": "u", "realm": "cn", "enabled": True}]
        def fake(up, method, path, body=None, **kwargs):
            if path.startswith('/accounts'):
                return {'accounts': accounts}
            if path == '/tasks?uid=u':
                return {'ok': False, 'error': '任务服务不可用'}
            raise AssertionError(path)
        scope = isolated(ROOT / 'router.py', {'Handler', '_num', '_action_status'},
                         {'engine_request': fake, 'json': json, 'log': lambda *_: None})
        obj = object.__new__(scope['Handler'])
        result = scope['Handler']._wb_claim_all(obj, {}, {})
        self.assertFalse(scope['_action_status'](result)['ok'])
        self.assertEqual(result['accounts'][0]['error'], '任务服务不可用')
        self.assertNotIn('skipped', result['accounts'][0])

    def test_media_capability_stays_realm_specific(self):
        import urllib.request  # ensure package submodule is available to isolated handler
        payloads = {
            "cn": {"models": [
                {"id": "kling-video-v3", "name": "Kling", "tags": ["text-to-video"],
                 "videoGeneration": {"maxSeconds": 15}, "creditPerSecondCeiling": 26.0},
                {"id": "hunyuan-image-alpha", "tags": ["text-to-image"],
                 "creditPerImage": 6.0}]},
            "intl": {"models": [
                {"id": "kling-video-v3", "name": "Kling", "tags": ["image-to-video"]},
                {"id": "hy-image-3.5", "tags": ["text-to-image"],
                 "creditPerImage": 6.0, "creditPerImageMeasured": True}]},
        }

        class Resp:
            def __init__(self, data): self.data = data
            def read(self): return json.dumps(self.data).encode()
            def __enter__(self): return self
            def __exit__(self, *exc): return False

        def fake_urlopen(req, timeout):
            realm = "intl" if "realm=intl" in req.full_url else "cn"
            return Resp(dict(payloads[realm], realm=realm))

        scope = isolated(ROOT / "router.py", {"_wb_media_fetch"}, {
            "CONFIG": {"upstreams": [{"name": "workbuddy",
                                      "base_url": "http://127.0.0.1:8788"}]},
            "WB_MEDIA_REALMS": ("cn", "intl"), "WB_MEDIA_TTL": 30.0,
            "_wb_media_lock": threading.Lock(),
            "_wb_media_cache": {"ts": 0.0, "models": [], "errors": {}},
            "_upstream_headers": lambda up, extra=None: {},
            "_urlopen": fake_urlopen,
            "urllib": __import__("urllib"),
            "_known_num": self.ns["_known_num"]})
        models, errors = scope["_wb_media_fetch"](force=True)
        by_id = {m["id"]: m for m in models}
        self.assertEqual(errors, {})
        self.assertEqual(by_id["kling-video-v3"]["realms"], ["cn", "intl"])
        self.assertEqual(by_id["kling-video-v3"]["kind"], "video")
        self.assertEqual(by_id["kling-video-v3"]["tags_by_realm"], {
            "cn": ["text-to-video"], "intl": ["image-to-video"]})
        self.assertEqual(by_id["hunyuan-image-alpha"]["realms"], ["cn"])
        self.assertEqual(by_id["hy-image-3.5"]["realms"], ["intl"])
        self.assertEqual(by_id["hy-image-3.5"]["kind"], "image")

    def test_media_urls_are_absolute(self):
        self.ns["CONFIG"] = {"listen_port": 8787}
        obj = object.__new__(self.ns["Handler"])
        out = obj._media_rewrite(
            {"model": "kling-video-v3", "url": "/v1/videos/a/content?t=1",
             "tasks": [{"url": "/v1/videos/b/content?t=2"}]},
            "workbuddy/kling-video-v3")
        self.assertEqual(out["model"], "workbuddy/kling-video-v3")
        from urllib.parse import urlsplit
        target = urlsplit(out["url"])
        self.assertEqual(target.netloc, "127.0.0.1:8787")
        self.assertTrue(self.ns["_media_download_allowed"](target.path + '?' + target.query))
        self.assertFalse(self.ns["_media_download_allowed"](
            (target.path + '?' + target.query).replace('/a/content', '/other/content')))
        self.assertFalse(self.ns["_media_download_allowed"]('/v1/videos/a/content?t=1'))
        self.assertIn('gw_sig=', out["tasks"][0]["url"])
        obj.path = target.path + '?' + target.query
        obj._authorized = lambda: False
        calls = []
        obj._media_video_get = lambda: calls.append('download')
        obj.do_GET()
        self.assertEqual(calls, ['download'])

    def test_claim_scans_all_active_accounts(self):
        accounts = [
            {"uid": "a", "nickname": "A", "realm": "cn", "enabled": True, "tasksEnabled": True},
            {"uid": "b", "nickname": "B", "realm": "cn", "enabled": True},
            {"uid": "c", "nickname": "C", "realm": "intl", "enabled": True},
        ]
        tasks = {
            "a": [{"task_code": "daily", "status": "accepted", "current": 1, "target": 1}],
            "b": [{"task_code": "later", "status": "accepted", "current": 0, "target": 1}],
        }
        claims, queried = [], []

        def fake_engine(up, method, path, body=None, **kwargs):
            if path.startswith("/accounts"):
                return {"accounts": accounts}
            if path.startswith("/tasks?uid="):
                uid = path.split("uid=")[-1]
                queried.append(uid)
                return {"tasks": tasks.get(uid, [])}
            if path == "/tasks/claim":
                claims.append(body)
                return {"ok": True, "credit": 5}
            raise AssertionError(path)

        scope = isolated(ROOT / "router.py", {"Handler", "_num"}, {
            "engine_request": fake_engine, "json": json, "log": lambda *_: None})
        obj = object.__new__(scope["Handler"])
        result = scope["Handler"]._wb_claim_all(obj, {"name": "workbuddy"}, {})
        self.assertEqual(queried, ["a", "b"])
        self.assertEqual(claims, [{"uid": "a", "code": "daily"}])
        self.assertEqual(result["claimed"][0]["uid"], "a")
        self.assertTrue(any(row.get("skipped") for row in result["accounts"]))
        self.assertTrue(self.ns["_action_status"](result)["ok"])
        tasks["b"] = None
        original_engine = scope["engine_request"]
        def failing_engine(up, method, path, body=None, **kwargs):
            if path == '/tasks?uid=b':
                raise TimeoutError('task snapshot unavailable')
            return original_engine(up, method, path, body, **kwargs)
        scope["engine_request"] = failing_engine
        result = obj._wb_claim_all({"name": "workbuddy"}, {})
        status = self.ns["_action_status"](result)
        self.assertFalse(status['ok'])
        self.assertTrue(status['partial'])
        self.assertIn('unavailable', status['error'])

    def test_workbuddy_mirror_fallback(self):
        seen = []
        scope = isolated(ROOT / "router.py", {"_wb_mirror_update", "_ver_tuple"}, {
            "CONFIG": {"wb_update_mirror": "custom/mirror"},
            "WB_UPDATE_MIRRORS": ("default/mirror",),
            "_REPO_RE": re.compile(r"^[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$"),
            "_github_latest": lambda repo: seen.append(repo) or "v2.1.3"})
        row = {"current": "2.1.3", "latest": None, "source": "engine",
               "error": "引擎更新检测失败: HTTP 404"}
        self.assertTrue(scope["_wb_mirror_update"](row))
        self.assertEqual(seen, ["custom/mirror"])
        self.assertEqual(row["latest"], "v2.1.3")
        self.assertFalse(row["has_update"])
        self.assertTrue(row["mirror"])
        self.assertEqual(row["source"], "mirror:custom/mirror")

    def test_tail_log_reads_only_tail(self):
        import os
        import tempfile
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False) as fh:
            for i in range(5000):
                fh.write(f"line {i} API Key: secret\n")
            path = fh.name
        try:
            scope = isolated(ROOT / "router.py", {"tail_log"},
                             {"LOG_PATH": path, "os": os})
            rows = scope["tail_log"](3)
            self.assertEqual(len(rows), 3)
            self.assertIn("line 4999", rows[-1])
            self.assertIn("[redacted]", rows[-1])
            self.assertNotIn("secret", rows[-1])

            handler_scope = isolated(
                ROOT / "router.py",
                {"Handler", "tail_log", "_request_target"},
                {"LOG_PATH": path, "os": os,
                 "urlsplit": __import__("urllib.parse", fromlist=["urlsplit"]).urlsplit,
                 "_media_download_allowed": lambda *_: False})
            from unittest.mock import Mock
            handler = object.__new__(handler_scope["Handler"])
            handler.path = "/api/logs"
            handler._authorized = lambda: True
            handler._send_json = Mock()
            handler.do_GET()
            handler._send_json.assert_called_once()
            code, payload = handler._send_json.call_args.args[:2]
            self.assertEqual(code, 200)
            lines = payload["lines"].splitlines()
            self.assertEqual(len(lines), 120)
            self.assertIn("line 4999", lines[-1])
            self.assertNotIn("secret", payload["lines"])
        finally:
            os.unlink(path)

    def test_wb_session_key_prefers_explicit_id(self):
        scope = isolated(ROOT / "router.py", {"_wb_session_key", "_wb_header"},
                         {"hashlib": hashlib})
        fn = scope["_wb_session_key"]
        a = fn({"prompt_cache_key": "abc"}, "/v1/chat/completions", {}, "m")
        b = fn({"prompt_cache_key": "abc"}, "/v1/chat/completions", {}, "m")
        c = fn({"prompt_cache_key": "xyz"}, "/v1/chat/completions", {}, "m")
        self.assertEqual(a, b)
        self.assertNotEqual(a, c)
        h1 = fn({"messages": [{"role": "system", "content": "sys"}], "tools": [{"x": 1}]},
                "/v1/chat/completions", {}, "m")
        h2 = fn({"messages": [{"role": "system", "content": "sys"}], "tools": [{"x": 1}]},
                "/v1/chat/completions", {}, "m")
        self.assertEqual(h1, h2)
        self.assertIsNone(fn({"messages": [{"role": "user", "content": "hi"}]},
                             "/v1/chat/completions", {}, "m"))

    def test_wb_plan_prefers_sticky_then_health(self):
        scope = isolated(ROOT / "router.py", {"_wb_plan"}, {
            "_wb_account_realms": lambda _: ["cn", "intl"],
            "_wb_model_realm": lambda _: None,
            "_wb_session_key": lambda *_: "k",
            "_wb_sticky_get": lambda _: "intl",
            "_wb_dual_prefer": lambda: "cn",
            "_wb_health_ok": lambda realm: realm != "intl"})
        plan = scope["_wb_plan"]("m", {}, "/v1/chat/completions", {})
        self.assertEqual(plan["order"], ["cn", "intl"])
        self.assertEqual(plan["reason"], "sticky+health")
        self.assertEqual(plan["sticky"], "intl")
        self.assertEqual(plan["preferred"], "cn")
        scope["_wb_model_realm"] = lambda _: "intl"
        scope["_wb_account_realms"] = lambda _: ["intl"]
        plan = scope["_wb_plan"]("m", {}, "/v1/chat/completions", {})
        self.assertEqual(plan["order"], ["intl"])
        self.assertEqual(plan["reason"], "fixed")
        scope["_wb_account_realms"] = lambda _: []
        self.assertEqual(scope["_wb_plan"]("m", {}, "/v1/chat/completions", {})["order"], [])

    def test_wb_retryable_only_for_upstream_pressure(self):
        scope = isolated(ROOT / "router.py", {"_wb_retryable"}, {
            "WB_RETRY_STATUSES": {408, 425, 429, 500, 502, 503, 504}})
        fn = scope["_wb_retryable"]
        self.assertTrue(fn(429, b"{}"))
        self.assertTrue(fn(500, b"{}"))
        self.assertFalse(fn(400, b"{}"))
        self.assertTrue(fn(403, b'{"code":10605,"isQueued":true}'))
        self.assertFalse(fn(403, b'{"error":"content policy"}'))

    def test_wb_health_cooldown_and_recovery(self):
        scope = isolated(ROOT / "router.py",
                         {"_wb_health_fail", "_wb_health_success", "_wb_health_ok"}, {
                             "WB_HEALTH_BASE_COOLDOWN": 30.0,
                             "WB_HEALTH_MAX_COOLDOWN": 300.0,
                             "_wb_route_lock": threading.Lock(),
                             "_wb_route_health": {},
                             "log": lambda *_: None})
        ok, fail, success = (scope["_wb_health_ok"], scope["_wb_health_fail"],
                             scope["_wb_health_success"])
        self.assertTrue(ok("cn"))
        fail("cn", 429)
        self.assertFalse(ok("cn"))
        self.assertGreaterEqual(scope["_wb_route_health"]["cn"]["cooldown_until"],
                                time.time() + 25)
        success("cn")
        self.assertTrue(ok("cn"))

    def test_wb_sticky_set_get_clear(self):
        scope = isolated(ROOT / "router.py",
                         {"_wb_sticky_get", "_wb_sticky_set", "_wb_sticky_clear"}, {
                             "WB_STICKY_TTL": 1800.0, "WB_STICKY_MAX": 4,
                             "_wb_route_lock": threading.Lock(),
                             "_wb_route_sticky": {}})
        get, put, clear = (scope["_wb_sticky_get"], scope["_wb_sticky_set"],
                           scope["_wb_sticky_clear"])
        put("k", "cn")
        self.assertEqual(get("k"), "cn")
        clear("k")
        self.assertIsNone(get("k"))

    def test_wb_retries_alternate_realm_before_relay(self):
        import contextlib
        from unittest.mock import Mock
        calls = []

        def fake_forward(up, method, path, payload, headers, stream):
            calls.append(dict(headers))
            if len(calls) == 1:
                return 429, {"Content-Type": "application/json"}, b'{"error":"rate limit"}'
            return 200, {"Content-Type": "application/json"}, b'{"ok":true}'

        fail, success = Mock(), Mock()
        sticky = Mock()
        self.ns.update(
            CONFIG={"upstreams": [{"name": "workbuddy", "base_url": "http://127.0.0.1:8788"}]},
            resolve_model=lambda _: (self.ns["CONFIG"]["upstreams"][0], "m", "m", None),
            _wb_plan=lambda *_: {"order": ["cn", "intl"], "available": ["cn", "intl"],
                                 "preferred": "cn", "sticky": None, "key": "k",
                                 "reason": "prefer", "fixed": None},
            forward=fake_forward,
            _platform_inflight=lambda _: contextlib.nullcontext(),
            _wb_health_fail=fail, _wb_health_success=success,
            _wb_sticky_set=sticky, _wb_sticky_clear=Mock(),
            _wb_retryable=lambda status, body: status == 429,
            _wb_retry_after=lambda headers: 30,
            _wb_log_route=Mock())
        obj = self.post("/v1/chat/completions",
                        raw=b'{"model":"workbuddy/m","messages":[]}')
        obj._relay_json = Mock()
        obj.do_POST()
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0].get("X-Realm"), "cn")
        self.assertEqual(calls[1].get("X-Realm"), "intl")
        fail.assert_called_once()
        success.assert_called_once_with("intl")
        sticky.assert_called_once_with("k", "intl")
        obj._relay_json.assert_called_once()
        self.assertEqual(obj._relay_json.call_args.args[0], 200)

    def test_wb_stops_after_success_or_nonretryable_response(self):
        import contextlib
        from unittest.mock import Mock

        for path in ('/v1/chat/completions', '/v1/responses', '/v1/messages'):
            for status in (200, 204, 400, 401, 403, 404, 422):
                with self.subTest(path=path, status=status):
                    headers = {'Content-Type': 'application/json'}
                    first, second = b'{"source":"cn"}', b'{"source":"intl"}'
                    forward = Mock(side_effect=[(status, headers, first), (200, headers, second)])
                    fail, success, sticky = Mock(), Mock(), Mock()
                    self.ns.update(
                        resolve_model=lambda _: ({'name': 'workbuddy'}, 'm', 'workbuddy/m', None),
                        _wb_plan=lambda *_: {'order': ['cn', 'intl'], 'key': 'k'},
                        forward=forward, _platform_inflight=lambda _: contextlib.nullcontext(),
                        _wb_health_fail=fail, _wb_health_success=success,
                        _wb_sticky_set=sticky, _wb_sticky_clear=Mock(),
                        _wb_retryable=lambda status, body: status == 429,
                        _wb_retry_after=lambda _: 30, _wb_log_route=Mock())
                    handler = self.post(path, b'{"model":"workbuddy/m","messages":[]}')
                    handler._relay_json = Mock()
                    handler.do_POST()
                    forward.assert_called_once()
                    self.assertEqual(forward.call_args.args[4]['X-Realm'], 'cn')
                    handler._relay_json.assert_called_once_with(status, headers, first, 'workbuddy/m')
                    fail.assert_not_called()
                    if status < 400:
                        success.assert_called_once_with('cn')
                        sticky.assert_called_once_with('k', 'cn')
                    else:
                        success.assert_not_called()
                        sticky.assert_not_called()

    def test_inflight_covers_response_writes_and_stream_cleanup(self):
        import contextlib
        from unittest.mock import Mock

        counts = {}
        scope = isolated(ROOT / 'router.py', {'_platform_inflight'}, {
            'contextlib': contextlib, 'threading': threading,
            '_inflight_lock': threading.Lock(), '_inflight': counts})
        for platform in ('workbuddy', 'qoder'):
            for stream, outcome in ((False, 'complete'), (False, 'disconnect'),
                                    (True, 'complete'), (True, 'disconnect'),
                                    (True, 'upstream-error')):
                with self.subTest(platform=platform, stream=stream, outcome=outcome):
                    closed = []

                    def chunks():
                        try:
                            self.assertEqual(counts[platform], 1)
                            yield b'data: {"model":"m"}\n\n'
                            self.assertEqual(counts[platform], 1)
                            if outcome == 'upstream-error':
                                raise TimeoutError('synthetic stream timeout')
                            yield b'data: [DONE]\n\n'
                        finally:
                            closed.append(counts[platform])

                    def forward(*args):
                        self.assertEqual(counts[platform], 1)
                        return 200, {'Content-Type': 'text/event-stream' if stream else 'application/json'}, (
                            chunks() if stream else b'{"model":"m"}')

                    def write(data):
                        self.assertEqual(counts[platform], 1)
                        if outcome == 'disconnect':
                            raise BrokenPipeError('synthetic client disconnect')
                        return len(data)

                    self.ns.update(
                        resolve_model=lambda _: ({'name': platform}, 'm', platform + '/m', None),
                        _platform_inflight=scope['_platform_inflight'], forward=Mock(side_effect=forward),
                        _wb_plan=lambda *_: {'order': ['cn', 'intl'], 'key': 'k'},
                        _wb_health_success=Mock(), _wb_sticky_set=Mock(),
                        _wb_retryable=lambda *_: False, _wb_log_route=Mock())
                    handler = self.post('/v1/chat/completions', json.dumps({
                        'model': platform + '/m', 'messages': [], 'stream': stream}).encode())
                    handler.send_response = Mock()
                    handler.send_header = Mock()
                    handler.end_headers = Mock()
                    handler.wfile = Mock(write=Mock(side_effect=write))
                    if not stream and outcome == 'disconnect':
                        with self.assertRaises(BrokenPipeError):
                            handler.do_POST()
                    else:
                        handler.do_POST()
                    self.ns['forward'].assert_called_once()
                    self.assertEqual(counts[platform], 0)
                    self.assertEqual(closed, [1] if stream else [])

    def test_console_api_hardening(self):
        from unittest.mock import Mock
        # usage limit：output_limit= 不再影响 limit；非法/越界回退默认并夹紧
        handler = object.__new__(self.ns["Handler"])
        handler._send_json = Mock()
        self.ns["active_upstreams"] = lambda: []
        for path, expected in (("/api/usage?output_limit=30", 60),
                               ("/api/usage?limit=abc", 60),
                               ("/api/usage?limit=9999", 500),
                               ("/api/usage", 60)):
            handler.path = path
            handler._api_usage()
            self.assertEqual(handler._send_json.call_args.args[1]["requested_limit"],
                             expected, path)

        # engine 代理：白名单路径上的非 GET/POST 方法必须 405
        handler._deny = Mock()
        self.ns["CONFIG"] = {"upstreams": [{"name": "workbuddy", "base_url": "http://127.0.0.1:8788"}]}
        self.ns["platform_enabled"] = lambda name: True
        handler._post_body = {"platform": "workbuddy", "path": "accounts/refresh",
                              "method": "DELETE"}
        handler._api_engine()
        self.assertEqual(handler._deny.call_args.args[0], 405)

        # reimport：discover 失败分支不得把 preview_token 带回浏览器
        self.ns["CONFIG"] = {"upstreams": [{"name": "qwenwork", "base_url": "http://127.0.0.1:8792"}]}
        self.ns["engine_request"] = Mock(return_value={"preview_token": "synthetic-token",
                                                       "importable_count": 0})
        handler._post_body = {}
        handler._api_qwenwork_reimport()
        code, body = handler._send_json.call_args.args
        self.assertFalse(body["ok"])
        self.assertNotIn("preview_token", json.dumps(body))
        self.assertEqual(body["discover"]["importable_count"], 0)

    def test_visibility_rejects_unknown_model_on_hide(self):
        from unittest.mock import Mock
        path = ROOT / "router.py"
        scope = isolated(path, {"Handler", "_hidden_set"},
                         {"CONFIG": {"upstreams": [{"name": "workbuddy",
                                                    "base_url": "http://127.0.0.1:8788"}],
                                     "hidden_models": []},
                          "_config_lock": threading.RLock(),
                          "public_catalog": lambda: [{"platform": "workbuddy", "public": "m1"}],
                          "public_media_catalog": lambda: [],
                          "save_config": Mock(),
                          "log": lambda *_: None})
        handler = object.__new__(scope["Handler"])
        handler._send_json = Mock()
        handler._deny = Mock()
        for body, expect_hide_ok in (({"id": "workbuddy/nope", "visible": False}, False),
                                     ({"id": "workbuddy/m1", "visible": False}, True),
                                     ({"id": "workbuddy/nope", "visible": True}, True)):
            handler._post_body = body
            handler._api_visibility()
            if expect_hide_ok:
                handler._deny.assert_not_called()
            else:
                self.assertEqual(handler._deny.call_args.args[0], 400)
            handler._deny.reset_mock()
        self.assertEqual(scope["CONFIG"]["hidden_models"], ["workbuddy/m1"])

    def test_usage_truncated_follows_per_source_limit(self):
        from unittest.mock import Mock
        handler = object.__new__(self.ns["Handler"])
        handler.path = '/api/usage?limit=10'
        handler._send_json = Mock()
        row = {'at': 1000, 'model': 'm', 'account': 'u', 'total_tokens': 5,
               'prompt_tokens': 3, 'completion_tokens': 2, 'status_code': 200}

        def fake(up, method, path_, body=None, auth=None, timeout=None):
            if path_.startswith('/accounts'):
                return {'accounts': []}
            return {'rows': [row] * 10}

        self.ns.update(active_upstreams=lambda: [{'name': 'qoder', 'base_url': 'http://127.0.0.1:8790'}],
                       engine_request=fake, _num=lambda n: float(n or 0), time=time)
        handler._api_usage()
        body = handler._send_json.call_args.args[1]
        self.assertTrue(body["truncated"],
                        "a source returning exactly limit rows counts as truncated")
        # 合计超限但没有任何单源触顶时不算截断
        handler.path = '/api/usage?limit=100'
        handler._send_json.reset_mock()
        handler._api_usage()
        body = handler._send_json.call_args.args[1]
        self.assertEqual(body["returned"], 10)
        self.assertFalse(body["truncated"])

    def test_codearts_usage_rows_from_admin_recent(self):
        from unittest.mock import Mock
        # _codearts_usage_rows / _iso_epoch 已在 setUp 的 ns 里：共用同一个
        # globals dict，后面 update(engine_request=..., _num=...) 才对 helper 生效。
        handler = object.__new__(self.ns["Handler"])
        handler.path = '/api/usage?limit=10'
        handler._send_json = Mock()

        def fake(up, method, path_, body=None, auth=None, timeout=None):
            self.assertEqual(path_, '/admin/api/recent?limit=10')   # 不是 /usage/recent
            self.assertEqual(auth, 'bearer')
            return {'items': [
                {'time': '2026-11-26T14:26:04+08:00', 'model': 'glm-5.3', 'account': 'u1',
                 'status': 200, 'duration_ms': 8346, 'stream': True},
                {'time': '2026-11-26T14:25:53+08:00', 'model': 'glm-5.3', 'account': 'u1',
                 'status': 503, 'code': 'no_healthy_account', 'kind': 'unknown'},
            ]}

        self.ns.update(active_upstreams=lambda: [
                           {'name': 'codearts', 'base_url': 'http://127.0.0.1:7866'}],
                       engine_request=fake,
                       # 测试不能读真实运行账本（本机会有生产流量），显式给空
                       _read_codearts_usage=lambda limit=1000: [],
                       _num=lambda n: float(n or 0),
                       _known_num=lambda n: (float(n) if isinstance(n, (int, float))
                                             and not isinstance(n, bool) else None))
        handler._api_usage()
        body = handler._send_json.call_args.args[1]
        self.assertEqual(body['returned'], 2)
        self.assertEqual(body['coverage']['codearts']['all'], {'ok': True, 'rows': 2})
        outcomes = sorted(r['outcome'] for r in body['rows'])
        self.assertEqual(outcomes, ['no_healthy_account', 'ok'])   # 用错误分类而非裸状态码
        self.assertTrue(all(r['total'] == 0 for r in body['rows']))  # token 未知不造假

    def test_codearts_workbuddy_usage_reads_credit_rows(self):
        """WorkBuddy 后端：/usage/recent?realm=codearts，同时带面板和 Bearer。"""
        from unittest.mock import Mock
        handler = object.__new__(self.ns["Handler"])
        handler.path = '/api/usage?limit=10'
        handler._send_json = Mock()

        def fake(up, method, path_, body=None, auth=None, timeout=None):
            self.assertEqual(path_, '/usage/recent?realm=codearts&limit=10')
            self.assertEqual(auth, 'both')
            return {'rows': [{
                'at': time.time(), 'model': 'deepseek-v4.1-flash-1017',
                'account': 'u1', 'outcome': 'completed', 'stream': False,
                'prompt_tokens': 20, 'completion_tokens': 30,
                'total_tokens': 50, 'credit': 0.25,
            }]}

        self.ns.update(active_upstreams=lambda: [
                           {'name': 'codearts', 'base_url': 'http://127.0.0.1:8788',
                            'codearts_backend': 'workbuddy'}],
                       engine_request=fake,
                       _read_codearts_usage=lambda limit=1000: [],
                       _num=lambda n: float(n or 0),
                       _known_num=lambda n: (float(n) if isinstance(n, (int, float))
                                             and not isinstance(n, bool) else None))
        handler._api_usage()
        body = handler._send_json.call_args.args[1]
        self.assertEqual(body['returned'], 1)
        self.assertEqual(body['coverage']['codearts']['all'], {'ok': True, 'rows': 1})
        self.assertEqual(body['rows'][0]['credit'], 0.25)
        self.assertEqual(body['rows'][0]['total'], 50)

    def test_codearts_keepalive_interval_and_call(self):
        """codearts 保活：间隔解析 + 调用形状 + 停用/失败分支。

        token 只有约 2 小时有效期，且引擎不持久化 expires_at 导致 watchdog
        无法提前刷新；不主动续期就会出现「首次 401 → 10 分钟冷却」的窗口
        （实测 2026-11-26 19:57–20:02 全部 503）。
        """
        from unittest.mock import Mock

        scope = isolated(ROOT / 'router.py',
                         {'_codearts_keepalive_cfg', '_codearts_keepalive_once', '_codearts_workbuddy'},
                         {'CONFIG': {}, 'CODECARTS_KEEPALIVE_MINUTES': 30})
        cfg = scope['_codearts_keepalive_cfg']

        # 缺省 → 30 分钟
        self.assertEqual(cfg(), 1800.0)
        # 显式值
        scope['CONFIG']['codearts_keepalive_minutes'] = 15
        self.assertEqual(cfg(), 900.0)
        # 0 / 负数 → 关闭
        for off in (0, -5):
            scope['CONFIG']['codearts_keepalive_minutes'] = off
            self.assertEqual(cfg(), 0, off)
        # 非法值 → 回退默认
        scope['CONFIG']['codearts_keepalive_minutes'] = "abc"
        self.assertEqual(cfg(), 1800.0)
        # 下限 60 秒，防把上游打爆
        scope['CONFIG']['codearts_keepalive_minutes'] = 0.1
        self.assertEqual(cfg(), 60.0)

        # 调用形状：对 codearts 发 POST /admin/api/keepalive，bearer 鉴权
        calls = []

        def fake_engine(up, method, path, body=None, auth=None, timeout=None):
            calls.append((up.get('name'), method, path, body, auth, timeout))
            return {'ok': True, 'message': '保活完成: 1 成功'}

        scope.update(_upstream_by_name=lambda n: {'name': 'codearts'} if n == 'codearts' else None,
                     platform_enabled=lambda n: True,
                     engine_request=fake_engine)
        out = scope['_codearts_keepalive_once']()
        self.assertTrue(out['ok'])
        self.assertEqual(calls, [('codearts', 'POST', '/admin/api/keepalive', {}, 'bearer', 120)])

        # 平台停用 → 跳过，不打引擎
        calls.clear()
        scope['platform_enabled'] = lambda n: False
        out = scope['_codearts_keepalive_once']()
        self.assertTrue(out['ok'])
        self.assertTrue(out.get('skipped'))
        self.assertEqual(calls, [])

        # 引擎拒绝 → ok False 带原因
        scope['platform_enabled'] = lambda n: True
        scope['engine_request'] = Mock(return_value={'ok': False, 'message': 'token 已失效'})
        out = scope['_codearts_keepalive_once']()
        self.assertFalse(out['ok'])
        self.assertIn('token', out['error'])

        # 传输异常 → ok False，不抛给线程
        def boom(*args, **kwargs):
            raise OSError('connection refused')
        scope['engine_request'] = boom
        out = scope['_codearts_keepalive_once']()
        self.assertFalse(out['ok'])
        self.assertIn('OSError', out['error'])

        # token 剩余时间解析：引擎给 "1h32m0s" 这种形状
        parse = self.ns['_parse_token_remaining']
        self.assertEqual(parse('1h32m0s'), 92.0)
        self.assertEqual(parse('45m0s'), 45.0)
        self.assertEqual(parse('30s'), 0.5)
        self.assertEqual(parse('2h'), 120.0)
        for bad in ('', None, 'abc', '--'):
            self.assertIsNone(parse(bad), bad)

    def test_codearts_rejects_oversized_function_names(self):
        """codearts 的 function name ≤64 字符限制要在网关侧拦下。

        上游超限报 502（InferHub.001001017.413），引擎会把这次 502 当成账号
        异常、冷却 10 分钟——客户端带着 70+ 字符的 MCP 工具名时，每发一次就
        把唯一账号锁死一次，表现就是「codearts 用不了、反复冷却」。
        """
        from unittest.mock import Mock

        limit = self.ns["CODECARTS_FUNCTION_NAME_LIMIT"]
        self.assertEqual(limit, 64)
        over = "mcp__plugin_android-emulator_android-emulator__android_build_and_run"
        self.assertGreater(len(over), limit)

        names = self.ns["_oversized_function_names"]
        # 三种出现位置都要能抓到
        self.assertEqual(names({"tools": [{"type": "function", "function": {"name": over}}]}), [over])
        self.assertEqual(names({"tools": [{"name": over}]}), [over])          # 扁平形状
        self.assertEqual(names({"messages": [{"role": "assistant",
                                              "tool_calls": [{"function": {"name": over}}]}]}), [over])
        self.assertEqual(names({"messages": [{"role": "assistant",
                                              "function_call": {"name": over}}]}), [over])
        # 恰好 64 通过；65 拒绝；重复只报一次
        exact = "a" * limit
        self.assertEqual(names({"tools": [{"function": {"name": exact}}]}), [])
        dup = "a" * (limit + 1)
        self.assertEqual(names({"tools": [{"function": {"name": dup}},
                                          {"function": {"name": dup}}]}), [dup])
        # 畸形载荷不炸
        for bad in (None, {}, {"tools": "x", "messages": {}}, {"messages": [None, 1]}):
            self.assertEqual(names(bad), [])

        # do_POST 守卫：codearts + 超长名 → 400，且带上名字与限制值
        handler = object.__new__(self.ns["Handler"])
        handler.path = "/v1/chat/completions"
        handler.headers = {}
        handler.close_connection = False
        handler._authorized = lambda: True
        handler._read_post_object = lambda: {
            "model": "codearts/deepseek-v4.1-flash-1017",
            "tools": [{"type": "function", "function": {"name": over}}],
            "messages": [{"role": "user", "content": "hi"}]}
        handler._deny = Mock()
        upstream = {"name": "codearts", "base_url": "http://127.0.0.1:7866"}
        self.ns["resolve_model"] = lambda m: (upstream, m.split("/", 1)[-1], m, "")
        handler.do_POST()
        self.assertEqual(handler._deny.call_args.args[0], 400)
        message = handler._deny.call_args.args[1]
        self.assertIn("64", message)
        self.assertIn(over, message)
        self.assertIn("冷却", message)

    def test_codearts_stream_injects_include_usage_and_preserves_client_opt(self):
        import contextlib
        from unittest.mock import Mock

        for path, client_opts, expect_injected, expect_stripped in (
                ('/v1/chat/completions', None, True, True),
                ('/v1/chat/completions', {'include_usage': True}, True, False),
                ('/v1/messages', None, False, False)):
            with self.subTest(path=path, client_opts=client_opts):
                req_body = {
                    'model': 'codearts/deepseek-v4.1-flash-1017',
                    'messages': [{'role': 'user', 'content': 'hi'}],
                    'stream': True,
                }
                if client_opts is not None:
                    req_body['stream_options'] = client_opts

                sse_chunks = [
                    b'data: {"model":"deepseek-v4.1-flash-1017","choices":[{"delta":{"content":"OK"}}]}\n\n',
                    b'data: {"model":"deepseek-v4.1-flash-1017","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}\n\n',
                    b'data: [DONE]\n\n',
                ]
                forward = Mock(return_value=(200, {'Content-Type': 'text/event-stream'}, iter(sse_chunks)))
                record_usage = Mock()
                self.ns.update(
                    resolve_model=lambda m: ({'name': 'codearts'}, 'deepseek-v4.1-flash-1017', m, ''),
                    _oversized_function_names=lambda *a, **k: [],
                    forward=forward,
                    _platform_inflight=lambda _: contextlib.nullcontext(),
                    _record_codearts_usage=record_usage,
                )
                handler = self.post(path, json.dumps(req_body).encode())
                out = io.BytesIO()
                handler.send_response = Mock()
                handler.send_header = Mock()
                handler.end_headers = Mock()
                handler.wfile = out
                handler.do_POST()

                forward.assert_called_once()
                sent_payload = json.loads(forward.call_args.args[3].decode('utf-8'))
                if expect_injected:
                    self.assertEqual(sent_payload.get('stream_options'), {'include_usage': True})
                else:
                    self.assertNotIn('stream_options', sent_payload)

                record_usage.assert_called_once()
                self.assertEqual(record_usage.call_args.args[0], 'deepseek-v4.1-flash-1017')
                self.assertEqual(record_usage.call_args.args[1]['total_tokens'], 15)
                self.assertTrue(record_usage.call_args.args[2])

                relayed = out.getvalue().decode('utf-8')
                self.assertIn('"model": "codearts/deepseek-v4.1-flash-1017"', relayed)
                self.assertIn('data: [DONE]', relayed)
                if expect_stripped:
                    self.assertNotIn('"choices": []', relayed)
                else:
                    self.assertIn('"choices": []', relayed)

    def test_automation_job_concurrent_reuse_and_retry_boundary(self):
        from concurrent.futures import ThreadPoolExecutor
        from types import SimpleNamespace
        from unittest.mock import Mock

        path = ROOT / "router.py"
        creation = threading.Barrier(2)
        worker = Mock()

        def make_id(size):
            creation.wait(timeout=5)
            return secrets.token_urlsafe(size)

        scope = isolated(path, {"Handler", "_automation_plan", "_automation_now",
                                "_automation_public", "_automation_run_step", "_automation_summary",
                                "_automation_safe_retry", "_request_target", "_media_download_allowed"}, {
            "CONFIG": {"upstreams": [{"name": "workbuddy"}, {"name": "trae"}]},
            "platform_enabled": lambda name: name != "trae", "hashlib": hashlib,
            "_AUTOMATION_STEP_SPECS": constant(path, "_AUTOMATION_STEP_SPECS"),
            "_AUTOMATION_JOB_LIMIT": 40, "_automation_jobs": {},
            "_automation_idempotency": {}, "_automation_lock": threading.RLock(),
            "urlsplit": __import__("urllib.parse", fromlist=["urlsplit"]).urlsplit,
            "_media_download_secret": b"offline-test-only",
            "_media_link_secret": b"offline-test-only",
            "_MEDIA_LINK_SUFFIX_RE": constant(path, "_MEDIA_LINK_SUFFIX_RE"),
            "secrets": SimpleNamespace(token_urlsafe=make_id),
            "threading": SimpleNamespace(Thread=worker),
        })

        def handler(body=None):
            obj = object.__new__(scope["Handler"])
            obj._post_body = body
            obj._send_json = lambda code, data: (code, data)
            obj._deny = lambda code, message: (code, message)
            return obj

        code, plan = handler()._api_automation_plan()
        self.assertEqual(code, 200)
        planned = {step["step_id"]: step for step in plan["steps"]}
        self.assertFalse(planned["trae.checkin"]["supported"])
        self.assertNotIn("qwenwork.auto-credit", planned)
        selected = ["workbuddy.checkin", "workbuddy.scheduler"]
        body = {"idempotency_key": "offline", "plan_version": plan["version"], "steps": selected}
        self.assertEqual(handler(dict(body, plan_version="stale"))._api_automation_job_post()[0], 409)
        self.assertEqual(handler(dict(body, steps=[]))._api_automation_job_post()[0], 400)
        self.assertEqual(handler(dict(body, steps=[selected[0], selected[0]]))._api_automation_job_post()[0], 400)
        self.assertEqual(handler(dict(body, steps=[{}]))._api_automation_job_post()[0], 400)
        self.assertEqual(handler(dict(body, steps=[True]))._api_automation_job_post()[0], 400)
        self.assertEqual(handler(dict(body, steps=["unlisted"]))._api_automation_job_post()[0], 400)
        with ThreadPoolExecutor(max_workers=2) as pool:
            calls = [pool.submit(handler(body)._api_automation_job_post) for _ in range(2)]
            replies = [call.result(timeout=7) for call in calls]
        self.assertEqual(sorted(code for code, _ in replies), [200, 202])
        job_id = replies[0][1]["job"]["id"]
        self.assertEqual(replies[1][1]["job"]["id"], job_id)
        self.assertEqual(list(scope["_automation_jobs"]), [job_id])
        worker.return_value.start.assert_called_once()
        code, reused = handler(body)._api_automation_job_post()
        self.assertEqual((code, reused["reused"], reused["job"]["id"]), (200, True, job_id))
        missing_reader = object.__new__(scope["Handler"])
        missing_reader.path = "/api/automation/jobs"
        missing_reader.headers = {"Idempotency-Key": ""}
        missing_reader._deny = lambda code, message: (code, message)
        self.assertEqual(missing_reader.do_GET()[0], 400)
        class HeaderMap(dict):
            def get(self, name, default=None):
                return super().get(name.lower(), default)
        reader = object.__new__(scope["Handler"])
        reader.path = "/api/automation/jobs"
        reader.headers = HeaderMap({"idempotency-key": "offline"})
        reader._send_json = lambda code, data: (code, data)
        reader._deny = lambda code, message: (code, message)
        response = reader.do_GET()
        self.assertEqual(response[0], 200)
        self.assertEqual(response[1]["job"]["id"], job_id)
        job = scope["_automation_jobs"][job_id]
        job["steps"][0]["result"] = {"private": "synthetic-only"}
        code, public = handler()._api_automation_job_get(job_id)
        self.assertEqual(code, 200)
        self.assertNotIn("idempotency_key", public["job"])
        self.assertNotIn("result", public["job"]["steps"][0])
        self.assertEqual(handler()._api_automation_job_post(job_id, selected[0])[0], 409)
        job.update(status="failed")
        job["steps"][0].update(status="failed", retryable=True)
        self.assertEqual(handler()._api_automation_job_post(job_id, selected[0])[0], 202)
        self.assertEqual(job["steps"][0]["status"], "queued")
        with self.subTest("a failed scheduler submission is not accepted"):
            scope["_automation_call_step"] = lambda step: {"ok": False, "submitted": True}
            scope["_automation_run_step"](job_id, 1)
            self.assertEqual(job["steps"][1]["status"], "failed")
            self.assertFalse(job["steps"][1]["retryable"])
        with self.subTest("a deterministic checkin failure stays retryable"):
            # checkin 幂等（已签会返回已完成）：确定性 failed 可以安全重试；
            # 传输异常路径才是 unknown 且不可重试。
            scope["_automation_call_step"] = lambda step: {"ok": False, "error": "引擎拒绝签到"}
            job["steps"][0].update(status="queued")
            scope["_automation_run_step"](job_id, 0)
            self.assertEqual(job["steps"][0]["status"], "failed")
            self.assertTrue(job["steps"][0]["retryable"])

    def test_dashboard_account_rows_grouped_by_realm(self):
        """账号页按区域分组：组内标题行 + 平台内连续序号 + 单区域不插标题。

        实测引擎返回顺序是 cn,intl,intl,intl,cn（WorkBuddy），不分组时国内号被
        夹在国际号中间，靠「区域」列自己看容易串行。这里用合成 DOM 抽出
        renderPlatforms 跑一遍，钉死分组顺序、序号连续性、合计口径与单区域降级。
        """
        import subprocess
        script = r'''
const vm=require('node:vm'), assert=require('node:assert/strict');

// 按函数名精确截取（大括号配平）：正则非贪婪会在模板字符串里提前截断。
function extractFn(name){
  const start=html.indexOf('function '+name+'(');
  assert.ok(start>=0, name+' not found');
  let i=html.indexOf('{',start), depth=0, end=-1;
  for(;i<html.length;i++){
    const c=html[i];
    if(c==='{') depth++;
    else if(c==='}'){ depth--; if(depth===0){ end=i+1; break; } }
  }
  assert.ok(end>0, name+' unbalanced');
  return html.slice(start,end);
}

const stubs=`
const REALM_LABEL={cn:'国内版',intl:'国际版'};
const PLATFORM_LABEL={workbuddy:'WorkBuddy'};
let ACC_PLATFORMS=[];
function knownNumber(v){return (v===null||v===undefined||v===''||typeof v==='boolean'||!Number.isFinite(Number(v)))?null:Number(v);}
function fmt(n){return Math.round(n).toLocaleString();}
function esc(s){return String(s===null||s===undefined?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}
function realmPill(a){
  if(a.realm==='cn') return '<span class="rt cn">国内版</span>';
  if(a.realm==='intl') return '<span class="rt intl">国际版</span>';
  return '<span class="rt">-</span>';
}
function intlPunched(a){
  const today=new Date().toISOString().slice(0,10);
  return !!(a.last_daily_chat && String(a.last_daily_chat).slice(0,10)===today);
}
function safeHistoryText(s){return String(s===null||s===undefined?'':s);}
function balanceSummary(accounts){
  const active=accounts.filter(a=>a.enabled);
  const known=active.map(a=>knownNumber(a.remain)).filter(v=>v!==null);
  return {value:known.length?known.reduce((a,b)=>a+b,0):null,known:known.length,total:active.length};
}
var __store={};
const document={
  getElementById:(id)=>({
    value:'',
    get textContent(){return '';},
    set textContent(v){__store['txt:'+id]=v;},
    get innerHTML(){return __store[id]||'';},
    set innerHTML(v){__store[id]=v;},
  }),
  querySelectorAll:()=>[],
};
`;
const ctx={console,Math,Number,String,JSON,Date,Object,Array};
vm.createContext(ctx);
vm.runInContext(stubs+'\n'+extractFn('renderPlatforms'),ctx);
const store=vm.runInContext('__store',ctx);
const render=(platforms)=>{ctx.renderPlatforms(platforms);return store['platforms']||'';};

const today=new Date().toISOString();
// 真实形状：引擎顺序 cn,intl,intl,intl,cn
const mixed=render([{name:'workbuddy',health:true,inflight:0,base_url:'http://127.0.0.1:8788',
  observed_at:'2026-11-26T14:00:00',data_state:'ok',balance_state:'ok',accounts:[
  {name:'493ef753',realm:'cn',remain:1333.84,size:null,enabled:true,checked_in:true,can_checkin:false},
  {name:'384462',realm:'intl',remain:120,size:null,enabled:true,checked_in:null,last_daily_chat:today},
  {name:'linyanhe6@gmail.com',realm:'intl',remain:120,size:null,enabled:true,checked_in:null,last_daily_chat:today},
  {name:'c8509c44',realm:'intl',remain:120,size:null,enabled:true,checked_in:null,last_daily_chat:today},
  {name:'十二月',realm:'cn',remain:203.87,size:null,enabled:true,checked_in:false,can_checkin:true},
]}]);

// 序号在平台内连续（跨组不重排），从 1 开始
const seqs=[...mixed.matchAll(/<td class="num seq-cell">(\d+)<\/td>/g)].map(m=>m[1]);
assert.equal(seqs.join(','),'1,2,3,4,5','序号应平台内连续');
assert.ok(/<th scope="col" class="num seq-cell">#<\/th>/.test(mixed),'表头应有序号列');
// 两个分组标题，且国内在前
assert.equal((mixed.match(/class="realm-group"/g)||[]).length,2,'多区域应有 2 个分组标题');
assert.ok(mixed.indexOf('493ef753')<mixed.indexOf('384462'),'国内组应排在国际组之前');
// 标题行含账号数与合计（合计走 fmt 取整，与平台卡片口径一致）
assert.ok(/国内版[\s\S]{0,120}?2 个账号/.test(mixed),'国内标题应含账号数');
assert.ok(/国际版[\s\S]{0,120}?3 个账号/.test(mixed),'国际标题应含账号数');
assert.ok(/合计 1,538 分/.test(mixed),'国内合计应取整显示 1,538');
assert.ok(/合计 360 分/.test(mixed),'国际合计应为 360');
// 序号不能退化成 0/NaN
assert.ok(!/seq-cell">(0|NaN)/.test(mixed),'序号不应为 0 或 NaN');

// 单区域平台不插分组标题（只有一种区域时那行纯属噪音）
const single=render([{name:'workbuddy',health:true,inflight:0,base_url:'x',observed_at:'',
  data_state:'ok',balance_state:'ok',accounts:[
  {name:'a',realm:'cn',remain:10,size:null,enabled:true,checked_in:true},
  {name:'b',realm:'cn',remain:20,size:null,enabled:true,checked_in:true},
]}]);
assert.equal((single.match(/class="realm-group"/g)||[]).length,0,'单区域不应插分组标题');
assert.equal([...single.matchAll(/seq-cell">(\d+)</g)].map(m=>m[1]).join(','),'1,2','单区域仍要有序号');

// 平台筛选下拉框均包含 codearts，且按 codearts 筛选账号只展示该平台
for(const selectId of ['acc-platform-filter','model-filter','usage-filter']){
  const match=html.match(new RegExp('<select[^>]*id="'+selectId+'"[\\s\\S]*?<\\/select>'));
  assert.ok(match, selectId+' select not found');
  assert.ok(/<option\s+value="codearts">/.test(match[0]), selectId+' should include codearts option');
}
const filterVals={'acc-platform-filter':'codearts','acc-realm-filter':'','acc-state-filter':'','acc-search':''};
const fCtx={console,Math,Number,String,JSON,Date,Object,Array};
vm.createContext(fCtx);
vm.runInContext(
  stubs.replace(/var __store=\{\};[\s\S]*?\};/,
    "var __store={};const document={getElementById:(id)=>({value:("+JSON.stringify(filterVals)+")[id]||'',get textContent(){return '';},set textContent(v){__store['txt:'+id]=v;},get innerHTML(){return __store[id]||'';},set innerHTML(v){__store[id]=v;}}),querySelectorAll:()=>[]};")
  +'\n'+extractFn('renderPlatforms'),
  fCtx
);
const fStore=vm.runInContext('__store',fCtx);
fCtx.renderPlatforms([
  {name:'workbuddy',health:true,inflight:0,base_url:'http://127.0.0.1:8788',observed_at:'',data_state:'ok',balance_state:'ok',accounts:[{name:'wb1',realm:'cn',remain:10,size:null,enabled:true}]},
  {name:'codearts',health:true,inflight:0,base_url:'http://127.0.0.1:8788',codearts_backend:'workbuddy',observed_at:'',data_state:'ok',balance_state:'ok',accounts:[{name:'ca1',realm:'cn',remain:50,size:100,enabled:true}]},
]);
const caOnly=fStore['platforms']||'';
assert.ok(caOnly.includes('ca1') && !caOnly.includes('wb1'), 'acc-platform-filter=codearts should filter to codearts only');

// 异常优先勾选时，停用/异常账号排在同组最前面，序号仍从 1 连续
const sCtx={console,Math,Number,String,JSON,Date,Object,Array};
vm.createContext(sCtx);
vm.runInContext(
  stubs.replace(/var __store=\{\};[\s\S]*?\};/,
    "var __store={};const document={getElementById:(id)=>({value:'',checked:id==='acc-issue-first',get textContent(){return '';},set textContent(v){__store['txt:'+id]=v;},get innerHTML(){return __store[id]||'';},set innerHTML(v){__store[id]=v;}}),querySelectorAll:()=>[]};")
  +'\n'+extractFn('renderPlatforms'),
  sCtx
);
const sStore=vm.runInContext('__store',sCtx);
sCtx.renderPlatforms([{name:'workbuddy',health:true,inflight:0,base_url:'http://127.0.0.1:8788',observed_at:'',data_state:'ok',balance_state:'ok',accounts:[
  {name:'healthy-1',realm:'cn',remain:100,size:100,enabled:true},
  {name:'broken-1',realm:'cn',remain:50,size:100,enabled:true,last_error:'expired'},
]}]);
const sortedHtml=sStore['platforms']||'';
assert.ok(sortedHtml.indexOf('broken-1')<sortedHtml.indexOf('healthy-1'),'异常优先应把异常账号排到前面');

console.log('dashboard accounts: realm grouping, continuous seq, single-realm fallback passed');
'''
        script = "const html=" + json.dumps(_DASHBOARD_HTML) + ";" + chr(10) + script
        result = subprocess.run(['node', '-'], input=script,
                                text=True, encoding='utf-8', capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_dashboard_transient_error_not_shown_as_account_issue(self):
        """账号页/总览：网络抖动不能渲染成「账号异常」。

        2026-12-16：三个 WB 号因上游掐断连接被引擎写进 lastError，网关原样判成
        账号异常，用户看到一串桔色标签而号完全正常。网关已在 normalize_wb 里把
        传输层失败拆到 transient_error；这里钉死前端只把真异常标红，瞬时错误
        走灰字备注，且异常优先排序里排在真异常之后。
        """
        import subprocess
        script = r'''
const vm=require('node:vm'), assert=require('node:assert/strict');
function extractFn(name){
  const start=html.indexOf('function '+name+'(');
  assert.ok(start>=0, name+' not found');
  let i=html.indexOf('{',start), depth=0, end=-1;
  for(;i<html.length;i++){
    const c=html[i];
    if(c==='{') depth++;
    else if(c==='}'){ depth--; if(depth===0){ end=i+1; break; } }
  }
  assert.ok(end>0, name+' unbalanced');
  return html.slice(start,end);
}
const stubs=`
const REALM_LABEL={cn:'国内版',intl:'国际版'};
const PLATFORM_LABEL={workbuddy:'WorkBuddy'};
let ACC_PLATFORMS=[];
function knownNumber(v){return (v===null||v===undefined||v===''||typeof v==='boolean'||!Number.isFinite(Number(v)))?null:Number(v);}
function fmt(n){return Math.round(n).toLocaleString();}
function esc(s){return String(s===null||s===undefined?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}
function realmPill(a){return '<span class="rt">'+(a.realm||'-')+'</span>';}
function intlPunched(a){return false;}
function safeHistoryText(s){return String(s===null||s===undefined?'':s);}
function balanceSummary(accounts){
  const active=accounts.filter(a=>a.enabled);
  const known=active.map(a=>knownNumber(a.remain)).filter(v=>v!==null);
  return {value:known.length?known.reduce((a,b)=>a+b,0):null,known:known.length,total:active.length};
}
var __store={};
const document={
  getElementById:(id)=>({
    value:id==='acc-issue-first'?'1':'',
    checked:id==='acc-issue-first',
    get textContent(){return '';},
    set textContent(v){__store['txt:'+id]=v;},
    get innerHTML(){return __store[id]||'';},
    set innerHTML(v){__store[id]=v;},
  }),
  querySelectorAll:()=>[],
};
`;
const ctx={console,Math,Number,String,JSON,Date,Object,Array};
vm.createContext(ctx);
vm.runInContext(stubs+'\n'+extractFn('renderPlatforms'),ctx);
const store=vm.runInContext('__store',ctx);
const render=(platforms)=>{ctx.renderPlatforms(platforms);return store['platforms']||'';};

const out=render([{name:'workbuddy',health:true,inflight:0,base_url:'x',observed_at:'',
  data_state:'ok',balance_state:'ok',accounts:[
  {name:'flaky',realm:'cn',remain:100,size:1000,enabled:true,checked_in:true,
   transient_error:'connection: RemoteDisconnected: Remote end closed connection'},
  {name:'broken',realm:'cn',remain:100,size:1000,enabled:true,checked_in:true,
   last_error:'登录已过期 (HTTP 401)，请重新登录'},
]}]);
// 瞬时错误：灰字备注 + 明确「引擎自动重试」，不冒充凭证问题
assert.ok(/网络抖动（引擎自动重试）/.test(out),'瞬时错误应显示为网络抖动备注');
assert.ok(out.includes('connection: RemoteDisconnected'),'瞬时错误原文应可查');
// 真异常照旧显示
assert.ok(out.includes('登录已过期 (HTTP 401)'),'凭证异常必须保留');
// 异常优先排序：真异常排在网络抖动之前
assert.ok(out.indexOf('登录已过期 (HTTP 401)')<out.indexOf('网络抖动（引擎自动重试）'),
  '真异常应排在网络抖动之前');

// 状态筛选：identity 只认真异常，flaky 只看瞬时
const filterVals={'acc-platform-filter':'','acc-realm-filter':'','acc-state-filter':'identity','acc-search':''};
const fCtx={console,Math,Number,String,JSON,Date,Object,Array};
vm.createContext(fCtx);
vm.runInContext(
  stubs.replace(/var __store=\{\};[\s\S]*?\};/,
    "var __store={};const document={getElementById:(id)=>({value:("+JSON.stringify(filterVals)+")[id]||'',checked:false,get textContent(){return '';},set textContent(v){__store['txt:'+id]=v;},get innerHTML(){return __store[id]||'';},set innerHTML(v){__store[id]=v;}}),querySelectorAll:()=>[]};")
  +'\n'+extractFn('renderPlatforms'),
  fCtx
);
const fStore=vm.runInContext('__store',fCtx);
fCtx.renderPlatforms([{name:'workbuddy',health:true,inflight:0,base_url:'x',observed_at:'',
  data_state:'ok',balance_state:'ok',accounts:[
  {name:'flaky',realm:'cn',remain:100,size:1000,enabled:true,transient_error:'connection: x'},
  {name:'broken',realm:'cn',remain:100,size:1000,enabled:true,last_error:'HTTP 401'},
]}]);
const identityHtml=fStore['platforms']||'';
assert.ok(identityHtml.includes('broken'),'凭证筛选应保留真异常');
assert.ok(!identityHtml.includes('flaky'),'凭证筛选不应把网络抖动算进来');

console.log('dashboard: transient network error separated from account issues passed');
'''
        script = "const html=" + json.dumps(_DASHBOARD_HTML) + ";" + chr(10) + script
        result = subprocess.run(['node', '-'], input=script,
                                text=True, encoding='utf-8', capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_dashboard_api_keys_render_masks_secret(self):
        """API Keys 列表只渲染前缀，不在 DOM 里出现完整 Key。"""
        import subprocess
        script = r'''
const vm=require('node:vm'), assert=require('node:assert/strict');
function extractFn(name){
  const start=html.indexOf('function '+name+'(');
  assert.ok(start>=0, name+' not found');
  let i=html.indexOf('{',start), depth=0, end=-1;
  for(;i<html.length;i++){
    const c=html[i];
    if(c==='{') depth++;
    else if(c==='}'){ depth--; if(depth===0){ end=i+1; break; } }
  }
  assert.ok(end>0, name+' unbalanced');
  return html.slice(start,end);
}
const host={innerHTML:'',querySelectorAll:()=>[]};
const context=vm.createContext({
  console,Number,String,Math,Date,JSON,Array,Object,
  document:{getElementById:id=>id==='keys-list'?host:null},
  fmt:n=>Math.round(n).toLocaleString(),
  fmtTok:n=>String(n),
  esc:s=>String(s==null?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c])),
  KEYS_DATA:[{id:'k_1',name:'朋友A',prefix:'sk-gw-abcdef…wxyz',enabled:true,
    limits:{daily_tokens:1000,daily_requests:100,concurrency:2,rpm:60,allowed_models:['workbuddy/*']},
    usage:{tokens_day:250,requests_day:3,last_used_at:0}}]
});
vm.runInContext(extractFn('keyPct')+'\n'+extractFn('renderKeys'),context);
vm.runInContext('renderKeys()',context);
assert.ok(host.innerHTML.includes('朋友A'));
assert.ok(host.innerHTML.includes('sk-gw-abcdef'));
assert.ok(host.innerHTML.includes('workbuddy/*'));
assert.ok(!host.innerHTML.includes('sk-gw-full-secret'));
console.log('dashboard api keys render passed');
'''
        script = "const html=" + json.dumps(_DASHBOARD_HTML) + ";" + chr(10) + script
        result = subprocess.run(['node', '-'], input=script,
                                text=True, encoding='utf-8', capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_dashboard_expiring_grouped_by_platform(self):
        """总览「积分到期」按平台分组：同平台的行不再被别的平台打断。

        全局按到期时间排序会把 WB 与 Trae 的行交错成
        「WB→Trae→WB×3→Trae→…」，同平台信息要跳着读。分组后每平台一块，
        块内仍按到期升序（紧迫度不丢），块顺序按该平台最早到期排。
        """
        import subprocess
        script = r'''
const vm=require('node:vm'), assert=require('node:assert/strict');
function extractFn(name){
  const start=html.indexOf('function '+name+'(');
  assert.ok(start>=0, name+' not found');
  let i=html.indexOf('{',start), depth=0, end=-1;
  for(;i<html.length;i++){
    const c=html[i];
    if(c==='{') depth++;
    else if(c==='}'){ depth--; if(depth===0){ end=i+1; break; } }
  }
  assert.ok(end>0, name+' unbalanced');
  return html.slice(start,end);
}
const stubs=`
const PLATFORM_LABEL={workbuddy:'WorkBuddy',trae:'Trae',raccoon:'小浣熊'};
function knownNumber(v){return (v===null||v===undefined||v===''||typeof v==='boolean'||!Number.isFinite(Number(v)))?null:Number(v);}
function fmt(n){return Math.round(n).toLocaleString();}
function esc(s){return String(s===null||s===undefined?'':s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}
var __store={};
const document={getElementById:(id)=>({value:'',get textContent(){return '';},set textContent(v){__store['txt:'+id]=v;},get innerHTML(){return __store[id]||'';},set innerHTML(v){__store[id]=v;}}),querySelectorAll:()=>[]};
`;
const ctx={console,Math,Number,String,JSON,Date,Object,Array};
vm.createContext(ctx);
vm.runInContext(stubs+'\n'+extractFn('renderExpiring'),ctx);
const store=vm.runInContext('__store',ctx);

// 真实交错形状（均在 20 天临期阈值内）：WB 12-13 → Trae 12-22 → WB 12-23 → Trae 12-23 → WB 12-25 → Trae 12-27；另有 >20 天远期包应被过滤不显示
const rows=[
  {platform:'workbuddy',account:'493ef753',name:'CodeBuddy个人版拉新权益包',remain:82.07,expire:'2026-12-13 14:20:07',days_left:5.1},
  {platform:'trae',account:'十***',name:'签到奖励',remain:92.38,expire:'2026-12-22 00:29',days_left:8.5},
  {platform:'workbuddy',account:'384462',name:'Bonus Pack',remain:30,expire:'2026-12-23 01:52:24',days_left:11.6},
  {platform:'trae',account:'十***',name:'签到奖励',remain:100,expire:'2026-12-23 09:03',days_left:12.8},
  {platform:'workbuddy',account:'十二月',name:'裂变包',remain:100,expire:'2026-12-25 21:20:55',days_left:15.4},
  {platform:'trae',account:'十***',name:'签到奖励',remain:100,expire:'2026-12-27 12:44',days_left:19.0},
  {platform:'trae',account:'十***',name:'远期不展示包',remain:500,expire:'2027-01-15 12:00',days_left:25.0},
];
ctx.renderExpiring(rows,[]);
const out=store['expiring-list']||'';
assert.ok(!out.includes('远期不展示包'),'20 天后到期的积分包不应在表格中展示');

assert.equal((out.match(/class="realm-group"/g)||[]).length,2,'两个平台应各有一个分组标题');
assert.ok(/WorkBuddy[\s\S]{0,60}?3 个临期包/.test(out),'WB 标题应含包数');
assert.ok(/Trae[\s\S]{0,60}?3 个临期包/.test(out),'Trae 标题应含包数');
// 同平台三行连续，中间不能夹别的平台
const wbIdx=[...out.matchAll(/CodeBuddy个人版拉新权益包|Bonus Pack|裂变包/g)].map(m=>m.index);
const trIdx=[...out.matchAll(/签到奖励/g)].map(m=>m.index);
assert.equal(wbIdx.length,3);
assert.ok(Math.max(...wbIdx)<Math.min(...trIdx),'WB 三行应连续，不被 Trae 打断');
// 组内仍按到期升序
const d1=out.indexOf('2026-12-13'), d2=out.indexOf('2026-12-23 01:52'), d3=out.indexOf('2026-12-25');
assert.ok(d1>0&&d1<d2&&d2<d3,'WB 组内应按到期升序');
// 更紧急的平台排在前（WB 最早 12-13 < Trae 最早 12-22）
assert.ok(out.indexOf('WorkBuddy')<out.indexOf('Trae'),'更紧急的平台应排在前面');
assert.ok(/合计 212 分/.test(out),'WB 合计 = 82.07+30+100 → 取整 212');

// 单平台不插分组标题
store['expiring-list']='';
ctx.renderExpiring([rows[0],rows[2]],[]);
const single=store['expiring-list']||'';
assert.equal((single.match(/class="realm-group"/g)||[]).length,0,'单平台不应插分组标题');

console.log('dashboard expiring: platform grouping, in-group expiry order, single-platform fallback passed');
'''
        script = "const html=" + json.dumps(_DASHBOARD_HTML) + ";" + chr(10) + script
        result = subprocess.run(['node', '-'], input=script,
                                text=True, encoding='utf-8', capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_dashboard_offline(self):
        import subprocess
        # Run the actual inline script with a synthetic DOM, transport and clock.
        script = r'''
const vm=require('node:vm'), assert=require('node:assert/strict');
const source=[...html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/gi)].map(m=>m[1]).join('\n');
const elements=new Map();
function element(id=''){
  const classes=new Set((id==='usage-statview'||id==='drawer-backdrop'||id==='cmd-backdrop')?['hidden']:[]);
  const listeners=new Map();
  const obj={id,value:id==='usage-pagesize'?'10':'',textContent:'',innerHTML:'',style:{},dataset:{},options:[{text:'全部'}],
    children:[],parentNode:null,
    classList:{contains:k=>classes.has(k),add:k=>classes.add(k),remove:k=>classes.delete(k),toggle(k,on){if(on===undefined)on=!classes.has(k);if(on)classes.add(k);else classes.delete(k);}},
    addEventListener(ev,fn,opt){if(!listeners.has(ev))listeners.set(ev,[]);listeners.get(ev).push({fn,once:!!(opt&&opt.once)});},
    dispatchEvent(ev){
      const t=typeof ev==='string'?ev:ev.type;
      const list=listeners.get(t)||[];
      listeners.set(t,list.filter(x=>!x.once));
      list.forEach(x=>x.fn.call(obj,typeof ev==='string'?{type:ev,target:obj}:ev));
    },
    setAttribute(k,v){this.attrs=this.attrs||{};this.attrs[k]=v;this[k]=v;},removeAttribute(k){if(this.attrs)delete this.attrs[k];delete this[k];},
    focus(){},showModal(){this.open=true;},close(rv){if(rv!==undefined)this.returnValue=rv;this.open=false;this.dispatchEvent('close');},
    open:false,attrs:{},
    appendChild(child){if(child){child.parentNode=obj;obj.children.push(child);}return child;},
    remove(){if(obj.parentNode){obj.parentNode.children=obj.parentNode.children.filter(c=>c!==obj);obj.parentNode=null;}},
    get firstElementChild(){return obj.children[0]||null;},
    prepend(child){if(child){child.parentNode=obj;obj.children.unshift(child);}return child;},
    querySelector(sel){
      if(sel==='button') return obj.children.find(c=>c.tagName==='button'||c._hasAction)||null;
      return null;
    },
    querySelectorAll(){return [];}};
  return obj;
}
function el(id){if(!elements.has(id))elements.set(id,element(id));return elements.get(id);}
const navs=['overview','models'].map(v=>{const e=element();e.dataset.view=v;return e;});
const usageTabs=['records','stats'].map((v,i)=>{const e=element();e.dataset.utab=v;e.attrs={'aria-selected':String(i===0)};e.getAttribute=k=>e.attrs[k];return e;});
const views=['overview','models'].map(v=>el('view-'+v));
const engineLinks=['workbuddy','codearts'].map(p=>{const e=element();e.dataset.engineLink=p;e.href='http://127.0.0.1:8788/';return e;});
const copyButtons=[...html.matchAll(/data-media-copy="([^"]+)"/g)].map(m=>{
 const button=element();button.dataset.mediaCopy=m[1];
 const pre=html.match(new RegExp('<pre id="'+m[1]+'">([\\s\\S]*?)</pre>'));
 assert.ok(pre,'copy target must exist');
 el(m[1]).textContent=pre[1].replace(/&lt;/g,'<').replace(/&gt;/g,'>').replace(/&amp;/g,'&');
 return button;
});
let copiedText='';
navs[0].classList.add('active');views[0].classList.add('active');
const store=new Map(), scheduledTimers=[];
let fetchImpl=async()=>({ok:true,status:200,json:async()=>({})});
const context=vm.createContext({console,Map,Set,Date,Promise,JSON,Number,String,Math,Array,Object,Error,AbortController,
 document:{getElementById:el,createElement:(tag='')=>{const e=element('');e.tagName=String(tag).toUpperCase();return e;},querySelectorAll:s=>s==='.nav'?navs:s==='.view'?views:s==='.usage-tab'?usageTabs:s==='[data-media-copy]'?copyButtons:s==='[data-engine-link]'?engineLinks:[],querySelector:()=>null,
   documentElement:{attrs:{},setAttribute(k,v){this.attrs[k]=v;}}},
 localStorage:{getItem:k=>store.get(k),setItem:(k,v)=>store.set(k,v),removeItem:k=>store.delete(k)},
 fetch:(...a)=>fetchImpl(...a),setInterval:()=>1,clearInterval(){},setTimeout:(fn,ms)=>{scheduledTimers.push({fn,ms});return scheduledTimers.length;},clearTimeout(){},
 requestAnimationFrame(){},navigator:{clipboard:{writeText:async text=>{copiedText=text;}}},CSS:{escape:x=>x}});
vm.runInContext(source,context);
const run=s=>vm.runInContext(s,context);
run("globalThis.__origLoadStatus=loadStatus;globalThis.__origLoadEstimate=loadEstimate;globalThis.__origRefreshView=refreshView;globalThis.__origApi=api;globalThis.__origToast=toast");
const reply=(data,status=200)=>({ok:status>=200&&status<300,status,json:async()=>data});
(async()=>{
 await new Promise(resolve=>setImmediate(resolve));
 assert.equal(copyButtons.length,4);
 let copyRequests=0;
 fetchImpl=async()=>{copyRequests++;throw new Error('copy must not submit a request');};
 for(const button of copyButtons){
   assert.equal(typeof button.onclick,'function');
   await button.onclick();await new Promise(resolve=>setImmediate(resolve));
   assert.match(copiedText,/<GATEWAY_KEY>/);
   assert.equal(button.textContent,'已复制 ✓');
 }
 assert.equal(copyRequests,0);
 store.set('gh_key','synthetic');
 fetchImpl=async()=>reply({error:{message:'unavailable'}},503);
 assert.equal(await run("refreshView('models',true)"),false);
 assert.equal(run("VIEW_LOADED.has('models')"),false);
 assert.match(el('load-state-models').innerHTML,/加载失败/);
 fetchImpl=async()=>reply({ok:true,items:[],hidden:[]});
 assert.equal(await run("refreshView('models')"),true);
 assert.equal(run("VIEW_LOADED.has('models')"),true);
 let calls=0,release;
 fetchImpl=()=>{calls++;return new Promise(resolve=>release=resolve);};
 const a=run("api('/api/ping')"), b=run("api('/api/ping')");
 assert.equal(calls,1);release(reply({ok:true}));await Promise.all([a,b]);
 fetchImpl=async()=>reply({ok:true,result:{}});
 run("VIEW_LOADED.set('accounts',123);VIEW_LOADED.set('models',123);VIEW_LOADED.set('settings',123)");
 await run("api('/api/engine',{method:'POST',body:JSON.stringify({method:'GET',path:'scheduler'})})");
 assert.equal(run("VIEW_LOADED.get('models')"),123);
 await run("api('/api/checkin/fake',{method:'POST'})");
 assert.equal(run("VIEW_LOADED.has('accounts')"),false);
 assert.equal(run("VIEW_LOADED.get('models')"),123);
 assert.equal(run("VIEW_LOADED.get('settings')"),123);
 fetchImpl=async()=>reply({error:{message:'wrong key'}},401);
 el('gate-input').value='bad';await run('tryGate()');
 assert.equal(el('gate-err').style.display,'block');assert.match(el('gate-err').textContent,/401/);
 store.set('gh_key','synthetic');
 // Platform toggles: disabled platform renders, toggle posts the new state.
 let platformPosts=[];
 fetchImpl=async (p,opt)=>{
   if(p==='/api/platforms'){
     if(opt&&opt.method==='POST'){platformPosts.push(JSON.parse(opt.body));return reply({ok:true});}
     return reply({ok:true,platforms:[
       {name:'qoder',enabled:false,launch_configured:false,process:{managed:false,running:false,pid:null}},
       {name:'workbuddy',enabled:true,launch_configured:true,process:{managed:true,running:true,pid:123}}]});
   }
   return reply({});
 };
 await run('loadPlatforms()');
 assert.match(el('platform-list').innerHTML,/Qoder/);
 assert.match(el('platform-list').innerHTML,/未运行/);
 assert.match(el('platform-list').innerHTML,/网关托管/);
	 await run("togglePlatform('qoder',true)");
	 assert.equal(platformPosts.length,1);
	 assert.equal(platformPosts[0].name,'qoder');
	 assert.equal(platformPosts[0].enabled,true);
	 const fakeToggle=run("globalThis.__fakeToggle={checked:false,disabled:false,isConnected:true}");
	 run('confirmAction=async()=>false');
	 await run("togglePlatform('qoder',false,__fakeToggle)");
	 assert.equal(platformPosts.length,1,'cancel must not post platform disable');
	 assert.equal(run('__fakeToggle.checked'),true,'cancel restores the route toggle');
	 run('confirmAction=async()=>true');
	 fetchImpl=async (p,opt)=>{
	   if(p==='/api/platforms'&&opt&&opt.method==='POST'){
	     platformPosts.push(JSON.parse(opt.body));
	     return reply({ok:true,process_ok:false,warning:'safe stop unavailable',process:{ok:false,error:'busy'}});
	   }
	   if(p==='/api/platforms') return reply({ok:true,platforms:[
	     {name:'qoder',enabled:false,launch_configured:false,warning:'safe stop unavailable',process:{managed:false,running:false,state:'unknown'}}]});
	   return reply({});
	 };
	 await run("togglePlatform('qoder',false,__fakeToggle)");
	 assert.equal(platformPosts.length,2);
	 assert.equal(platformPosts[1].enabled,false);
	 assert.match(el('platform-list').innerHTML,/safe stop unavailable/,'failed stop is retained inline');
	 // Media catalog shares the authoritative hidden set with chat models.
	 run("confirmAction=async()=>true;MEDIA={items:[{id:'workbuddy/image-one',model:'image-one',name:'Image One',platform:'workbuddy',kind:'image',tags:['text-to-image'],realms:['cn'],hidden:false}],hidden:[],errors:{}};MEDIA_UNDO=[];MEDIA_SELECTED.clear();renderMedia()");
	 assert.match(el('media-models').innerHTML,/workbuddy\/image-one/);
	 fetchImpl=async(p,opt)=>p==='/api/models/visibility'
	   ?reply({ok:true,hidden:['workbuddy/image-one']}):reply({});
	 await run("setMediaVisible('workbuddy/image-one',false,null)");
	 assert.deepEqual(Array.from(run('MEDIA.hidden')),['workbuddy/image-one']);
	 assert.deepEqual(Array.from(run('MEDIA_UNDO')),['workbuddy/image-one']);
	 assert.match(el('media-action-result').textContent,/撤销/);
	 run("document.getElementById('media-visfilter').value='hidden';renderMedia()");
	 assert.match(el('media-models').innerHTML,/已隐藏/);
	 assert.equal(el('btn-media-hidden').classList.contains('hidden'),false);
	 fetchImpl=async(p,opt)=>p==='/api/models/visibility'
	   ?reply({ok:true,hidden:[]}):reply({});
	 await run("document.getElementById('btn-media-undo').onclick()");
	 assert.deepEqual(Array.from(run('MEDIA.hidden')),[]);
	 assert.deepEqual(Array.from(run('MEDIA_UNDO')),[]);
	 assert.match(el('media-action-result').textContent,/已恢复显示/);
	 // CSV quoting covers CR/LF, commas and quotes exactly as CSV requires.

 const cr=run('csvCell(String.fromCharCode(65,13,66))');assert.equal(cr.length,5);assert.equal(cr.charCodeAt(0),34);assert.equal(cr.charCodeAt(2),13);assert.equal(cr.charCodeAt(4),34);
 const lf=run('csvCell(String.fromCharCode(65,10,66))');assert.equal(lf.length,5);assert.equal(lf.charCodeAt(2),10);
 assert.equal(run('csvCell("A,B")'),'"A,B"');
 assert.equal(run('csvCell("A\\\"B")'),'"A""B"');
 let rows=Array.from({length:25},(_,i)=>({model:'m',platform:'fake',total:10,at:i,outcome:'ok',credit:null}));
 fetchImpl=async p=>reply(p.startsWith('/api/usage')?{rows}:{items:[]});
 run('UPAGE=2');await run('loadUsage()');assert.equal(run('UPAGE'),2);
 rows=rows.slice(0,3);await run('loadUsage()');assert.equal(run('UPAGE'),1);
 // Catalog failure must not count as a successful usage refresh.
 run("VIEW_LOADED.delete('usage')");
 fetchImpl=async p=>p.startsWith('/api/usage')?reply({ok:true,rows:[]})
   :reply({error:{message:'catalog down'}},503);
 assert.equal(await run("refreshView('usage',true)"),false);
 assert.equal(run("VIEW_LOADED.has('usage')"),false);
 assert.match(el('load-state-usage').innerHTML,/加载失败/);
 fetchImpl=async p=>reply(p.startsWith('/api/usage')?{rows}:{items:[]});
 run("EST_CACHE={ts:Date.now(),data:{platforms:[{name:'qwenwork',balance:null,known:0,total:1,models:[{model:'qwen4-max',rate_per_mtok:null,rate_source:'unknown',est_tokens:null,note:'余额待测，暂不估算',samples:0}]}]}};renderEstimate()");
 assert.match(el('overview-estimate').innerHTML,/待测/);
 assert.match(el('overview-estimate').innerHTML,/0\/1 账号/);
 // 余额为 null 时不能渲染成「0 分」（卡片版把数值与单位分成两个 span）
 assert.doesNotMatch(el('overview-estimate').innerHTML,/<span class="est-bal">0<\/span>/);
 run("EST_CACHE={ts:Date.now(),data:{platforms:[{name:'qwenwork',balance:0,known:1,total:1,models:[{model:'qwen4-max',rate_per_mtok:51.02,rate_source:'anchored',est_tokens:0,note:'短样本相对价 × 钱包实测均价锚定',samples:3,sample_tokens:1000000,sample_hours:24}]}]}};renderEstimate()");
 assert.match(el('overview-estimate').innerHTML,/<span class="est-bal">0<\/span>/);
 assert.match(el('overview-estimate').innerHTML,/51\.02/);
 assert.match(el('overview-estimate').innerHTML,/Mtok/);
 run("EST_CACHE={ts:Date.now(),data:{platforms:[{name:'qwenwork',balance:100,known:1,total:1,models:[{model:'qwen4-max',rate_per_mtok:51.02,rate_source:'anchored',est_tokens:1960015,note:'短样本相对价 × 钱包实测均价锚定',samples:3,sample_tokens:1000000,sample_hours:24}]}]}};renderEstimate()");
 assert.match(el('overview-estimate').innerHTML,/1\.96M/);
 assert.doesNotMatch(el('overview-estimate').innerHTML,/全未命中下限|乐观/);
 // 买号成本折算：平台头展示采购价，模型块展示 ¥/Mtok。
 run("EST_CACHE={ts:Date.now(),data:{platforms:[{name:'workbuddy',balance:100,known:1,total:1,purchase:{price_cny:6,initial_credits:2000,rmb_per_credit:0.003},models:[{model:'ds',rate_per_mtok:51.02,est_tokens:1960015,rmb_per_mtok:0.15306,tokens_per_cny:6532010,note:'x',samples:3}]}]}};renderEstimate()");
 assert.match(el('overview-estimate').innerHTML,/买号 ¥6/);
 assert.match(el('overview-estimate').innerHTML,/¥15\.31/);
 // 含签到折算单独一行，且与裸买号价区分。
 run("EST_CACHE={ts:Date.now(),data:{platforms:[{name:'workbuddy',balance:100,known:1,total:1,purchase:{price_cny:6,initial_credits:2000,rmb_per_credit:0.003,daily_checkin_credits:100,checkin_days:30},models:[{model:'ds',rate_per_mtok:51.02,est_tokens:1960015,rmb_per_mtok:0.15306,rmb_per_mtok_checkin:0.061224,tokens_per_cny:6532010,note:'x',samples:3}]}]}};renderEstimate()");
 assert.match(el('overview-estimate').innerHTML,/含签到30天/);
 assert.match(el('overview-estimate').innerHTML,/¥6\.12/);
 // 模型余额未知时不要套用平台余额，限时池按账号计数，不与逐笔扣费混淆。
 run("EST_CACHE.data.platforms=[{name:'raccoon',balance:200,models:[{model:'m1',model_balance:null,rate_source:'limited_pool',samples:2,rate_per_mtok:1.214,est_tokens:2000000,note:'<img src=x>'},{model:'m2',rate_source:'measured',samples:2,sample_tokens:900000,rate_per_mtok:3,est_tokens:3000000},{model:'m3',rate_source:'measured_7d',balance_scope:'全平台',samples:5,rate_per_mtok:6,est_tokens:4000000}]}];renderEstimate()");
 const estimateHtml=el('capacity-estimate').innerHTML;
 assert.equal((estimateHtml.match(/est-grid est-head/g)||[]).length,1);
 assert.match(estimateHtml,/限时池估算[\s\S]*2 个账号/);
 assert.match(estimateHtml,/余额待测/);
 assert.doesNotMatch(estimateHtml,/2\.00M|3\.00M|<img/);
 assert.match(estimateHtml,/样本不足/);
 assert.match(estimateHtml,/平台均价[\s\S]*5 天/);
 assert.match(estimateHtml,/4\.00M/);
 assert.equal(el('overview-estimate').innerHTML,estimateHtml);
 run("EST_CACHE.data.platforms[0].models=[{model:'ds',model_balance:0,rate_source:'measured_dominant',rate_per_mtok:4.2461,est_tokens:0}];renderEstimate()");
 assert.match(el('overview-estimate').innerHTML,/平台均价代估/);
 assert.match(el('overview-estimate').innerHTML,/class="est-forecast">0<\/span>/);
 // Manual refresh must force the estimate; the 30s auto refresh must keep the 5-minute cache.
 let estimateCalls=[];
 fetchImpl=async p=>{
   if(p==='/api/status') return reply({ok:true,platforms:[],expiring:[],
     kpi:{platforms_ok:0,platforms_total:0,accounts:0,checked_in:0,checkable:0}});
   if(p.startsWith('/api/estimate')){
     estimateCalls.push(p);
     return reply({ok:true,platforms:[],generated_at:Math.floor(Date.now()/1000),
       unit_note:'单位不可比',sample_basis:'按模型实扣'});
   }
   if(p.startsWith('/api/usage')) return reply({ok:true,rows:[],errors:{}});
   return reply({});
 };
 run("EST_CACHE={ts:0,data:null};VIEW_LOADED.delete('overview')");
 await run("refreshView('overview', true)");
 assert.equal(estimateCalls.length,1);
 assert.match(estimateCalls[0],/force=1/);
 assert.match(el('overview-estimate-note').textContent,/预估生成于/);
 // Auto refresh: no force, estimate served from cache.
 run("VIEW_LOADED.set('overview', Date.now()-20000)");
 await run("refreshView('overview')");
 assert.equal(estimateCalls.length,1);
 run("globalThis.__toasts=[];toast=m=>__toasts.push(m)");
 fetchImpl=async()=>reply({ok:false,platform:'qoder',checked:0,total:2,
   error:'0/2 个账号成功',result:{results:[{uid:'a'},{uid:'b'}]}});
 await run("doCheckin('qoder',null)");
 assert.match(run("__toasts.join('|')"),/签到失败/);
 assert.doesNotMatch(run("__toasts.join('|')"),/签到成功|\[Qoder\]/);
 run("renderUsageConversion([{platform:'fake',model:'m',total:100,credit:10},{platform:'fake',model:'m',total:900,cost_cny:1}])");
 assert.match(el('usage-conv').innerHTML,/100\.0000/);
 assert.match(el('usage-conv').innerHTML,/积分覆盖 1\/2/);
 assert.match(el('usage-conv-note').textContent,/100\.0000/);
 // Usage charts are part of the records view and must render on first load.
 run("USAGE={rows:[{at:100,platform:'workbuddy',prompt:10,completion:4,total:14,cached:0},{at:200,platform:'trae',prompt:20,completion:5,total:25,cached:5}],usd_cny:null};renderUsage();");
 assert.match(el('usage-charts').innerHTML,/Token 使用/);
 assert.match(el('usage-cache').innerHTML,/缓存命中率/);
 assert.equal(el('usage-statview').classList.contains('hidden'),true);
 el('usage-records').classList.add('hidden');el('usage-statview').classList.remove('hidden');
 run('renderUsage()');
 assert.match(el('usage-cache').innerHTML,/缓存命中率/);
 assert.match(el('usage-charts').innerHTML,/Trae/);
 // Unreported cache (cached=null) must read as unknown, not 0% — and such a
 // platform belongs in the "no curve" list instead of a flat 0% line.
 run("USAGE={rows:[{at:100,platform:'workbuddy',prompt:10,completion:4,total:14,cached:0},{at:200,platform:'workbuddy',prompt:20,completion:5,total:25,cached:5},{at:300,platform:'trae',prompt:80000,completion:200,total:80200,cached:null}],usd_cny:null};renderUsage();");
 assert.match(el('usage-cache').innerHTML,/Trae 上游不回传缓存，无曲线/);
 assert.doesNotMatch(el('usage-cache').innerHTML,/— Trae/);
 assert.match(el('usage-stats').innerHTML,/缓存数据覆盖 \d+%/);
 const gwCoverage=run("(()=>{const rows=USAGE.rows;const known=rows.filter(r=>r.cached!=null).reduce((n,r)=>n+(r.prompt||0),0);const prompt=rows.reduce((n,r)=>n+(r.prompt||0),0);return Math.round(known/prompt*100);})()");
 assert.equal(gwCoverage,0);
 run("USAGE={rows:[{at:100,platform:'trae',prompt:80000,completion:200,total:80200,cached:null},{at:200,platform:'trae',prompt:90000,completion:300,total:90300,cached:null}],usd_cny:null};renderUsage();");
 assert.doesNotMatch(el('usage-cache').innerHTML,/缓存命中率 [0-9]/);
 assert.match(el('usage-cache').innerHTML,/无曲线/);
 assert.match(el('usage-body').innerHTML,/缓存未知/);
 assert.doesNotMatch(el('usage-body').innerHTML,/缓存 0%/);
 run("USAGE={rows:[{at:100,platform:'trae',model:'m',prompt:1000,completion:5,total:1005,cached:null}],usd_cny:null};renderUsage();renderUsagePerModel(USAGE.rows)");
 assert.match(el('usage-permodel').innerHTML,/未知/);
 run("globalThis.__toasts=[];toast=m=>__toasts.push(m)");
 run("renderUsageConversion([{platform:'raccoon',model:'sn-qwen4-max',total:1000,credit:null,cost_cny:null}])");
 assert.match(el('usage-conv').innerHTML,/小浣熊/);
 assert.match(el('usage-conv').innerHTML,/上游未提供逐条积分/);
 assert.match(el('usage-conv-note').textContent,/积分未知/);
 assert.equal(run("balanceSummary([{enabled:true,remain:null}]).value"),null);
 assert.equal(run("balanceSummary([{enabled:true,remain:0}]).value"),0);
 run("renderUsageStats([{credit:0}])");assert.match(el('usage-stats').innerHTML,/0\.00/);
 run("renderUsageStats([{cost_cny:1.23},{cost_cny:2.5},{cost_cny:null}])");
 assert.match(el('usage-stats').innerHTML,/参考成本/);
 assert.match(el('usage-stats').innerHTML,/¥3\.73/);
 assert.match(el('usage-stats').innerHTML,/成本覆盖 2\/3/);
 run("pushHistory('partial',{ok:false,partial:true},'detail','');pushHistory('skip','skipped','detail','')");
	 assert.match(el('task-history').innerHTML,/部分失败/);assert.match(el('task-history').innerHTML,/已跳过/);
	 assert.equal(run("localStorage.getItem('gh_task_history_v1')!==null"),true);
	 assert.ok(JSON.parse(run("localStorage.getItem('gh_task_history_v1')")).length<=20);
	 assert.equal(run('TASK_HISTORY.some(h=>Object.hasOwn(h,"detail"))'),false);
	 run("USAGE={rows:[{at:1,platform:'trae',model:'m',prompt:1,completion:1,total:2,cached:null}],generated_at:'2026-11-20T10:00:00+0000',requested_limit:500,returned:500,truncated:true,coverage:{trae:{all:{ok:true,rows:500}}},failure_coverage:{complete:false,note:'Trae 上游仅记录成功请求'},errors:{}};renderUsage()");
	 assert.match(el('usage-coverage').textContent,/最多 500 条/);
	 assert.match(el('usage-coverage').textContent,/已截断/);
	 assert.match(el('usage-coverage').textContent,/成功请求/);
	 assert.equal(el('usage-records').attrs['aria-hidden'],'false');
	 assert.equal(el('usage-statview').attrs['aria-hidden'],'true');
	 run("selectUsageTab(usageTabs[1])");
	 assert.equal(el('usage-records').attrs['aria-hidden'],'true');
	 assert.equal(el('usage-statview').attrs['aria-hidden'],'false');
	 const plan={version:'offline-v1',steps:[{step_id:'workbuddy.checkin',label:'WorkBuddy · 签到',kind:'checkin',platform:'workbuddy',supported:true,dynamic:true},{step_id:'qwenwork.auto-credit',label:'千问办公 · 上游自动发放',kind:'skip',platform:'qwenwork',supported:false,skip_reason:'每日积分由上游自动发放'}]};
	 let automationPosts=[];
	 fetchImpl=async(p,opt)=>{
	   if(p==='/api/automation/plan') return reply({ok:true,...plan});
	   if(p==='/api/automation/jobs'&&opt?.method==='POST'){
	     const body=JSON.parse(opt.body);automationPosts.push(body);
	     return reply({ok:true,job:{id:'job-offline',status:'succeeded',completed:2,counts:{succeeded:1,skipped:1,failed:0,partial:0,unknown:0,submitted:0},steps:[{step_id:'workbuddy.checkin',label:'WorkBuddy · 签到',status:'succeeded',summary:'已执行'},{step_id:'qwenwork.auto-credit',label:'千问办公 · 上游自动发放',status:'skipped',summary:'每日积分由上游自动发放'}]}});
	   }
	   return reply({ok:true});
	 };
	 run('confirmAction=async()=>true;loadAuto=async()=>true;loadStatus=async()=>true;loadTasksStatus=async()=>true');
	 await run('loadAutomationPlan()');
	 assert.equal(run('AUTOMATION_PLAN.version'),'offline-v1');
	 await run('startAutomationJob(null,undefined,false)');
	 assert.equal(automationPosts.length,1);
	 assert.equal(automationPosts[0].plan_version,'offline-v1');
	 assert.ok(automationPosts[0].idempotency_key);
	 assert.deepEqual(automationPosts[0].steps,['workbuddy.checkin','qwenwork.auto-credit']);
	 assert.match(el('automation-job-status').textContent,/已完成/);
	 assert.equal(store.get('gh_automation_job_id_v1'),'job-offline');
	 assert.equal(JSON.parse(store.get('gh_task_history_v1'))[0].jobId,'job-offline');
	 // Cross-reload guard: a restored job has only an id, so start must refresh
	 // its status first instead of submitting a second job.
	 fetchImpl=async p=>p==='/api/automation/jobs/job-offline'
	   ?reply({ok:true,job:{id:'job-offline',status:'succeeded',completed:2,counts:{succeeded:1,skipped:1,failed:0,partial:0,unknown:0,submitted:0},steps:[]}}):reply({ok:true});
	 run("AUTOMATION_JOB={id:'job-offline'};AUTOMATION_IDEMPOTENCY=null");
	 await run('startAutomationJob(null,undefined,false)');
	 assert.equal(automationPosts.length,1,'restore-then-refresh must not double submit');
	 assert.equal(run('AUTOMATION_JOB?.status'),'succeeded');
	 // 404 on the stored job clears the dead key instead of looping forever.
	 fetchImpl=async p=>p==='/api/automation/jobs/job-offline'?reply({ok:false,error:{message:'gone'}},404):reply({ok:true});
	 await run('pollAutomationJob("job-offline",true).catch(()=>{})');
	 assert.equal(run('AUTOMATION_JOB'),null);
	 assert.equal(store.get('gh_automation_job_id_v1'),undefined);
	 // A failed/partial toast must not repeat on every 30s auto refresh.
	 run("globalThis.__toasts=[];toast=m=>__toasts.push(m)");
	 const partialJob={id:'job-p',status:'partial',completed:2,counts:{succeeded:1,skipped:0,failed:1,partial:0,unknown:0,submitted:0},steps:[]};
	 fetchImpl=async p=>reply({ok:true,job:partialJob});
	 await run('pollAutomationJob("job-p")');
	 await run('pollAutomationJob("job-p")');
	 assert.equal(run("__toasts.filter(t=>t.includes('一键任务')).length"),1);
	 // Media URLs are protocol-checked before they reach href/src.
	 assert.equal(run('safeMediaUrl("javascript:alert(1)")'),'');
	 assert.equal(run('safeMediaUrl("http://x/y.mp4")'),'http://x/y.mp4');
	 assert.equal(run('safeMediaUrl("data:image/png;base64,AAAA")'),'data:image/png;base64,AAAA');
	 // Media page renders both kinds and switches the form between image/video.

	 run("document.getElementById('media-visfilter').value='visible';MEDIA={items:[{id:'workbuddy/hunyuan-image-v3.0-art',model:'hunyuan-image-v3.0-art',name:'Hunyuan',kind:'image',tags:['text-to-image'],realms:['cn'],credit_per_image:6,image_measured:false,hidden:false},{id:'workbuddy/kling-video-v3',model:'kling-video-v3',name:'Kling',kind:'video',tags:['text-to-video'],realms:['cn','intl'],credits_per_second:{'720P':10},hidden:false}],errors:{},hidden:[]};renderMedia()");

 assert.match(el('media-models').innerHTML,/hunyuan-image-v3\.0-art/);
 assert.match(el('media-models').innerHTML,/积分\/张/);
 assert.match(el('media-models').innerHTML,/积分\/秒/);
 run("document.getElementById('media-model').value='workbuddy/hunyuan-image-v3.0-art';updateMediaForm()");
 assert.equal(run("currentMediaModel().kind"),'image');
 assert.equal(el('media-video-opts').style.display,'none');
 run("document.getElementById('media-model').value='workbuddy/kling-video-v3';updateMediaForm()");
 assert.equal(el('media-video-opts').style.display,'flex');
 assert.equal(run("DAILY_STEPS.some(s=>s.platform==='workbuddy'&&s.path==='scheduler/trigger')"),true);
 assert.equal(run("mediaPrice({media:'image',credit_per_image:6})"),'6 积分/张（估）');
 // Expiring table keeps "expires in" and "usable at current burn rate" apart.
 run("renderExpiring([{platform:'raccoon',account:'nick',name:'积分',remain:9421,expire:'2026-11-25 23:59',days_left:6.4,burn_days:374.7},{platform:'trae',account:'u',name:'每月登录赠送',remain:372,expire:'2026-11-30 23:59',days_left:11.4,burn_days:null}])");
 assert.match(el('expiring-list').innerHTML,/距过期/);
 assert.match(el('expiring-list').innerHTML,/按当前速度可用/);
 assert.match(el('expiring-list').innerHTML,/7 天/);        // 6.4 → ceil 7，不是 374
 assert.match(el('expiring-list').innerHTML,/375 天/);      // 374.7 → ceil 375，只出现在速度列
 assert.match(el('expiring-list').innerHTML,/12 天/);
	 run("renderExpiring([])");
	 assert.match(el('expiring-list').innerHTML,/暂无已知过期信息/);
	 // Engine error marks surface on the account rows: 6004 cap with the
	 // upstream reset wall clock, plus panel-disabled models.
	 run("renderPlatforms([{name:'workbuddy',health:true,observed_at:'2026-11-22T17:00:00+0800',accounts:[{name:'十二月',uid:'dd31a37f',realm:'cn',enabled:true,remain:938,size:1000,last_error:'stream limit (model throttled)',model_caps:{'deepseek-v4.1-flash':{at:111,reset:222}},disabled_models:[]}]}])");
	 assert.match(el('platforms').innerHTML,/配额耗尽/);
	 assert.match(el('platforms').innerHTML,/deepseek-v4\.1-flash/);
	 assert.match(el('platforms').innerHTML,/stream limit/);
 // Trae platform wiring: label, sidebar link, add-account card, filters, automation.
 assert.equal(run("PLATFORM_LABEL.trae"),'Trae');
 assert.equal(run("PF_COLOR.trae"),'#0dbd8b');
 assert.equal(run("!!AUTO_BUTTONS.trae"),true);
 assert.equal(run("AUTO_BUTTONS.trae[0].items.some(i=>i.k==='checkin/trae')"),true);
 assert.equal(run("DAILY_STEPS.some(s=>s.platform==='trae'&&s.kind==='checkin')"),true);
 assert.equal(html.includes('data-engine-link="trae"'),true);
 assert.equal(html.includes('id="trae-start"'),true);
  assert.equal(html.split('<option value="trae">Trae</option>').length-1,3);

 // Navigation paints immediately even when requests never settle.
 fetchImpl=()=>new Promise(()=>{});navs[1].onclick();
 assert.equal(views[1].classList.contains('active'),true);
 assert.equal(views[0].classList.contains('active'),false);
 // Gateway self-update card: render, confirm gate, preflight → restart → recovery.
 run("globalThis.__toasts=[];toast=m=>__toasts.push(m)");
 const gwSnap=(job,extra)=>Object.assign({ok:true,current:'1.10.0',
   repo:{is_repo:true,clean:true,branch:'main',origin_ok:true},
   latest:{tag:'v1.11.0',version:'1.11.0',commit:'c'.repeat(40)},
   has_update:true,error:'',job:job||{status:'idle'}},extra||{});
 let gwPosts=[];
 const gwFetch=job=>async(p,opt)=>{
   if(p==='/api/gateway-update'&&opt&&opt.method==='POST'){gwPosts.push(JSON.parse(opt.body));return reply({ok:true,status:'preflight'},202);}
   if(p.startsWith('/api/gateway-update')) return reply(gwSnap(job));
   return reply({});
 };
 fetchImpl=gwFetch({status:'idle'});
 await run('loadGatewayUpdate()');
 assert.match(el('gw-update-info').innerHTML,/v1\.10\.0/);
 assert.match(el('gw-update-info').innerHTML,/v1\.11\.0/);
 assert.equal(el('btn-gw-update-deploy').disabled,false);
	 run("confirmAction=async()=>false");
	 await el('btn-gw-update-deploy').onclick();
	 assert.equal(gwPosts.length,0);
	 run("confirmAction=async()=>true");
 fetchImpl=gwFetch({status:'preflight',version:'1.11.0'});
 await el('btn-gw-update-deploy').onclick();
 await new Promise(resolve=>setImmediate(resolve));
 assert.equal(gwPosts.length,1);
 assert.deepEqual(gwPosts[0],{confirm:true});
 assert.equal(el('btn-gw-update-deploy').disabled,true);
 assert.match(el('gw-update-info').innerHTML,/预检中/);
 fetchImpl=gwFetch({status:'scheduled',version:'1.11.0'});
 await run('loadGatewayUpdate()');
 assert.equal(run('gwUpdateRestarting'),true);
 fetchImpl=async()=>{throw new Error('connection refused');};
 await run('loadGatewayUpdate()');
 assert.match(el('gw-update-info').textContent,/重启中/);
 fetchImpl=async p=>p.startsWith('/api/gateway-update')
   ?reply(gwSnap({status:'idle'},{current:'1.11.0',has_update:false})):reply({});
 await run('loadGatewayUpdate()');
 assert.equal(run('gwUpdateRestarting'),false);
 assert.match(run("__toasts.join('|')"),/已更新到 v1\.11\.0/);
 fetchImpl=async p=>p.startsWith('/api/gateway-update')
   ?reply(gwSnap({status:'idle'},{repo:{is_repo:true,clean:false,branch:'main',origin_ok:true}})):reply({});
 await run('loadGatewayUpdate()');
 assert.equal(el('btn-gw-update-deploy').disabled,true);
 assert.match(el('gw-update-info').innerHTML,/未提交改动/);
 // Theme: default light without matchMedia; toggle persists an explicit choice.
 assert.equal(run("document.documentElement.attrs['data-theme']"),'light');
 assert.equal(el('theme-icon-moon').style.display,'block');
 assert.equal(el('theme-icon-sun').style.display,'none');
 assert.equal(el('btn-theme').title,'切换到深色模式');
 el('btn-theme').onclick();
 assert.equal(store.get('gh_theme'),'dark');
 assert.equal(run("document.documentElement.attrs['data-theme']"),'dark');
 assert.equal(el('theme-icon-sun').style.display,'block');
 assert.equal(el('theme-icon-moon').style.display,'none');
 assert.equal(el('btn-theme').title,'切换到浅色模式');
 el('btn-theme').onclick();
 assert.equal(store.get('gh_theme'),'light');
 assert.equal(run("document.documentElement.attrs['data-theme']"),'light');
 // Startup must not force a full estimate recomputation on every page load.
 run("globalThis.__realRefreshView=refreshView;globalThis.__refreshCalls=[];refreshView=(view,force)=>{__refreshCalls.push({view,force});return Promise.resolve(true)};loadAll()");
 assert.equal(run('JSON.stringify(__refreshCalls)'),JSON.stringify([{view:'overview',force:false}]));
 // Estimate is an independent panel: slow estimate must not hold status/recent rows loading.
 run("const realApi=api;globalThis.__realLoadStatus=loadStatus;globalThis.__realLoadEstimate=loadEstimate;globalThis.__finishEstimate=null;loadStatus=async()=>true;loadEstimate=()=>new Promise(resolve=>__finishEstimate=resolve);api=async()=>({rows:[],errors:{}})");
 let overviewDone=false;
 const overviewPromise=run('loadOverview(false)').then(()=>{overviewDone=true;});
 await new Promise(resolve=>setImmediate(resolve));
 const overviewReturnedBeforeEstimate=overviewDone;
 run('__finishEstimate()');
 await overviewPromise;
 assert.equal(overviewReturnedBeforeEstimate,true);
 // Read APIs have a finite abort deadline; a stalled fetch must become a retryable error.
 const timersBefore=scheduledTimers.length;
 fetchImpl=(_p,opt)=>new Promise((resolve,reject)=>opt.signal.addEventListener('abort',()=>reject(Object.assign(new Error('Aborted'),{name:'AbortError'}))));
 const slowResult=run("realApi('/api/slow')").then(()=>({ok:true}),e=>({ok:false,error:e.message}));
 await new Promise(resolve=>setImmediate(resolve));
 const timeoutMs=run('API_READ_TIMEOUT_MS');
 const timeoutTimer=scheduledTimers.slice(timersBefore).find(t=>t.ms===timeoutMs);
 assert.ok(timeoutTimer,'read API should schedule its timeout '+JSON.stringify({timeoutMs,timers:scheduledTimers.slice(timersBefore).map(t=>t.ms)}));
 timeoutTimer.fn();
 const timeoutResult=await slowResult;
 assert.equal(timeoutResult.ok,false);
 assert.match(timeoutResult.error,/超时/);
 // UX additions: estimate empty div, generic add-account copy, codearts automation,
 // model copy button & in-place favorite, video cancel, cascading usage filters,
 // log filtering, unlimited key limits, and logout.
 run("api=__origApi;refreshView=__origRefreshView;loadStatus=__origLoadStatus;loadEstimate=__origLoadEstimate");
 assert.equal(html.includes('杭州电子科技大学'),false);
 assert.equal(run("!!AUTO_BUTTONS.codearts"),true);
 assert.equal(run("AUTO_BUTTONS.codearts[0].items.some(i=>i.k==='checkin/codearts')"),true);
 run("LAST_STATUS={platforms:[{name:'codearts',health:true,codearts_backend:'workbuddy',accounts:[{name:'c1',enabled:true,checked_in:true,remain:50}]}]};renderAutoCards()");
 assert.doesNotMatch(el('auto-cards').innerHTML,/09:00 \/ 10:05/);
 assert.match(el('auto-cards').innerHTML,/pf-badge/);
 run("EST_CACHE={ts:0,data:null};fetchImpl=()=>new Promise(()=>{});loadEstimate(false)");
 assert.doesNotMatch(el('overview-estimate').innerHTML,/<tr|<td/);
 assert.match(el('overview-estimate').innerHTML,/class="empty"/);
 run("renderOverview({platforms:[{name:'codearts',health:true,base_url:'http://127.0.0.1:8788',accounts:[{enabled:true,remain:80}]}],expiring:[{platform:'codearts',days_left:3}],kpi:{platforms_ok:1,platforms_total:1,accounts:1}});renderRecent({rows:[{iso:'2026-12-01T10:00',platform:'codearts',model:'m',total:10,outcome:'ok'}]})");
 assert.match(el('realm-cards').innerHTML,/pf-badge/);
 assert.match(el('realm-cards').innerHTML,/data-jump-platform="codearts"/);
 assert.equal(el('overview-expiring-soon').textContent,'1 个');
 assert.equal(el('overview-recent-count').textContent,'1 条');
 run("CATALOG={items:[{id:'codearts/m1',platform:'codearts',model:'m1',fav:false}],hidden:[],total:1};renderModels()");
 assert.match(el('model-groups').innerHTML,/data-copy-model="codearts\/m1"/);
 fetchImpl=async(p,opt)=>p==='/api/models/favorite'?reply({ok:true}):reply({});
 let favCatFetches=0;
 const prevFetch=fetchImpl;
 fetchImpl=async(p,opt)=>{if(p==='/api/catalog')favCatFetches++;return prevFetch(p,opt);};
 await run("setFav('codearts/m1',true,null)");
 assert.equal(favCatFetches,0);
 assert.equal(run("CATALOG.items[0].fav"),true);
 run("renderVideoTask({id:'vid-1',status:'queued',model:'workbuddy/v1'},'workbuddy/v1')");
 assert.match(el('media-result').innerHTML,/data-video-cancel="vid-1"/);
 let cancelled=[];
 fetchImpl=async(p,opt)=>{if(p==='/v1/videos/vid-1/cancel'&&opt?.method==='POST'){cancelled.push(p);return reply({id:'vid-1',status:'cancelled'});}return reply({});};
 run("confirmAction=async()=>true");
 await run("cancelMediaVideo('vid-1',null)");
 assert.deepEqual(cancelled,['/v1/videos/vid-1/cancel']);
 assert.match(el('media-result').innerHTML,/已取消/);
 el('usage-filter').value='raccoon';el('usage-model').value='wb-m';
 run("USAGE={rows:[{platform:'workbuddy',model:'wb-m',account:'wb-a',total:10},{platform:'raccoon',model:'rc-m',account:'rc-a',total:20}]};renderUsage()");
 assert.equal(el('usage-model').value,'');
 assert.match(el('usage-model').innerHTML,/rc-m/);
 assert.doesNotMatch(el('usage-model').innerHTML,/wb-m/);
 fetchImpl=async()=>reply({lines:'[2026-12-01] ok\n[2026-12-01] ERROR boom'});
 await run('loadLogs()');
 el('log-level').value='err';
 run('renderLogs()');
 assert.match(el('logbody').innerHTML,/ERROR boom/);
 assert.doesNotMatch(el('logbody').innerHTML,/ok/);
 assert.equal(el('log-match-info').textContent,'显示 1 / 2 行');
 run("KEYS_DATA=[{id:'k1',name:'friend',limits:{daily_tokens:0,daily_requests:0,concurrency:0,rpm:0,allowed_models:[]}}];openKeyDialog('k1')");
 assert.equal(el('key-daily-tokens').value,'');
 assert.equal(el('key-rpm').value,'');
 store.set('gh_key','secret');
 el('btn-logout-key').onclick();
 assert.equal(store.get('gh_key'),undefined);
 // Overview loadStatus error stays on overview; duplicate paste ignored when defaultPrevented.
 run("LAST_STATUS=null");
 fetchImpl=async p=>p==='/api/status'?reply({error:{message:'status boom'}},502):reply({ok:true,rows:[],errors:{}});
 await run("refreshView('overview', true)");
 assert.match(el('load-state-overview').innerHTML,/status boom/);
 let pasteReads=0;
 run("globalThis.__origLoadRef=loadMediaRefFile;loadMediaRefFile=()=>{__pasteCount++};globalThis.__pasteCount=0");
 run("handleMediaPaste({defaultPrevented:true,clipboardData:{files:[{type:'image/png'}]}})");
 assert.equal(run("__pasteCount"),0);
 run("loadMediaRefFile=__origLoadRef");
 // Sidebar engine links sync base_url and codearts backend label.
 run("applyEngineLinks([{name:'workbuddy',enabled:true,base_url:'http://127.0.0.1:9788'},{name:'codearts',enabled:true,base_url:'http://127.0.0.1:9999',codearts_backend:'codearts2api'}])");
 assert.equal(engineLinks[0].href,'http://127.0.0.1:9788/');
 assert.equal(engineLinks[1].href,'http://127.0.0.1:9999/');
 assert.match(engineLinks[1].textContent,/码道 CodeArts 面板/);
 assert.equal(run("AUTO_BUTTONS.codearts.some(g=>g.items.some(i=>i.k==='engine/codearts/codearts/keepalive'&&i.when==='workbuddy'))"),true);
 run("LAST_STATUS={platforms:[{name:'codearts',health:true,codearts_backend:'workbuddy',accounts:[{enabled:true}]}]};renderAutoCards()");
 assert.match(el('auto-cards').innerHTML,/Token 保活/);
 assert.doesNotMatch(el('auto-cards').innerHTML,/同步余额/);
 run("LAST_STATUS={platforms:[{name:'codearts',health:true,codearts_backend:'codearts2api',accounts:[{enabled:true}]}]};renderAutoCards()");
 assert.match(el('auto-cards').innerHTML,/同步余额/);
 assert.doesNotMatch(el('auto-cards').innerHTML,/Token 保活/);
 // Media video URL rewrite for remote tunnel, video options, and recent tasks.
 run("const __origOrigin=gatewayOrigin;gatewayOrigin=()=>'https://hub.example.com'");
 assert.equal(run("normalizeGatewayMediaUrl('http://127.0.0.1:8787/v1/videos/v1/content?t=1&gw_sig=x')"),'https://hub.example.com/v1/videos/v1/content?t=1&gw_sig=x');
 assert.equal(run("normalizeGatewayMediaUrl('/v1/videos/v2/content?t=1&gw_sig=y')"),'https://hub.example.com/v1/videos/v2/content?t=1&gw_sig=y');
 run("gatewayOrigin=__origOrigin");
 run("MEDIA={items:[{id:'workbuddy/kling-video-v3',model:'kling-video-v3',platform:'workbuddy',kind:'video',tags:['text-to-video'],realms:['cn'],video:{minSeconds:3,maxSeconds:10,resolutions:['720P','1080P'],aspectRatios:['16:9','1:1']}}],hidden:[],errors:{}};renderMedia()");
 assert.match(el('media-resolution').innerHTML,/1080P/);
 assert.equal(el('media-seconds').min,'3');
 assert.equal(el('media-seconds').max,'10');
 run("MEDIA_REF='data:image/png;base64,AA==' ; updateMediaForm() ; MEDIA_REF=''");
 assert.equal(el('media-aspect').disabled,true);
 fetchImpl=async p=>p==='/v1/media/tasks'?reply({data:[{id:'vid-9',status:'completed',model:'kling-video-v3',url:'http://127.0.0.1:8787/v1/videos/vid-9/content?t=1'}]}):reply({});
 await run("loadMediaTasks()");
 assert.match(el('media-tasks-list').innerHTML,/vid-9/);
 // Daily schedule UI + key model picker + jumpKey.
 let dailyGwPosts=[];
 fetchImpl=async(p,opt)=>{
   if(p==='/api/gwconfig'&&opt?.method==='POST'){dailyGwPosts.push(JSON.parse(opt.body));return reply({ok:true,automation_daily:{enabled:true,time:'08:30'},automation_daily_state:{}});}
   if(p==='/api/gwconfig') return reply({ok:true,automation_daily:{enabled:true,time:'08:30'},automation_daily_state:{last_success:'2026-12-01',attempts:{'2026-12-01':1}}});
   return reply({});
 };
 await run("loadDailySchedule()");
 assert.equal(el('cfg-daily-enabled').checked,true);
 assert.equal(el('cfg-daily-time').value,'08:30');
 assert.match(el('daily-schedule-info').textContent,/2026-12-01/);
 await run("document.getElementById('btn-daily-cfg-save').onclick()");
 assert.equal(dailyGwPosts.length,1);
 assert.deepEqual(dailyGwPosts[0].automation_daily,{enabled:true,time:'08:30'});
 run("CATALOG={items:[{id:'workbuddy/glm-5.3',platform:'workbuddy',model:'glm-5.3'}],hidden:[]};KEYS_DATA=[{id:'k1',name:'friend',limits:{allowed_models:['codearts/*']}}];openKeyDialog('k1')");
 el('key-model-pick').value='workbuddy/glm-5.3';
 el('key-model-pick').onchange();
 assert.equal(el('key-models').value,'codearts/*, workbuddy/glm-5.3');
 fetchImpl=async p=>p.startsWith('/api/usage')?reply({ok:true,rows:[{platform:'workbuddy',model:'m',key_name:'friend',total:12},{platform:'workbuddy',model:'m',key_name:'other',total:8}]}):reply({items:[]});
 run("USAGE={rows:[{platform:'workbuddy',model:'m',key_name:'friend',total:12},{platform:'workbuddy',model:'m',key_name:'other',total:8}]};USAGE_LOADED=true;switchView('usage',{jumpKey:'friend'})");
 await scheduledTimers.at(-1).fn();
 await new Promise(resolve=>setImmediate(resolve));
 assert.equal(el('usage-key').value,'friend');
 assert.equal(run("usageFiltered().length"),1);
 assert.equal(run("usageFiltered()[0].total"),12);
 // Task 1 primitives: silent healthy load-state, stacked undo toast, dialog Esc sync, drawer, sortRows, clean CSS.
 assert.equal(html.includes('.platform-controls'),false,'dead .platform-controls CSS should be removed');
 for(const cls of ['.page-header','.control','.drawer','.toast-stack','.sortable-th','.wrap-cell']){
   assert.ok(html.includes(cls), cls+' CSS primitive must exist');
 }
 run("VIEW_LOADED.set('models', Date.now()); VIEW_STATE.set('models', {loading:false,error:null}); renderViewState('models')");
 assert.equal(el('load-state-models').innerHTML,'','healthy idle state should stay empty instead of 已更新 noise');
 run("VIEW_STATE.set('models', {loading:true,error:null}); renderViewState('models')");
 assert.equal(el('load-state-models').innerHTML,'','background poll while cached data exists should not flicker loading banner');
 run("VIEW_LOADED.delete('models'); VIEW_STATE.set('models', {loading:true,error:null}); renderViewState('models')");
 assert.match(el('load-state-models').innerHTML,/加载中/);
 run("toast=__origToast");
 el('toast-stack').children=[];
 run("globalThis.__undoCount=0; toast('已隐藏 m1', {type:'warn', actionLabel:'撤销', onAction:()=>__undoCount++})");
 assert.equal(el('toast-stack').children.length,1);
 assert.equal(el('toast-announcement').textContent,'已隐藏 m1');
 const toastBtn=el('toast-stack').children[0].children.find(c=>c.tagName==='BUTTON');
 assert.ok(toastBtn,'action toast must include an action button');
 toastBtn.onclick();
 assert.equal(run('__undoCount'),1);
 assert.equal(el('toast-stack').children.length,0);
 run("openKeyDialog()");
 assert.equal(el('key-dialog').classList.contains('hidden'),false);
 el('key-dialog').close();
 assert.equal(el('key-dialog').classList.contains('hidden'),true,'Esc/close on key-dialog must re-sync hidden class');
 run("openDrawer('测试抽屉','副标题','<p>hello</p>',()=>{globalThis.__dMount=(globalThis.__dMount||0)+1;})");
 assert.equal(el('drawer-backdrop').classList.contains('hidden'),false);
 assert.equal(el('drawer-title').textContent,'测试抽屉');
 assert.equal(run('__dMount'),1);
 run("closeDrawer()");
 assert.equal(el('drawer-backdrop').classList.contains('hidden'),true);
 assert.deepEqual(Array.from(run("sortRows([{n:10},{n:null},{n:2}], x=>x.n, 'asc').map(x=>x.n)")),[2,10,null]);
 // Task 2: 5+1 sidebar convergence, VIEW_ALIASES (#add -> accounts+drawer), parent nav highlight for auto/logs/keys, cmd palette & engine popover.
 const navViews=[...html.matchAll(/<button[^>]*class="nav[^"]*"[^>]*data-view="([^"]+)"/g)].map(m=>m[1]);
 assert.deepEqual(navViews,['overview','accounts','models','media','capacity','usage','settings'],'sidebar must converge to 5+1 workspace items');
 assert.ok(html.includes('id="btn-engine-menu"')&&html.includes('id="engine-popover"'),'engine external links must collapse into #engine-popover');
 const pairedViews=['overview','accounts','auto','models','media','usage','logs','settings','keys'].map(v=>el('view-'+v));
 const pairedNavs=navViews.map(v=>{const e=element();e.dataset.view=v;return e;});
 const allViewsBackup=views.slice(), allNavsBackup=navs.slice();
 views.splice(0,views.length,...pairedViews);
 navs.splice(0,navs.length,...pairedNavs);
 fetchImpl=async()=>reply({ok:true,platforms:[],rows:[],items:[],keys:[],lines:''});
 run("switchView('auto')");
 assert.equal(el('view-auto').classList.contains('active'),true);
 assert.equal(pairedNavs.find(n=>n.dataset.view==='accounts').classList.contains('active'),true,'auto must highlight parent accounts nav');
 run("switchView('logs')");
 assert.equal(el('view-logs').classList.contains('active'),true);
 assert.equal(pairedNavs.find(n=>n.dataset.view==='usage').classList.contains('active'),true,'logs must highlight parent usage nav');
 run("switchView('keys')");
 assert.equal(el('view-keys').classList.contains('active'),true);
 assert.equal(pairedNavs.find(n=>n.dataset.view==='settings').classList.contains('active'),true,'keys must highlight parent settings nav');
 run("switchView('add')");
 assert.equal(el('view-accounts').classList.contains('active'),true,'legacy add alias must land on accounts');
 assert.equal(el('drawer-backdrop').classList.contains('hidden'),false,'legacy add alias must open add drawer');
 run("closeDrawer()");
 views.splice(0,views.length,...allViewsBackup);
 navs.splice(0,navs.length,...allNavsBackup);
 run("openCmdPalette('签到')");
 assert.equal(el('cmd-backdrop').classList.contains('hidden'),false);
 assert.match(el('cmd-list').innerHTML,/签到/);
 run("closeCmdPalette()");
 assert.equal(el('cmd-backdrop').classList.contains('hidden'),true);
 // Task 3: Overview action queue, sortable account columns without duplicate unlimited balance, offline guard in add-drawer.
 run("ACC_SORT={key:'remain',dir:'asc'}; renderPlatforms([{name:'qwenwork',health:true,inflight:0,base_url:'http://127.0.0.1:8792',accounts:[{name:'b-rich',realm:'cn',remain:500,size:null,enabled:true},{name:'a-low',realm:'cn',remain:80,size:null,enabled:true}]}])");
 assert.ok(el('platforms').innerHTML.indexOf('a-low')<el('platforms').innerHTML.indexOf('b-rich'),'ACC_SORT remain asc must order low before rich');
 assert.match(el('platforms').innerHTML,/data-add-account="qwenwork"/,'platform card header must embed + 添加账号 drawer trigger');
 assert.match(el('platforms').innerHTML,/data-acc-sort="remain"/,'account table must render sortable remain header');
 assert.match(el('platforms').innerHTML,/按量计费/,'unlimited balance row should not print duplicate number pill');
 run("renderOverview({platforms:[{name:'trae',health:false,error:'offline',base_url:'http://127.0.0.1:8791',accounts:[{name:'t1',enabled:true,remain:10,can_checkin:true,checked_in:false}]}],expiring:[],kpi:{platforms_ok:0,platforms_total:1,accounts:1}})");
 assert.match(el('overview-actions').innerHTML,/Trae/,'overview action queue must surface offline/issue platform');
 run("LAST_STATUS={platforms:[{name:'trae',health:false,enabled:true,base_url:'http://127.0.0.1:8791',accounts:[]}]}; openAddAccountDrawer('trae')");
 assert.match(el('drawer-body').innerHTML,/离线/,'add drawer must show offline engine warning');
 assert.match(el('drawer-body').innerHTML,/id="drawer-add-start"[^>]*disabled/,'add drawer must disable OAuth start when engine is offline');
 run("closeDrawer()");
 // Task 4: 1-click single model hide (no confirm modal + Undo toast), batch/platform keep confirm, wrap-cell on model descriptions.
 run("toast=__origToast; CATALOG={items:[{id:'codearts/m1',platform:'codearts',model:'m1',desc:'very long description text that should wrap cleanly inside column',fav:false}],hidden:[],total:1}; renderModels()");
 assert.match(el('model-groups').innerHTML,/wrap-cell/,'model rows must allow natural text wrapping');
 el('toast-stack').children=[];
 let visPosts=[];
 fetchImpl=async(p,opt)=>{ if(p==='/api/models/visibility'){ const b=JSON.parse(opt.body); visPosts.push(b); return reply({ok:true,hidden:b.visible?[]:['codearts/m1']}); } return reply({}); };
 run("confirmAction=async()=>{throw new Error('single model hide must not open blocking confirm modal');}");
 await run("setModelVisible({id:'codearts/m1',visible:false},null)");
 assert.equal(visPosts.length,1);
 assert.equal(el('toast-stack').children.length,1,'single model hide must show non-blocking Undo toast');
 const mUndoBtn=el('toast-stack').children[0].children.find(c=>c.tagName==='BUTTON');
 assert.ok(mUndoBtn&&mUndoBtn.textContent.includes('撤销'),'toast must offer 撤销 button');
 await mUndoBtn.onclick();
 assert.equal(visPosts.length,2);
 assert.equal(visPosts[1].visible,true);
 let platformModalCount=0;
 run("confirmAction=async()=>{globalThis.__pm=(globalThis.__pm||0)+1;return false;}");
 await run("setModelVisible({platform:'codearts',visible:false},null)");
 assert.equal(run('__pm'),1,'platform-wide hide must still require confirmAction');
 assert.equal(visPosts.length,2,'cancelling platform-wide hide must not POST');
 // Task 5: Media docs moved into drawer/vault, checkbox selection incremental without full DOM rebuild, image result download + set-as-ref + gallery.
 assert.ok(html.includes('id="media-help-vault"')&&html.includes('id="btn-open-media-docs"'),'media docs must live inside toggleable drawer vault');
 run("MEDIA={items:[{id:'workbuddy/img-1',model:'img-1',platform:'workbuddy',kind:'image',tags:['text-to-image','image-to-image'],realms:['cn'],hidden:false}],hidden:[],errors:{}}; MEDIA_SELECTED.clear(); MEDIA_REF=''; renderMedia()");
 const marker='<span data-keep-check="1"></span>';
 el('media-models').innerHTML+=marker;
 run("toggleMediaSelection('workbuddy/img-1', true)");
 assert.ok(el('media-models').innerHTML.includes(marker),'selecting a media checkbox must update batch bar in place without blowing away #media-models DOM');
 assert.equal(el('media-selected-count').textContent,'已选 1');
 run("document.getElementById('media-model').value='workbuddy/img-1'; document.getElementById('media-prompt').value='sunrise';");
 fetchImpl=async p=>p==='/v1/images/generations'?reply({model:'workbuddy/img-1',credit:6,data:[{url:'https://example.com/out.png'}]}):reply({});
 await run("mediaGenerate()");
 assert.match(el('media-result').innerHTML,/下载图片/,'image result must offer download link');
 assert.match(el('media-result').innerHTML,/data-media-use-ref/,'image result must offer set-as-reference button');
 assert.match(el('media-gallery').innerHTML,/https:\/\/example\.com\/out\.png/,'session gallery must record generated media');
 run("useMediaResultAsRef('https://example.com/out.png')");
 assert.equal(run('MEDIA_REF'),'https://example.com/out.png');
 el('toast-stack').children=[];
 run("confirmAction=async()=>{throw new Error('single media hide must not open blocking confirm modal');}");
 fetchImpl=async(p,opt)=>p==='/api/models/visibility'?reply({ok:true,hidden:['workbuddy/img-1']}):reply({});
 await run("setMediaVisible('workbuddy/img-1', false, null)");
 assert.equal(el('toast-stack').children.length,1,'single media hide must show non-blocking Undo toast');
 // Task 6: 1160px chart breakpoint, wide .chart-hit SVG zones, usage table sort, log-pause protection.
 assert.ok(html.includes('min-width:1160px'),'usage-chart-grid dual-column breakpoint should lower to 1160px');
 run("USAGE={rows:[{at:100,iso:'2026-12-01T10:00',platform:'workbuddy',model:'m-big',prompt:100,completion:20,total:120,cached:20,outcome:'ok'},{at:200,iso:'2026-12-01T10:10',platform:'workbuddy',model:'m-small',prompt:10,completion:5,total:15,cached:5,outcome:'ok'}],usd_cny:null}; USAGE_SORT={records:{key:'total',dir:'asc'},conv:{key:'',dir:'desc'},permodel:{key:'',dir:'desc'}}; renderUsage()");
 assert.ok(el('usage-body').innerHTML.indexOf('m-small')<el('usage-body').innerHTML.indexOf('m-big'),'usage table sort total asc must place smaller row first');
 assert.match(el('usage-charts').innerHTML,/class="chart-hit"/,'token chart must render wide transparent column hit rect');
 assert.match(el('usage-cache').innerHTML,/class="chart-hit"/,'cache hit rate chart must render wide transparent column hit rect');
 run("USAGE_SORT={records:{key:'',dir:'desc'},conv:{key:'',dir:'desc'},permodel:{key:'',dir:'desc'}}");
 let logFetches=0;
 el('log-level').value='';
 el('logbody').innerHTML='<span>KEEP_LOG</span>';
 el('log-pause').checked=true;
 fetchImpl=async()=>{logFetches++;return reply({lines:'NEW_LOG'});};
 await run("loadLogs(false)");
 assert.equal(logFetches,0,'auto-poll loadLogs(false) must skip when #log-pause is checked');
 assert.equal(el('logbody').innerHTML,'<span>KEEP_LOG</span>');
 await run("loadLogs(true)");
 assert.equal(logFetches,1,'manual loadLogs(true) must refresh even when #log-pause is checked');
 assert.match(el('logbody').innerHTML,/NEW_LOG/);
 el('log-pause').checked=false;
 // Task 7: zero-fetch reveal key toggle, non-blocking startAutomationJob, aligned platform grid, wrap-cell keys, no static panel password filler card.
 assert.equal(html.includes('<h3>引擎面板密码</h3>'),false,'static panel password filler card should be removed');
 store.set('gh_key','agg-local-test-secret');
 el('btn-reveal-key').textContent='显示';
 el('set-key').textContent='••••••••';
 let revealFetches=0;
 fetchImpl=async()=>{revealFetches++;return reply({});};
 el('btn-reveal-key').onclick();
 assert.equal(revealFetches,0,'#btn-reveal-key must toggle locally with 0 fetch requests');
 assert.equal(el('set-key').textContent,'agg-local-test-secret');
 el('btn-reveal-key').onclick();
 assert.equal(el('set-key').textContent,'••••••••');
 run("confirmAction=async()=>{throw new Error('automation run must not block with confirm modal');}; AUTOMATION_IDEMPOTENCY=null; AUTOMATION_JOB=null;");
 const autoPlan={version:'v-t7',steps:[{step_id:'wb.checkin',label:'WB Checkin',kind:'checkin',platform:'workbuddy',supported:true}]};
 fetchImpl=async(p,opt)=>{
   if(p==='/api/automation/plan') return reply({ok:true,...autoPlan});
   if(p==='/api/automation/jobs'&&opt?.method==='POST') return reply({ok:true,job:{id:'job-t7',status:'running',completed:0,counts:{succeeded:0,skipped:0,failed:0,partial:0,unknown:0,submitted:0},steps:[{step_id:'wb.checkin',label:'WB Checkin',status:'running',summary:'running'}]}});
   return reply({ok:true,platforms:[{name:'qoder',enabled:true,launch_configured:false,process:{managed:false,running:false,state:'unknown'}}]});
 };
 await run("startAutomationJob(null, undefined, true)");
 assert.equal(run("AUTOMATION_JOB?.id"),'job-t7');
 await run("loadPlatforms()");
 assert.match(el('platform-list').innerHTML,/<table/,'platform process list should render as an aligned table grid');
 run("KEYS_DATA=[{id:'k2',name:'Wrap',prefix:'sk-1',enabled:true,limits:{allowed_models:['a/1','b/2']},usage:{}}]; renderKeys()");
 assert.match(el('keys-list').innerHTML,/wrap-cell/,'API keys allowed_models cell must allow natural wrapping');
 const ovHtml=html.slice(html.indexOf('id="view-overview"'),html.indexOf('id="view-accounts"'));
 assert.equal(ovHtml.includes('class="split-2"'),false,'overview platform cards, estimate, and expiring table should span full width rather than split-2');
 run("renderExpiring([{platform:'workbuddy',account:'u',name:'pkg',remain:10,expire:'2026-12-20 12:00',days_left:5,burn_days:9}])");
 assert.ok(el('expiring-list').innerHTML.indexOf('5 天')<el('expiring-list').innerHTML.indexOf('2026-12-20'),'remaining days badge should appear before exact expiration timestamp');
 run("renderExpiring([{platform:'workbuddy',account:'u',name:'远期包',remain:50,expire:'2027-01-15 00:00',days_left:25.0}])");
 assert.equal(el('expiring-list').innerHTML.includes('远期包'),false,'packages expiring after 20 days should be omitted');
 assert.equal(el('overview-expiring-soon').textContent,'0 个');
 // Raccoon unbound device state: honest skipped summary, no false 待签到 queue, bind-device CTA across views.
 const raccoonBrief=run("briefForCheckin({ok:true,result:{results:[{ok:true,skipped:true},{ok:true,skipped:true}],details:['u1(1): unbound — x','u2(2): unbound — x'],job:'checkin',skipped:true,msg:'跳过 2 个账号：2 个未绑可信设备（需先补绑设备）'}})");
 assert.match(raccoonBrief,/0\/2 成功/,'skipped raccoon accounts must not count as succeeded');
 assert.match(raccoonBrief,/未绑可信设备/,'skipped raccoon brief must explain unbound cause');
 assert.doesNotMatch(raccoonBrief,/2\/2 成功|job:/,'briefForCheckin must neither inflate ok count nor leak job field');
 run("renderOverview({platforms:[{name:'raccoon',health:true,base_url:'http://127.0.0.1:7867',accounts:[{uid:'8061923',name:'u1',enabled:true,remain:100,checked_in:false,can_checkin:false,device_bound:'unbound'},{uid:'8062795',name:'u2',enabled:true,remain:200,checked_in:false,can_checkin:false,device_bound:'unbound'}]}],expiring:[],kpi:{platforms_ok:1,platforms_total:1,accounts:2}})");
 assert.doesNotMatch(el('overview-actions').innerHTML,/待签到\/打卡/,'unbound raccoon accounts must not sit in pending check-in queue');
 assert.match(el('overview-actions').innerHTML,/2 个账号未绑可信设备/,'overview queue must surface unbound raccoon accounts');
 assert.match(el('overview-actions').innerHTML,/data-ov-bind-raccoon/,'overview queue must render one-click bind-device button');
 run("renderPlatforms([{name:'raccoon',health:true,inflight:0,base_url:'http://127.0.0.1:7867',accounts:[{uid:'8061923',name:'u1',realm:'cn',remain:100,size:null,enabled:true,checked_in:false,can_checkin:false,device_bound:'unbound'}]}])");
 assert.match(el('platforms').innerHTML,/未绑设备/,'raccoon account table must label unbound device accounts');
 assert.match(el('platforms').innerHTML,/data-bind-raccoon/,'raccoon platform card header must expose bind-device button');
 assert.equal(run("AUTO_BUTTONS.raccoon.some(g=>g.items.some(i=>i.k==='engine/raccoon/panel/api/accounts/bind-device-all'))"),true);
 let bindPosts=[];
 fetchImpl=async(p,opt)=>{
   if(p==='/api/engine'&&opt?.method==='POST'){ bindPosts.push(JSON.parse(opt.body)); return reply({ok:true,platform:'raccoon',path:'panel/api/accounts/bind-device-all',result:{ok:2,results:[{uid:'8061923',ok:true},{uid:'8062795',ok:true}]}}); }
   return reply({ok:true,platforms:[],expiring:[],kpi:{platforms_ok:1,platforms_total:1,accounts:2}});
 };
 await run("bindRaccoonDevices(null)");
 assert.equal(bindPosts.length,1);
 assert.equal(bindPosts[0].path,'panel/api/accounts/bind-device-all');
 console.log('dashboard offline: 503/retry, single-flight, invalidation, 401, pagination, cost coverage, unknown, result states, navigation, self-update, theme, load latency passed');
})().catch(error=>{console.error(error);process.exitCode=1;});
'''
        script = "const html=" + json.dumps(_DASHBOARD_HTML) + ";" + chr(10) + script
        result = subprocess.run(['node', '-'], input=script,
                                text=True, encoding='utf-8', capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_gateway_update_deploy_requires_confirm_and_update(self):
        import sys
        import types
        from unittest.mock import Mock
        calls = []
        stub = types.ModuleType("gateway_update")
        stub.schedule_update = lambda *a, **k: calls.append(a) or {
            "ok": True, "status": "scheduled", "version": "1.11.0", "commit": "c" * 40}
        shutdowns = []
        server = type("S", (), {"shutdown": lambda self: shutdowns.append(1)})()
        scope = isolated(ROOT / "router.py",
                         {"Handler", "_gateway_update_deploy", "_gateway_update_deploy_thread",
                          "_gateway_update_job_state", "_gateway_update_error"},
                         {"threading": threading, "os": __import__("os"), "HERE": str(ROOT),
                          "_gateway_update_lock": threading.Lock(),
                          "_gateway_update_job": {"status": "idle", "version": "", "commit": "",
                                                  "error": "", "ts": 0.0},
                          "_SERVER": server,
                          "_gateway_update_snapshot": lambda force=False: {
                              "ok": True, "current": "1.10.0", "has_update": True,
                              "latest": {"tag": "v1.11.0", "version": "1.11.0", "commit": "c" * 40}}})
        old = sys.modules.get("gateway_update")
        sys.modules["gateway_update"] = stub
        try:
            handler = scope["Handler"].__new__(scope["Handler"])
            handler._send_json = Mock()
            handler._deny = Mock()
            handler._post_body = {}
            handler._api_gateway_update_deploy()
            handler._deny.assert_called_once()
            self.assertEqual(handler._deny.call_args.args[0], 400)
            self.assertEqual(calls, [])
            handler._post_body = {"confirm": True}
            handler._api_gateway_update_deploy()
            handler._send_json.assert_called_once()
            self.assertEqual(handler._send_json.call_args.args[0], 202)
            deadline = time.time() + 5
            while scope["_gateway_update_job_state"]()["status"] != "scheduled" and time.time() < deadline:
                time.sleep(0.02)
            self.assertEqual(scope["_gateway_update_job_state"]()["status"], "scheduled")
            self.assertEqual(len(calls), 1)
            deadline = time.time() + 5
            while not shutdowns and time.time() < deadline:
                time.sleep(0.02)
            self.assertEqual(shutdowns, [1])
            with self.assertRaises(ValueError):
                scope["_gateway_update_deploy"]({"ok": True, "has_update": True,
                                                 "latest": {"version": "1.11.0"}})
        finally:
            if old is None:
                sys.modules.pop("gateway_update", None)
            else:
                sys.modules["gateway_update"] = old

    def test_gateway_update_deploy_preflight_failure_is_retryable(self):
        import sys
        import types
        from unittest.mock import Mock
        attempts = []
        stub = types.ModuleType("gateway_update")
        def schedule(root, snapshot, parent_pid, **kw):
            attempts.append(1)
            if len(attempts) == 1:
                raise ValueError("candidate regression failed")
            return {"ok": True, "status": "scheduled", "version": "1.11.0", "commit": "c" * 40}
        stub.schedule_update = schedule
        shutdowns = []
        server = type("S", (), {"shutdown": lambda self: shutdowns.append(1)})()
        scope = isolated(ROOT / "router.py",
                         {"_gateway_update_deploy", "_gateway_update_deploy_thread",
                          "_gateway_update_job_state", "_gateway_update_error"},
                         {"threading": threading, "os": __import__("os"), "HERE": str(ROOT),
                          "_gateway_update_lock": threading.Lock(),
                          "_gateway_update_job": {"status": "idle", "version": "", "commit": "",
                                                  "error": "", "ts": 0.0},
                          "_SERVER": server})
        snapshot = {"ok": True, "current": "1.10.0", "has_update": True,
                    "latest": {"tag": "v1.11.0", "version": "1.11.0", "commit": "c" * 40}}
        old = sys.modules.get("gateway_update")
        sys.modules["gateway_update"] = stub
        try:
            with self.assertRaises(ValueError):
                scope["_gateway_update_deploy"]({"ok": True, "has_update": False})
            scope["_gateway_update_deploy"](snapshot)
            deadline = time.time() + 5
            while scope["_gateway_update_job_state"]()["status"] != "failed" and time.time() < deadline:
                time.sleep(0.02)
            state = scope["_gateway_update_job_state"]()
            self.assertEqual(state["status"], "failed")
            self.assertIn("candidate regression failed", state["error"])
            self.assertEqual(shutdowns, [])
            scope["_gateway_update_deploy"](snapshot)
            deadline = time.time() + 5
            while scope["_gateway_update_job_state"]()["status"] != "scheduled" and time.time() < deadline:
                time.sleep(0.02)
            self.assertEqual(scope["_gateway_update_job_state"]()["status"], "scheduled")
            self.assertEqual(len(attempts), 2)
        finally:
            if old is None:
                sys.modules.pop("gateway_update", None)
            else:
                sys.modules["gateway_update"] = old


    def test_count_tokens_route_preserves_shape_and_disables_stream(self):
        import contextlib
        from unittest.mock import Mock
        forward = Mock(return_value=(200, {"Content-Type": "application/json"}, b'{"input_tokens":42}'))
        self.ns.update(
            resolve_model=lambda m: ({"name": "workbuddy", "base_url": "http://127.0.0.1:8788"},
                                     "claude-sonnet", "workbuddy/claude-sonnet", None),
            forward=forward,
            _platform_inflight=lambda *_: contextlib.nullcontext(),
            _wb_plan=lambda m, r, p, h: {"order": ["cn"], "key": None, "reasons": []},
            _wb_retryable=lambda *a: False,
            _wb_health_success=lambda *a: None,
            _wb_sticky_set=lambda *a: None,
            _wb_log_route=lambda *a, **k: None,
            log=lambda *_: None,
        )
        obj = self.post("/v1/messages/count_tokens", json.dumps({
            "model": "workbuddy/claude-sonnet",
            "stream": True,
            "messages": [{"role": "user", "content": "hi"}],
        }).encode())
        obj._send_json = Mock()
        obj._relay_stream = Mock(side_effect=AssertionError("count_tokens must not stream"))
        sent_chunks = []
        obj.send_response = lambda code: sent_chunks.append(("code", code))
        obj.send_header = lambda k, v: None
        obj.end_headers = lambda: None
        obj.wfile = Mock()
        obj.do_POST()
        self.assertEqual(forward.call_args.args[1:3], ("POST", "/v1/messages/count_tokens"))
        self.assertEqual(forward.call_args.args[5], False)
        written = json.loads(obj.wfile.write.call_args.args[0].decode("utf-8"))
        self.assertEqual(written, {"input_tokens": 42})
        self.assertNotIn("model", written)
        # Error response on count_tokens uses Anthropic error envelope.
        obj2 = self.post("/v1/messages/count_tokens", b"{}")
        obj2._authorized = lambda: False
        obj2._send_json = Mock()
        obj2._deny = self.ns["Handler"]._deny.__get__(obj2)
        obj2.do_POST()
        self.assertEqual(obj2._send_json.call_args.args[1].get("type"), "error")

    def test_abs_media_url_respects_forwarded_host_and_rejects_bad_host(self):
        self.ns["CONFIG"] = {"listen_port": 8787}
        obj = object.__new__(self.ns["Handler"])
        obj.headers = {"Host": "hub.example.com", "X-Forwarded-Proto": "https"}
        url = obj._abs_media_url("/v1/videos/a/content?t=1")
        self.assertTrue(url.startswith("https://hub.example.com/v1/videos/a/content?t=1&gw_exp="))
        obj.headers = {"Host": "evil.com/path@x"}
        bad_fallback = obj._abs_media_url("/v1/videos/a/content?t=1")
        self.assertTrue(bad_fallback.startswith("http://127.0.0.1:8787/v1/videos/a/content"))

    def test_status_cache_coalesces_status_and_estimate(self):
        from unittest.mock import Mock
        calls = []
        gate = threading.Event()
        entered = threading.Event()

        def slow_status(up):
            calls.append(up["name"])
            entered.set()
            gate.wait(timeout=2)
            return {"name": up["name"], "health": True, "accounts": [], "inflight": 0, "expiring": []}

        scope = isolated(ROOT / "router.py", {
            "Handler", "_platform_status_cached", "_clear_status_cache", "estimate_snapshot",
            "_known_num", "_num", "_credit_rate", "_estimate_at", "_split_free_rows",
        }, {
            "CONFIG": {"upstreams": [{"name": "qoder", "base_url": "http://127.0.0.1:8790"}],
                       "disabled_platforms": [], "listen_port": 8787},
            "active_upstreams": lambda: [{"name": "qoder", "base_url": "http://127.0.0.1:8790"}],
            "platform_status": slow_status,
            "public_catalog": lambda: [],
            "_model_hidden": lambda *_: False,
            "_estimate_rows": lambda _: [],
            "PLATFORM_BALANCE_UNIT": {"qoder": "积分"},
            "ESTIMATE_EXCLUDED": set(),
            "ESTIMATE_TTL": 120.0,
            "_estimate_lock": threading.Lock(),
            "_estimate_cache": {"ts": 0.0, "data": None},
            "STATUS_CACHE_TTL": 5.0,
            "_status_cache_lock": threading.Lock(),
            "_status_cache": {},
            "threading": threading,
            "time": time,
        })
        handler = object.__new__(scope["Handler"])
        handler.path = "/api/status"
        handler._send_json = Mock()
        t1 = threading.Thread(target=handler._api_status)
        t2 = threading.Thread(target=lambda: scope["estimate_snapshot"](False))
        t1.start()
        entered.wait(timeout=2)
        t2.start()
        time.sleep(0.05)
        gate.set()
        t1.join(timeout=2)
        t2.join(timeout=2)
        self.assertEqual(calls, ["qoder"])
        scope["_clear_status_cache"]()
        self.assertEqual(scope["_status_cache"], {})

    def test_gwconfig_automation_daily_strict_bool_and_rollback(self):
        from unittest.mock import Mock
        scope = isolated(ROOT / "router.py", {
            "Handler", "_automation_daily_cfg", "_automation_daily_state", "_disabled_platforms",
        }, {
            "CONFIG": {"hide_pro_locked": True, "wb_dual_prefer": "auto",
                       "disabled_platforms": [], "automation_daily": {"enabled": False, "time": "09:00"}},
            "_config_lock": threading.RLock(),
            "save_config": Mock(),
            "_wb_pool_state": lambda: {"realms": {}},
            "platform_enabled": lambda *_: False,
            "log": lambda *_: None,
            "AUTOMATION_DAILY_STATE": "",
        })
        h = object.__new__(scope["Handler"])
        h.command = "POST"
        h._send_json = Mock()
        h._deny = Mock()
        # Reject string boolean & bad time
        h._post_body = {"hide_pro_locked": "false"}
        h._api_gwconfig()
        self.assertEqual(h._deny.call_args.args[0], 400)
        h._deny.reset_mock()
        h._post_body = {"automation_daily": {"enabled": True, "time": "25:99"}}
        h._api_gwconfig()
        self.assertEqual(h._deny.call_args.args[0], 400)
        # Rollback in-memory CONFIG on save_config OSError
        scope["save_config"] = Mock(side_effect=OSError("disk full"))
        h._post_body = {"automation_daily": {"enabled": True, "time": "08:15"}}
        h._api_gwconfig()
        self.assertEqual(h._send_json.call_args.args[0], 500)
        self.assertEqual(scope["CONFIG"]["automation_daily"], {"enabled": False, "time": "09:00"})

    def test_codearts_engine_whitelist_and_example_config(self):
        from unittest.mock import Mock
        handler = object.__new__(self.ns["Handler"])
        handler._send_json = Mock()
        handler._deny = Mock()
        self.ns["CONFIG"] = {"upstreams": [{"name": "codearts", "base_url": "http://127.0.0.1:8788"}]}
        self.ns["platform_enabled"] = lambda name: True
        handler._post_body = {"platform": "codearts", "path": "codearts/keepalive", "method": "POST"}
        handler._api_engine()
        self.assertEqual(handler._deny.call_args.args[0], 400)
        handler._deny.reset_mock()
        self.ns["CONFIG"] = {"upstreams": [{"name": "codearts", "base_url": "http://127.0.0.1:8788", "codearts_backend": "workbuddy"}]}
        self.ns["engine_request"] = Mock(return_value={"ok": True})
        self.ns["log"] = lambda *_: None
        handler._api_engine()
        self.assertEqual(handler._send_json.call_args.args[0], 200)
        example = json.loads((ROOT / "config.example.json").read_text(encoding="utf-8-sig"))
        self.assertEqual(example.get("api_key"), "")
        self.assertTrue(any(u.get("name") == "codearts" for u in example.get("upstreams", [])))
        self.assertFalse(any(u.get("panel_password") == "admin" for u in example.get("upstreams", [])))


    # ------------------------------------------------------------------
    # 小浣熊引擎适配（xhx2api → free-riding-agent）
    # ------------------------------------------------------------------

    def _fra_scope(self):
        """加载 router.py 里的 FRA 翻译器与端点表。

        端点表是模块级 dict 赋值，isolated() 只取函数/类，所以这里单独 exec
        那段赋值（它引用的翻译器已由 isolated 注入）。
        """
        names = [
            "_fra_accounts_to_overview", "_fra_quotas_to_points",
            "_fra_stats_to_usage", "_fra_logs_to_requests",
            "_fra_logs_to_bills", "_fra_tasks_to_checkin",
            "_fra_is_engine", "_fra_map_path",
        ]
        scope = isolated(ROOT / "router.py", names)
        # 端点表：源码里是 _FRA_ENDPOINTS = {...}，直接构造等价映射
        scope["_FRA_ENDPOINTS"] = {
            "/panel/api/overview": ("/api/accounts", scope["_fra_accounts_to_overview"]),
            "/panel/api/points": ("/api/quotas", scope["_fra_quotas_to_points"]),
            "/panel/api/usage": ("/api/logs/stats", scope["_fra_stats_to_usage"]),
            "/panel/api/requests": ("/api/logs", scope["_fra_logs_to_requests"]),
            "/panel/api/balance_all": ("/api/quotas", scope["_fra_quotas_to_points"]),
            "/panel/api/checkin_all": ("/api/tasks/run", scope["_fra_tasks_to_checkin"]),
        }
        return scope

    def test_fra_engine_detected_by_explicit_config_not_port(self):
        """引擎类型必须靠显式配置判定：端口是部署细节，拿它当判据会静默失效。"""
        scope = self._fra_scope()
        self.assertTrue(scope["_fra_is_engine"]({"engine_kind": "fra"}))
        self.assertTrue(scope["_fra_is_engine"]({"engine_kind": " FRA "}))
        # 端口一样但没配 engine_kind → 不是 FRA（可能是老 xhx2api 换了端口）
        self.assertFalse(scope["_fra_is_engine"]({"base_url": "http://127.0.0.1:8787"}))
        self.assertFalse(scope["_fra_is_engine"]({}))

    def test_fra_path_mapping_covers_gateway_endpoints(self):
        """网关用到的端点都要有映射；未知端点返回 None（降级成空数据）。"""
        scope = self._fra_scope()
        m = scope["_fra_map_path"]
        self.assertEqual(m("/panel/api/overview")[0], "/api/accounts")
        self.assertEqual(m("/panel/api/points")[0], "/api/quotas")
        self.assertEqual(m("/panel/api/requests?limit=100")[0], "/api/logs")
        # 逐账号账单走 logs 过滤
        self.assertEqual(m("/panel/api/accounts/abc123/bills?limit=50")[0], "/api/logs")
        # 未映射：不能抛错，返回 None 让调用方降级
        self.assertIsNone(m("/panel/api/accounts/scan"))
        self.assertIsNone(m(""))

    def test_fra_accounts_translated_to_overview_shape(self):
        """FRA 账号行 → xhx2api overview 形状，非小浣熊渠道要过滤掉。"""
        scope = self._fra_scope()
        resp = {"ok": True, "data": {"accounts": [
            {"id": "acct-1", "provider": "xiaohuanxiong", "status": "valid",
             "enabled": True, "label": "小浣熊 A", "credits": 3873,
             "meta": {"deviceId": "dev-abc", "lastCheckin": "2026-12-09"}},
            {"id": "acct-2", "provider": "xiaohuanxiong", "status": "credential_invalid",
             "enabled": True, "label": "小浣熊 B", "credits": None, "meta": {}},
            {"id": "acct-3", "provider": "xiaohuanxiong", "status": "valid",
             "enabled": True, "label": "小浣熊 C", "deviceId": "dev-def",
             "lastCheckin": "2026-12-15"},
            {"id": "kilo-1", "provider": "kilo-free", "status": "valid", "enabled": True},
        ]}}
        out = scope["_fra_accounts_to_overview"](resp)
        rows = out["accounts"]
        self.assertEqual(len(rows), 3, "非小浣熊渠道必须被过滤")
        a = rows[0]
        self.assertEqual(a["uid"], "acct-1")
        self.assertEqual(a["credits"], 3873)
        self.assertFalse(a["disabled"])
        # 必须是日期字符串：normalize_raccoon 拿它和「东八区今天」比较，
        # 压成 bool 会让 checked_in 恒为 false（2026-12-15 修复的显示 bug）。
        self.assertEqual(a["checked_in"], "2026-12-09")
        self.assertEqual(a["device_bound"], "bound")
        # 顶层字段（FRA 2026-12-15 起）优先于 meta
        c = rows[2]
        self.assertEqual(c["device_bound"], "bound")
        self.assertEqual(c["checked_in"], "2026-12-15")
        b = rows[1]
        self.assertTrue(b["disabled"], "credential_invalid 不参与调度")
        self.assertEqual(b["device_bound"], "unbound")

    def test_raccoon_expired_credential_is_not_marked_pending(self):
        """FRA locallyExpired / credential_invalid 要标过期，不能再显示「待签」。"""
        norm = self.ns['normalize_raccoon']
        a = norm({'uid': 'u1', 'credits': 0, 'checked_in': '',
                  'device_bound': 'bound', 'status': 'unknown',
                  'locally_expired': True,
                  'refresh_error': '小浣熊 refresh_token 已失效（HTTP 401，code 200003），需重新登录'})
        self.assertEqual(a['account_status'], 'expired')
        self.assertIn('需重新登录', a['last_error'])
        self.assertFalse(a['can_checkin'])
        b = norm({'uid': 'u2', 'credits': 0, 'checked_in': '',
                  'status': 'credential_invalid'})
        self.assertEqual(b['account_status'], 'expired')
        self.assertFalse(b['can_checkin'])
        ok = norm({'uid': 'u3', 'credits': 1, 'checked_in': '',
                   'device_bound': 'bound', 'status': 'valid'})
        self.assertIsNone(ok['account_status'])
        self.assertTrue(ok['can_checkin'])

    def test_fra_logs_preserve_cache_reported_tristate(self):
        """cached_reported 必须原样透传：None/False/True 三种语义不能压成一个。"""
        scope = self._fra_scope()
        resp = {"ok": True, "data": {"logs": [
            {"ts": "2026-12-09T06:21:29Z", "accountId": "a1", "model": "m1",
             "status": 200, "promptTokens": 14, "completionTokens": 2,
             "cachedTokens": 0, "cachedReported": False, "latencyMs": 640},
            {"ts": "2026-12-09T06:22:00Z", "accountId": "a2", "model": "m2",
             "status": 200, "promptTokens": 100, "completionTokens": 5,
             "cachedTokens": 80, "cachedReported": True, "latencyMs": 300},
        ]}}
        out = scope["_fra_logs_to_requests"](resp)
        rows = out["requests"]
        self.assertEqual(len(rows), 2)
        self.assertIs(rows[0]["cached_reported"], False, "上游没给字段要保留 False")
        self.assertIs(rows[1]["cached_reported"], True)
        self.assertEqual(rows[1]["cached_tokens"], 80)
        # FRA 没有逐请求扣费：credit 必须是 None（未知），不能是 0（免费）
        self.assertIsNone(rows[0]["credit"])

    def test_fra_stats_marks_total_only_granularity(self):
        """没有逐日拆分时必须显式标注，避免调用方当完整快照用。"""
        scope = self._fra_scope()
        out = scope["_fra_stats_to_usage"]({"data": {"totals": {
            "requests": 2, "promptTokens": 14, "completionTokens": 2, "totalTokens": 16}}})
        self.assertEqual(out["days"], [], "不能伪造逐日数据")
        self.assertEqual(out["granularity"], "total_only")
        self.assertEqual(out["total_tokens"], 16)

    def test_fra_model_rows_filtered_and_prefix_stripped(self):
        """FRA 是 45 渠道聚合，/v1/models 会混入别的渠道；只留小浣熊并剥前缀。

        不剥前缀会变成 raccoon/xiaohuanxiong/sn-...；不过滤会把 kilo-free 等
        别的渠道模型挂到小浣熊平台卡片下（实测 31 个里只有 9 个是小浣熊）。
        """
        names = ["_fra_filter_model_rows"]
        scope = isolated(ROOT / "router.py", names)
        scope["_FRA_RACCOON_PREFIX"] = "xiaohuanxiong/"
        rows = [
            {"id": "xiaohuanxiong/sn-deepseek-v4-1-flash-1017", "capabilities": {"image": False}},
            {"id": "xiaohuanxiong/raccoon-image-gen", "capabilities": {"image": True}},
            {"id": "kilo-free/kilo-auto/free"},
            {"id": "opencode-zen-free/longcat-2.5-free"},
            {"id": "xiaohuanxiong/"},  # 只有前缀、没有模型名 → 丢弃
        ]
        out = scope["_fra_filter_model_rows"](rows)
        ids = [r["id"] for r in out]
        self.assertEqual(ids, ["sn-deepseek-v4-1-flash-1017", "raccoon-image-gen"])
        # 原始对象不能被就地改写（缓存里可能还有引用）
        self.assertEqual(rows[0]["id"], "xiaohuanxiong/sn-deepseek-v4-1-flash-1017")
        # 其余字段要保留（capabilities.image 用于媒体目录）
        self.assertTrue(out[1]["capabilities"]["image"])

    def test_media_base_url_splits_chat_and_image_engines(self):
        """对话在 FRA、生图在 xhx2api 时，媒体请求必须走 media_base_url。

        换引擎后 FRA 没有生图通道，xhx2api 保留只做生图。两者地址与 Key 都不同，
        混用会把生图请求发到不支持的引擎上。
        """
        names = ["_upstream_base", "_upstream_headers"]
        scope = isolated(ROOT / "router.py", names)
        base = scope["_upstream_base"]
        headers = scope["_upstream_headers"]

        up = {
            "base_url": "http://127.0.0.1:8787",
            "media_base_url": "http://127.0.0.1:7867",
            "api_key": "fra-key",
            "media_api_key": "xhx-key",
        }
        # 对话走 base_url + api_key
        self.assertEqual(base(up), "http://127.0.0.1:8787")
        self.assertEqual(headers(up)["Authorization"], "Bearer fra-key")
        # 媒体走 media_base_url + media_api_key
        self.assertEqual(base(up, media=True), "http://127.0.0.1:7867")
        self.assertEqual(headers(up, media=True)["Authorization"], "Bearer xhx-key")
        # 没配 media_* 时行为完全不变（老部署不受影响）
        plain = {"base_url": "http://127.0.0.1:7867", "api_key": "k"}
        self.assertEqual(base(plain), "http://127.0.0.1:7867")
        self.assertEqual(base(plain, media=True), "http://127.0.0.1:7867")
        self.assertEqual(headers(plain, media=True)["Authorization"], "Bearer k")

    def test_fra_overview_merges_credits_from_quotas(self):
        """余额在 /api/quotas 而不在 /api/accounts，overview 必须合并两处。

        FRA 把「账号凭据」与「余额」分成两个端点。不合并的话看板每个账号都
        显示「余额未知」，余量预估直接失效。
        """
        names = ["_fra_merge_credits"]
        scope = isolated(ROOT / "router.py", names)
        # 用一个假的 fetch 返回固定 quotas，避免打网络
        scope["_fra_fetch"] = lambda up, method, fra_path, orig, body, timeout: {
            "data": {"quotas": [
                {"id": "a1", "provider": "xiaohuanxiong", "credits": 3873},
                {"id": "a2", "provider": "xiaohuanxiong", "credits": 9000},
            ]}
        }
        accounts = [
            {"uid": "a1", "credits": None},
            {"uid": "a2", "credits": None},
            {"uid": "a3", "credits": None},  # quotas 里没有 → 保持未知
        ]
        scope["_fra_merge_credits"]({}, accounts, 5)
        self.assertEqual(accounts[0]["credits"], 3873)
        self.assertEqual(accounts[1]["credits"], 9000)
        self.assertIsNone(accounts[2]["credits"], "查不到余额要留 None，不能写 0")

    def test_fra_merge_credits_survives_quota_failure(self):
        """配额端点挂了不能让账号列表一起失败——余额降级为未知即可。"""
        names = ["_fra_merge_credits"]
        scope = isolated(ROOT / "router.py", names)

        def boom(*a, **k):
            raise RuntimeError("quota endpoint down")

        scope["_fra_fetch"] = boom
        accounts = [{"uid": "a1", "credits": None}]
        scope["_fra_merge_credits"]({}, accounts, 5)
        self.assertIsNone(accounts[0]["credits"])
        self.assertEqual(len(accounts), 1, "账号列表本身不能被丢掉")

    def test_fra_checkin_output_is_accepted_by_raccoon_result(self):
        """适配器输出必须能被 _raccoon_checkin_result 吃下。

        ── 这条是为了拦住一个真实回归（2026-12-09）──────────────────
        适配器第一版只回 {results: [...]}，而下游读的是 JobResult 计数
        （ok/failed/skipped 三个非负整数），于是签到**跑了**却被判成
        「响应格式无效」——面板与自动化全显示失败，每日 300 积分看似漏签。
        单测直接把两层串起来跑，形状不对当场红。
        """
        scope = isolated(
            ROOT / "router.py",
            {"_fra_tasks_to_checkin", "_raccoon_checkin_result"})
        resp = {"ok": True, "data": {"results": [
            {"accountId": "a1", "provider": "xiaohuanxiong",
             "tasks": {"xhxCheckin": {"status": "checked-in", "message": "签到成功 +300", "points": 300}}},
            {"accountId": "a2", "provider": "xiaohuanxiong",
             "tasks": {"xhxCheckin": {"status": "already", "message": "今日已签到"}}},
            {"accountId": "a3", "provider": "xiaohuanxiong",
             "tasks": {"xhxCheckin": {"status": "skipped", "message": "未绑可信设备"}}},
            {"accountId": "a4", "provider": "xiaohuanxiong",
             "tasks": {"xhxCheckin": {"status": "failed", "message": "HTTP 500"}}},
        ]}}
        adapter_out = scope["_fra_tasks_to_checkin"](resp)
        self.assertEqual((adapter_out["ok"], adapter_out["failed"], adapter_out["skipped"]), (2, 1, 1))

        # 关键：下游必须接受，不能报「格式无效」
        final = scope["_raccoon_checkin_result"](adapter_out)
        self.assertNotIn("error", final, final)
        self.assertEqual(len(final["results"]), 4)
        # 3 成功行（2 ok + 1 skipped）与 1 失败行
        self.assertEqual(sum(1 for r in final["results"] if r.get("ok")), 3)
        self.assertEqual(sum(1 for r in final["results"] if not r.get("ok")), 1)

    def test_fra_checkin_missing_counts_is_rejected_loudly(self):
        """计数缺失时要显式失败，不能被当成「成功的空签到」。"""
        scope = isolated(ROOT / "router.py", {"_raccoon_checkin_result"})
        out = scope["_raccoon_checkin_result"]({"results": [{"uid": "a1"}]})
        self.assertIn("error", out)

    def test_fra_bills_do_not_fabricate_credit(self):
        """账单里的积分留 None：编一个数字去对账比不给更糟。"""
        scope = self._fra_scope()
        out = scope["_fra_logs_to_bills"]({"data": {"logs": [
            {"ts": "2026-12-09T06:21:29Z", "model": "m1", "status": 200},
        ]}})
        items = out["bills"]
        self.assertEqual(len(items), 1)
        self.assertIsNone(items[0]["points"], "FRA 没有逐请求积分，不能编造")

    # ------------------------------------------------------------------
    # 生图产物直链：引擎内部绝对 URL → 网关签名直链
    # ------------------------------------------------------------------

    def test_media_url_to_local_path_only_strips_own_engine(self):
        """只剥「指向媒体引擎 / 环回」的产物地址；外部域名一律不碰。

        这个函数的上游是**引擎返回的 URL**。如果对外部域名也做改写，网关就
        成了「把任意上游 URL 变成本机可代理路径」的入口 —— 等于开一个无鉴权
        的任意 URL 代理。
        """
        from urllib.parse import urlsplit
        names = ["_media_url_to_local_path", "_upstream_base"]
        scope = isolated(ROOT / "router.py", names, {
            "_MEDIA_LINK_IMAGE_RE": constant(ROOT / "router.py", "_MEDIA_LINK_IMAGE_RE"),
            "urlsplit": urlsplit,
            "_upstream_by_name": lambda name: {
                "name": "raccoon",
                "base_url": "http://127.0.0.1:8799",
                "media_base_url": "http://127.0.0.1:7867",
            },
        })
        strip = scope["_media_url_to_local_path"]

        # 引擎自己的地址 → 剥成路径
        self.assertEqual(
            strip("http://127.0.0.1:7867/v1/images/19aa3c.png"),
            "/v1/images/19aa3c.png")
        self.assertEqual(
            strip("http://localhost:7867/v1/images/a.jpg"),
            "/v1/images/a.jpg")
        # 媒体引擎的**域名**形态（部署在远端时）也算自己人
        scope["_upstream_by_name"] = lambda name: {
            "name": "raccoon", "base_url": "http://engine.internal:8799",
            "media_base_url": "http://engine.internal:7867",
        }
        self.assertEqual(
            strip("http://engine.internal:7867/v1/images/x.png"),
            "/v1/images/x.png")
        # 外部域名 → 不剥（否则等于任意 URL 代理）
        self.assertIsNone(strip("http://evil.example.com/v1/images/x.png"))
        self.assertIsNone(strip("https://cdn.other.site/v1/images/x.png"))
        # 非图片路径 → 不剥
        self.assertIsNone(strip("http://127.0.0.1:7867/v1/chat/completions"))
        self.assertIsNone(strip("http://127.0.0.1:7867/panel/api/overview"))
        # 路径穿越 → 不剥
        self.assertIsNone(strip("http://127.0.0.1:7867/v1/images/..%2f..%2fetc"))
        self.assertIsNone(strip("http://127.0.0.1:7867/v1/images/....png"))
        # 非 http(s) / 不是 URL → 不剥
        self.assertIsNone(strip("file:///etc/passwd"))
        self.assertIsNone(strip("/v1/images/relative.png"))

    def test_media_download_allowed_covers_images_but_not_arbitrary_paths(self):
        """直链白名单要收图片产物，但不能变成通配。

        直链是**免鉴权**下载入口（浏览器 <img> 不带 Key），白名单一旦放宽成
        任意路径，整个网关就成了无鉴权代理。
        """
        scope = self.ns
        allowed = scope["_media_download_allowed"]
        sig = scope["_media_link_signature"]
        expires = str(int(time.time()) + 600)

        def signed(path):
            sep = "&" if "?" in path else "?"
            return "%s%sgw_exp=%s&gw_sig=%s" % (path, sep, expires, sig(path, expires))

        # 视频与图片都放行
        self.assertTrue(allowed(signed("/v1/videos/abc/content?t=1")))
        self.assertTrue(allowed(signed("/v1/images/19aa3c.png")))
        # 未签名 / 签名错 → 拒绝
        self.assertFalse(allowed("/v1/images/19aa3c.png"))
        self.assertFalse(allowed("/v1/images/19aa3c.png?gw_exp=%s&gw_sig=deadbeef" % expires))
        # 过期 → 拒绝
        past = str(int(time.time()) - 10)
        self.assertFalse(allowed("%s?gw_exp=%s&gw_sig=%s"
                                 % ("/v1/images/a.png", past,
                                    sig("/v1/images/a.png", past))))
        # 白名单外的路径（即使签名正确）→ 拒绝
        for bad in ("/v1/chat/completions", "/panel/api/overview", "/v1/models",
                    "/v1/images/", "/v1/images/a/b.png", "/v1/images/../etc/passwd"):
            self.assertFalse(allowed(signed(bad)), bad)

    def test_abs_media_url_rewrites_engine_image_url_to_gateway_link(self):
        """生图响应里的内网绝对地址要重写成网关直链，公网客户端才打得开。"""
        self.ns["CONFIG"] = {"listen_port": 8787}
        self.ns["_upstream_by_name"] = lambda name: {
            "name": "raccoon", "base_url": "http://127.0.0.1:8799",
            "media_base_url": "http://127.0.0.1:7867",
        }
        obj = object.__new__(self.ns["Handler"])
        obj.headers = {"Host": "hub.example.com", "X-Forwarded-Proto": "https"}
        out = obj._abs_media_url("http://127.0.0.1:7867/v1/images/abc123.png")
        self.assertTrue(out.startswith("https://hub.example.com/v1/images/abc123.png?"), out)
        self.assertIn("gw_exp=", out)
        self.assertIn("gw_sig=", out)
        # 外部域名原样返回（不能变成可代理链接）
        ext = "https://cdn.third.party/img.png"
        self.assertEqual(obj._abs_media_url(ext), ext)
        # 视频那条老路径不受影响
        vid = obj._abs_media_url("/v1/videos/a/content?t=1")
        self.assertTrue(vid.startswith("https://hub.example.com/v1/videos/a/content?t=1&gw_exp="))

    def test_r2h_accounts_translate_to_raccoon_overview_and_points(self):
        """raccoon2api-hub 的账号行要能被网关现有 Raccoon 看板消费。"""
        scope = isolated(
            ROOT / "router.py",
            {"_r2h_accounts_to_overview", "_r2h_accounts_to_points",
             "_r2h_account_credits", "_r2h_num"},
            {"time": time})
        raw = {"accounts": [{
            "uid": "8329930", "nickname": "用户", "disabled": False,
            "cooling": False, "restricted": False,
            "device_bound": "bound", "active_concurrent": 1,
            "credits": {"remain": 10221.0, "expiring": 50.0,
                         "expire_at": 1798761600},
            "checkin": {"ok": True, "checked_at": "2026-12-28T09:00:00"},
        }]}
        overview = scope["_r2h_accounts_to_overview"](raw)["accounts"][0]
        self.assertEqual(overview["uid"], "8329930")
        self.assertEqual(overview["credits"], 10221.0)
        self.assertEqual(overview["checked_in"], "2026-12-28")
        self.assertEqual(overview["device_bound"], "bound")
        self.assertEqual(overview["in_flight"], 1)
        self.assertFalse(overview["disabled"])
        points = scope["_r2h_accounts_to_points"](raw)["accounts"][0]
        self.assertEqual(points["remain"], 10221.0)
        self.assertEqual(points["audit"]["expire"], 1798761600.0)
        self.assertEqual(points["audit"]["expire_points"], 50.0)

    def test_r2h_usage_rows_feed_gateway_request_events_and_days(self):
        """r2h 的 usage.jsonl 字段要翻成网关 /api/usage 能直接读的事件。"""
        scope = isolated(
            ROOT / "router.py",
            {"_r2h_usage_to_requests", "_r2h_usage_day",
             "_r2h_usage_rows_raw", "_r2h_num"},
            {"time": time})
        raw = {"rows": [{
            "ts": 1798450000, "kind": "chat", "model": "sn-deepseek-v4-1-flash-1017",
            "account": "8329930", "stream": True, "status": 200,
            "elapsed_ms": 1234,
            "usage": {"prompt_tokens": 100, "completion_tokens": 20,
                      "total_tokens": 120,
                      "prompt_tokens_details": {"cached_tokens": 80}},
        }]}
        out = scope["_r2h_usage_to_requests"](raw)
        self.assertEqual(len(out["events"]), 1)
        ev = out["events"][0]
        self.assertEqual(ev["account"], "8329930")
        self.assertEqual(ev["total_tokens"], 120)
        self.assertEqual(ev["cached_tokens"], 80)
        self.assertTrue(ev["time"].startswith("20"))
        self.assertEqual(out["requests"], out["events"])
        day = scope["_r2h_usage_day"](raw)
        self.assertEqual(day["requests"], 1)
        self.assertEqual(day["total_tokens"], 120.0)
        self.assertEqual(len(day["days"]), 1)

    def test_r2h_checkin_maps_manual_pool_and_fail_counts(self):
        """r2h 签到返回不是 JobResult；必须转成 ok/failed/skipped 计数。"""
        scope = isolated(ROOT / "router.py", {"_r2h_checkin_to_job"}, {})
        raw = {"ok": False, "results": [
            {"uid": "u1", "ok": True, "status": "ok", "message": "到账"},
            {"uid": "u2", "ok": True, "status": "already", "message": "已签"},
            {"uid": "u3", "ok": False, "status": "manual", "message": "需滑块"},
            {"uid": "u4", "ok": False, "status": "failed", "message": "token 失效"},
        ]}
        job = scope["_r2h_checkin_to_job"](raw)
        self.assertEqual((job["ok"], job["failed"], job["skipped"]), (2, 1, 1))
        self.assertTrue(any("u3: manual" in line for line in job["details"]))

    def test_a2a_trae_model_map_and_account_translation(self):
        """Agent2API 的 Trae 模型/账号要能映射回网关原有形状。"""
        scope = isolated(
            ROOT / "router.py",
            {"_a2a_map_model_rows", "_a2a_accounts"},
            {"_a2a_fetch": lambda up, method, path, body=None, timeout=15: (
                {"data": {"accounts": [{
                    "provider": "trae", "id": "trae-account-1",
                    "uid": "3735521461534795", "name": "Trae 534795",
                    "displayName": "Trae 534795", "enabled": True,
                    "available": True, "checkedInToday": False,
                }]}} if path == "/api/accounts" else {
                    "data": {"dailyBurn": {
                        "trae-account-1": {"currentBalance": 2415.77}}}}
            )})
        mapped = scope["_a2a_map_model_rows"](
            {"model_map": {"deepseek-v4.1-flash": "DeepSeek-V4.1-Flash",
                           "deepseek-v4.1-flash-1214": "DeepSeek-V4.1-Flash-1214"}},
            [{"id": "deepseek-v4.1-flash"}, {"id": "other"},
             {"id": "deepseek-v4.1-flash-1214"}])
        self.assertEqual([r["id"] for r in mapped],
                         ["DeepSeek-V4.1-Flash", "DeepSeek-V4.1-Flash-1214"])
        accounts = scope["_a2a_accounts"]({"base_url": "http://x", "api_key": "k"})
        self.assertEqual(len(accounts), 1)
        a = accounts[0]
        self.assertEqual(a["uid"], "3735521461534795")
        self.assertEqual(a["status"], "ready")
        self.assertEqual(a["credits"]["remain"], 2415.77)
        self.assertEqual(a["account"]["username"], "Trae 534795")

if __name__ == '__main__':
    unittest.main()
