"""轮询错误通知行为的回归测试。

对应 issue #3（查询出错时错误消息被直接反复发送到会话导致刷屏）与
issue #2 的隐藏根因（person 模式未走统一请求路径、配置的 github_token 从不生效）。

被测行为：
- 三种轮询模式（repo/author/person）在连续失败期间只发送一次错误通知；
- 从失败恢复后发送一条恢复通知（且仅在先前真正发出过错误通知时）；
- hide_errors=True 时错误与恢复通知都不发送；
- person_polling 与 repo/author 一样通过 request_github_api 统一处理
  认证、速率限制与错误分类。
"""

import asyncio
import time

from conftest import plugin_module

POLL_INTERVAL = 0.05
WAIT_TIMEOUT = 3.0


class FakeContext:
    """记录 send_message 调用的假 Context。"""

    def __init__(self):
        self.sent = []

    async def send_message(self, unified_msg_origin, chain):
        self.sent.append((unified_msg_origin, chain.text))


def make_plugin(monkeypatch=None, fake_request=None, hide_errors=True, token=""):
    plugin = plugin_module.GitHubTracker(
        context=FakeContext(),
        config={
            "poll_interval": POLL_INTERVAL,
            "hide_errors": hide_errors,
            "github_token": token,
        },
    )
    if fake_request is not None:
        monkeypatch.setattr(plugin, "request_github_api", fake_request)
    return plugin


def make_task_info(mode, data):
    return {"id": "test0001", "mode": mode, "data": data, "last_event_id": None}


async def wait_until(predicate, timeout=WAIT_TIMEOUT):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return False


async def run_polling_for(plugin, polling_coro, min_wall=0.3):
    """启动轮询协程，运行一段时间后取消，返回已发送消息列表与 task_info。"""
    task = asyncio.create_task(polling_coro)
    await asyncio.sleep(min_wall)
    if not task.done():
        task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    return plugin.context.sent


def sequence_request(responses):
    """按序返回 (success, result) 的假 request_github_api；序列耗尽后重复最后一项。"""
    calls = {"n": 0}

    async def fake_request(session, url, method="GET"):
        idx = min(calls["n"], len(responses) - 1)
        calls["n"] += 1
        return responses[idx]

    fake_request.calls = calls
    return fake_request


FAIL = (False, "API请求失败，状态码: 403, 错误: 资源不可用")
OK_EMPTY = (True, [])


# ---------------------------------------------------------------------------
# issue #3：连续失败不得每个轮询周期都往会话里发错误消息
# ---------------------------------------------------------------------------

async def test_person_error_notified_once_then_silenced(monkeypatch):
    fake = sequence_request([FAIL])
    plugin = make_plugin(monkeypatch, fake_request=fake, hide_errors=False)

    polling = plugin.person_polling(
        "session-1", make_task_info("person", {"username": "octocat"})
    )
    sent = await run_polling_for(plugin, polling)

    assert fake.calls["n"] >= 3, "测试应至少覆盖多个轮询周期"
    errors = [text for _, text in sent if "获取公开事件失败" in text]
    assert len(errors) == 1, f"连续失败期间错误通知应只出现一次，实际 {len(errors)} 次: {errors}"


async def test_repo_error_notified_once_then_silenced(monkeypatch):
    fake = sequence_request([FAIL])
    plugin = make_plugin(monkeypatch, fake_request=fake, hide_errors=False)

    polling = plugin.repo_polling(
        "session-1", make_task_info("repo", {"owner": "octocat", "repo": "hello"})
    )
    sent = await run_polling_for(plugin, polling)

    assert fake.calls["n"] >= 3
    errors = [text for _, text in sent if "获取事件失败" in text]
    assert len(errors) == 1


async def test_author_error_notified_once_then_silenced(monkeypatch):
    fake = sequence_request([FAIL])
    plugin = make_plugin(monkeypatch, fake_request=fake, hide_errors=False)

    polling = plugin.author_polling(
        "session-1", make_task_info("author", {"username": "octocat"})
    )
    sent = await run_polling_for(plugin, polling)

    assert fake.calls["n"] >= 3
    errors = [text for _, text in sent if "获取公开事件失败" in text]
    assert len(errors) == 1


# ---------------------------------------------------------------------------
# 恢复通知：仅在实际发出过错误通知后，恢复时补发一条
# ---------------------------------------------------------------------------

async def test_person_recovery_notification(monkeypatch):
    plugin = make_plugin(monkeypatch, fake_request=sequence_request([FAIL, FAIL, OK_EMPTY]), hide_errors=False)

    polling = plugin.person_polling(
        "session-1", make_task_info("person", {"username": "octocat"})
    )
    sent = await run_polling_for(plugin, polling, min_wall=1.2)

    assert await wait_until(
        lambda: any("已恢复正常" in text for _, text in sent)
    ), f"恢复后应发送恢复通知，实际发送: {sent}"
    errors = [text for _, text in sent if "获取公开事件失败" in text]
    assert len(errors) == 1
    assert "获取公开事件失败" in sent[0][1], "应先收到错误通知再收到恢复通知"


async def test_no_recovery_notification_without_prior_error_send(monkeypatch):
    """hide_errors=True 时从未发出过错误通知，恢复时也不应突然冒出恢复通知。"""
    plugin = make_plugin(
        monkeypatch,
        fake_request=sequence_request([FAIL, OK_EMPTY]),
        hide_errors=True,
    )

    polling = plugin.person_polling(
        "session-1", make_task_info("person", {"username": "octocat"})
    )
    sent = await run_polling_for(plugin, polling, min_wall=1.2)

    assert not any("已恢复正常" in text for _, text in sent), (
        f"hide_errors=True 时不应发送恢复通知，实际发送: {sent}"
    )


# ---------------------------------------------------------------------------
# hide_errors=True：错误消息完全不进入会话
# ---------------------------------------------------------------------------

async def test_hide_errors_suppresses_error_messages(monkeypatch):
    plugin = make_plugin(monkeypatch, fake_request=sequence_request([FAIL]), hide_errors=True)

    polling = plugin.person_polling(
        "session-1", make_task_info("person", {"username": "octocat"})
    )
    sent = await run_polling_for(plugin, polling, min_wall=0.4)

    assert sent == [], f"hide_errors=True 时错误不应发往会话，实际发送: {sent}"
    assert not plugin.tracking_tasks, "不应有任何残留任务状态"


# ---------------------------------------------------------------------------
# issue #2 的隐藏根因：person 模式必须走统一请求路径（token 才会生效）
# ---------------------------------------------------------------------------

async def test_person_polling_uses_unified_request_path(monkeypatch):
    fake = sequence_request([OK_EMPTY])
    plugin = make_plugin(monkeypatch, fake_request=fake, hide_errors=False)

    polling = plugin.person_polling(
        "session-1", make_task_info("person", {"username": "octocat"})
    )
    await run_polling_for(plugin, polling, min_wall=0.4)

    assert fake.calls["n"] > 0, "person_polling 应通过 request_github_api 发起请求"


# ---------------------------------------------------------------------------
# request_github_api 本身：认证头注入与错误分类
# ---------------------------------------------------------------------------

class FakeResp:
    def __init__(self, status, headers=None, json_data=None, json_error=None):
        self.status = status
        self.headers = headers or {}
        self._json = json_data
        self._json_error = json_error

    async def json(self):
        if self._json_error is not None:
            raise self._json_error
        return self._json

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class FakeSession:
    def __init__(self, resp):
        self._resp = resp
        self.last_headers = None

    def request(self, method, url, headers=None, **kwargs):
        self.last_headers = headers or {}
        return self._resp

    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)


def make_plugin_real_request(token="test-token"):
    """不 mock request_github_api，用 FakeSession 驱动真实的请求/分类逻辑。"""
    return make_plugin(hide_errors=True, token=token)


async def test_request_github_api_injects_auth_header():
    plugin = make_plugin_real_request(token="test-token")
    session = FakeSession(FakeResp(200, headers={"X-RateLimit-Remaining": "4999"}, json_data=[1, 2]))

    success, result = await plugin.request_github_api(session, "https://api.github.com/x")

    assert success is True
    assert result == [1, 2]
    assert session.last_headers.get("Authorization") == "token test-token"


async def test_request_github_api_without_token_has_no_auth_header():
    plugin = make_plugin_real_request(token="")
    session = FakeSession(FakeResp(200, headers={}, json_data={}))

    success, _ = await plugin.request_github_api(session, "https://api.github.com/x")

    assert success is True
    assert "Authorization" not in session.last_headers


async def test_request_github_api_classifies_404():
    plugin = make_plugin_real_request(token="")
    session = FakeSession(FakeResp(404, headers={}, json_data={"message": "Not Found"}))

    success, msg = await plugin.request_github_api(session, "https://api.github.com/x")

    assert success is False
    assert "404" in msg


async def test_request_github_api_classifies_rate_limit_403():
    plugin = make_plugin_real_request(token="")
    session = FakeSession(
        FakeResp(403, headers={"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "0"}, json_data={})
    )

    success, msg = await plugin.request_github_api(session, "https://api.github.com/x")

    assert success is False
    assert "速率限制" in msg


async def test_request_github_api_classifies_non_json_error():
    plugin = make_plugin_real_request(token="")
    session = FakeSession(FakeResp(500, headers={}, json_data=None, json_error=ValueError("not json")))

    success, msg = await plugin.request_github_api(session, "https://api.github.com/x")

    assert success is False
    assert "500" in msg
