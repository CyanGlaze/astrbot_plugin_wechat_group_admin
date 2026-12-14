"""真接龙测试：payload 字段、终态轮询、失败重捕重试、最终回退。"""
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _mock_astrbot  # noqa: F401
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main
from main import WechatGroupAdmin


class Client:
    prefix = "/accounts/acc-test"

    def __init__(self, fail=False, state="accepted"):
        self.fail = fail
        self.state = state
        self.calls = []

    async def _request(self, method, path, **kw):
        self.calls.append((method, path, kw))
        if self.fail and method == "POST":
            raise RuntimeError("WeChat Native 已停止")
        if method == "POST":
            return {"id": "s1", "state": "queued"}
        return {"id": "s1", "state": self.state}


def make_obj(client):
    obj = object.__new__(WechatGroupAdmin)
    obj.client = client
    obj.groups = {}
    obj.adapter = None
    obj._normalize_gid = lambda x: x
    return obj


async def test_payload():
    obj = make_obj(Client())
    ok = await obj._send_group_note(
        "g@chatroom", "双十报名", "太华红豆糕", "姓名 - 备注", "今晚8点截止",
    )
    assert ok
    post = [c for c in obj.client.calls if c[0] == "POST"][0]
    p = post[2]["json"]
    assert p["kind"] == "group_note"
    assert p["threadId"] == "g@chatroom"
    assert p["title"] == "双十报名" and p["text"] == "太华红豆糕"
    assert p["format"] == "姓名 - 备注" and p["extra"] == "今晚8点截止"
    assert "Idempotency-Key" in post[2]["headers"]
    print("OK test_payload")


async def test_recapture_retry():
    obj = make_obj(Client(fail=True))
    captured = []

    def recapture():
        captured.append(1)
        obj.client = Client()
        return True

    obj._try_capture_client = recapture
    texts = []

    async def plain(gid, text):
        texts.append(text)
        return True

    obj._send_plain = plain
    ok = await obj._send_chain_starter("g@chatroom", "标题", "首条")
    assert ok and captured, "应重捕"
    assert not texts, f"重捕成功后不应回退文本: {texts}"
    print("OK test_recapture_retry")


async def test_fallback_when_recapture_fails():
    obj = make_obj(Client(fail=True))
    obj._try_capture_client = lambda: False
    texts = []

    async def plain(gid, text):
        texts.append(text)
        return True

    obj._send_plain = plain
    ok = await obj._send_chain_starter("g@chatroom", "标题", "首条")
    assert ok and texts and "接龙功能测试" in texts[0], "应回退文本引子"
    print("OK test_fallback_when_recapture_fails")


async def main_async():
    await test_payload()
    await test_recapture_retry()
    await test_fallback_when_recapture_fails()


if __name__ == "__main__":
    asyncio.run(main_async())
